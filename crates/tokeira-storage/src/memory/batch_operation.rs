//! Batch operations under the store's shared lock.
//!
//! Rows and parts are kept encoded and cut exactly as DSQL keeps them, so the
//! codec, the part size and the removal of parts are the same code in both
//! backends.

use std::ops::Bound;

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_types::NamespaceId;
use uuid::Uuid;

use super::StoreState;
use crate::{
    InMemoryStore,
    batch_operation::{
        BatchOperationColumns, BatchOperationCreate, BatchOperationId, BatchOperationKey,
        BatchOperationPage, BatchOperationRecord, BatchOperationRepository, BatchOperationVersion,
        BatchPart, BatchStop, NewBatchOperation, StoredBatchOperation, StoredBatchRequest,
        StoredBatchStop, UnheldPosition, behind, check_job, decode_request, encode_request,
        job_key, join_stop, new_row, store_stop,
    },
    record_lease::{LeaseAfterWrite, LeaseClaim, RecordWrite},
    value_parts::{join, numbered_parts, split},
};

/// A job's row.
#[derive(Clone, Debug)]
pub(super) struct BatchRow {
    job_id: String,
    /// The record's, for finding the job's parts.
    incarnation: Uuid,
    columns: BatchOperationColumns,
    request_data: Vec<u8>,
    request_parts: Option<i32>,
}

/// A row's key, as in DSQL, so that both backends list jobs in the same order.
pub(super) type BatchRowKey = (NamespaceId, String);

fn row_key(key: &BatchOperationKey) -> BatchRowKey {
    (key.namespace_id, job_key(&key.job_id))
}

/// A part's key: its job's incarnation, its value and its number.
pub(super) type BatchPartKey = (Uuid, BatchPart, i32);

impl BatchRow {
    fn read(&self, namespace_id: NamespaceId, now: OffsetDateTime) -> Result<StoredBatchOperation> {
        self.columns.clone().decode(self.key(namespace_id), now)
    }

    /// Read the row that `key` has led to.
    fn read_as(
        &self,
        key: &BatchOperationKey,
        now: OffsetDateTime,
    ) -> Result<StoredBatchOperation> {
        check_job(key, self.read(key.namespace_id, now)?)
    }

    fn key(&self, namespace_id: NamespaceId) -> BatchOperationKey {
        BatchOperationKey {
            namespace_id,
            job_id: self.job_id.clone(),
        }
    }
}

impl StoreState {
    fn batch_parts(&self, incarnation: Uuid, part: BatchPart) -> Vec<(i32, Vec<u8>)> {
        self.batch_operation_parts
            .range((incarnation, part, 0)..=(incarnation, part, i32::MAX))
            .map(|((_, _, number), data)| (*number, data.clone()))
            .collect()
    }

    fn remove_batch(&mut self, key: &BatchRowKey) {
        if let Some(row) = self.batch_operations.remove(key) {
            self.batch_operation_parts
                .retain(|(owner, _, _), _| *owner != row.incarnation);
        }
    }

    /// Apply `change` to a job's row, or leave the row as it is if it refuses.
    fn rewrite_batch(
        &mut self,
        key: &BatchOperationKey,
        now: OffsetDateTime,
        change: impl FnOnce(&mut StoredBatchOperation) -> bool,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let Some(stored) = self.batch_operations.get_mut(&row_key(key)) else {
            return Ok(RecordWrite::NotFound);
        };
        let mut row = stored.read_as(key, now)?;
        if !change(&mut row) {
            return Ok(RecordWrite::Conflict);
        }
        stored.columns = BatchOperationColumns::encode(&row)?;
        Ok(RecordWrite::Applied(row))
    }
}

impl InMemoryStore {
    /// How many parts one life of a job has outside its row, if that still exists or
    /// not.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn batch_operation_part_count(&self, incarnation: Uuid) -> usize {
        let store = self.inner.lock().await;
        let parts = store.batch_operation_parts.keys();
        parts.filter(|(owner, _, _)| *owner == incarnation).count()
    }

    /// Make a job's record one that no release so far can read.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn damage_batch_operation(&self, key: &BatchOperationKey) {
        if let Some(row) = self
            .inner
            .lock()
            .await
            .batch_operations
            .get_mut(&row_key(key))
        {
            row.columns.record_data[0] = u8::MAX;
        }
    }

    /// Put another job's ID in the row that `key` leads to.
    #[cfg(test)]
    pub(crate) async fn misplace_batch_operation(&self, key: &BatchOperationKey, job_id: &str) {
        let mut store = self.inner.lock().await;
        if let Some(row) = store.batch_operations.get_mut(&row_key(key)) {
            row.job_id = job_id.to_owned();
        }
    }

    /// End a job's lease, as if its owner had not been heard from.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn lapse_batch_operation_lease(&self, key: &BatchOperationKey) {
        let now = self.clock.now();
        if let Some(row) = self
            .inner
            .lock()
            .await
            .batch_operations
            .get_mut(&row_key(key))
            && row.columns.lease_expires_at.is_some()
        {
            row.columns.lease_expires_at = Some(now);
        }
    }

    /// Read up to `limit` rows after `start`, of one namespace if one is named.
    async fn batch_page(
        &self,
        start: Bound<BatchRowKey>,
        namespace: Option<NamespaceId>,
        limit: usize,
    ) -> Vec<(BatchOperationKey, Result<StoredBatchOperation>)> {
        let now = self.clock.now();
        self.inner
            .lock()
            .await
            .batch_operations
            .range((start, Bound::Unbounded))
            .take_while(|((id, _), _)| namespace.is_none_or(|namespace| namespace == *id))
            .take(limit)
            .map(|((id, _), row)| (row.key(*id), row.read(*id, now)))
            .collect()
    }
}

#[async_trait]
impl BatchOperationRepository for InMemoryStore {
    async fn create_batch_operation(
        &self,
        batch: &NewBatchOperation,
    ) -> Result<BatchOperationCreate> {
        let now = self.clock.now();
        let request = encode_request(&batch.request)?;
        let mut store = self.inner.lock().await;
        if let Some(existing) = store.batch_operations.get(&row_key(&batch.key)) {
            let existing = existing.read_as(&batch.key, now)?;
            return Ok(if existing.record.incarnation == batch.record.incarnation {
                BatchOperationCreate::Created(existing)
            } else {
                BatchOperationCreate::AlreadyExists
            });
        }
        let row = new_row(batch, now);
        let split = split(&request);
        let incarnation = batch.record.incarnation;
        for (number, data) in split.numbered() {
            let key = (incarnation, BatchPart::Request, number);
            store.batch_operation_parts.insert(key, data.to_vec());
        }
        store.batch_operations.insert(
            row_key(&batch.key),
            BatchRow {
                job_id: batch.key.job_id.clone(),
                incarnation,
                columns: BatchOperationColumns::encode(&row)?,
                request_data: split.first.to_vec(),
                request_parts: split.count,
            },
        );
        Ok(BatchOperationCreate::Created(row))
    }

    async fn load_batch_operation(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<StoredBatchOperation>> {
        let now = self.clock.now();
        let store = self.inner.lock().await;
        let row = store.batch_operations.get(&row_key(key));
        row.map(|row| row.read_as(key, now)).transpose()
    }

    async fn load_batch_request(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<(StoredBatchOperation, StoredBatchRequest)>> {
        let now = self.clock.now();
        let store = self.inner.lock().await;
        let Some(row) = store.batch_operations.get(&row_key(key)) else {
            return Ok(None);
        };
        let request = join(
            || format!("the request of batch operation {:?}", key.job_id),
            row.request_data.clone(),
            row.request_parts,
            store.batch_parts(row.incarnation, BatchPart::Request),
        )?;
        Ok(Some((row.read_as(key, now)?, decode_request(&request)?)))
    }

    async fn load_batch_stop(&self, key: &BatchOperationKey) -> Result<Option<BatchStop>> {
        let now = self.clock.now();
        let store = self.inner.lock().await;
        let Some(row) = store.batch_operations.get(&row_key(key)) else {
            return Ok(None);
        };
        match row.read_as(key, now)?.record.stop {
            None => Ok(None),
            Some(StoredBatchStop::Inline(stop)) => Ok(Some(stop)),
            Some(StoredBatchStop::InParts(count)) => {
                join_stop(count, &store.batch_parts(row.incarnation, BatchPart::Stop)).map(Some)
            }
        }
    }

    async fn list_batch_operations(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoredBatchOperation>> {
        let start = Bound::Excluded((namespace_id, job_key(after.unwrap_or_default())));
        self.batch_page(start, Some(namespace_id), limit)
            .await
            .into_iter()
            .map(|(_, row)| row)
            .collect()
    }

    async fn scan_batch_operations(
        &self,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<BatchOperationPage> {
        let start = after.map_or(Bound::Unbounded, |after| Bound::Excluded(row_key(after)));
        let rows = self.batch_page(start, None, limit).await;
        let next = behind(&rows, limit, |(key, _)| key.clone());
        Ok(BatchOperationPage::new(rows, next))
    }

    async fn scan_unheld_batch_operations(
        &self,
        after: Option<&UnheldPosition>,
        limit: usize,
    ) -> Result<BatchOperationPage<UnheldPosition>> {
        let now = self.clock.now();
        let store = self.inner.lock().await;
        let mut found: Vec<_> = store
            .batch_operations
            .iter()
            .filter(|(_, row)| row.columns.is_unheld(now))
            .filter_map(|((namespace_id, job_key), row)| {
                let position = UnheldPosition {
                    free_since: row.columns.lease_expires_at?,
                    namespace_id: *namespace_id,
                    job_key: job_key.clone(),
                };
                Some((position, row))
            })
            .filter(|(position, _)| after.is_none_or(|after| position > after))
            .collect();
        found.sort_by(|(one, _), (other, _)| one.cmp(other));
        found.truncate(limit);
        let next = behind(&found, limit, |(position, _)| position.clone());
        let read = |(position, row): (UnheldPosition, &BatchRow)| {
            let id = position.namespace_id;
            (row.key(id), row.read(id, now))
        };
        let rows = found.into_iter().map(read).collect();
        Ok(BatchOperationPage::new(rows, next))
    }

    async fn claim_batch_operation(
        &self,
        id: &BatchOperationId,
        owner: &str,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let now = self.clock.now();
        let mut store = self.inner.lock().await;
        store.rewrite_batch(&id.key, now, |row| row.claim(id.incarnation, owner))
    }

    async fn renew_batch_operation(
        &self,
        id: &BatchOperationId,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        // As `renew_bundle` waits: a stalled renewal is judged when it gets
        // through, not when it was sent.
        self.renewal_stall
            .subscribe()
            .wait_for(|stalled| !*stalled)
            .await
            .expect("the handle keeps its renewal stall's sender");
        let now = self.clock.now();
        let mut store = self.inner.lock().await;
        store.rewrite_batch(&id.key, now, |row| row.renew(id.incarnation, claim))
    }

    async fn commit_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        claim: &LeaseClaim,
        record: &BatchOperationRecord,
        lease: LeaseAfterWrite,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let now = self.clock.now();
        let mut store = self.inner.lock().await;
        store.rewrite_batch(&expected.id.key, now, |row| {
            row.commit(expected, claim, record, lease)
        })
    }

    async fn stop_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        stop: &BatchStop,
        close_time: OffsetDateTime,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let now = self.clock.now();
        let key = &expected.id.key;
        let (stop, parts) = store_stop(stop)?;
        let mut store = self.inner.lock().await;
        let written = store.rewrite_batch(key, now, |row| row.stop(expected, &stop, close_time))?;
        if matches!(written, RecordWrite::Applied(_)) {
            for (number, data) in numbered_parts(&parts) {
                let part = (expected.id.incarnation, BatchPart::Stop, number);
                store.batch_operation_parts.insert(part, data.to_vec());
            }
        }
        Ok(written)
    }

    async fn delete_batch_operation(
        &self,
        expected: &BatchOperationVersion,
    ) -> Result<RecordWrite<()>> {
        let now = self.clock.now();
        let key = &expected.id.key;
        let mut store = self.inner.lock().await;
        let Some(row) = store.batch_operations.get(&row_key(key)) else {
            return Ok(RecordWrite::NotFound);
        };
        if !row.read_as(key, now)?.matches(expected) {
            return Ok(RecordWrite::Conflict);
        }
        store.remove_batch(&row_key(key));
        Ok(RecordWrite::Applied(()))
    }

    async fn delete_namespace_batch_operations(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize> {
        let mut store = self.inner.lock().await;
        let keys: Vec<_> = store
            .batch_operations
            .keys()
            .filter(|(id, _)| *id == namespace_id)
            .take(limit)
            .cloned()
            .collect();
        for key in &keys {
            store.remove_batch(key);
        }
        Ok(keys.len())
    }
}
