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

use super::StoreState;
use crate::{
    InMemoryStore,
    batch_operation::{
        BatchOperationColumns, BatchOperationCreate, BatchOperationId, BatchOperationKey,
        BatchOperationRecord, BatchOperationRepository, BatchOperationVersion, BatchPart,
        BatchStop, NewBatchOperation, StoredBatchOperation, StoredBatchRequest, StoredBatchStop,
        decode_request, encode_request, join_stop, new_row, stop_parts, store_stop,
    },
    record_lease::{LeaseAfterWrite, LeaseClaim, RecordWrite},
    value_parts::{join, split},
};

/// A job's row.
#[derive(Clone, Debug)]
pub(super) struct BatchRow {
    columns: BatchOperationColumns,
    request_data: Vec<u8>,
    request_parts: Option<i32>,
}

/// A part's key: its job, its value and its number.
pub(super) type BatchPartKey = (BatchOperationKey, BatchPart, i32);

impl BatchRow {
    fn read(&self, key: &BatchOperationKey, now: OffsetDateTime) -> Result<StoredBatchOperation> {
        self.columns.clone().decode(key.clone(), now)
    }
}

impl StoreState {
    fn batch_parts(&self, key: &BatchOperationKey, part: BatchPart) -> Vec<(i32, Vec<u8>)> {
        let first = (key.clone(), part, 0);
        let last = (key.clone(), part, i32::MAX);
        self.batch_operation_parts
            .range(first..=last)
            .map(|((_, _, number), data)| (*number, data.clone()))
            .collect()
    }

    fn remove_batch(&mut self, key: &BatchOperationKey) {
        self.batch_operations.remove(key);
        self.batch_operation_parts
            .retain(|(owner, _, _), _| owner != key);
    }

    /// Apply `change` to a job's row, or leave the row as it is if it refuses.
    fn rewrite_batch(
        &mut self,
        key: &BatchOperationKey,
        now: OffsetDateTime,
        change: impl FnOnce(&mut StoredBatchOperation) -> bool,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let Some(stored) = self.batch_operations.get_mut(key) else {
            return Ok(RecordWrite::NotFound);
        };
        let mut row = stored.read(key, now)?;
        if !change(&mut row) {
            return Ok(RecordWrite::Conflict);
        }
        stored.columns = BatchOperationColumns::encode(&row)?;
        Ok(RecordWrite::Applied(row))
    }
}

impl InMemoryStore {
    /// How many parts a job has outside its row.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn batch_operation_part_count(&self, key: &BatchOperationKey) -> usize {
        let store = self.inner.lock().await;
        let parts = store.batch_operation_parts.keys();
        parts.filter(|(owner, _, _)| owner == key).count()
    }

    /// End a job's lease, as if its owner had not been heard from.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn lapse_batch_operation_lease(&self, key: &BatchOperationKey) {
        let now = self.clock.now();
        if let Some(row) = self.inner.lock().await.batch_operations.get_mut(key)
            && row.columns.lease_expires_at.is_some()
        {
            row.columns.lease_expires_at = Some(now);
        }
    }

    async fn batch_page(
        &self,
        range: (Bound<BatchOperationKey>, Bound<BatchOperationKey>),
        namespace: Option<NamespaceId>,
        limit: usize,
    ) -> Result<Vec<StoredBatchOperation>> {
        let now = self.clock.now();
        self.inner
            .lock()
            .await
            .batch_operations
            .range(range)
            .take_while(|(key, _)| namespace.is_none_or(|id| key.namespace_id == id))
            .take(limit)
            .map(|(key, row)| row.read(key, now))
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
        if let Some(existing) = store.batch_operations.get(&batch.key) {
            let existing = existing.read(&batch.key, now)?;
            return Ok(if existing.record.incarnation == batch.record.incarnation {
                BatchOperationCreate::Created(existing)
            } else {
                BatchOperationCreate::AlreadyExists
            });
        }
        let row = new_row(batch, now);
        let split = split(&request);
        for (number, data) in split.numbered() {
            let key = (batch.key.clone(), BatchPart::Request, number);
            store.batch_operation_parts.insert(key, data.to_vec());
        }
        store.batch_operations.insert(
            batch.key.clone(),
            BatchRow {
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
        let row = store.batch_operations.get(key);
        row.map(|row| row.read(key, now)).transpose()
    }

    async fn load_batch_request(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<(StoredBatchOperation, StoredBatchRequest)>> {
        let now = self.clock.now();
        let store = self.inner.lock().await;
        let Some(row) = store.batch_operations.get(key) else {
            return Ok(None);
        };
        let request = join(
            || format!("the request of batch operation {:?}", key.job_id),
            row.request_data.clone(),
            row.request_parts,
            store.batch_parts(key, BatchPart::Request),
        )?;
        Ok(Some((row.read(key, now)?, decode_request(&request)?)))
    }

    async fn load_batch_stop(&self, key: &BatchOperationKey) -> Result<Option<BatchStop>> {
        let now = self.clock.now();
        let store = self.inner.lock().await;
        let Some(row) = store.batch_operations.get(key) else {
            return Ok(None);
        };
        match row.read(key, now)?.record.stop {
            None => Ok(None),
            Some(StoredBatchStop::Inline(stop)) => Ok(Some(stop)),
            Some(StoredBatchStop::InParts(count)) => {
                join_stop(count, &store.batch_parts(key, BatchPart::Stop)).map(Some)
            }
        }
    }

    async fn list_batch_operations(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoredBatchOperation>> {
        let from = |job_id: &str| BatchOperationKey {
            namespace_id,
            job_id: job_id.to_owned(),
        };
        let start = after.map_or_else(
            || Bound::Included(from("")),
            |after| Bound::Excluded(from(after)),
        );
        self.batch_page((start, Bound::Unbounded), Some(namespace_id), limit)
            .await
    }

    async fn scan_batch_operations(
        &self,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<Vec<StoredBatchOperation>> {
        let start = after.cloned().map_or(Bound::Unbounded, Bound::Excluded);
        self.batch_page((start, Bound::Unbounded), None, limit)
            .await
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
            for (number, data) in stop_parts(&parts) {
                let part = (key.clone(), BatchPart::Stop, number);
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
        let Some(row) = store.batch_operations.get(key) else {
            return Ok(RecordWrite::NotFound);
        };
        if !row.read(key, now)?.matches(expected) {
            return Ok(RecordWrite::Conflict);
        }
        store.remove_batch(key);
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
            .filter(|key| key.namespace_id == namespace_id)
            .take(limit)
            .cloned()
            .collect();
        for key in &keys {
            store.remove_batch(key);
        }
        Ok(keys.len())
    }
}
