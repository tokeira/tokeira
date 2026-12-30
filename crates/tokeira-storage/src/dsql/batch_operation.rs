//! DSQL-backed batch operations.
//!
//! One row per job in `tokeira_batch_operation`, and the parts of its large
//! values in `tokeira_batch_operation_part`. Each write reads the row, decides
//! by the shared rules and writes it back in one transaction. Two writers of
//! one row can't both commit: DSQL refuses the second with SQLSTATE 40001, at
//! any statement, reads included, or at the commit. The row is then read again
//! and judged again, so a caller only learns that its write no longer fits.
//!
//! `now()` is the transaction's start, which is after the caller sent the
//! write. A lease therefore ends no earlier than thirty seconds after that.

use std::sync::Arc;

use anyhow::{Result, bail};
use async_trait::async_trait;
use sqlx::{PgConnection, Row, postgres::PgRow};
use time::OffsetDateTime;
use tokeira_types::NamespaceId;
use uuid::Uuid;

use super::{
    DsqlConnectionAcquirer, DsqlConnectionDirector, in_operation,
    record_write::{Attempt, finish},
};
use crate::{
    DbClass,
    batch_operation::{
        BatchOperationColumns, BatchOperationCreate, BatchOperationId, BatchOperationKey,
        BatchOperationPage, BatchOperationRecord, BatchOperationRepository, BatchOperationVersion,
        BatchPart, BatchStop, NewBatchOperation, StoredBatchOperation, StoredBatchRequest,
        StoredBatchStop, UnheldPosition, behind, check_job, encode_request, job_key, join_request,
        join_stop, new_row, store_stop,
    },
    record_lease::{LeaseAfterWrite, LeaseClaim, RecordWrite},
    value_parts::{numbered_parts, split},
};

/// How often one write reads the row again after another came first. A job's
/// row has few writers: its owner's page commits and renewals, a stop and a
/// claim. More than two of them at once is already unusual.
const WRITE_ATTEMPTS: usize = 8;

pub(crate) const SELECT_ROW: &str = "SELECT namespace_id, job_id, version, state, lease_owner,
            lease_epoch, lease_expires_at, record_data, now() AS store_time
     FROM tokeira_batch_operation
     WHERE namespace_id = $1 AND job_key = $2";

pub(crate) const UPDATE_ROW: &str = "UPDATE tokeira_batch_operation
     SET version = $3, state = $4, lease_owner = $5, lease_epoch = $6,
         lease_expires_at = $7, record_data = $8, updated_at = now()
     WHERE namespace_id = $1 AND job_key = $2";

// The first condition gives the key range its start. The nil namespace holds no job, so it
// begins the first page.
const SCAN: &str = "SELECT namespace_id, job_id, version, state, lease_owner, lease_epoch,
            lease_expires_at, record_data, now() AS store_time
     FROM tokeira_batch_operation
     WHERE namespace_id >= $1 AND (namespace_id, job_key) > ($1, $2)
     ORDER BY namespace_id, job_key
     LIMIT $3";

/// The running jobs that any node may take, from those on that have been free since `$1`.
///
/// This names no column that `idx_batch_operation_running` doesn't have. With one more, the
/// planner could read the whole table by its primary key for as long as it takes that for a
/// small one. The state is written out, not bound: only so can the planner see that the index
/// has every row it needs.
///
/// The time is the only bound. DSQL doesn't take a comparison of three columns at once as the
/// start of a range. One range for each column would be no better: with the namespace given,
/// the planner can take the primary key for it, and read all the finished jobs there.
pub(crate) const SELECT_UNHELD: &str = "SELECT lease_expires_at, namespace_id, job_key
     FROM tokeira_batch_operation
     WHERE state = 'running' AND lease_expires_at >= $1 AND lease_expires_at <= now()
     ORDER BY lease_expires_at, namespace_id, job_key
     LIMIT $2";

/// Batch operations sharing the server's DSQL connection director.
#[derive(Debug)]
pub struct DsqlBatchOperationRepository {
    director: Arc<dyn DsqlConnectionAcquirer>,
}

impl DsqlBatchOperationRepository {
    /// Reuse the server's pool and connection budgets.
    pub fn new(director: Arc<DsqlConnectionDirector>) -> Self {
        Self { director }
    }

    fn key(row: &PgRow) -> sqlx::Result<BatchOperationKey> {
        Ok(BatchOperationKey {
            namespace_id: NamespaceId(row.try_get::<Uuid, _>("namespace_id")?),
            job_id: row.try_get("job_id")?,
        })
    }

    fn columns(row: &PgRow) -> sqlx::Result<BatchOperationColumns> {
        Ok(BatchOperationColumns {
            version: row.try_get("version")?,
            state: row.try_get("state")?,
            lease_owner: row.try_get("lease_owner")?,
            lease_epoch: row.try_get("lease_epoch")?,
            lease_expires_at: row.try_get("lease_expires_at")?,
            record_data: row.try_get("record_data")?,
        })
    }

    fn decode(row: &PgRow) -> Result<StoredBatchOperation> {
        Self::columns(row)?.decode(Self::key(row)?, row.try_get("store_time")?)
    }

    async fn read(
        connection: &mut PgConnection,
        key: &BatchOperationKey,
    ) -> Result<Option<StoredBatchOperation>> {
        sqlx::query(SELECT_ROW)
            .bind(key.namespace_id.0)
            .bind(job_key(&key.job_id))
            .fetch_optional(connection)
            .await?
            .map(|row| check_job(key, Self::decode(&row)?))
            .transpose()
    }

    async fn read_parts(
        connection: &mut PgConnection,
        incarnation: Uuid,
        part: BatchPart,
    ) -> Result<Vec<(i32, Vec<u8>)>> {
        Ok(sqlx::query_as(
            "SELECT part_no, data FROM tokeira_batch_operation_part
             WHERE incarnation = $1 AND value_kind = $2
             ORDER BY part_no",
        )
        .bind(incarnation)
        .bind(part.to_db())
        .fetch_all(connection)
        .await?)
    }

    /// Write parts one statement each, so that no statement carries more than
    /// one.
    async fn write_parts(
        connection: &mut PgConnection,
        incarnation: Uuid,
        part: BatchPart,
        parts: impl Iterator<Item = (i32, &[u8])>,
    ) -> Result<()> {
        for (number, data) in parts {
            sqlx::query(
                "INSERT INTO tokeira_batch_operation_part
                 (incarnation, value_kind, part_no, data)
                 VALUES ($1, $2, $3, $4)",
            )
            .bind(incarnation)
            .bind(part.to_db())
            .bind(number)
            .bind(data)
            .execute(&mut *connection)
            .await?;
        }
        Ok(())
    }

    async fn write_row(
        connection: &mut PgConnection,
        key: &BatchOperationKey,
        columns: &BatchOperationColumns,
    ) -> Result<()> {
        sqlx::query(UPDATE_ROW)
            .bind(key.namespace_id.0)
            .bind(job_key(&key.job_id))
            .bind(columns.version)
            .bind(&columns.state)
            .bind(&columns.lease_owner)
            .bind(columns.lease_epoch)
            .bind(columns.lease_expires_at)
            .bind(&columns.record_data)
            .execute(connection)
            .await?;
        Ok(())
    }

    /// Remove a job's row and its parts. This needs nothing from the record, so that one
    /// which can't be read goes too.
    async fn remove(
        connection: &mut PgConnection,
        namespace_id: NamespaceId,
        job_key: &str,
        incarnation: Uuid,
    ) -> Result<()> {
        sqlx::query("DELETE FROM tokeira_batch_operation_part WHERE incarnation = $1")
            .bind(incarnation)
            .execute(&mut *connection)
            .await?;
        sqlx::query("DELETE FROM tokeira_batch_operation WHERE namespace_id = $1 AND job_key = $2")
            .bind(namespace_id.0)
            .bind(job_key)
            .execute(connection)
            .await?;
        Ok(())
    }

    async fn scan(
        &self,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<BatchOperationPage> {
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let rows: Vec<_> = sqlx::query(SCAN)
            .bind(after.map_or(Uuid::nil(), |after| after.namespace_id.0))
            .bind(after.map_or(String::new(), |after| job_key(&after.job_id)))
            .bind(i64::try_from(limit)?)
            .fetch_all(permit.connection()?)
            .await?
            .iter()
            .map(|row| Ok((Self::key(row)?, Self::decode(row))))
            .collect::<Result<_>>()?;
        let next = behind(&rows, limit, |(key, _)| key.clone());
        Ok(BatchOperationPage::new(rows, next))
    }

    async fn scan_unheld(
        &self,
        after: Option<&UnheldPosition>,
        limit: usize,
    ) -> Result<BatchOperationPage<UnheldPosition>> {
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let start = after.map_or(OffsetDateTime::UNIX_EPOCH, |after| after.free_since);
        // The job at the position can still be there, and is no part of this page.
        let mut asked = limit + 1;
        let (mut found, full) = loop {
            let mut found = sqlx::query(SELECT_UNHELD)
                .bind(start)
                .bind(i64::try_from(asked)?)
                .fetch_all(permit.connection()?)
                .await?
                .iter()
                .map(|row| {
                    Ok(UnheldPosition {
                        free_since: row.try_get("lease_expires_at")?,
                        namespace_id: NamespaceId(row.try_get("namespace_id")?),
                        job_key: row.try_get("job_key")?,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let full = found.len() == asked;
            found.retain(|position| after.is_none_or(|after| position > after));
            if !full || !found.is_empty() {
                break (found, full);
            }
            // More jobs than that became free at the very same moment, and an earlier page
            // had them.
            asked *= 2;
        };
        let more = full || found.len() > limit;
        found.truncate(limit);
        let next = found.last().filter(|_| more).cloned();
        // One read each, and no join. There is mostly nothing to read, and a node reads each
        // job that it takes over again in any case.
        let mut rows = Vec::new();
        for position in &found {
            let row = sqlx::query(SELECT_ROW)
                .bind(position.namespace_id.0)
                .bind(&position.job_key)
                .fetch_optional(permit.connection()?)
                .await?;
            // Another node may have taken it since.
            if let Some(row) = row
                && Self::columns(&row)?.is_unheld(row.try_get("store_time")?)
            {
                rows.push((Self::key(&row)?, Self::decode(&row)));
            }
        }
        Ok(BatchOperationPage::new(rows, next))
    }

    /// Insert the job, or say what is there. The connection goes back to the
    /// pool between attempts.
    async fn insert(&self, batch: &NewBatchOperation) -> Result<BatchOperationCreate> {
        let request = encode_request(&batch.request)?;
        let split = split(&request);
        for _ in 0..WRITE_ATTEMPTS {
            let mut permit = self.director.acquire(DbClass::Commit).await?;
            let mut tx = permit.begin().await?;
            let attempt: Result<Attempt<BatchOperationCreate>> = async {
                if let Some(existing) = Self::read(&mut tx, &batch.key).await? {
                    let same = existing.record.incarnation == batch.record.incarnation;
                    let answer = if same {
                        BatchOperationCreate::Created(existing)
                    } else {
                        BatchOperationCreate::AlreadyExists
                    };
                    return Ok(Attempt::Unchanged(answer));
                }
                let now: OffsetDateTime = sqlx::query_scalar("SELECT now()")
                    .fetch_one(&mut *tx)
                    .await?;
                let row = new_row(batch, now);
                let columns = BatchOperationColumns::encode(&row)?;
                sqlx::query(
                    "INSERT INTO tokeira_batch_operation
                     (namespace_id, job_key, job_id, incarnation, version, state, lease_owner,
                      lease_epoch, lease_expires_at, request_data, request_parts, record_data)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
                )
                .bind(batch.key.namespace_id.0)
                .bind(job_key(&batch.key.job_id))
                .bind(&batch.key.job_id)
                .bind(batch.record.incarnation)
                .bind(columns.version)
                .bind(&columns.state)
                .bind(&columns.lease_owner)
                .bind(columns.lease_epoch)
                .bind(columns.lease_expires_at)
                .bind(split.first)
                .bind(split.count)
                .bind(&columns.record_data)
                .execute(&mut *tx)
                .await?;
                let incarnation = batch.record.incarnation;
                Self::write_parts(&mut tx, incarnation, BatchPart::Request, split.numbered())
                    .await?;
                Ok(Attempt::Written(BatchOperationCreate::Created(row)))
            }
            .await;
            if let Some(answer) = finish(tx, attempt, None).await? {
                return Ok(answer);
            }
        }
        bail!("batch operation {:?} kept changing", batch.key.job_id)
    }

    /// Apply `change` to a job's row, with the parts of a value it adds.
    ///
    /// Claims and renewals ask for a control connection, as a shard's do, so
    /// that a queue of commits can't make a working node lose its lease.
    async fn rewrite(
        &self,
        class: DbClass,
        key: &BatchOperationKey,
        added: &[u8],
        change: impl Fn(&mut StoredBatchOperation) -> bool + Send + Sync,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        for _ in 0..WRITE_ATTEMPTS {
            let mut permit = self.director.acquire(class).await?;
            let mut tx = permit.begin().await?;
            let attempt: Result<_> = async {
                let Some(mut row) = Self::read(&mut tx, key).await? else {
                    return Ok(Attempt::Unchanged(RecordWrite::NotFound));
                };
                if !change(&mut row) {
                    return Ok(Attempt::Unchanged(RecordWrite::Conflict));
                }
                let columns = BatchOperationColumns::encode(&row)?;
                Self::write_row(&mut tx, key, &columns).await?;
                let incarnation = row.record.incarnation;
                Self::write_parts(&mut tx, incarnation, BatchPart::Stop, numbered_parts(added))
                    .await?;
                Ok(Attempt::Written(RecordWrite::Applied(row)))
            }
            .await;
            if let Some(answer) = finish(tx, attempt, None).await? {
                return Ok(answer);
            }
        }
        bail!("batch operation {:?} kept changing", key.job_id)
    }

    /// Remove a job if it is as `expected`.
    async fn remove_expected(&self, expected: &BatchOperationVersion) -> Result<RecordWrite<()>> {
        let id = &expected.id;
        for _ in 0..WRITE_ATTEMPTS {
            let mut permit = self.director.acquire(DbClass::Maintenance).await?;
            let mut tx = permit.begin().await?;
            let attempt: Result<_> = async {
                let Some(row) = Self::read(&mut tx, &id.key).await? else {
                    return Ok(Attempt::Unchanged(RecordWrite::NotFound));
                };
                if !row.matches(expected) {
                    return Ok(Attempt::Unchanged(RecordWrite::Conflict));
                }
                let job_key = job_key(&id.key.job_id);
                Self::remove(&mut tx, id.key.namespace_id, &job_key, id.incarnation).await?;
                Ok(Attempt::Written(RecordWrite::Applied(())))
            }
            .await;
            if let Some(answer) = finish(tx, attempt, None).await? {
                return Ok(answer);
            }
        }
        bail!("batch operation {:?} kept changing", id.key.job_id)
    }

    /// Remove a job whatever its row holds.
    async fn remove_any(&self, namespace_id: NamespaceId, job_key: &str) -> Result<()> {
        for _ in 0..WRITE_ATTEMPTS {
            let mut permit = self.director.acquire(DbClass::Maintenance).await?;
            let mut tx = permit.begin().await?;
            let attempt: Result<_> = async {
                let incarnation: Option<Uuid> = sqlx::query_scalar(
                    "SELECT incarnation FROM tokeira_batch_operation
                     WHERE namespace_id = $1 AND job_key = $2",
                )
                .bind(namespace_id.0)
                .bind(job_key)
                .fetch_optional(&mut *tx)
                .await?;
                let Some(incarnation) = incarnation else {
                    return Ok(Attempt::Unchanged(()));
                };
                Self::remove(&mut tx, namespace_id, job_key, incarnation).await?;
                Ok(Attempt::Written(()))
            }
            .await;
            if finish(tx, attempt, None).await?.is_some() {
                return Ok(());
            }
        }
        bail!("batch operation {job_key} kept changing")
    }
}

// Every method runs in a DEBUG span named `dsql.<store>.<method>`, the
// operation the process's statement accounting charges its round trips to
// (`tokeira_observability::statement_accounting`).
#[async_trait]
impl BatchOperationRepository for DsqlBatchOperationRepository {
    async fn create_batch_operation(
        &self,
        batch: &NewBatchOperation,
    ) -> Result<BatchOperationCreate> {
        let created = in_operation(
            tracing::debug_span!("dsql.batch_operation.create_batch_operation"),
            self.insert(batch),
        )
        .await;
        let Err(error) = created else {
            return created;
        };
        // The answer to the commit may have been lost after the job was
        // stored. Its caller would be told that it failed while it ran.
        match self.load_batch_operation(&batch.key).await {
            Ok(Some(row)) if row.record.incarnation == batch.record.incarnation => {
                Ok(BatchOperationCreate::Created(row))
            }
            _ => Err(error),
        }
    }

    async fn load_batch_operation(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<StoredBatchOperation>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.load_batch_operation"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                Self::read(permit.connection()?, key).await
            },
        )
        .await
    }

    async fn load_batch_request(
        &self,
        key: &BatchOperationKey,
    ) -> Result<Option<(StoredBatchOperation, StoredBatchRequest)>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.load_batch_request"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                // One snapshot, or a job deleted and created again between two
                // reads could join one request to the parts of another.
                let mut tx = permit.begin_read_only().await?;
                let row = Self::read(&mut tx, key).await?;
                let request = match row {
                    None => None,
                    Some(row) => {
                        let (first, count): (Vec<u8>, Option<i32>) = sqlx::query_as(
                            "SELECT request_data, request_parts FROM tokeira_batch_operation
                             WHERE namespace_id = $1 AND job_key = $2",
                        )
                        .bind(key.namespace_id.0)
                        .bind(job_key(&key.job_id))
                        .fetch_one(&mut *tx)
                        .await?;
                        let incarnation = row.record.incarnation;
                        let rest = match count {
                            Some(_) => {
                                Self::read_parts(&mut tx, incarnation, BatchPart::Request).await?
                            }
                            None => Vec::new(),
                        };
                        Some((row, join_request(key, first, count, rest)?))
                    }
                };
                tx.commit().await?;
                Ok(request)
            },
        )
        .await
    }

    async fn load_batch_stop(&self, key: &BatchOperationKey) -> Result<Option<BatchStop>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.load_batch_stop"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                let mut tx = permit.begin_read_only().await?;
                let record = Self::read(&mut tx, key).await?.map(|row| row.record);
                let stop = record.and_then(|record| Some((record.incarnation, record.stop?)));
                let stop = match stop {
                    None => None,
                    Some((_, StoredBatchStop::Inline(stop))) => Some(stop),
                    Some((incarnation, StoredBatchStop::InParts(count))) => Some(join_stop(
                        count,
                        &Self::read_parts(&mut tx, incarnation, BatchPart::Stop).await?,
                    )?),
                };
                tx.commit().await?;
                Ok(stop)
            },
        )
        .await
    }

    async fn list_batch_operations(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<StoredBatchOperation>> {
        let limit = i64::try_from(limit)?;
        in_operation(
            tracing::debug_span!("dsql.batch_operation.list_batch_operations"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                // An empty key begins the range.
                sqlx::query(
                    "SELECT namespace_id, job_id, version, state, lease_owner, lease_epoch,
                            lease_expires_at, record_data, now() AS store_time
                     FROM tokeira_batch_operation
                     WHERE namespace_id = $1 AND job_key > $2
                     ORDER BY namespace_id, job_key
                     LIMIT $3",
                )
                .bind(namespace_id.0)
                .bind(after.map(job_key).unwrap_or_default())
                .bind(limit)
                .fetch_all(permit.connection()?)
                .await?
                .iter()
                .map(Self::decode)
                .collect()
            },
        )
        .await
    }

    async fn scan_batch_operations(
        &self,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<BatchOperationPage> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.scan_batch_operations"),
            self.scan(after, limit),
        )
        .await
    }

    async fn scan_unheld_batch_operations(
        &self,
        after: Option<&UnheldPosition>,
        limit: usize,
    ) -> Result<BatchOperationPage<UnheldPosition>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.scan_unheld_batch_operations"),
            self.scan_unheld(after, limit),
        )
        .await
    }

    async fn claim_batch_operation(
        &self,
        id: &BatchOperationId,
        owner: &str,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.claim_batch_operation"),
            self.rewrite(DbClass::Control, &id.key, &[], |row| {
                row.claim(id.incarnation, owner)
            }),
        )
        .await
    }

    async fn renew_batch_operation(
        &self,
        id: &BatchOperationId,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.renew_batch_operation"),
            self.rewrite(DbClass::Control, &id.key, &[], |row| {
                row.renew(id.incarnation, claim)
            }),
        )
        .await
    }

    async fn commit_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        claim: &LeaseClaim,
        record: &BatchOperationRecord,
        lease: LeaseAfterWrite,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.commit_batch_operation"),
            self.rewrite(DbClass::Commit, &expected.id.key, &[], |row| {
                row.commit(expected, claim, record, lease)
            }),
        )
        .await
    }

    async fn stop_batch_operation(
        &self,
        expected: &BatchOperationVersion,
        stop: &BatchStop,
        close_time: OffsetDateTime,
    ) -> Result<RecordWrite<StoredBatchOperation>> {
        let (stop, parts) = store_stop(stop)?;
        in_operation(
            tracing::debug_span!("dsql.batch_operation.stop_batch_operation"),
            self.rewrite(DbClass::Commit, &expected.id.key, &parts, |row| {
                row.stop(expected, &stop, close_time)
            }),
        )
        .await
    }

    async fn delete_batch_operation(
        &self,
        expected: &BatchOperationVersion,
    ) -> Result<RecordWrite<()>> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.delete_batch_operation"),
            self.remove_expected(expected),
        )
        .await
    }

    async fn delete_namespace_batch_operations(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize> {
        let limit = i64::try_from(limit)?;
        in_operation(
            tracing::debug_span!("dsql.batch_operation.delete_namespace_batch_operations"),
            async move {
                let jobs: Vec<String> = {
                    let mut permit = self.director.acquire(DbClass::Read).await?;
                    sqlx::query_scalar(
                        "SELECT job_key FROM tokeira_batch_operation
                         WHERE namespace_id = $1
                         ORDER BY job_key
                         LIMIT $2",
                    )
                    .bind(namespace_id.0)
                    .bind(limit)
                    .fetch_all(permit.connection()?)
                    .await?
                };
                let found = jobs.len();
                for job_key in jobs {
                    self.remove_any(namespace_id, &job_key).await?;
                }
                Ok(found)
            },
        )
        .await
    }
}
