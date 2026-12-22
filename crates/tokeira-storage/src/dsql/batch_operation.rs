//! DSQL-backed batch operations.
//!
//! One row per job in `tokeira_batch_operation`, and the parts of its large
//! values in `tokeira_batch_operation_part`. Each write reads the row, decides
//! by the shared rules and writes it back in one transaction. Two writers of
//! one row can't both commit: DSQL refuses the second with SQLSTATE 40001, at
//! the statement or at the commit. The row is then read again and judged again,
//! so a caller only learns that its write no longer fits.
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

use super::{DsqlConnectionAcquirer, DsqlConnectionDirector, DsqlRunRepository, in_operation};
use crate::{
    DbClass,
    batch_operation::{
        BatchOperationColumns, BatchOperationCreate, BatchOperationId, BatchOperationKey,
        BatchOperationPage, BatchOperationRecord, BatchOperationRepository, BatchOperationVersion,
        BatchPart, BatchStop, NewBatchOperation, StoredBatchOperation, StoredBatchRequest,
        StoredBatchStop, decode_request, encode_request, join_stop, new_row, store_stop,
    },
    record_lease::{LeaseAfterWrite, LeaseClaim, RecordWrite},
    value_parts::{join, numbered_parts, split},
};

/// How often one write reads the row again after another came first. A job's
/// row has few writers: its owner's page commits and renewals, a stop and a
/// claim. More than two of them at once is already unusual.
const WRITE_ATTEMPTS: usize = 8;

const SELECT_ROW: &str = "SELECT namespace_id, job_id, version, state, lease_owner, lease_epoch,
            lease_expires_at, record_data, now() AS store_time
     FROM tokeira_batch_operation
     WHERE namespace_id = $1 AND job_id = $2";

// The first condition of both scans gives the key range its start. The nil namespace
// holds no job, so it begins the first page.
const SCAN: &str = "SELECT namespace_id, job_id, version, state, lease_owner, lease_epoch,
            lease_expires_at, record_data, now() AS store_time
     FROM tokeira_batch_operation
     WHERE namespace_id >= $1 AND (namespace_id, job_id) > ($1, $2)
     ORDER BY namespace_id, job_id
     LIMIT $3";

/// The state is written out, not bound: only so can the planner see that
/// `idx_batch_operation_running` has every row it needs. The rest is
/// [`RecordLease::is_held`](crate::RecordLease::is_held).
pub(crate) const SCAN_UNHELD: &str =
    "SELECT namespace_id, job_id, version, state, lease_owner, lease_epoch,
            lease_expires_at, record_data, now() AS store_time
     FROM tokeira_batch_operation
     WHERE state = 'running'
       AND (lease_expires_at IS NULL OR lease_expires_at <= now())
       AND namespace_id >= $1 AND (namespace_id, job_id) > ($1, $2)
     ORDER BY namespace_id, job_id
     LIMIT $3";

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

    fn decode(row: &PgRow) -> Result<StoredBatchOperation> {
        let key = Self::key(row)?;
        let columns = BatchOperationColumns {
            version: row.try_get("version")?,
            state: row.try_get("state")?,
            lease_owner: row.try_get("lease_owner")?,
            lease_epoch: row.try_get("lease_epoch")?,
            lease_expires_at: row.try_get("lease_expires_at")?,
            record_data: row.try_get("record_data")?,
        };
        columns.decode(key, row.try_get("store_time")?)
    }

    async fn read(
        connection: &mut PgConnection,
        key: &BatchOperationKey,
    ) -> Result<Option<StoredBatchOperation>> {
        sqlx::query(SELECT_ROW)
            .bind(key.namespace_id.0)
            .bind(&key.job_id)
            .fetch_optional(connection)
            .await?
            .as_ref()
            .map(Self::decode)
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
    ) -> sqlx::Result<()> {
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
    ) -> sqlx::Result<()> {
        sqlx::query(
            "UPDATE tokeira_batch_operation
             SET version = $3, state = $4, lease_owner = $5, lease_epoch = $6,
                 lease_expires_at = $7, record_data = $8, updated_at = now()
             WHERE namespace_id = $1 AND job_id = $2",
        )
        .bind(key.namespace_id.0)
        .bind(&key.job_id)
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

    async fn remove(connection: &mut PgConnection, id: &BatchOperationId) -> sqlx::Result<()> {
        sqlx::query("DELETE FROM tokeira_batch_operation_part WHERE incarnation = $1")
            .bind(id.incarnation)
            .execute(&mut *connection)
            .await?;
        sqlx::query("DELETE FROM tokeira_batch_operation WHERE namespace_id = $1 AND job_id = $2")
            .bind(id.key.namespace_id.0)
            .bind(&id.key.job_id)
            .execute(connection)
            .await?;
        Ok(())
    }

    async fn scan(
        &self,
        sql: &'static str,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<BatchOperationPage> {
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let rows = sqlx::query(sql)
            .bind(after.map_or(Uuid::nil(), |after| after.namespace_id.0))
            .bind(after.map_or("", |after| after.job_id.as_str()))
            .bind(i64::try_from(limit)?)
            .fetch_all(permit.connection()?)
            .await?
            .iter()
            .map(|row| Ok((Self::key(row)?, Self::decode(row))))
            .collect::<Result<_>>()?;
        Ok(BatchOperationPage::new(rows, limit))
    }

    /// Insert the job, or say what is there. The connection goes back to the
    /// pool between attempts.
    async fn insert(&self, batch: &NewBatchOperation) -> Result<BatchOperationCreate> {
        let request = encode_request(&batch.request)?;
        let split = split(&request);
        for _ in 0..WRITE_ATTEMPTS {
            let mut permit = self.director.acquire(DbClass::Commit).await?;
            let mut tx = permit.begin().await?;
            if let Some(existing) = Self::read(&mut tx, &batch.key).await? {
                tx.rollback().await?;
                return Ok(if existing.record.incarnation == batch.record.incarnation {
                    BatchOperationCreate::Created(existing)
                } else {
                    BatchOperationCreate::AlreadyExists
                });
            }
            let now: OffsetDateTime = sqlx::query_scalar("SELECT now()")
                .fetch_one(&mut *tx)
                .await?;
            let row = new_row(batch, now);
            let columns = BatchOperationColumns::encode(&row)?;
            let written = async {
                sqlx::query(
                    "INSERT INTO tokeira_batch_operation
                     (namespace_id, job_id, version, state, lease_owner, lease_epoch,
                      lease_expires_at, request_data, request_parts, record_data)
                     VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)",
                )
                .bind(batch.key.namespace_id.0)
                .bind(&batch.key.job_id)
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
                Self::write_parts(&mut tx, incarnation, BatchPart::Request, split.numbered()).await
            }
            .await;
            // Another create can win the key while this one writes, which
            // surfaces as either error. The next attempt then reads its row.
            let lost = |error: &sqlx::Error| {
                DsqlRunRepository::is_serialization_failure(error)
                    || error
                        .as_database_error()
                        .is_some_and(|error| error.is_unique_violation())
            };
            match written {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return Ok(BatchOperationCreate::Created(row)),
                    Err(error) if lost(&error) => {}
                    Err(error) => return Err(error.into()),
                },
                Err(error) if lost(&error) => tx.rollback().await?,
                Err(error) => return Err(error.into()),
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
            let Some(mut row) = Self::read(&mut tx, key).await? else {
                tx.rollback().await?;
                return Ok(RecordWrite::NotFound);
            };
            if !change(&mut row) {
                tx.rollback().await?;
                return Ok(RecordWrite::Conflict);
            }
            let columns = BatchOperationColumns::encode(&row)?;
            let written = async {
                Self::write_row(&mut tx, key, &columns).await?;
                let incarnation = row.record.incarnation;
                Self::write_parts(&mut tx, incarnation, BatchPart::Stop, numbered_parts(added))
                    .await
            }
            .await;
            match written {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return Ok(RecordWrite::Applied(row)),
                    Err(error) if DsqlRunRepository::is_serialization_failure(&error) => {}
                    Err(error) => return Err(error.into()),
                },
                Err(error) if DsqlRunRepository::is_serialization_failure(&error) => {
                    tx.rollback().await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        bail!("batch operation {:?} kept changing", key.job_id)
    }

    /// Remove a job and its parts if `matches` accepts its row.
    async fn remove_if(
        &self,
        key: &BatchOperationKey,
        matches: impl Fn(&StoredBatchOperation) -> bool + Send + Sync,
    ) -> Result<RecordWrite<()>> {
        for _ in 0..WRITE_ATTEMPTS {
            let mut permit = self.director.acquire(DbClass::Maintenance).await?;
            let mut tx = permit.begin().await?;
            let Some(row) = Self::read(&mut tx, key).await? else {
                tx.rollback().await?;
                return Ok(RecordWrite::NotFound);
            };
            if !matches(&row) {
                tx.rollback().await?;
                return Ok(RecordWrite::Conflict);
            }
            match Self::remove(&mut tx, &row.id()).await {
                Ok(()) => match tx.commit().await {
                    Ok(()) => return Ok(RecordWrite::Applied(())),
                    Err(error) if DsqlRunRepository::is_serialization_failure(&error) => {}
                    Err(error) => return Err(error.into()),
                },
                Err(error) if DsqlRunRepository::is_serialization_failure(&error) => {
                    tx.rollback().await?;
                }
                Err(error) => return Err(error.into()),
            }
        }
        bail!("batch operation {:?} kept changing", key.job_id)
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
                             WHERE namespace_id = $1 AND job_id = $2",
                        )
                        .bind(key.namespace_id.0)
                        .bind(&key.job_id)
                        .fetch_one(&mut *tx)
                        .await?;
                        let incarnation = row.record.incarnation;
                        let rest = match count {
                            Some(_) => {
                                Self::read_parts(&mut tx, incarnation, BatchPart::Request).await?
                            }
                            None => Vec::new(),
                        };
                        let name = || format!("the request of batch operation {:?}", key.job_id);
                        let request = join(name, first, count, rest)?;
                        Some((row, decode_request(&request)?))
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
                // No job has an empty ID, so an empty one begins the range.
                sqlx::query(
                    "SELECT namespace_id, job_id, version, state, lease_owner, lease_epoch,
                            lease_expires_at, record_data, now() AS store_time
                     FROM tokeira_batch_operation
                     WHERE namespace_id = $1 AND job_id > $2
                     ORDER BY namespace_id, job_id
                     LIMIT $3",
                )
                .bind(namespace_id.0)
                .bind(after.unwrap_or_default())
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
            self.scan(SCAN, after, limit),
        )
        .await
    }

    async fn scan_unheld_batch_operations(
        &self,
        after: Option<&BatchOperationKey>,
        limit: usize,
    ) -> Result<BatchOperationPage> {
        in_operation(
            tracing::debug_span!("dsql.batch_operation.scan_unheld_batch_operations"),
            self.scan(SCAN_UNHELD, after, limit),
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
            self.remove_if(&expected.id.key, |row| row.matches(expected)),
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
                        "SELECT job_id FROM tokeira_batch_operation
                         WHERE namespace_id = $1
                         ORDER BY job_id
                         LIMIT $2",
                    )
                    .bind(namespace_id.0)
                    .bind(limit)
                    .fetch_all(permit.connection()?)
                    .await?
                };
                let found = jobs.len();
                for job_id in jobs {
                    let key = BatchOperationKey {
                        namespace_id,
                        job_id,
                    };
                    self.remove_if(&key, |_| true).await?;
                }
                Ok(found)
            },
        )
        .await
    }
}
