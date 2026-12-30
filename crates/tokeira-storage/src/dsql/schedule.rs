//! DSQL-backed schedules.
//!
//! One row per schedule in `tokeira_schedule`, and its large values in
//! `tokeira_schedule_value`. Each write reads the row, decides by the shared rules and
//! writes in one transaction. Two writers of one row can't both commit: DSQL refuses the
//! second with SQLSTATE 40001, at any statement, reads included, or at the commit. The row
//! is then read again and judged again.
//!
//! `now()` is the transaction's start, which is after the caller sent the write. A lease
//! therefore ends no earlier than thirty seconds after that.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, LazyLock},
};

use anyhow::{Result, bail};
use async_trait::async_trait;
use sqlx::{PgConnection, Row, postgres::PgRow};
use time::OffsetDateTime;
use tokeira_clock::look_times::LOOK_AHEAD;
use tokeira_types::NamespaceId;
use uuid::Uuid;

use super::{
    DsqlConnectionAcquirer, DsqlConnectionDirector, in_operation,
    record_write::{Attempt, finish},
};
use crate::{
    DbClass,
    record_lease::{LeaseClaim, RecordWrite},
    schedule::{
        AcceptedChange, Decision, DueSchedule, DueSchedules, FoundSchedule, ListedSchedule,
        NewSchedule, RowRead, RowWrite, SCHEDULE_ASKED_LIMIT, SCHEDULE_DUE_PER_BUCKET,
        SCHEDULE_LIST_LIMIT, SCHEDULE_WAKE_BUCKETS, ScheduleColumns, ScheduleCreate,
        ScheduleDocuments, ScheduleHandover, ScheduleHead, ScheduleLoad, ScheduleName,
        ScheduleRepository, ScheduleRow, ScheduleVersion, StoredSchedule, ValueParts,
        decide_accept, decide_claim, decide_commit, decide_create, decide_delete, decide_release,
        decide_renew, decode_listing, fill_values, node_number, order_due, read_schedule,
        wake_bucket,
    },
    value_parts::numbered_parts,
    wakes::{StoreWakes, Written},
};

/// How often one write reads the row again after another came first. A schedule's row has
/// few writers: its driving node's commits and renewals, and callers.
const WRITE_ATTEMPTS: usize = 8;

const SELECT_HEAD: &str = "SELECT schedule_key, version, conflict_token, wake_at,
            lease_owner, lease_expires_at, lease_epoch, asked_node, asked_at,
            octet_length(record_data) = 0 AS deleted, now() AS store_time
     FROM tokeira_schedule
     WHERE namespace_id = $1 AND schedule_id = $2";

const SELECT_ROW: &str = "SELECT schedule_key, version, conflict_token, wake_at,
            lease_owner, lease_expires_at, lease_epoch, asked_node, asked_at,
            record_data, inbox_data, list_data,
            octet_length(record_data) = 0 AS deleted, now() AS store_time
     FROM tokeira_schedule
     WHERE namespace_id = $1 AND schedule_id = $2";

/// Two ranges of `idx_schedule_wake` for each bucket: those that are due, and the first that
/// comes due within [`LOOK_AHEAD`], which has only its time. A single range over all buckets
/// would have to read every row to find the earliest. The second range has an end because
/// DSQL reads a page of 100 entries even for one row, and next to nothing where there are
/// none.
///
/// The range is the only condition. DSQL stops reading at the limit when it can test every
/// condition in the index, and with one that it can't, on the lease for example, it reads
/// and looks up all that is due. A schedule that nobody may take has a later wake time
/// instead.
///
/// The index has every column that this returns. With one more, the planner could read the
/// whole table by its primary key for as long as it takes that for a small one. The version
/// is left out, because each write of a schedule would then write the index too.
pub(crate) static SELECT_DUE: LazyLock<String> = LazyLock::new(|| {
    let ahead = LOOK_AHEAD.as_secs();
    let bucket = |bucket| {
        format!(
            "(SELECT wake_bucket, wake_at, namespace_id, schedule_id, schedule_key,
                     now() AS store_time
              FROM tokeira_schedule
              WHERE wake_bucket = {bucket}::SMALLINT AND wake_at <= now()
              ORDER BY wake_at
              LIMIT {SCHEDULE_DUE_PER_BUCKET})
             UNION ALL
             (SELECT wake_bucket, wake_at, NULL, NULL, NULL, now()
              FROM tokeira_schedule
              WHERE wake_bucket = {bucket}::SMALLINT AND wake_at > now()
                AND wake_at <= now() + INTERVAL '{ahead} seconds'
              ORDER BY wake_at
              LIMIT 1)"
        )
    };
    let buckets: Vec<_> = (0..SCHEDULE_WAKE_BUCKETS).map(bucket).collect();
    buckets.join(" UNION ALL ")
});

/// One range of `idx_schedule_asked`, which has every column that this returns. The node's
/// name isn't a condition, for the same reason as above.
pub(crate) static SELECT_ASKED: LazyLock<String> = LazyLock::new(|| {
    format!(
        "SELECT namespace_id, schedule_id, schedule_key, lease_owner
         FROM tokeira_schedule
         WHERE asked_node = $1
         ORDER BY asked_at
         LIMIT {SCHEDULE_ASKED_LIMIT}"
    )
});

/// Schedules sharing the server's DSQL connection director.
#[derive(Debug)]
pub struct DsqlScheduleRepository {
    director: Arc<dyn DsqlConnectionAcquirer>,
    /// The director's, which every commit tells what it has written.
    wakes: Arc<StoreWakes>,
}

impl DsqlScheduleRepository {
    /// Reuse the server's pool and connection budgets.
    pub fn new(director: Arc<DsqlConnectionDirector>) -> Self {
        Self {
            wakes: director.wakes(),
            director,
        }
    }

    async fn read(
        connection: &mut PgConnection,
        name: &ScheduleName,
        read: RowRead,
    ) -> Result<Option<ScheduleRow>> {
        let whole = read != RowRead::Head;
        let row = sqlx::query(if whole { SELECT_ROW } else { SELECT_HEAD })
            .bind(name.namespace_id.0)
            .bind(&name.schedule_id)
            .fetch_optional(&mut *connection)
            .await?;
        let Some(row) = row else {
            return Ok(None);
        };
        let columns = ScheduleColumns {
            schedule_key: row.try_get("schedule_key")?,
            version: row.try_get("version")?,
            conflict_token: row.try_get("conflict_token")?,
            wake_at: row.try_get("wake_at")?,
            lease_owner: row.try_get("lease_owner")?,
            lease_expires_at: row.try_get("lease_expires_at")?,
            lease_epoch: row.try_get("lease_epoch")?,
            asked_node: row.try_get("asked_node")?,
            asked_at: row.try_get("asked_at")?,
        };
        let head = columns.decode(row.try_get("store_time")?)?;
        let documents = if whole {
            ScheduleDocuments {
                record: row.try_get("record_data")?,
                inbox: row.try_get("inbox_data")?,
                listing: row.try_get("list_data")?,
            }
        } else {
            ScheduleDocuments::default()
        };
        let mut values = ValueParts::new();
        if read == RowRead::Values {
            let parts: Vec<(Uuid, i32, Vec<u8>)> = sqlx::query_as(
                "SELECT value_id, part_no, data FROM tokeira_schedule_value
                 WHERE schedule_key = $1
                 ORDER BY value_id, part_no",
            )
            .bind(head.key)
            .fetch_all(connection)
            .await?;
            for (id, number, data) in parts {
                values.entry(id).or_default().push((number, data));
            }
        }
        Ok(Some(ScheduleRow {
            head,
            deleted: row.try_get("deleted")?,
            documents,
            values,
        }))
    }

    async fn write_row(
        connection: &mut PgConnection,
        written: &mut Written,
        name: &ScheduleName,
        exists: bool,
        write: &RowWrite<'_>,
    ) -> Result<()> {
        write.name_in(written);
        let columns = ScheduleColumns::encode(&write.head)?;
        let query = if exists {
            // The bucket follows from the name.
            sqlx::query(
                "UPDATE tokeira_schedule
                 SET schedule_key = $3, version = $4, conflict_token = $5, wake_at = $6,
                     lease_owner = $7, lease_expires_at = $8, lease_epoch = $9,
                     asked_node = $10, asked_at = $11,
                     record_data = coalesce($12, record_data),
                     inbox_data = coalesce($13, inbox_data),
                     list_data = coalesce($14, list_data),
                     updated_at = now()
                 WHERE namespace_id = $1 AND schedule_id = $2",
            )
        } else {
            sqlx::query(
                "INSERT INTO tokeira_schedule
                 (namespace_id, schedule_id, schedule_key, version, conflict_token, wake_at,
                  lease_owner, lease_expires_at, lease_epoch, asked_node, asked_at, record_data,
                  inbox_data, list_data, wake_bucket)
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15)",
            )
        };
        let query = query
            .bind(name.namespace_id.0)
            .bind(&name.schedule_id)
            .bind(columns.schedule_key)
            .bind(columns.version)
            .bind(columns.conflict_token)
            .bind(columns.wake_at)
            .bind(&columns.lease_owner)
            .bind(columns.lease_expires_at)
            .bind(columns.lease_epoch)
            .bind(columns.asked_node)
            .bind(columns.asked_at)
            .bind(&write.record)
            .bind(&write.inbox)
            .bind(&write.listing);
        let query = if exists {
            query
        } else {
            query.bind(wake_bucket(name))
        };
        query.execute(connection).await?;
        Ok(())
    }

    /// Add and remove values one part or one statement at a time, so that no statement
    /// carries more than one part.
    async fn write_values(connection: &mut PgConnection, write: &RowWrite<'_>) -> Result<()> {
        if !write.changes_values() {
            return Ok(());
        }
        let key = write.head.key;
        let stored: Vec<Uuid> = sqlx::query_scalar(
            "SELECT DISTINCT value_id FROM tokeira_schedule_value WHERE schedule_key = $1",
        )
        .bind(key)
        .fetch_all(&mut *connection)
        .await?;
        let changes = write.value_changes(&BTreeSet::from_iter(stored))?;
        for (id, bytes) in &changes.added {
            for (number, data) in numbered_parts(bytes) {
                sqlx::query(
                    "INSERT INTO tokeira_schedule_value (schedule_key, value_id, part_no, data)
                     VALUES ($1, $2, $3, $4)",
                )
                .bind(key)
                .bind(id)
                .bind(number)
                .bind(data)
                .execute(&mut *connection)
                .await?;
            }
        }
        if !changes.removed.is_empty() {
            sqlx::query(
                "DELETE FROM tokeira_schedule_value
                 WHERE schedule_key = $1 AND value_id = ANY($2)",
            )
            .bind(key)
            .bind(changes.removed)
            .execute(connection)
            .await?;
        }
        Ok(())
    }

    async fn remove(connection: &mut PgConnection, name: &ScheduleName, key: Uuid) -> Result<()> {
        sqlx::query("DELETE FROM tokeira_schedule_value WHERE schedule_key = $1")
            .bind(key)
            .execute(&mut *connection)
            .await?;
        sqlx::query("DELETE FROM tokeira_schedule WHERE namespace_id = $1 AND schedule_id = $2")
            .bind(name.namespace_id.0)
            .bind(&name.schedule_id)
            .execute(connection)
            .await?;
        Ok(())
    }

    /// Read a schedule's row, decide what to do about it, and do that, all in one
    /// transaction. The connection goes back to the pool between attempts.
    ///
    /// Claims and renewals ask for a control connection, as a shard's do, so that a queue
    /// of commits can't make a working node lose its lease.
    async fn write<'a, T: Send>(
        &self,
        class: DbClass,
        name: &ScheduleName,
        read: RowRead,
        decide: impl Fn(Option<ScheduleRow>, OffsetDateTime) -> Result<Decision<'a, T>> + Send + Sync,
    ) -> Result<T> {
        for _ in 0..WRITE_ATTEMPTS {
            let mut permit = self.director.acquire(class).await?;
            let mut tx = permit.begin().await?;
            let mut written = Written::default();
            let attempt: Result<Attempt<T>> = async {
                let row = Self::read(&mut tx, name, read).await?;
                let key = row.as_ref().map(|row| row.head.key);
                let now = match &row {
                    Some(row) => row.head.store_time,
                    None => {
                        sqlx::query_scalar("SELECT now()")
                            .fetch_one(&mut *tx)
                            .await?
                    }
                };
                Ok(match (decide(row, now)?, key) {
                    (Decision::Leave(answer), _) | (Decision::Remove(answer), None) => {
                        Attempt::Unchanged(answer)
                    }
                    (Decision::Write(write, answer), key) => {
                        let exists = key.is_some();
                        Self::write_row(&mut tx, &mut written, name, exists, &write).await?;
                        Self::write_values(&mut tx, &write).await?;
                        Attempt::Written(answer)
                    }
                    (Decision::Remove(answer), Some(key)) => {
                        Self::remove(&mut tx, name, key).await?;
                        Attempt::Written(answer)
                    }
                })
            }
            .await;
            if let Some(answer) = finish(tx, attempt, Some((&self.wakes, written))).await? {
                return Ok(answer);
            }
        }
        bail!("schedule {:?} kept changing", name.schedule_id)
    }

    fn found(row: &PgRow, due_since: Option<OffsetDateTime>) -> Result<FoundSchedule> {
        Ok(FoundSchedule {
            name: ScheduleName {
                namespace_id: NamespaceId(row.try_get("namespace_id")?),
                schedule_id: row.try_get("schedule_id")?,
            },
            key: row.try_get("schedule_key")?,
            due_since,
        })
    }

    fn listed(row: &PgRow) -> Result<ListedSchedule> {
        let bytes: &[u8] = row.try_get("list_data")?;
        let listing = decode_listing(bytes)?;
        Ok(ListedSchedule {
            schedule_id: row.try_get("schedule_id")?,
            bytes: bytes.len() as u64 + listing.outside_bytes(),
            listing,
        })
    }
}

// Every method runs in a DEBUG span named `dsql.<store>.<method>`, the operation the
// process's statement accounting charges its round trips to
// (`tokeira_observability::statement_accounting`).
#[async_trait]
impl ScheduleRepository for DsqlScheduleRepository {
    async fn create_schedule(
        &self,
        schedule: &NewSchedule,
        owner: Option<&str>,
    ) -> Result<ScheduleCreate> {
        let create = || {
            in_operation(
                tracing::debug_span!("dsql.schedule.create_schedule"),
                self.write(
                    DbClass::Commit,
                    &schedule.name,
                    RowRead::Documents,
                    |row, now| decide_create(schedule, owner, row.as_ref(), now),
                ),
            )
        };
        let created = create().await;
        let Err(error) = created else {
            return created;
        };
        // The answer to the commit may have been lost after the schedule was stored. Its
        // caller would be told that it failed while it ran. The same create once more finds
        // the schedule by its key, and says whether its lease is still the caller's.
        create().await.map_err(|_| error)
    }

    async fn load_schedule(&self, name: &ScheduleName) -> Result<ScheduleLoad> {
        in_operation(
            tracing::debug_span!("dsql.schedule.load_schedule"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                // One snapshot, or a write between two reads could leave the row naming a
                // value that is gone.
                let mut tx = permit.begin_read_only().await?;
                let row = Self::read(&mut tx, name, RowRead::Values).await?;
                tx.commit().await?;
                read_schedule(name, row)
            },
        )
        .await
    }

    async fn accept_schedule_change(
        &self,
        schedule: &StoredSchedule,
        owner: Option<&str>,
    ) -> Result<RecordWrite<AcceptedChange>> {
        in_operation(
            tracing::debug_span!("dsql.schedule.accept_schedule_change"),
            self.write(
                DbClass::Commit,
                &schedule.name,
                RowRead::Documents,
                |row, _| decide_accept(schedule, owner, row.as_ref()),
            ),
        )
        .await
    }

    async fn due_schedules(&self, owner: &str) -> Result<DueSchedules> {
        in_operation(
            tracing::debug_span!("dsql.schedule.due_schedules"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                let mut asked = Vec::new();
                for row in sqlx::query(SELECT_ASKED.as_str())
                    .bind(node_number(owner))
                    .fetch_all(permit.connection()?)
                    .await?
                {
                    if row.try_get::<Option<&str>, _>("lease_owner")? == Some(owner) {
                        asked.push(Self::found(&row, None)?);
                    }
                }
                let (mut due, mut next_in) = (Vec::new(), None);
                for row in sqlx::query(SELECT_DUE.as_str())
                    .fetch_all(permit.connection()?)
                    .await?
                {
                    let wake_at: OffsetDateTime = row.try_get("wake_at")?;
                    // The first of a bucket that isn't due yet comes without its schedule.
                    if row.try_get::<Option<Uuid>, _>("schedule_key")?.is_none() {
                        let store_time: OffsetDateTime = row.try_get("store_time")?;
                        let wait = (wake_at - store_time).unsigned_abs();
                        next_in = Some(next_in.map_or(wait, |next_in| wait.min(next_in)));
                        continue;
                    }
                    due.push(DueSchedule {
                        bucket: row.try_get("wake_bucket")?,
                        found: Self::found(&row, Some(wake_at))?,
                    });
                }
                let found = order_due(owner, asked, due);
                Ok(DueSchedules { found, next_in })
            },
        )
        .await
    }

    async fn claim_schedule(
        &self,
        name: &ScheduleName,
        owner: &str,
    ) -> Result<RecordWrite<StoredSchedule>> {
        in_operation(
            tracing::debug_span!("dsql.schedule.claim_schedule"),
            self.write(DbClass::Control, name, RowRead::Values, |row, _| {
                Ok(decide_claim(name, owner, row))
            }),
        )
        .await?
    }

    async fn renew_schedule(
        &self,
        name: &ScheduleName,
        key: Uuid,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<ScheduleHead>> {
        in_operation(
            tracing::debug_span!("dsql.schedule.renew_schedule"),
            self.write(DbClass::Control, name, RowRead::Head, |row, _| {
                Ok(decide_renew(key, claim, row.as_ref()))
            }),
        )
        .await
    }

    async fn release_schedule(
        &self,
        name: &ScheduleName,
        key: Uuid,
        claim: &LeaseClaim,
    ) -> Result<RecordWrite<()>> {
        in_operation(
            tracing::debug_span!("dsql.schedule.release_schedule"),
            self.write(DbClass::Control, name, RowRead::Head, |row, _| {
                Ok(decide_release(key, claim, row.as_ref()))
            }),
        )
        .await
    }

    async fn commit_schedule(
        &self,
        schedule: &StoredSchedule,
        claim: &LeaseClaim,
        handover: ScheduleHandover,
    ) -> Result<RecordWrite<ScheduleHead>> {
        in_operation(
            tracing::debug_span!("dsql.schedule.commit_schedule"),
            self.write(DbClass::Commit, &schedule.name, RowRead::Head, |row, _| {
                decide_commit(schedule, claim, handover, row.as_ref())
            }),
        )
        .await
    }

    async fn delete_schedule(
        &self,
        name: &ScheduleName,
        expected: Option<&ScheduleVersion>,
    ) -> Result<RecordWrite<()>> {
        in_operation(
            tracing::debug_span!("dsql.schedule.delete_schedule"),
            self.write(DbClass::Commit, name, RowRead::Documents, |row, _| {
                decide_delete(name, expected, row.as_ref())
            }),
        )
        .await
    }

    async fn delete_namespace_schedules(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> Result<usize> {
        let limit = i64::try_from(limit)?;
        in_operation(
            tracing::debug_span!("dsql.schedule.delete_namespace_schedules"),
            async move {
                let schedules: Vec<String> = {
                    let mut permit = self.director.acquire(DbClass::Read).await?;
                    sqlx::query_scalar(
                        "SELECT schedule_id FROM tokeira_schedule
                         WHERE namespace_id = $1
                         ORDER BY schedule_id
                         LIMIT $2",
                    )
                    .bind(namespace_id.0)
                    .bind(limit)
                    .fetch_all(permit.connection()?)
                    .await?
                };
                let found = schedules.len();
                for schedule_id in schedules {
                    let name = ScheduleName {
                        namespace_id,
                        schedule_id,
                    };
                    self.write(DbClass::Maintenance, &name, RowRead::Head, |_, _| {
                        Ok(Decision::Remove(()))
                    })
                    .await?;
                }
                Ok(found)
            },
        )
        .await
    }

    async fn list_schedules(
        &self,
        namespace_id: NamespaceId,
        after: Option<&str>,
        limit: usize,
    ) -> Result<Vec<ListedSchedule>> {
        let limit = i64::try_from(limit.min(SCHEDULE_LIST_LIMIT))?;
        in_operation(
            tracing::debug_span!("dsql.schedule.list_schedules"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                // No schedule has an empty ID, so an empty one begins the range.
                sqlx::query(
                    "SELECT schedule_id, list_data FROM tokeira_schedule
                     WHERE namespace_id = $1 AND schedule_id > $2
                       AND octet_length(list_data) > 0
                     ORDER BY namespace_id, schedule_id
                     LIMIT $3",
                )
                .bind(namespace_id.0)
                .bind(after.unwrap_or_default())
                .bind(limit)
                .fetch_all(permit.connection()?)
                .await?
                .iter()
                .map(Self::listed)
                .collect()
            },
        )
        .await
    }

    async fn load_listed_schedules(
        &self,
        namespace_id: NamespaceId,
        schedule_ids: &[String],
    ) -> Result<Vec<ListedSchedule>> {
        in_operation(
            tracing::debug_span!("dsql.schedule.load_listed_schedules"),
            async move {
                let mut permit = self.director.acquire(DbClass::Read).await?;
                let mut tx = permit.begin_read_only().await?;
                let rows = sqlx::query(
                    "SELECT schedule_id, schedule_key, list_data FROM tokeira_schedule
                     WHERE namespace_id = $1 AND schedule_id = ANY($2)
                       AND octet_length(list_data) > 0
                     ORDER BY schedule_id",
                )
                .bind(namespace_id.0)
                .bind(schedule_ids)
                .fetch_all(&mut *tx)
                .await?;
                let (mut listed, mut keys, mut ids) = (Vec::new(), Vec::new(), Vec::new());
                for row in &rows {
                    let schedule = Self::listed(row)?;
                    ids.extend(schedule.listing.outside_ids());
                    keys.push(row.try_get::<Uuid, _>("schedule_key")?);
                    listed.push(schedule);
                }
                let mut values = BTreeMap::<Uuid, ValueParts>::new();
                if !ids.is_empty() {
                    let parts: Vec<(Uuid, Uuid, i32, Vec<u8>)> = sqlx::query_as(
                        "SELECT schedule_key, value_id, part_no, data
                         FROM tokeira_schedule_value
                         WHERE schedule_key = ANY($1) AND value_id = ANY($2)
                         ORDER BY schedule_key, value_id, part_no",
                    )
                    .bind(&keys)
                    .bind(&ids)
                    .fetch_all(&mut *tx)
                    .await?;
                    for (key, id, number, data) in parts {
                        let values = values.entry(key).or_default();
                        values.entry(id).or_default().push((number, data));
                    }
                }
                tx.commit().await?;
                for (schedule, key) in listed.iter_mut().zip(&keys) {
                    let values = values.remove(key).unwrap_or_default();
                    fill_values(schedule.listing.values_mut(), &values)?;
                }
                Ok(listed)
            },
        )
        .await
    }
}
