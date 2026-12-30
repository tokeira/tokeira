//! Canonical activity-row maintenance inside the authoritative run transaction.
//!
//! Desired-set deltas replace effect-driven row creation. Every existing page is
//! read under the caller's run serialization; no chunk of an ordinary transition
//! commits independently. Readers use bounded, covered key seeks in one snapshot.

use std::{collections::BTreeMap, num::NonZeroU32};

use sqlx::{Row, postgres::PgRow};

use super::*;
use crate::{
    ACTIVITY_DISPATCH_PAGE_LIMIT, ActivityDiscoveryRange, ActivityDispatchCandidate,
    ActivityDispatchPage, ActivityDispatchPosition, ActivityDispatchRow, ActivityHomePage,
    ActivityHomePosition, ActivityIncarnation, activity_dispatch_key, api::look_ahead,
};

pub(super) const COLUMNS: &str = "key, run_key, activity_id, shard_id, queue_namespace,
    queue_name, task_kind, deployment, build_id, schedule_event_id, attempt,
    dispatch_revision, stamp, priority_data, dispatch_at, queue_key";

/// Read one stored row as the row this release would write.
///
/// `input_data` is not read: an activity's input lives only in its scheduled
/// event (`activity-inputs-from-history`). So a commit and the home walk's repair,
/// which rewrite a row only when it does not decode equal to the wanted row,
/// never rewrite a row just to clear an input. They don't need to. Every release
/// that wrote an input wrote no queue key: the column came later and is never
/// backfilled. Such a row fails to decode here, so both rewrite it, and the input
/// goes. Anything that lets a row with no queue key decode, a backfill included,
/// must clear `input_data` too.
pub(super) fn decode(row: &PgRow) -> Result<ActivityDispatchRow> {
    let result = ActivityDispatchRow {
        key: row.try_get("key")?,
        incarnation: ActivityIncarnation {
            run_key: RunKey(row.try_get("run_key")?),
            activity_id: row.try_get("activity_id")?,
            schedule_event_id: row.try_get("schedule_event_id")?,
            attempt: u32::try_from(row.try_get::<i32, _>("attempt")?)?,
            stamp: u64::try_from(row.try_get::<i64, _>("stamp")?)?,
        },
        execution_home: DsqlRunRepository::shard_id_from_uuid(row.try_get("shard_id")?)?,
        queue: QueueKey {
            namespace_id: NamespaceId(row.try_get("queue_namespace")?),
            task_queue: TaskQueueName(row.try_get("queue_name")?),
            task_kind: TaskKind::try_from(row.try_get::<i16, _>("task_kind")?)?,
            deployment: row
                .try_get::<Option<String>, _>("deployment")?
                .map(DeploymentId),
            build_id: row.try_get::<Option<String>, _>("build_id")?.map(BuildId),
        },
        queue_key: row
            .try_get::<Option<String>, _>("queue_key")?
            .context("legacy activity row requires fenced acquisition repair")?,
        priority: row
            .try_get::<Option<Vec<u8>>, _>("priority_data")?
            .as_deref()
            .map(codec::decode_priority)
            .transpose()?,
        dispatch_revision: row.try_get("dispatch_revision")?,
        dispatch_at: row.try_get("dispatch_at")?,
    };
    result.validate()?;
    Ok(result)
}

pub(super) async fn upsert(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    row: &ActivityDispatchRow,
) -> Result<()> {
    row.validate()?;
    written.activity_task(&row.queue, row.dispatch_at);
    // A hash collision must fail the whole transition. The conflict predicate
    // checks raw slot identity even when the colliding row belongs to another
    // run and was therefore absent from the run-local desired-set read.
    let result = sqlx::query(
        "INSERT INTO activity_dispatch
        (key, run_key, activity_id, shard_id, queue_namespace, queue_name, task_kind,
         deployment, build_id, schedule_event_id, attempt, dispatch_revision, stamp,
         input_data, priority_data, dispatch_at, created_at, queue_key)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,now(),$17)
        ON CONFLICT (key) DO UPDATE SET
         shard_id=EXCLUDED.shard_id, queue_namespace=EXCLUDED.queue_namespace,
         queue_name=EXCLUDED.queue_name, task_kind=EXCLUDED.task_kind,
         deployment=EXCLUDED.deployment, build_id=EXCLUDED.build_id,
         schedule_event_id=EXCLUDED.schedule_event_id, attempt=EXCLUDED.attempt,
         dispatch_revision=EXCLUDED.dispatch_revision, stamp=EXCLUDED.stamp,
         input_data=EXCLUDED.input_data, priority_data=EXCLUDED.priority_data,
         dispatch_at=EXCLUDED.dispatch_at, queue_key=EXCLUDED.queue_key
        WHERE activity_dispatch.run_key=EXCLUDED.run_key
          AND activity_dispatch.activity_id=EXCLUDED.activity_id",
    )
    .bind(row.key)
    .bind(row.incarnation.run_key.0)
    .bind(&row.incarnation.activity_id)
    .bind(DsqlRunRepository::shard_id_to_uuid(row.execution_home))
    .bind(row.queue.namespace_id.0)
    .bind(&row.queue.task_queue.0)
    .bind(TaskKind::Activity.to_db_smallint())
    .bind(row.queue.deployment.as_ref().map(|v| v.0.as_str()))
    .bind(row.queue.build_id.as_ref().map(|v| v.0.as_str()))
    .bind(row.incarnation.schedule_event_id)
    .bind(i32::try_from(row.incarnation.attempt)?)
    .bind(row.dispatch_revision)
    .bind(i64::try_from(row.incarnation.stamp)?)
    .bind(codec::empty_input_data()?)
    .bind(
        row.priority
            .as_ref()
            .map(codec::encode_priority)
            .transpose()?,
    )
    .bind(row.dispatch_at)
    .bind(&row.queue_key)
    .execute(&mut **tx)
    .await?;
    anyhow::ensure!(
        result.rows_affected() == 1,
        "activity dispatch slot hash collision"
    );
    Ok(())
}

pub(super) async fn existing_page(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run: RunKey,
    after: Option<Uuid>,
) -> Result<Vec<PgRow>> {
    let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new("SELECT ");
    query
        .push(COLUMNS)
        .push(" FROM activity_dispatch WHERE run_key=")
        .push_bind(run.0);
    if let Some(after) = after {
        query.push(" AND key>").push_bind(after);
    }
    query
        .push(" ORDER BY key LIMIT ")
        .push_bind(i64::from(ACTIVITY_DISPATCH_PAGE_LIMIT));
    Ok(query.build().fetch_all(&mut **tx).await?)
}

/// Make the run's stored rows equal `wanted`, the rows derived from the state
/// this transaction writes.
///
/// `may_hold` is false only when the run's valid derived-row record rules
/// activity dispatch rows out. The run then holds none, so the key pages, which
/// would find nothing, are skipped and every wanted row is inserted directly
/// (`dsql-derived-row-record`). The insert keeps its slot-identity conflict
/// check, so a slot taken by another run still fails the transition.
pub(super) async fn maintain(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    run: RunKey,
    mut wanted: BTreeMap<Uuid, ActivityDispatchRow>,
    may_hold: bool,
) -> Result<()> {
    if may_hold {
        reconcile_existing(tx, written, run, &mut wanted).await?;
    }
    for row in wanted.into_values() {
        upsert(tx, written, &row).await?;
    }
    Ok(())
}

/// Page through the run's stored rows, replacing changed wanted rows and
/// deleting unwanted ones. Leaves in `wanted` only the rows with no stored row.
///
/// A row has changed when it does not decode equal to its wanted row. [`decode`]
/// says why that still clears an input an earlier release wrote.
async fn reconcile_existing(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    run: RunKey,
    wanted: &mut BTreeMap<Uuid, ActivityDispatchRow>,
) -> Result<()> {
    let mut after = None;
    loop {
        let existing = existing_page(tx, run, after).await?;
        let exhausted = existing.len() < ACTIVITY_DISPATCH_PAGE_LIMIT as usize;
        for physical in existing {
            let key: Uuid = physical.try_get("key")?;
            let activity_id: String = physical.try_get("activity_id")?;
            anyhow::ensure!(
                key == activity_dispatch_key(run, &activity_id),
                "activity dispatch slot disagrees with raw identity"
            );
            if let Some(desired) = wanted.remove(&key) {
                if decode(&physical).ok().as_ref() != Some(&desired) {
                    upsert(tx, written, &desired).await?;
                }
            } else {
                sqlx::query(
                    "DELETE FROM activity_dispatch WHERE key=$1 AND run_key=$2 AND activity_id=$3",
                )
                .bind(key)
                .bind(run.0)
                .bind(activity_id)
                .execute(&mut **tx)
                .await?;
            }
            after = Some(key);
        }
        if exhausted {
            return Ok(());
        }
    }
}

/// A page of the tasks of `range` that are due at `cutoff`. The first page has one more row if
/// a task comes due soon after it: the earliest such time, with every other column null.
pub(super) fn due_query(
    range: &ActivityDiscoveryRange,
    cutoff: OffsetDateTime,
    after: Option<ActivityDispatchPosition>,
    limit: NonZeroU32,
) -> sqlx::QueryBuilder<sqlx::Postgres> {
    let limit = i64::from(limit.get().min(ACTIVITY_DISPATCH_PAGE_LIMIT));
    let columns = |form: &dyn Fn(&str) -> String| {
        let columns = COLUMNS.split(',').map(|column| form(column.trim()));
        columns.collect::<Vec<_>>().join(",")
    };
    let projection = columns(&|column| format!("d.{column}"));
    let opening = if after.is_none() { "(" } else { "" };
    let mut query = sqlx::QueryBuilder::new(format!("{opening}SELECT {projection} FROM ("));
    if let Some(after) = after {
        // Each disjoint branch is an index-covered seek; bounding both avoids
        // scanning an old timestamp tie as a residual primary-key filter.
        query.push("SELECT key, dispatch_at FROM ((");
        due_prefix(&mut query, range);
        query
            .push(" AND dispatch_at=")
            .push_bind(after.dispatch_at)
            .push(" AND key>")
            .push_bind(after.key)
            // A redundant range on dispatch_at makes DSQL leave key> as a
            // residual storage filter, rescanning the tie. Compare constants
            // for cutoff eligibility so the equality prefix reaches key>.
            .push(" AND ")
            .push_bind(after.dispatch_at)
            .push("<=")
            .push_bind(cutoff)
            .push(" ORDER BY dispatch_at,key LIMIT ")
            .push_bind(limit)
            .push(") UNION ALL (");
        due_prefix(&mut query, range);
        query
            .push(" AND dispatch_at>")
            .push_bind(after.dispatch_at)
            .push(" AND dispatch_at<=")
            .push_bind(cutoff)
            .push(" ORDER BY dispatch_at,key LIMIT ")
            .push_bind(limit)
            .push(")) positions ORDER BY dispatch_at,key LIMIT ")
            .push_bind(limit);
    } else {
        due_prefix(&mut query, range);
        query
            .push(" AND dispatch_at<=")
            .push_bind(cutoff)
            .push(" ORDER BY dispatch_at,key LIMIT ")
            .push_bind(limit);
    }
    query.push(") p JOIN activity_dispatch d ON d.key=p.key");
    if after.is_some() {
        query.push(" ORDER BY p.dispatch_at,p.key");
        return query;
    }
    // The next time is a range of its own that ends after one entry of the same index. It
    // isn't joined, so it reads no task's row. DSQL reads a page of the index even for one
    // entry, so the range also ends where a time no longer counts, and is mostly empty.
    query.push(") UNION ALL (");
    let time_alone = columns(&|column| match column {
        "dispatch_at" => column.to_owned(),
        _ => "NULL".to_owned(),
    });
    queue_prefix(&mut query, &time_alone, range);
    query
        .push(" AND dispatch_at>")
        .push_bind(cutoff)
        .push(" AND dispatch_at<=")
        .push_bind(look_ahead(cutoff))
        .push(" ORDER BY dispatch_at LIMIT 1) ORDER BY dispatch_at,key");
    query
}

fn due_prefix(query: &mut sqlx::QueryBuilder<sqlx::Postgres>, range: &ActivityDiscoveryRange) {
    queue_prefix(query, "key,dispatch_at", range);
}

fn queue_prefix(
    query: &mut sqlx::QueryBuilder<sqlx::Postgres>,
    columns: &str,
    range: &ActivityDiscoveryRange,
) {
    query
        .push("SELECT ")
        .push(columns)
        .push(" FROM activity_dispatch WHERE queue_namespace=")
        .push_bind(range.namespace_id.0)
        .push(" AND queue_key=")
        .push_bind(range.lookup_key());
}

pub(super) fn home_query(
    home: ShardId,
    after: Option<ActivityHomePosition>,
    limit: NonZeroU32,
) -> sqlx::QueryBuilder<sqlx::Postgres> {
    let limit = i64::from(limit.get().min(ACTIVITY_DISPATCH_PAGE_LIMIT));
    let mut query = sqlx::QueryBuilder::new("");
    if let Some(after) = after {
        // DSQL leaves a tuple inequality as a residual Filter, even for a
        // covering index. Disjoint scalar seeks bound the work before the
        // merge, including thousands of slots tied on one run key.
        query.push("SELECT run_key,key FROM ((");
        home_prefix(&mut query, home);
        query
            .push(" AND run_key=")
            .push_bind(after.run_key.0)
            .push(" AND key>")
            .push_bind(after.key)
            .push(" ORDER BY run_key,key LIMIT ")
            .push_bind(limit)
            .push(") UNION ALL (");
        home_prefix(&mut query, home);
        query
            .push(" AND run_key>")
            .push_bind(after.run_key.0)
            .push(" ORDER BY run_key,key LIMIT ")
            .push_bind(limit)
            .push(")) positions ORDER BY run_key,key LIMIT ")
            .push_bind(limit);
    } else {
        home_prefix(&mut query, home);
        query.push(" ORDER BY run_key,key LIMIT ").push_bind(limit);
    }
    query
}

fn home_prefix(query: &mut sqlx::QueryBuilder<sqlx::Postgres>, home: ShardId) {
    query
        .push("SELECT run_key,key FROM activity_dispatch WHERE shard_id=")
        .push_bind(DsqlRunRepository::shard_id_to_uuid(home));
}

impl DsqlRunRepository {
    pub(super) async fn do_list_activity_dispatch_page(
        &self,
        range: &ActivityDiscoveryRange,
        cutoff: OffsetDateTime,
        after: Option<ActivityDispatchPosition>,
        limit: NonZeroU32,
    ) -> Result<ActivityDispatchPage> {
        // DescribeTaskQueue reads this page as well as discovery, and a refused
        // page would leave its tasks out of the answer's backlog.
        let rows: Vec<PgRow> = repeat_read!(self.director, |permit| {
            let mut query = due_query(range, cutoff, after, limit);
            Ok(query.build().fetch_all(permit.connection()?).await?)
        })?;
        metrics::record_dsql_rows_read("list_activity_dispatch_page", rows.len());
        let mut next_due = None;
        let mut candidates = Vec::with_capacity(rows.len());
        for physical in rows {
            let dispatch_at = physical.try_get("dispatch_at")?;
            // The key is the table's primary key, so only the row of the next time is
            // without one. Payload errors remain visible to the caller alongside a valid
            // position.
            let Some(key) = physical.try_get("key")? else {
                next_due = Some(dispatch_at);
                continue;
            };
            let position = ActivityDispatchPosition { dispatch_at, key };
            let row = decode(&physical);
            candidates.push(ActivityDispatchCandidate { position, row });
        }
        Ok(ActivityDispatchPage {
            last_examined: candidates.last().map(|c| c.position),
            exhausted: candidates.len() < limit.get().min(ACTIVITY_DISPATCH_PAGE_LIMIT) as usize,
            candidates,
            next_due,
        })
    }

    pub(super) async fn do_list_activity_dispatch_home_page(
        &self,
        home: ShardId,
        after: Option<ActivityHomePosition>,
        limit: NonZeroU32,
    ) -> Result<ActivityHomePage> {
        let mut query = home_query(home, after, limit);
        let limit = i64::from(limit.get().min(ACTIVITY_DISPATCH_PAGE_LIMIT));
        let mut permit = self.director.acquire(DbClass::Read).await?;
        let rows = query
            .build_query_as::<(Uuid, Uuid)>()
            .fetch_all(permit.connection()?)
            .await?;
        metrics::record_dsql_rows_read("list_activity_dispatch_home_page", rows.len());
        let candidates: Vec<_> = rows
            .into_iter()
            .map(|(run, key)| ActivityHomePosition {
                run_key: RunKey(run),
                key,
            })
            .collect();
        Ok(ActivityHomePage {
            last_examined: candidates.last().copied(),
            exhausted: candidates.len() < limit as usize,
            candidates,
        })
    }
}
