//! Transaction-local maintenance and read-only traversal of workflow intent.
//! Every write uses the transaction containing hot state; consumers use short
//! director-permitted reads and retain only a typed keyset position between pages.

use sqlx::{Row, postgres::PgRow};
use tokeira_types::{LogicalTaskSeq, WorkerIdentity};

use super::{unreadable_rows::Scan, *};
use crate::{
    codec::RunDecodeError,
    workflow_dispatch::{
        WorkflowDiscoveryRange, WorkflowDispatchPage, WorkflowDispatchPosition,
        WorkflowDispatchRouting, WorkflowDispatchRow, WorkflowTaskIncarnation,
        derive_workflow_dispatch,
    },
};

pub(super) const SELECT_ROW: &str = "SELECT run_key, shard_id, queue_namespace, queue_name,
    normal_queue_name, sticky, routing_mode, deployment, build_id, logical_seq,
    scheduled_at, priority_key, priority_data, sticky_worker, schedule_to_start_deadline
    FROM workflow_dispatch";

/// Make the run's stored row equal the row its state wants. Returns whether it
/// upserted a row.
pub(super) async fn maintain(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    state: &WorkflowState,
    home: ShardId,
) -> Result<bool> {
    write(
        tx,
        written,
        state.run_key,
        home,
        derive_workflow_dispatch(state, home).as_ref(),
        true,
    )
    .await
}

/// Make the run's stored row equal `wanted`, the row derived from the state
/// this transaction writes. `may_hold` is false only when the run's valid
/// derived-row record rules a workflow dispatch row out: then no row exists to
/// delete, so a run that wants none costs no statement
/// (`dsql-derived-row-record`). Returns whether it upserted a row.
pub(super) async fn write(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    written: &mut Written,
    run_key: RunKey,
    home: ShardId,
    wanted: Option<&WorkflowDispatchRow>,
    may_hold: bool,
) -> Result<bool> {
    let Some(row) = wanted else {
        if may_hold {
            sqlx::query("DELETE FROM workflow_dispatch WHERE run_key = $1")
                .bind(run_key.0)
                .execute(&mut **tx)
                .await?;
        }
        return Ok(false);
    };
    anyhow::ensure!(
        row.incarnation.run_key == run_key,
        "workflow dispatch row for {:?} written for {run_key:?}",
        row.incarnation.run_key
    );
    row.validate()?;
    written.workflow_task(row);
    let [queue_key, deployment_key, build_key] = row.lookup_keys();
    let (mode, deployment, build_id) = row.routing.coordinates();
    // The complete replacement depends solely on the committed state. A prior
    // row cannot authorize delivery, and rollback includes this write and hot state.
    sqlx::query("INSERT INTO workflow_dispatch
        (run_key, shard_id, queue_namespace, queue_name, normal_queue_name, sticky,
         routing_mode, deployment, build_id, queue_key, deployment_key, build_key,
         logical_seq, scheduled_at, priority_key, priority_data, sticky_worker, schedule_to_start_deadline)
        VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
        ON CONFLICT (run_key) DO UPDATE SET
         shard_id=EXCLUDED.shard_id, queue_namespace=EXCLUDED.queue_namespace,
         queue_name=EXCLUDED.queue_name, normal_queue_name=EXCLUDED.normal_queue_name,
         sticky=EXCLUDED.sticky, routing_mode=EXCLUDED.routing_mode,
         deployment=EXCLUDED.deployment, build_id=EXCLUDED.build_id,
         queue_key=EXCLUDED.queue_key, deployment_key=EXCLUDED.deployment_key,
         build_key=EXCLUDED.build_key, logical_seq=EXCLUDED.logical_seq,
         scheduled_at=EXCLUDED.scheduled_at, priority_key=EXCLUDED.priority_key,
         priority_data=EXCLUDED.priority_data, sticky_worker=EXCLUDED.sticky_worker,
         schedule_to_start_deadline=EXCLUDED.schedule_to_start_deadline")
        .bind(row.incarnation.run_key.0)
        .bind(DsqlRunRepository::shard_id_to_uuid(home))
        .bind(row.namespace_id.0).bind(&row.queue_name.0).bind(&row.normal_queue_name.0)
        .bind(row.sticky).bind(mode).bind(deployment).bind(build_id)
        .bind(queue_key).bind(deployment_key).bind(build_key)
        .bind(i64::try_from(row.incarnation.logical_seq.0)?)
        .bind(row.scheduled_at).bind(row.priority_key)
        .bind(row.priority.as_ref().map(codec::encode_priority).transpose()?)
        .bind(row.sticky_worker.as_ref().map(|worker| worker.0.as_str()))
        .bind(row.schedule_to_start_deadline).execute(&mut **tx).await?;
    Ok(true)
}

pub(super) fn decode(row: PgRow) -> Result<WorkflowDispatchRow> {
    let deployment: Option<String> = row.try_get("deployment")?;
    let build_id: Option<String> = row.try_get("build_id")?;
    let routing = match (row.try_get::<i16, _>("routing_mode")?, deployment, build_id) {
        (0, None, None) => WorkflowDispatchRouting::Live,
        (1, Some(deployment), build_id) => WorkflowDispatchRouting::Exact {
            deployment: DeploymentId(deployment),
            build_id: build_id.map(BuildId),
        },
        _ => bail!("invalid workflow_dispatch routing coordinates"),
    };
    let result = WorkflowDispatchRow {
        incarnation: WorkflowTaskIncarnation {
            run_key: RunKey(row.try_get("run_key")?),
            logical_seq: LogicalTaskSeq(convert::u64_from_i64(
                row.try_get("logical_seq")?,
                "workflow_dispatch.logical_seq",
            )?),
        },
        execution_home: DsqlRunRepository::shard_id_from_uuid(row.try_get("shard_id")?)?,
        namespace_id: NamespaceId(row.try_get("queue_namespace")?),
        queue_name: TaskQueueName(row.try_get("queue_name")?),
        normal_queue_name: TaskQueueName(row.try_get("normal_queue_name")?),
        sticky: row.try_get("sticky")?,
        routing,
        scheduled_at: row.try_get("scheduled_at")?,
        priority_key: row.try_get("priority_key")?,
        priority: row
            .try_get::<Option<Vec<u8>>, _>("priority_data")?
            .as_deref()
            .map(codec::decode_priority)
            .transpose()?,
        sticky_worker: row
            .try_get::<Option<String>, _>("sticky_worker")?
            .map(WorkerIdentity),
        schedule_to_start_deadline: row.try_get("schedule_to_start_deadline")?,
    };
    result.validate()?;
    Ok(result)
}

const TASKS: Scan<WorkflowDispatchPosition, WorkflowDispatchRow> = Scan {
    name: "waiting workflow tasks",
    row: "workflow_dispatch row",
    run_column: "run_key",
    place: |row| {
        Ok(WorkflowDispatchPosition {
            priority_key: row.try_get("priority_key")?,
            scheduled_at: row.try_get("scheduled_at")?,
            run_key: RunKey(row.try_get("run_key")?),
        })
    },
    decode,
};

impl DsqlRunRepository {
    pub(super) async fn do_list_sticky_workflow_dispatch(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::StickyWorkflowDispatchPage> {
        let mut query = sticky_page_query(home, after, limit);
        let mut permit = self.director.acquire(DbClass::Read).await?;
        // The key page and payload join are one statement, so they already share
        // a snapshot without an explicit transaction or a queued rollback on error.
        let rows = query.build().fetch_all(permit.connection()?).await?;
        let last = rows.last().map(TASKS.place).transpose()?;
        Ok(crate::StickyWorkflowDispatchPage {
            last_examined: last.map(|place| place.run_key),
            exhausted: rows.len() < limit.get().min(crate::STICKY_WORKFLOW_PAGE_LIMIT) as usize,
            candidates: self.readable_rows(&TASKS, rows)?,
        })
    }

    /// Fail as for a damaged run unless the state is of a workflow of `home`, whose take
    /// repairs it. A repair writes rows of `home` for what the state says.
    ///
    /// The shard count can't be the reason, which would make every run look so: a node
    /// that is configured with another one than the store's refuses to start
    /// (`StoreUpgradeRefusal::ShardCount`).
    pub(super) fn check_repaired_state(&self, state: &WorkflowState, home: ShardId) -> Result<()> {
        let own = tokeira_types::execution_home_bundle(
            state.namespace_id.0.as_bytes(),
            state.workflow_id.0.as_bytes(),
            self.shard_count,
        );
        let defect = "its state belongs to another shard";
        RunDecodeError::unless(own == home, state.run_key, defect)
    }

    pub(super) async fn do_reconcile_workflow_dispatch_run(
        &self,
        home: ShardId,
        run_key: RunKey,
        fence: &WriteFence,
    ) -> Result<()> {
        fence.ensure_home(home)?;
        let mut permit = self.director.acquire(DbClass::Maintenance).await?;
        let mut tx = permit.begin().await?;
        let mut written = Written::default();
        // The lease read must share the repair transaction: takeover/release
        // changes a key column, so even an otherwise uncontended derived write
        // conflicts at commit. Non-key renewal stays compatible.
        if let Some(lost) = Self::check_fence(&mut tx, fence, run_key).await? {
            tx.rollback().await?;
            return Err(lost.into());
        }
        let hot = sqlx::query_as::<_, (Uuid, i64, Vec<u8>, Option<i32>, Option<i16>, Option<i64>)>(
            "SELECT shard_id, transition_seq, state_data, state_parts, derived_kinds, \
             derived_kinds_seq FROM workflow_hot WHERE run_key=$1",
        )
        .bind(run_key.0)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some((stored_home, seq, first, parts, kinds, kinds_seq)) = hot {
            RunDecodeError::unless(
                stored_home == Self::shard_id_to_uuid(home),
                run_key,
                "it is in another shard than its workflow task",
            )?;
            let bytes = super::run_value_parts::join_state(&mut tx, run_key, first, parts).await?;
            let state = codec::decode_workflow_state(run_key, &bytes)?;
            self.check_repaired_state(&state, home)?;
            // The local acquisition gate excludes same-owner authoritative
            // writers; the transaction fence excludes a replacement owner.
            let record = super::derived_record::read_record(seq, kinds, kinds_seq);
            // The record was read with the state, so a valid one that rules the
            // row out came from the commit that wrote this state and derived no
            // row from it. Upserting one anyway (a release whose derivation
            // differs) must not leave the record claiming the run holds none.
            // A commit landing after this read conflicts with the clear, which
            // writes the hot row (`dsql-derived-row-record` Requirement 3).
            if maintain(&mut tx, &mut written, &state, home).await?
                && super::derived_record::must_forget(
                    record,
                    super::derived_record::DerivedKinds::WORKFLOW_DISPATCH,
                )
            {
                super::derived_record::forget(&mut tx, run_key).await?;
            }
        } else {
            let stored_home: Option<Uuid> =
                sqlx::query_scalar("SELECT shard_id FROM workflow_dispatch WHERE run_key=$1")
                    .bind(run_key.0)
                    .fetch_optional(&mut *tx)
                    .await?;
            RunDecodeError::unless(
                stored_home.is_none_or(|stored| stored == Self::shard_id_to_uuid(home)),
                run_key,
                "a workflow task without a run is in another shard",
            )?;
            sqlx::query("DELETE FROM workflow_dispatch WHERE run_key=$1")
                .bind(run_key.0)
                .execute(&mut *tx)
                .await?;
        }
        commit_and_tell(tx, &self.wakes, written).await?;
        Ok(())
    }

    pub(super) async fn do_list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<WorkflowDispatchPage> {
        // DescribeTaskQueue reads this page as well as discovery, and a refused
        // page would leave its tasks out of the answer's backlog.
        let rows: Vec<PgRow> = repeat_read!(self.director, |permit| {
            // The page of keys and the rows they name are one statement, so they share
            // a snapshot without a transaction.
            let mut query = queue_page_query(range, after, limit);
            Ok(query.build().fetch_all(permit.connection()?).await?)
        })?;
        Ok(WorkflowDispatchPage {
            last_examined: rows.last().map(TASKS.place).transpose()?,
            exhausted: rows.len() < limit.get() as usize,
            candidates: self.readable_rows(&TASKS, rows)?,
        })
    }

    pub(super) async fn do_list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<Vec<RunKey>> {
        // DescribeTaskQueue reads the sticky backlog from these pages.
        repeat_read!(self.director, |permit| {
            let sql = home_page_sql(after.is_some());
            let mut query = sqlx::query_scalar::<_, Uuid>(sql)
                .bind(Self::shard_id_to_uuid(home))
                .bind(i64::from(limit.get()));
            if let Some(after) = after {
                query = query.bind(after.0);
            }
            let mut tx = permit.begin().await?;
            let keys = query.fetch_all(&mut *tx).await?;
            tx.commit().await?;
            Ok(keys.into_iter().map(RunKey).collect())
        })
    }
}

// Shared with live EXPLAIN checks so measurement cannot silently drift from the
// actual first-page or continuation SQL executed through the storage director.
pub(super) fn queue_page_query(
    range: &WorkflowDiscoveryRange,
    after: Option<WorkflowDispatchPosition>,
    limit: std::num::NonZeroU32,
) -> sqlx::QueryBuilder<sqlx::Postgres> {
    let mut query = sqlx::QueryBuilder::<sqlx::Postgres>::new(
        "WITH candidates AS MATERIALIZED (SELECT * FROM (",
    );
    // Disjoint lexicographic intervals let each child seek on scalar index
    // bounds. A tuple comparison is otherwise only a residual DSQL filter,
    // rereading every consumed row on each deeper page. Each child is bounded;
    // the outer limit returns the same one-page work unit to discovery. Select
    // only index-covered keys first: fetching payloads in each seek can make the
    // planner prefer a primary-key tail scan that filters the queue afterwards.
    // The materialized page bounds the subsequent payload lookups in this same
    // read snapshot; no additional query or reservation is needed.
    let branches = if after.is_some() { 3 } else { 1 };
    for branch in 0..branches {
        if branch != 0 {
            query.push(" UNION ALL ");
        }
        query.push("(SELECT run_key, priority_key, scheduled_at FROM workflow_dispatch");
        let [queue_key, deployment_key, build_key] = range.lookup_keys();
        let (mode, _, _) = range.routing.coordinates();
        query
            .push(" WHERE queue_namespace=")
            .push_bind(range.namespace_id.0)
            .push(" AND queue_key=")
            .push_bind(queue_key)
            .push(" AND routing_mode=")
            .push_bind(mode)
            .push(" AND deployment_key=")
            .push_bind(deployment_key)
            .push(" AND build_key=")
            .push_bind(build_key)
            .push(" AND sticky=false");
        if let Some(position) = after {
            query
                .push(" AND priority_key")
                .push(if branch == 2 { ">" } else { "=" })
                .push_bind(position.priority_key);
            if branch < 2 {
                query
                    .push(" AND scheduled_at")
                    .push(if branch == 1 { ">" } else { "=" })
                    .push_bind(position.scheduled_at);
            }
            if branch == 0 {
                query.push(" AND run_key>").push_bind(position.run_key.0);
            }
        }
        query
            .push(" ORDER BY priority_key, scheduled_at, run_key LIMIT ")
            .push_bind(i64::from(limit.get()))
            .push(")");
    }
    query
        .push(") AS candidates ORDER BY priority_key, scheduled_at, run_key LIMIT ")
        .push_bind(i64::from(limit.get()))
        .push(") SELECT intent.* FROM candidates JOIN workflow_dispatch AS intent USING (run_key) ORDER BY candidates.priority_key, candidates.scheduled_at, candidates.run_key");
    query
}

/// Shared with live EXPLAIN: the materialized index-covered key page bounds
/// payload lookups in the same snapshot, including deep continuation pages.
pub(super) fn sticky_page_query(
    home: ShardId,
    after: Option<RunKey>,
    limit: std::num::NonZeroU32,
) -> sqlx::QueryBuilder<sqlx::Postgres> {
    let mut query = sqlx::QueryBuilder::new(
        "WITH candidates AS MATERIALIZED (SELECT run_key FROM workflow_dispatch WHERE shard_id=",
    );
    query
        .push_bind(DsqlRunRepository::shard_id_to_uuid(home))
        .push(" AND sticky=true");
    if let Some(after) = after {
        query.push(" AND run_key>").push_bind(after.0);
    }
    query.push(" ORDER BY run_key LIMIT ")
        .push_bind(i64::from(limit.get().min(crate::STICKY_WORKFLOW_PAGE_LIMIT)))
        .push(") SELECT intent.* FROM candidates JOIN workflow_dispatch AS intent USING (run_key) ORDER BY candidates.run_key");
    query
}

pub(super) fn home_page_sql(continued: bool) -> &'static str {
    if continued {
        "SELECT run_key FROM workflow_dispatch WHERE shard_id=$1 AND run_key > $3 ORDER BY run_key LIMIT $2"
    } else {
        "SELECT run_key FROM workflow_dispatch WHERE shard_id=$1 ORDER BY run_key LIMIT $2"
    }
}
