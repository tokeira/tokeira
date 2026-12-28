//! Authoritative run and history loads, including consistent legacy accumulator seeding.
//! Migration loads reread state and statistics with the seed in one DSQL snapshot;
//! readiness stays local until a later fenced transition persists it.

use crate::{ProjectionImageKey, dsql::projection_image_parts};
use sqlx::PgConnection;
use tracing::{Span, debug_span};

use super::{
    run_value_parts::{self, StoredBatchRow, WholeBatch},
    *,
};

/// A run's state, whole or as its first part with its count (`large-value-parts`).
const READ_HOT_STATE: &str =
    "SELECT state_data, history_size_bytes, state_parts FROM workflow_hot WHERE run_key = $1";

/// V004 gives each run one non-null `transition_seq`. No secondary index
/// carries it, whereas any of them can cover `SELECT 1` or `SELECT run_key`.
/// Boolean guards must consume the scalar with `IS NOT NULL` because
/// `EXISTS` can discard its projection and scan the recovery index again.
pub(super) const PROBE_HOT_RUN: &str = "SELECT transition_seq FROM workflow_hot WHERE run_key = $1";

/// The two columns a run's shard follows from. `transition_seq` isn't used: it
/// keeps the read on the primary key, as [`PROBE_HOT_RUN`] explains.
pub(super) const READ_RUN_IDENTITY: &str =
    "SELECT namespace_id, workflow_id, transition_seq FROM workflow_hot WHERE run_key = $1";

/// DSQL treats `FOR UPDATE` as a write of the matching row for conflict
/// detection. Both publication paths fence that row by run key. An absent
/// row still needs the separate creation claim.
pub(super) const LOCK_HOT_RUN: &str =
    "SELECT transition_seq FROM workflow_hot WHERE run_key = $1 FOR UPDATE";

/// The shard alone is covered by the recovery and shard indexes.
#[cfg(test)]
pub(super) const READ_HOT_SHARD: &str =
    "SELECT shard_id, transition_seq FROM workflow_hot WHERE run_key = $1";

/// Bind both primary keys so even a hash join builds from at most one
/// reservation. Publication moves the pointer and removes that reservation
/// together, so a single statement sees the successor on either side.
pub(super) const LOOKUP_CURRENT_RUN: &str = "SELECT c.run_key, r.successor_run_key
     FROM current_execution c LEFT JOIN successor_reservation r
       ON r.key = $1 AND r.predecessor_run_key = c.run_key
     WHERE c.key = $1";

/// V004 makes `transition_seq` non-null, so the scalar is null only on a
/// miss. Only the primary index covers it. Selecting just `run_key` lets
/// DSQL scan V073's recovery index and filter on its trailing column.
/// CASE skips the reservation on a hit, including a closed historical run.
/// On a miss the reservation alone suffices. It fences pointer writers until
/// publication, and `successor::freeze` requires a different successor key.
/// Thus a different result is the reserved run's predecessor in this snapshot.
pub(super) const LOOKUP_NAMED_RUN: &str = "SELECT CASE
        WHEN (SELECT transition_seq FROM workflow_hot WHERE run_key = $1) IS NOT NULL
        THEN $1
        ELSE (SELECT predecessor_run_key FROM successor_reservation
              WHERE key = $2 AND successor_run_key = $1)
     END";

const READ_LEGACY_PROJECTION: &str =
    "SELECT partition_id, fanout, run_key, transition_seq, context_data, context_parts
    FROM projection_log WHERE run_key = $1 ORDER BY transition_seq DESC LIMIT 1";

/// A run's newest entry in the partition that this store's writers put it in. These
/// are the first three columns of the primary key, so the entries of other runs aren't
/// read, however many wait.
pub(super) const READ_PENDING_PROJECTION: &str =
    "SELECT partition_id, fanout, run_key, transition_seq, context_data, context_parts
    FROM projection_log WHERE partition_id = $1 AND fanout = $2 AND run_key = $3
    ORDER BY transition_seq DESC LIMIT 1";

/// The columns of both reads above.
type PendingRow = (i32, i16, Uuid, i64, Vec<u8>, Option<i32>);

/// A workflow run's applied `TemporalUsedWorkerDeploymentVersions` value: the one the
/// visibility store keeps for the attribute at the row's version
/// (`projection-passes` criterion 2.4, `bounded-visibility-apply`).
const READ_APPLIED_PROJECTION_SEED: &str = "SELECT v.authority_epoch, v.source_transition_seq, \
    v.business_id, v.run_id, a.value_data \
    FROM execution_visibility_current v \
    LEFT JOIN sa_registry r ON r.namespace_id = v.namespace_id \
        AND r.attr_name = 'TemporalUsedWorkerDeploymentVersions' \
    LEFT JOIN execution_visibility_attr_value a ON a.namespace_id = v.namespace_id \
        AND a.run_key = v.run_key AND a.authority_epoch = v.authority_epoch \
        AND a.source_transition_seq = v.source_transition_seq AND a.attr_id = r.attr_id \
    WHERE v.namespace_id = $1 AND v.archetype_id = $3 AND v.run_key = $2 \
    LIMIT 1";

fn decode_hot_state(
    run_key: RunKey,
    row: Option<(Vec<u8>, Option<i64>)>,
) -> Result<(LoadedRun, RunHistoryStats)> {
    match row {
        Some((state_data, history_size_bytes)) => Ok((
            LoadedRun::Existing(codec::decode_workflow_state(run_key, &state_data)?),
            RunHistoryStats {
                history_size_bytes: history_size_bytes.unwrap_or(0),
            },
        )),
        None => Ok((LoadedRun::Absent, RunHistoryStats::default())),
    }
}

/// History batches after a cursor, in order, a page at a time, so a history
/// read fetches only the batches it returns (`history-pagination` criterion 2.3).
/// Each row is a [`StoredBatchRow`].
///
/// Each history read hides a run that an unpublished preparation is still
/// staging (`outbound-dispatch-recovery`). The check names the bound run key,
/// not `history_batch.run_key`: the two are equal on every row the read can
/// return, but only the bound key lets the planner test it once, before the
/// scan, as a one-time filter. Correlated on the row, it plans as an anti-join
/// above the primary-key scan, which keeps the `LIMIT` from reaching storage,
/// and storage then returns up to 100 rows for each one the read keeps.
pub(super) const READ_HISTORY_BATCHES_SQL: &str = "
    SELECT first_event_id, last_event_id, transition_seq, events_data, events_parts,
        principals_data, principals_parts
    FROM history_batch
    WHERE run_key = $1 AND NOT EXISTS (SELECT 1 FROM run_preparation WHERE target_run_key = $1 AND phase < 4) AND last_event_id > $2
    ORDER BY first_event_id ASC
    LIMIT $3";

/// History batches each statement of a history read fetches.
const HISTORY_BATCH_PAGE: usize = 64;

/// The one history batch that can hold an event: the batch with the greatest first
/// event id not after the event's.
///
/// A run's batches cover its event ids from 1 without gaps or overlaps, a reset
/// successor's copied batches included (`bounded-bulk-writes`), so this is the
/// batch that holds the event when the history does. The primary key
/// `(run_key, first_event_id)` serves it as a backward scan that starts at the
/// event's id and stops at the first row (`activity-inputs-from-history` criterion
/// 2.3). [`READ_HISTORY_BATCHES_SQL`] can't stand in: no index covers its
/// `last_event_id` filter, so it walks the run's batches from the first. The
/// preparation check names the bound run key so that the limit reaches storage,
/// as [`READ_HISTORY_BATCHES_SQL`] explains.
pub(super) const READ_HISTORY_EVENT_BATCH_SQL: &str = "
    SELECT first_event_id, last_event_id, transition_seq, events_data, events_parts,
        principals_data, principals_parts
    FROM history_batch
    WHERE run_key = $1 AND NOT EXISTS (SELECT 1 FROM run_preparation WHERE target_run_key = $1 AND phase < 4) AND first_event_id <= $2
    ORDER BY first_event_id DESC
    LIMIT 1";

/// A reset only needs to identify the writing transition. Keep the seek and
/// publication fence of [`READ_HISTORY_EVENT_BATCH_SQL`] without fetching payloads.
pub(super) const READ_HISTORY_EVENT_SEQUENCE_SQL: &str = "
    SELECT last_event_id, transition_seq
    FROM history_batch
    WHERE run_key = $1 AND NOT EXISTS (SELECT 1 FROM run_preparation WHERE target_run_key = $1 AND phase < 4) AND first_event_id <= $2
    ORDER BY first_event_id DESC
    LIMIT 1";

/// Every history batch of a run, in order, each a [`StoredBatchRow`]. Its
/// preparation check names the bound run key, as the bounded reads' must.
pub(super) const READ_ALL_HISTORY_BATCHES_SQL: &str = "
    SELECT first_event_id, last_event_id, transition_seq, events_data, events_parts,
        principals_data, principals_parts
    FROM history_batch
    WHERE run_key = $1 AND NOT EXISTS (SELECT 1 FROM run_preparation WHERE target_run_key = $1 AND phase < 4)
    ORDER BY first_event_id ASC";

/// One of the reads of a run's history batches.
#[derive(Clone, Copy, Debug)]
enum BatchRead {
    /// [`READ_HISTORY_BATCHES_SQL`]: the batches after a cursor, a page at a time.
    Page { after_event_id: i64, limit: i64 },
    /// [`READ_HISTORY_EVENT_BATCH_SQL`]: the one batch that can hold an event.
    Event(i64),
    /// [`READ_ALL_HISTORY_BATCHES_SQL`]: every batch.
    All,
}

impl BatchRead {
    async fn rows(
        self,
        connection: &mut PgConnection,
        run_key: RunKey,
    ) -> Result<Vec<StoredBatchRow>> {
        Ok(match self {
            Self::Page {
                after_event_id,
                limit,
            } => {
                sqlx::query_as(READ_HISTORY_BATCHES_SQL)
                    .bind(run_key.0)
                    .bind(after_event_id)
                    .bind(limit)
                    .fetch_all(connection)
                    .await?
            }
            Self::Event(event_id) => {
                sqlx::query_as(READ_HISTORY_EVENT_BATCH_SQL)
                    .bind(run_key.0)
                    .bind(event_id)
                    .fetch_all(connection)
                    .await?
            }
            Self::All => {
                sqlx::query_as(READ_ALL_HISTORY_BATCHES_SQL)
                    .bind(run_key.0)
                    .fetch_all(connection)
                    .await?
            }
        })
    }

    /// The batches this read finds, whole, with the number of rows it read.
    ///
    /// Batches are read outside a transaction, and a read that finds a split one
    /// reads again with the parts in one read-only snapshot
    /// (`large-value-parts`). A purge removes a batch's parts only after every
    /// batch row of the run, so a batch in the snapshot has its parts there too.
    async fn whole(
        self,
        permit: &mut DsqlPermit,
        run_key: RunKey,
    ) -> Result<(usize, Vec<WholeBatch>)> {
        let rows = self.rows(permit.connection()?, run_key).await?;
        if !run_value_parts::any_split(&rows) {
            let read = rows.len();
            return Ok((
                read,
                run_value_parts::join_batches(permit.connection()?, run_key, rows).await?,
            ));
        }
        #[cfg(all(test, feature = "dsql-integration"))]
        super::pause_point::reached(super::pause_point::PauseKey::HistoryParts(run_key)).await;
        let mut tx = permit.begin_read_only().await?;
        let rows = self.rows(&mut tx, run_key).await?;
        let read = rows.len();
        let batches = run_value_parts::join_batches(&mut tx, run_key, rows).await?;
        tx.commit().await?;
        Ok((read, batches))
    }
}

/// The run's newest entry in any partition. The seed of an old state and the deletion of
/// a run that is gone may have been written under another partition count, so this reads
/// the whole log.
async fn seed_image(
    connection: &mut PgConnection,
    run_key: RunKey,
) -> Result<Option<ProjectionRecord>> {
    let row = sqlx::query_as::<_, PendingRow>(READ_LEGACY_PROJECTION)
        .bind(run_key.0)
        .fetch_optional(&mut *connection)
        .await
        .with_context(|| format!("read the whole projection log for run {}", run_key.0))?;
    whole_image(connection, run_key, row).await
}

/// Join and decode the entry in `row`, in the snapshot that read it.
async fn whole_image(
    connection: &mut PgConnection,
    run_key: RunKey,
    row: Option<PendingRow>,
) -> Result<Option<ProjectionRecord>> {
    let previous = if let Some((partition, fanout, key, seq, data, count)) = row {
        let image_key = ProjectionImageKey {
            run_key: RunKey(key),
            transition_seq: TransitionSeq(convert::u64_from_i64(seq, "projection transition_seq")?),
        };
        let data =
            projection_image_parts::join(connection, partition, fanout, image_key, data, count)
                .await?;
        Some(ProjectionRecord {
            partition_id: convert::u32_from_i32(partition, "projection partition_id")?,
            fanout: u16::try_from(fanout)?,
            run_key: image_key.run_key,
            transition_seq: image_key.transition_seq,
            context: codec::decode_projection_context(&data).with_context(|| {
                format!("decode the newest projection image of run {}", run_key.0)
            })?,
        })
    } else {
        None
    };
    Ok(previous)
}

impl DsqlRunRepository {
    /// Build the full visibility image of the run's present state, reading in `class`.
    ///
    /// The run may go on at once, so publish the image only through the sink, which
    /// keeps a newer one. The ordinary load joins split state and seeds the deployment
    /// accumulator in its read snapshot.
    pub async fn workflow_visibility_image(
        &self,
        key: RunKey,
        class: DbClass,
    ) -> Result<Option<ProjectionRecord>> {
        // No span: the load's own names the operation.
        let load = in_operation(Span::none(), self.do_load_run_with_stats(key, class));
        let (loaded, stats) = load.await?;
        let LoadedRun::Existing(state) = loaded else {
            return Ok(None);
        };
        Ok(Some(ProjectionRecord {
            partition_id: partition_for(key, self.projection_partition_count),
            fanout: PROJECTION_FANOUT as u16,
            run_key: state.run_key,
            transition_seq: state.transition_seq,
            context: prepare_workflow_projection(&state, stats.history_size_bytes)?,
        }))
    }

    /// Read the run's newest image that no projector has applied yet, in `class`: a
    /// deletion's too, whose hot row is gone. The caller must validate its identity and
    /// version before applying it.
    ///
    /// It looks in the partition that this store's writers use. A writer with another
    /// partition count may have put the image elsewhere. With `anywhere` it is found
    /// there too, at the cost of reading the whole log when the own partition has none.
    pub async fn pending_visibility_image(
        &self,
        key: RunKey,
        class: DbClass,
        anywhere: bool,
    ) -> Result<Option<ProjectionRecord>> {
        let partition = i32::try_from(partition_for(key, self.projection_partition_count))?;
        in_operation(debug_span!("dsql.pending_visibility_image"), async {
            let mut permit = self.director.acquire(class).await?;
            // The image and its other parts must come from one snapshot: a projector
            // deletes both once it has applied them.
            let mut tx = permit.begin_read_only().await?;
            let row = sqlx::query_as::<_, PendingRow>(READ_PENDING_PROJECTION)
                .bind(partition)
                .bind(PROJECTION_FANOUT)
                .bind(key.0)
                .fetch_optional(&mut *tx)
                .await
                .with_context(|| format!("read the pending projection image of run {}", key.0))?;
            let pending = if row.is_none() && anywhere {
                seed_image(&mut tx, key).await?
            } else {
                whole_image(&mut tx, key, row).await?
            };
            tx.commit().await?;
            Ok(pending)
        })
        .await
    }

    #[instrument(name = "dsql.resolve_execution", skip(self), fields(namespace_id = %execution.namespace_id.0, workflow_id = %execution.workflow_id.0))]
    pub(super) async fn do_resolve_execution(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Option<RunKey>> {
        record_dsql_read!(self, "resolve_execution", None, |permit| {
            if let Some(requested_run_id) = execution.run_id {
                // Explicit run IDs do not use `current_execution`; that row is
                // intentionally replaced by newer runs of the same workflow.
                let run_key = RunKey::derive(
                    execution.namespace_id,
                    &execution.workflow_id,
                    requested_run_id,
                );
                let row = sqlx::query(PROBE_HOT_RUN)
                    .bind(run_key.0)
                    .fetch_optional(permit.connection()?)
                    .await?;
                return Ok(row.map(|_| run_key));
            }

            let key = Self::current_execution_key(execution.namespace_id, &execution.workflow_id);
            let row = sqlx::query_as::<_, (Uuid,)>(
                "SELECT run_key FROM current_execution
             WHERE key = $1 AND is_open = true",
            )
            .bind(key)
            .fetch_optional(permit.connection()?)
            .await?;
            Ok(row.map(|(run_key,)| RunKey(run_key)))
        })
    }

    #[instrument(name = "dsql.find_latest_run", skip(self), fields(namespace_id = %namespace_id.0, workflow_id = %workflow_id.0))]
    pub(super) async fn do_find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>> {
        record_dsql_read!(self, "find_latest_run", None, |permit| {
            let key = Self::current_execution_key(namespace_id, workflow_id);
            // `current_execution` is the latest-run pointer even after the run is
            // closed. Only `resolve_execution(None)` filters this row to open runs.
            let row = sqlx::query_as::<_, (Uuid,)>(
                "SELECT run_key FROM current_execution
             WHERE key = $1",
            )
            .bind(key)
            .fetch_optional(permit.connection()?)
            .await?;
            Ok(row.map(|(run_key,)| RunKey(run_key)))
        })
    }

    pub(super) async fn do_lookup_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunLookup>> {
        record_dsql_read!(self, "lookup_run", None, |permit| {
            let key = Self::current_execution_key(namespace_id, workflow_id);
            if let Some(id) = run_id {
                let requested = RunKey::derive(namespace_id, workflow_id, id);
                let published = sqlx::query_scalar::<_, Option<Uuid>>(LOOKUP_NAMED_RUN)
                    .bind(requested.0)
                    .bind(key)
                    .fetch_one(permit.connection()?)
                    .await?;
                return Ok(published.map(|published| RunLookup {
                    published: RunKey(published),
                    reserved: (published != requested.0).then_some(requested),
                }));
            }
            let row = sqlx::query_as::<_, (Uuid, Option<Uuid>)>(LOOKUP_CURRENT_RUN)
                .bind(key)
                .fetch_optional(permit.connection()?)
                .await?;
            Ok(row.map(|(published, reserved)| RunLookup {
                published: RunKey(published),
                reserved: reserved.map(RunKey),
            }))
        })
    }

    #[instrument(name = "dsql.list_runs_for_namespace", skip(self), fields(namespace_id = %namespace_id.0))]
    pub(super) async fn do_list_runs_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<RunKey>> {
        record_dsql_read!(self, "list_runs_for_namespace", None, |permit| {
            // Namespace reclaim reads the authoritative hot table rather than
            // visibility: deletion must also find runs whose projection row is
            // delayed or missing (`deleteWorkflowExecutions`,
            // `service/worker/deletenamespace/reclaimresources/workflow.go @ v1.31.0`).
            let rows = sqlx::query_as::<_, (Uuid,)>(
                "SELECT run_key FROM workflow_hot
                 WHERE namespace_id = $1
                 ORDER BY run_key ASC",
            )
            .bind(namespace_id.0)
            .fetch_all(permit.connection()?)
            .await?;
            metrics::record_dsql_rows_read("list_runs_for_namespace", rows.len());
            Ok(rows.into_iter().map(|(run_key,)| RunKey(run_key)).collect())
        })
    }

    #[instrument(name = "dsql.load_run", skip(self), fields(run_key = %run_key.0))]
    pub(super) async fn do_load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        self.do_load_run_with_stats(run_key, DbClass::Read)
            .await
            .map(|(loaded, _)| loaded)
    }

    #[instrument(name = "dsql.load_run_identity", skip(self), fields(run_key = %run_key.0))]
    pub(super) async fn do_load_run_identity(
        &self,
        run_key: RunKey,
    ) -> Result<Option<(NamespaceId, WorkflowId)>> {
        crate::read_probe::identity(run_key);
        record_dsql_operation!(self, "load_run_identity", None, {
            let mut permit = self.director.acquire(DbClass::Read).await?;
            crate::read_probe::sql(run_key, "sql/run-identity");
            let row = sqlx::query_as::<_, (Uuid, String, i64)>(READ_RUN_IDENTITY)
                .bind(run_key.0)
                .fetch_optional(permit.connection()?)
                .await?;
            Ok(row.map(|(namespace, workflow, _)| (NamespaceId(namespace), WorkflowId(workflow))))
        })
    }

    #[instrument(name = "dsql.load_run_with_stats", skip(self, class), fields(run_key = %run_key.0))]
    pub(super) async fn do_load_run_with_stats(
        &self,
        run_key: RunKey,
        class: DbClass,
    ) -> Result<(LoadedRun, crate::RunHistoryStats)> {
        crate::read_probe::logical(run_key);
        let shard = Some(self.shard_for_run_key(run_key));
        record_dsql_read!(self, "load_run", shard, class, |permit| {
            let connection = permit.connection()?;
            crate::read_probe::sql(run_key, "sql/hot-state-fast");
            let row = sqlx::query_as::<_, (Vec<u8>, Option<i64>, Option<i32>)>(READ_HOT_STATE)
                .bind(run_key.0)
                .fetch_optional(&mut *connection)
                .await?;
            // Both canonical parts and prepared-state pages must come from the
            // snapshot that read their pointer. TKUP stores a NULL parts count,
            // so that count alone cannot authorize the inline fast path.
            let split = row.as_ref().is_some_and(|(first, _, parts)| {
                run_value_parts::state_needs_snapshot(first, *parts)
            });
            if split {
                #[cfg(all(test, feature = "dsql-integration"))]
                super::pause_point::reached(super::pause_point::PauseKey::StateParts(run_key))
                    .await;
            } else {
                let (loaded, stats) = decode_hot_state(
                    run_key,
                    row.map(|(state_data, history_size_bytes, _)| (state_data, history_size_bytes)),
                )?;
                if !matches!(&loaded, LoadedRun::Existing(state)
                    if state.used_worker_deployment_versions.is_none()
                        || crate::codec::completed_updates_missing(state))
                {
                    return Ok((loaded, stats));
                }
            }

            // Discard the fast read: beginning a transaction only for the image
            // would combine snapshots if a concurrent writer committed meanwhile,
            // and a split state's first part could join another version's parts.
            // Reuse the read permit and never persist readiness from this path.
            #[cfg(all(test, feature = "dsql-integration"))]
            super::projection_accumulator_tests::pause(
                run_key,
                super::projection_accumulator_tests::LoadStage::BeforeSnapshot,
            )
            .await;
            crate::read_probe::sql(run_key, "sql/begin-read-snapshot");
            let mut tx = permit.begin_read_only().await?;
            crate::read_probe::sql(run_key, "sql/hot-state-snapshot");
            let row = sqlx::query_as::<_, (Vec<u8>, Option<i64>, Option<i32>)>(READ_HOT_STATE)
                .bind(run_key.0)
                .fetch_optional(&mut *tx)
                .await?;
            let row = match row {
                Some((state_data, history_size_bytes, parts)) => Some((
                    run_value_parts::join_state(&mut tx, run_key, state_data, parts).await?,
                    history_size_bytes,
                )),
                None => None,
            };
            let (mut loaded, stats) = decode_hot_state(run_key, row)?;
            #[cfg(all(test, feature = "dsql-integration"))]
            super::projection_accumulator_tests::pause(
                run_key,
                super::projection_accumulator_tests::LoadStage::AfterHotRead,
            )
            .await;
            if let LoadedRun::Existing(state) = &mut loaded
                && state.used_worker_deployment_versions.is_none()
            {
                // Historical rows can belong to a different partition count. Do
                // not hide newer-than-state rows: the seed validator must see them.
                crate::read_probe::sql(run_key, "sql/projection-seed");
                let previous = seed_image(&mut tx, run_key).await?;
                // Once the projector deletes a run's applied images, its visibility row,
                // read in this snapshot, holds the newest one's list.
                crate::read_probe::sql(run_key, "sql/applied-projection-seed");
                let applied = sqlx::query_as::<_, (i64, i64, String, Uuid, Option<Vec<u8>>)>(
                    READ_APPLIED_PROJECTION_SEED,
                )
                .bind(state.namespace_id.0)
                .bind(run_key.0)
                .bind(i64::from(tokeira_types::ArchetypeId::WORKFLOW.0))
                .fetch_optional(&mut *tx)
                .await
                .with_context(|| {
                    format!("read applied projection accumulator for run {}", run_key.0)
                })?
                .map(
                    |(epoch, seq, business_id, run_id, value)| -> Result<AppliedProjectionSeed> {
                        Ok(AppliedProjectionSeed {
                            workflow_id: WorkflowId(business_id),
                            run_id: RunId(run_id),
                            authority_epoch: epoch,
                            transition_seq: TransitionSeq(convert::u64_from_i64(
                                seq,
                                "visibility source_transition_seq",
                            )?),
                            versions: value.map(|bytes| codec::decode(&bytes)).transpose()?,
                        })
                    },
                )
                .transpose()
                .with_context(|| {
                    format!(
                        "decode applied projection accumulator for run {}",
                        run_key.0
                    )
                })?;
                seed_workflow_projection_accumulator_from_newer(
                    state,
                    previous.as_ref(),
                    applied.as_ref(),
                )?;
            }
            if let LoadedRun::Existing(state) = &mut loaded
                && crate::codec::completed_updates_missing(state)
            {
                // An earlier release wrote this state without its completed
                // updates. Recover them from the history in this snapshot, which
                // the state belongs to, each batch whole (`update-refusals`
                // criterion 2.8). The next commit writes them.
                crate::read_probe::sql(run_key, "sql/completed-update-recovery");
                let rows = BatchRead::All.rows(&mut tx, run_key).await?;
                let mut completed = std::collections::BTreeSet::new();
                for batch in run_value_parts::join_batches(&mut tx, run_key, rows).await? {
                    let events = codec::decode_history_events(run_key, &batch.events_data)?;
                    completed.extend(tokeira_kernel::completed_update_ids(&events));
                }
                state.completed_updates = completed;
            }
            crate::read_probe::sql(run_key, "sql/commit-read-snapshot");
            tx.commit().await?;
            Ok((loaded, stats))
        })
    }

    #[instrument(name = "dsql.read_history", skip(self), fields(run_key = %run_key.0, after_event_id, limit))]
    pub(super) async fn do_read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<HistoryEvent>> {
        Ok(self
            .do_read_attributed_history(run_key, after_event_id, limit)
            .await?
            .into_iter()
            .map(|attributed| attributed.event)
            .collect())
    }

    /// A seek beyond the end still finds the last batch. Its upper bound
    /// distinguishes a missing event from one written by that transition.
    pub(super) async fn do_history_event_sequence(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<TransitionSeq>> {
        record_dsql_read!(
            self,
            "history_event_sequence",
            Some(self.shard_for_run_key(run_key)),
            |permit| {
                let row = sqlx::query_as::<_, (i64, i64)>(READ_HISTORY_EVENT_SEQUENCE_SQL)
                    .bind(run_key.0)
                    .bind(event_id)
                    .fetch_optional(permit.connection()?)
                    .await?;
                metrics::record_dsql_rows_read(
                    "history_event_sequence",
                    usize::from(row.is_some()),
                );
                match row {
                    Some((last, seq)) if event_id <= last => Ok(Some(TransitionSeq(
                        convert::u64_from_i64(seq, "history transition_seq")?,
                    ))),
                    _ => Ok(None),
                }
            }
        )
    }

    #[instrument(name = "dsql.read_history_event", skip(self), fields(run_key = %run_key.0, event_id))]
    pub(super) async fn do_read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<HistoryEvent>> {
        Ok(self
            .batch_of_event("read_history_event", run_key, event_id)
            .await?
            .into_iter()
            .find(|event| event.event_id == event_id))
    }

    #[instrument(name = "dsql.read_history_batch", skip(self), fields(run_key = %run_key.0, event_id))]
    pub(super) async fn do_read_history_batch(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        self.batch_of_event("read_history_batch", run_key, event_id)
            .await
    }

    /// The events of the one batch that holds `event_id`, read as `operation`.
    async fn batch_of_event(
        &self,
        operation: &'static str,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<HistoryEvent>> {
        let shard = Some(self.shard_for_run_key(run_key));
        record_dsql_read!(self, operation, shard, |permit| {
            let (read, batches) = BatchRead::Event(event_id)
                .whole(&mut permit, run_key)
                .await?;
            metrics::record_dsql_rows_read(operation, read);
            match batches.into_iter().next() {
                // An id past the end of the history finds the last batch.
                Some(batch) if event_id <= batch.last_event_id => {
                    codec::decode_history_events(run_key, &batch.events_data)
                }
                _ => Ok(Vec::new()),
            }
        })
    }

    #[instrument(name = "dsql.read_attributed_history", skip(self), fields(run_key = %run_key.0, after_event_id, limit))]
    pub(super) async fn do_read_attributed_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        let shard = Some(self.shard_for_run_key(run_key));
        let result = record_dsql_operation!(self, "read_history", shard, {
            if limit == 0 {
                metrics::record_dsql_rows_read("read_history", 0);
                return Ok(Vec::new());
            }

            repeat_read!(self.director, |permit| {
                // History is stored in transition batches. A batch may straddle
                // `after_event_id`, so decoding and per-event filtering remain in Rust.
                // Batches come a page at a time, each statement continuing after the
                // last batch read, until the read holds `limit` events or no batches
                // remain.
                let batch_page = i64::try_from(HISTORY_BATCH_PAGE)?;
                let mut events = Vec::new();
                let mut batch_cursor = after_event_id;
                let mut rows_read = 0;
                loop {
                    let (read, batches) = BatchRead::Page {
                        after_event_id: batch_cursor,
                        limit: batch_page,
                    }
                    .whole(&mut permit, run_key)
                    .await?;
                    rows_read += read;
                    let more_batches = read == HISTORY_BATCH_PAGE;
                    for batch in batches {
                        batch_cursor = batch.last_event_id;
                        for attributed in decode_attributed_history_batch(
                            run_key,
                            &batch.events_data,
                            batch.principals_data.as_deref(),
                        )? {
                            if attributed.event.event_id <= after_event_id {
                                continue;
                            }
                            events.push(attributed);
                            if events.len() == limit {
                                metrics::record_dsql_rows_read("read_history", rows_read);
                                return Ok(events);
                            }
                        }
                    }
                    if !more_batches {
                        break;
                    }
                }
                metrics::record_dsql_rows_read("read_history", rows_read);
                Ok(events)
            })
        });
        if let Ok(events) = &result {
            metrics::record_read_history_events(events.len());
        }
        result
    }

    #[instrument(name = "dsql.lookup_request_dedupe", skip(self), fields(namespace_id = %execution.namespace_id.0, workflow_id = %execution.workflow_id.0, request_id = %request_id.0))]
    pub(super) async fn do_lookup_request_dedupe(
        &self,
        execution: &ExecutionRef,
        request_id: &RequestId,
    ) -> Result<Option<RequestRecord>> {
        record_dsql_read!(self, "lookup_request_dedupe", None, |permit| {
            let key = Self::request_dedupe_key(
                execution.namespace_id,
                &execution.workflow_id,
                request_id,
            );
            let row = sqlx::query_as::<_, (Uuid, String, i64, Uuid, Option<Uuid>, Option<i16>, Option<i64>, Option<i64>, Option<i64>)>(
                "SELECT run_key, request_id, first_seen_transition_seq, run_id, outbound_source_run_key,
                 outbound_kind, outbound_initiating_event_id, outbound_requested_event_id, outbound_attempt
             FROM request_dedupe
             WHERE key = $1",
            )
            .bind(key)
            .fetch_optional(permit.connection()?)
            .await?;

            let Some((
                run_key,
                stored_request_id,
                transition_seq,
                stored_run_id,
                source,
                kind,
                initiation,
                requested,
                attempt,
            )) = row
            else {
                return Ok(None);
            };
            let run_id = RunId(stored_run_id);
            // A workflow-scoped dedupe key can still be queried through an
            // execution reference that names a specific run. In that case the
            // stored run must match the caller's run filter.
            if execution
                .run_id
                .is_some_and(|requested| requested != run_id)
            {
                return Ok(None);
            }

            Ok(Some(RequestRecord {
                outbound_origin: match (source, kind, initiation, requested, attempt) {
                    (None, None, None, None, None) => None,
                    (
                        Some(source),
                        Some(kind),
                        Some(initiation),
                        Some(requested),
                        Some(attempt),
                    ) => Some(tokeira_kernel::OutboundOrigin {
                        incarnation: tokeira_kernel::OperationIncarnation {
                            key: tokeira_kernel::OperationKey {
                                source_run: RunKey(source),
                                kind: super::outbound::operation_kind(kind)?,
                                initiating_event: initiation,
                            },
                            requested_event: requested,
                            attempt: u32::try_from(attempt)?,
                        },
                    }),
                    _ => bail!("partial outbound dedupe provenance"),
                },
                namespace_id: execution.namespace_id,
                workflow_id: execution.workflow_id.clone(),
                run_id,
                run_key: RunKey(run_key),
                request_id: RequestId(stored_request_id),
                first_seen_transition_seq: TransitionSeq(convert::u64_from_i64(
                    transition_seq,
                    "request_dedupe.first_seen_transition_seq",
                )?),
            }))
        })
    }

    #[instrument(name = "dsql.read_transition_audit", skip(self), fields(run_key = %run_key.0))]
    pub(super) async fn do_read_transition_audit(
        &self,
        run_key: RunKey,
    ) -> Result<Vec<TransitionAuditRecord>> {
        record_dsql_read!(
            self,
            "read_transition_audit",
            Some(self.shard_for_run_key(run_key)),
            |permit| {
                let (_, batches) = BatchRead::All.whole(&mut permit, run_key).await?;

                batches
                    .into_iter()
                    .map(|batch| {
                        Ok(TransitionAuditRecord {
                            run_key,
                            transition_seq: TransitionSeq(convert::u64_from_i64(
                                batch.transition_seq,
                                "history_batch.transition_seq",
                            )?),
                            history_events: codec::decode_history_events(
                                run_key,
                                &batch.events_data,
                            )?,
                            activity_ops: Vec::new(),
                            timer_ops: Vec::new(),
                            dispatch_ops: Vec::new(),
                        })
                    })
                    .collect()
            }
        )
    }
}

pub(super) fn decode_attributed_history_batch(
    run_key: RunKey,
    events_data: &[u8],
    principals_data: Option<&[u8]>,
) -> Result<Vec<AttributedHistoryEvent>> {
    let events = codec::decode_history_events(run_key, events_data)?;
    let principals = match principals_data {
        Some(bytes) => codec::decode_history_principals(bytes)?,
        None => vec![None; events.len()],
    };
    if events.len() != principals.len() {
        bail!(
            "corrupt history batch: {} events but {} principal entries",
            events.len(),
            principals.len()
        );
    }
    Ok(events
        .into_iter()
        .zip(principals)
        .map(|(event, principal)| AttributedHistoryEvent { event, principal })
        .collect())
}

#[cfg(test)]
mod attribution_tests {
    use time::{Duration, OffsetDateTime};
    use tokeira_kernel::{HistoryEvent, HistoryEventKind};
    use tokeira_types::{EventPrincipal, LogicalTaskSeq, TaskQueueName};

    use super::*;

    fn event(event_id: i64) -> HistoryEvent {
        HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id,
            happened_at: OffsetDateTime::UNIX_EPOCH,
            kind: HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: LogicalTaskSeq(event_id as u64),
                task_queue: TaskQueueName("queue".into()),
                workflow_task_timeout: Duration::seconds(10),
                attempt: 1,
            },
        }
    }

    fn run_key() -> RunKey {
        RunKey(uuid::Uuid::from_u128(1))
    }

    #[test]
    fn null_principal_sidecar_reads_legacy_batch_as_unattributed() {
        // Feature: authorization-foundation, Property 5: rows committed before
        // the nullable sidecar existed retain absent field-303 attribution.
        let events = vec![event(1), event(2)];
        let events_data = codec::encode_history_events(&events).expect("encode history");

        let decoded = decode_attributed_history_batch(run_key(), &events_data, None)
            .expect("NULL sidecar is the legacy representation");

        assert_eq!(
            decoded,
            events
                .into_iter()
                .map(|event| AttributedHistoryEvent {
                    event,
                    principal: None,
                })
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn attributed_batch_preserves_alignment_and_half_empty_principal() {
        let events = vec![event(1), event(2)];
        let principals = vec![
            Some(EventPrincipal {
                principal_type: "jwt".into(),
                name: String::new(),
            }),
            None,
        ];
        let events_data = codec::encode_history_events(&events).expect("encode history");
        let principals_data =
            codec::encode_history_principals(&principals).expect("encode principals");

        let decoded =
            decode_attributed_history_batch(run_key(), &events_data, Some(&principals_data))
                .expect("decode aligned sidecar");

        assert_eq!(decoded[0].principal, principals[0]);
        assert_eq!(decoded[1].principal, None);
    }

    #[test]
    fn principal_sidecar_length_mismatch_is_corruption() {
        let events_data =
            codec::encode_history_events(&[event(1), event(2)]).expect("encode history");
        let principals_data =
            codec::encode_history_principals(&[None]).expect("encode deliberately short sidecar");

        let error =
            decode_attributed_history_batch(run_key(), &events_data, Some(&principals_data))
                .expect_err("misaligned sidecar must fail closed");

        assert!(
            error
                .to_string()
                .contains("corrupt history batch: 2 events but 1 principal entries")
        );
    }
}
