//! The DSQL repository's paged bulk writes (`bounded-bulk-writes`): a run's
//! purge, the abandonment of a reset's materialization, and the materialization
//! itself.
//!
//! DSQL refuses a transaction that changes more than 3,000 rows or writes more
//! than 10 MiB, and any value over 1 MiB ([`crate::write_budget`]). These writes
//! would put a set of unbounded size into one transaction, so they cut it into
//! pages within the budget, each a transaction of its own, behind a
//! `run_bulk_write` record:
//! - A run with a record has no `workflow_hot` row, so no lookup finds the run
//!   while its rows are written or removed.
//! - The record is the durable task of an unfinished write: [`purge_run`]
//!   finishes it, from any node, as often as it is asked.
//! - Every transaction of a materialization reads the record `FOR UPDATE`, so a
//!   switch of the record to purging fences the materialization: DSQL commits at
//!   most one of two transactions that overlap on the record, and a later one
//!   reads the switch.
//! - Under a lease, every transaction of a materialization, and a recovery's
//!   switch of its record, reads the execution home's lease first, as a
//!   transition commit does (`bundle-lease-fence`).
//!
//! A value over the part size is copied and purged with its parts
//! (`large-value-parts`): each part is a row of a page, and a run's parts go
//! after its history, last.
//!
//! [`purge_run`]: crate::RunRepository::purge_run

use anyhow::ensure;
use sqlx::Row;

use super::{
    run_value_parts::{self, OnConflict, RunValueKind, STATE_VALUE_KEY},
    *,
};
use crate::{
    BulkWritePhase, RunBulkWrite,
    dsql::value_parts::{self, Split},
    write_budget::{
        MAX_RESET_BATCH_BYTES, MAX_ROWS_PER_TRANSACTION, WriteBudget, WriteCost, pages,
    },
};

/// Attempts at one paged transaction before a serialization conflict fails
/// the write.
const TRANSACTION_ATTEMPTS: usize = 5;

/// One initial sweep and one retry before reporting a table that will not drain.
/// Recorded runs admit no new rows, so more retries would hide a purge defect.
pub(super) const PURGE_PASSES: usize = 2;

/// A refusal must stop the whole attempt, even if its hold subsequently clears.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum PurgePage {
    /// The record or a retention hold did not permit this page.
    Refused,
    /// Number of selected rows deleted, including zero for an empty table.
    Deleted(usize),
}

/// The final page either stops the attempt or requires more bounded work.
enum PurgeLastPage {
    Stopped,
    More,
    Remaining(&'static str),
}

/// One run-owned table a purge pages through, with the statements that select a
/// page's keys in order and delete the page by its last key. A key's columns are
/// selected as text, and the delete binds them in order and casts them back.
/// ORDER BY qualifies the source columns: a bare output name would bind to the
/// text cast and order integers lexically, unlike the typed delete predicate.
pub(super) struct PurgeTable {
    pub(super) table: &'static str,
    pub(super) select_page: &'static str,
    delete_page: &'static str,
}

/// The tables a purge empties, in order: history after every row derived from
/// it, then the parts of the run's values, last. `workflow_dispatch` and
/// `workflow_hot` go in the deletion's first transaction. Each page is selected in
/// its table's key order and deleted by its last key, so a page is exactly the
/// rows selected: nothing writes a row of a recorded run.
///
/// A batch's parts outlast every batch row of the run, so a history read that
/// finds a batch in its snapshot finds the batch's parts there too
/// (`large-value-parts`). The parts left without their row meanwhile, the
/// state's and those of batches already purged, are read by no one.
pub(super) const PURGE_TABLES: [PurgeTable; 8] = [
    PurgeTable {
        table: "outbound_upgrade_state_part",
        select_page: "SELECT generation::text,part_no::text FROM outbound_upgrade_state_part WHERE run_key = $1 ORDER BY outbound_upgrade_state_part.generation,outbound_upgrade_state_part.part_no LIMIT $2",
        delete_page: "DELETE FROM outbound_upgrade_state_part WHERE run_key = $1 AND (generation,part_no) <= ($2::uuid,$3::integer)",
    },
    PurgeTable {
        table: "run_operation",
        select_page: "SELECT kind::text,initiating_event_id::text FROM run_operation WHERE source_run_key = $1 ORDER BY run_operation.kind,run_operation.initiating_event_id LIMIT $2",
        delete_page: "DELETE FROM run_operation WHERE source_run_key = $1 AND (kind,initiating_event_id) <= ($2::smallint,$3::bigint)",
    },
    PurgeTable {
        table: "request_dedupe",
        select_page: "SELECT key::text FROM request_dedupe WHERE run_key = $1 ORDER BY request_dedupe.key LIMIT $2",
        delete_page: "DELETE FROM request_dedupe WHERE run_key = $1 AND key <= $2::uuid",
    },
    PurgeTable {
        table: "timer_bucket",
        select_page: "SELECT timer_id FROM timer_bucket WHERE run_key = $1 ORDER BY timer_bucket.timer_id LIMIT $2",
        delete_page: "DELETE FROM timer_bucket WHERE run_key = $1 AND timer_id <= $2",
    },
    PurgeTable {
        table: "activity_dispatch",
        select_page: "SELECT key::text FROM activity_dispatch WHERE run_key = $1 ORDER BY activity_dispatch.key LIMIT $2",
        delete_page: "DELETE FROM activity_dispatch WHERE run_key = $1 AND key <= $2::uuid",
    },
    PurgeTable {
        table: "dispatch_backlog",
        select_page: "SELECT key::text FROM dispatch_backlog WHERE run_key = $1 ORDER BY dispatch_backlog.key LIMIT $2",
        delete_page: "DELETE FROM dispatch_backlog WHERE run_key = $1 AND key <= $2::uuid",
    },
    PurgeTable {
        table: "history_batch",
        select_page: "SELECT first_event_id::text FROM history_batch WHERE run_key = $1 \
                      ORDER BY history_batch.first_event_id LIMIT $2",
        delete_page: "DELETE FROM history_batch WHERE run_key = $1 AND first_event_id <= $2::bigint",
    },
    PurgeTable {
        table: "run_value_part",
        select_page: "SELECT value_kind::text, value_key::text, part_no::text FROM run_value_part \
                      WHERE run_key = $1 ORDER BY run_value_part.value_kind,run_value_part.value_key,run_value_part.part_no LIMIT $2",
        delete_page: "DELETE FROM run_value_part WHERE run_key = $1 \
                      AND (value_kind, value_key, part_no) <= ($2::smallint, $3::bigint, $4::integer)",
    },
];

/// Delete the run's rows of `table` up to and including the key `last`, a row of
/// its select statement.
pub(super) async fn delete_through(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_key: RunKey,
    table: &PurgeTable,
    last: &sqlx::postgres::PgRow,
) -> Result<()> {
    let mut delete = sqlx::query(table.delete_page).bind(run_key.0);
    for column in 0..last.len() {
        delete = delete.bind(last.try_get::<String, _>(column)?);
    }
    delete.execute(&mut **tx).await?;
    Ok(())
}

/// Name a purge table that still holds a row of the run, read in the
/// transaction that would delete the record. That transaction reads the record
/// `FOR UPDATE`, so a concurrent purge either commits first or loses a
/// serialization conflict.
pub(super) async fn remaining_purge_table(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run_key: RunKey,
) -> Result<Option<&'static str>> {
    for table in &PURGE_TABLES {
        if sqlx::query(table.select_page)
            .bind(run_key.0)
            .bind(1i64)
            .fetch_optional(&mut **tx)
            .await?
            .is_some()
        {
            return Ok(Some(table.table));
        }
    }
    Ok(None)
}

pub(super) const SELECT_RECORD_FOR_UPDATE: &str =
    "SELECT phase FROM run_bulk_write WHERE run_key = $1 FOR UPDATE";

/// Run one transaction of a paged write, or a whole write that finds out for
/// itself how far it has come, again when DSQL refuses it with a serialization
/// conflict. The refused transaction has written nothing, and every write that
/// runs here is safe to repeat.
///
/// The tries are counted for what runs here: a page has them for itself, while
/// all the transactions of a whole write share them. After the last one DSQL's
/// refusal goes up as it is, and [`ConflictsExhausted`](crate::ConflictsExhausted)
/// recognizes it.
pub(in crate::dsql) async fn retry_on_conflict<T, F, Fut>(mut transaction: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let mut attempt = 1;
    loop {
        match transaction().await {
            Err(error)
                if attempt < TRANSACTION_ATTEMPTS && is_serialization_failure_error(&error) =>
            {
                attempt += 1;
            }
            result => return result,
        }
    }
}

/// One item a materialization copies before its final transaction.
pub(super) enum CopyItem<'a> {
    /// A history batch: its first and last event ids, encoded events and
    /// principals (NULL when no event has one, as `insert_history_batch` writes),
    /// each written in parts when it is over the part size.
    Batch {
        first_event_id: i64,
        last_event_id: i64,
        events_data: Vec<u8>,
        principals_data: Option<Vec<u8>>,
    },
    /// A timer row.
    Timer(&'a tokeira_kernel::TimerState),
    /// Complete derived row staged while the successor remains unpublished.
    Activity(crate::ActivityDispatchRow),
    /// A part after the first of the successor's state. The final transaction
    /// writes the state's row, with the first part and the count; until then no
    /// reader reads the part.
    StatePart { part_no: i32, data: &'a [u8] },
}

impl CopyItem<'_> {
    fn cost(&self) -> Result<WriteCost> {
        Ok(match self {
            // The batch's row, and a row for each part after the first of its
            // two values.
            Self::Batch {
                events_data,
                principals_data,
                ..
            } => WriteCost {
                rows: value_parts::parts_of(events_data.len())
                    + principals_data
                        .as_ref()
                        .map_or(0, |data| value_parts::parts_of(data.len()) - 1),
                bytes: events_data.len() + principals_data.as_ref().map_or(0, Vec::len),
            },
            Self::Timer(timer) => WriteCost::write(codec::encode_timer_state(timer)?.len()),
            Self::StatePart { data, .. } => WriteCost::write(data.len()),
            Self::Activity(row) => row.write_cost()?,
        })
    }
}

impl DsqlRunRepository {
    pub(super) async fn do_abandon_materialization(
        &self,
        run_key: RunKey,
        fence: &WriteFence,
    ) -> Result<()> {
        record_dsql_operation!(self, "abandon_materialization", None, {
            retry_on_conflict(|| async {
                let mut permit = self.director.acquire(DbClass::Commit).await?;
                let mut tx = permit.begin().await?;
                if let Some(lost) = Self::check_fence(&mut tx, fence, run_key).await? {
                    tx.rollback().await?;
                    return Err(lost.into());
                }
                // The update writes the record, which every transaction of the
                // materialization reads `FOR UPDATE`: once it commits, none of
                // them can commit a write after it.
                sqlx::query(
                    "UPDATE run_bulk_write SET phase = $2 WHERE run_key = $1 AND phase = $3 AND NOT EXISTS (SELECT 1 FROM run_preparation WHERE target_run_key = $1)",
                )
                .bind(run_key.0)
                .bind(BulkWritePhase::Purging.to_db_smallint())
                .bind(BulkWritePhase::Materializing.to_db_smallint())
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
                Ok(())
            })
            .await
        })
    }

    pub(super) async fn do_purge_run(&self, run_key: RunKey) -> Result<()> {
        // A purge runs from any node, so its own switch is unfenced.
        self.do_abandon_materialization(run_key, &WriteFence::Unfenced)
            .await?;
        record_dsql_operation!(self, "purge_run", None, {
            // A run without a record has mutable state, or is already purged;
            // either way it isn't this purge's to touch.
            let record = {
                let mut permit = self.director.acquire(DbClass::Commit).await?;
                sqlx::query_as::<_, (i16,)>("SELECT phase FROM run_bulk_write WHERE run_key = $1")
                    .bind(run_key.0)
                    .fetch_optional(permit.connection()?)
                    .await?
            };
            if record.is_none() {
                return Ok(());
            }
            let (parts, tables) = PURGE_TABLES
                .split_last()
                .expect("the purge has a last table");
            let mut pass = 1;
            loop {
                for table in tables {
                    loop {
                        match retry_on_conflict(|| {
                            self.purge_page(run_key, table, MAX_ROWS_PER_TRANSACTION - 2)
                        })
                        .await?
                        {
                            PurgePage::Refused => return Ok(()),
                            PurgePage::Deleted(rows) if rows == MAX_ROWS_PER_TRANSACTION - 2 => {}
                            PurgePage::Deleted(_) => break,
                        }
                    }
                }
                loop {
                    match retry_on_conflict(|| self.purge_last_page(run_key, parts)).await? {
                        PurgeLastPage::Stopped => return Ok(()),
                        PurgeLastPage::More => {}
                        PurgeLastPage::Remaining(table) => {
                            ensure!(
                                pass < PURGE_PASSES,
                                "purge of run {run_key:?} left rows in {table} after {pass} passes"
                            );
                            pass += 1;
                            break;
                        }
                    }
                }
            }
        })
    }

    /// Delete one page of `table`'s rows, distinguishing an empty page from a
    /// refusal that must end the entire purge attempt.
    pub(super) async fn purge_page(
        &self,
        run_key: RunKey,
        table: &PurgeTable,
        limit: usize,
    ) -> Result<PurgePage> {
        let mut permit = self.director.acquire(DbClass::Commit).await?;
        let mut tx = permit.begin().await?;
        if !ordinary_purge_valid(&mut tx, run_key).await? {
            tx.rollback().await?;
            #[cfg(all(test, feature = "dsql-integration"))]
            super::pause_point::reached(super::pause_point::PauseKey::PurgeRefused(run_key)).await;
            return Ok(PurgePage::Refused);
        }
        let keys = sqlx::query(table.select_page)
            .bind(run_key.0)
            .bind(i64::try_from(limit)?)
            .fetch_all(&mut *tx)
            .await?;
        let Some(last) = keys.last() else {
            tx.rollback().await?;
            return Ok(PurgePage::Deleted(0));
        };
        delete_through(&mut tx, run_key, table, last).await?;
        tx.commit().await?;
        tracing::debug!(
            table = table.table,
            rows = keys.len(),
            "purged a page of a run's rows"
        );
        metrics::record_dsql_rows_written("purge_run", keys.len() as u64);
        #[cfg(all(test, feature = "dsql-integration"))]
        super::pause_point::reached(super::pause_point::PauseKey::Purge(run_key)).await;
        Ok(PurgePage::Deleted(keys.len()))
    }

    /// Delete one page of the purge's last table, with the record when it is the
    /// last page and every purge table is empty in this transaction's snapshot.
    async fn purge_last_page(&self, run_key: RunKey, table: &PurgeTable) -> Result<PurgeLastPage> {
        // A page leaves one row of the budget for the record.
        let page = MAX_ROWS_PER_TRANSACTION - 5;
        let mut permit = self.director.acquire(DbClass::Commit).await?;
        let mut tx = permit.begin().await?;
        if !ordinary_purge_valid(&mut tx, run_key).await? {
            return Ok(PurgeLastPage::Stopped);
        }
        let keys = sqlx::query(table.select_page)
            .bind(run_key.0)
            .bind(i64::try_from(page + 1)?)
            .fetch_all(&mut *tx)
            .await?;
        let last = keys.len() <= page;
        let deleted = keys.len().min(page);
        if deleted > 0 {
            delete_through(&mut tx, run_key, table, &keys[deleted - 1]).await?;
        }
        if last {
            if let Some(remaining) = remaining_purge_table(&mut tx, run_key).await? {
                // Keep the last parts with the record until the earlier tables
                // are empty; this also preserves history/parts read ordering.
                tx.rollback().await?;
                return Ok(PurgeLastPage::Remaining(remaining));
            }
            sqlx::query("DELETE FROM run_preparation WHERE target_run_key=$1 AND phase=5")
                .bind(run_key.0)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM run_creation_claim WHERE run_key=$1")
                .bind(run_key.0)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM run_bulk_write WHERE run_key = $1")
                .bind(run_key.0)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        metrics::record_dsql_rows_written("purge_run", (deleted + 3 * usize::from(last)) as u64);
        #[cfg(all(test, feature = "dsql-integration"))]
        super::pause_point::reached(super::pause_point::PauseKey::Purge(run_key)).await;
        Ok(if last {
            PurgeLastPage::Stopped
        } else {
            PurgeLastPage::More
        })
    }

    pub(super) async fn do_list_run_bulk_writes(
        &self,
        shard_id: ShardId,
        after: Option<RunKey>,
        limit: usize,
    ) -> Result<Vec<RunBulkWrite>> {
        record_dsql_operation!(self, "list_run_bulk_writes", Some(shard_id), {
            let mut permit = self.director.acquire(DbClass::Read).await?;
            let shard = Self::shard_id_to_uuid(shard_id);
            let limit = i64::try_from(limit)?;
            let rows = match after {
                Some(after) => {
                    sqlx::query_as::<_, (Uuid, i16)>(
                        "SELECT run_key, phase FROM run_bulk_write
                         WHERE shard_id = $1 AND run_key > $2 ORDER BY run_key LIMIT $3",
                    )
                    .bind(shard)
                    .bind(after.0)
                    .bind(limit)
                    .fetch_all(permit.connection()?)
                    .await?
                }
                None => {
                    sqlx::query_as::<_, (Uuid, i16)>(
                        "SELECT run_key, phase FROM run_bulk_write
                         WHERE shard_id = $1 ORDER BY run_key LIMIT $2",
                    )
                    .bind(shard)
                    .bind(limit)
                    .fetch_all(permit.connection()?)
                    .await?
                }
            };
            metrics::record_dsql_rows_read("list_run_bulk_writes", rows.len());
            rows.into_iter()
                .map(|(run_key, phase)| {
                    Ok(RunBulkWrite {
                        run_key: RunKey(run_key),
                        shard_id,
                        phase: BulkWritePhase::from_db_smallint(phase)?,
                    })
                })
                .collect()
        })
    }

    #[instrument(name = "dsql.materialize_reset_successor", skip(self), fields(base_run_key = %base_run_key.0, fork_event_id, successor_run_id = %successor_run_id.0))]
    pub(super) async fn do_materialize_reset_successor(
        &self,
        base_run_key: RunKey,
        fork_event_id: i64,
        successor_run_id: RunId,
        expected_current: Option<RunKey>,
        fence: WriteFence,
    ) -> Result<()> {
        record_dsql_operation!(
            self,
            "materialize_reset_successor",
            Some(self.shard_for_run_key(base_run_key)),
            {
                let (base_state, copied_events, copied_principals) =
                    self.read_reset_base(base_run_key, fork_event_id).await?;
                let successor_run_key = RunKey::derive(
                    base_state.namespace_id,
                    &base_state.workflow_id,
                    successor_run_id,
                );
                let replay_ctx = ReplayContext {
                    run_key: successor_run_key,
                    namespace_id: base_state.namespace_id,
                    workflow_id: base_state.workflow_id.clone(),
                    run_id: successor_run_id,
                    deployment: base_state.deployment.clone(),
                    build_id: base_state.build_id.clone(),
                    parent_run_key: base_state.parent_run_key,
                    parent_workflow_id: base_state.parent_workflow_id.clone(),
                    first_run_started_at: base_state.first_run_started_at,
                };
                let mut successor_state = BasicKernel
                    .replay_history_prefix(replay_ctx, &copied_events)
                    .map_err(anyhow::Error::from)?;
                // Parity with the memory store's materialization: the reset run
                // inherits the chain origin, and its run/execution-timeout
                // windows restart at reset time (v1.32.0
                // `RefreshExpirationTimeoutTask`, mutable_state_impl.go:9081 —
                // the replayed prefix's original timestamps must not leave the
                // successor born expired).
                successor_state.original_execution_run_id = base_state
                    .original_execution_run_id
                    .or(Some(base_state.run_id));
                let materialized_at = time::OffsetDateTime::now_utc();
                successor_state.started_at = materialized_at;
                successor_state.first_run_started_at = Some(materialized_at);
                // Reset must use the same placement as a regular commit: its
                // timers, dispatch row and record live at the execution home.
                let successor_shard = tokeira_types::execution_home_bundle(
                    successor_state.namespace_id.0.as_bytes(),
                    successor_state.workflow_id.0.as_bytes(),
                    self.shard_count,
                );
                fence.ensure_home(successor_shard)?;

                // The copied history in batches DSQL can store. Its History
                // Size is the sum of their encoded sizes, as for any run
                // (`continue-as-new-advice` Requirement 1.6).
                let mut items = Vec::new();
                let mut history_size = 0i64;
                for batch in codec::reset_history_batches(
                    &copied_events,
                    &copied_principals,
                    MAX_RESET_BATCH_BYTES,
                )? {
                    let events = &copied_events[batch.clone()];
                    let principals = &copied_principals[batch];
                    let events_data = codec::encode_history_events(events)?;
                    history_size = history_size
                        .saturating_add(i64::try_from(events_data.len()).unwrap_or(i64::MAX));
                    items.push(CopyItem::Batch {
                        first_event_id: events.first().map_or(0, |event| event.event_id),
                        last_event_id: events.last().map_or(0, |event| event.event_id),
                        events_data,
                        principals_data: principals
                            .iter()
                            .any(Option::is_some)
                            .then(|| codec::encode_history_principals(principals))
                            .transpose()?,
                    });
                }
                items.extend(successor_state.timers.values().map(CopyItem::Timer));
                items.extend(
                    crate::derive_activity_dispatch(&successor_state, successor_shard)?
                        .into_values()
                        .map(CopyItem::Activity),
                );
                // A state over the part size has its other parts copied ahead of
                // its row, which the final transaction writes, so that one stays
                // as small as a whole state's.
                let state_data = codec::encode_workflow_state(&successor_state)?;
                let state = value_parts::split(&state_data);
                items.extend(
                    state
                        .numbered()
                        .map(|(part_no, data)| CopyItem::StatePart { part_no, data }),
                );
                let costs = items
                    .iter()
                    .map(CopyItem::cost)
                    .collect::<Result<Vec<_>>>()?;

                retry_on_conflict(|| {
                    self.record_materialization(successor_run_key, successor_shard, &fence)
                })
                .await?;
                while retry_on_conflict(|| {
                    self.clear_materialization_activity_page(successor_run_key, &fence)
                })
                .await?
                {}
                for page in pages(&costs, WriteBudget::TRANSACTION) {
                    let page_items = &items[page];
                    retry_on_conflict(|| {
                        self.copy_materialization_page(
                            successor_run_key,
                            successor_shard,
                            successor_state.transition_seq,
                            page_items,
                            &fence,
                        )
                    })
                    .await?;
                }
                retry_on_conflict(|| {
                    self.finish_materialization(
                        successor_run_key,
                        successor_shard,
                        &successor_state,
                        &state,
                        history_size,
                        expected_current,
                        &fence,
                    )
                })
                .await
            }
        )
    }

    /// The base's state and its history before `fork_event_id`, with
    /// principals, read in one read transaction, which joins the values stored
    /// in parts.
    async fn read_reset_base(
        &self,
        base_run_key: RunKey,
        fork_event_id: i64,
    ) -> Result<(
        WorkflowState,
        Vec<HistoryEvent>,
        Vec<Option<tokeira_types::EventPrincipal>>,
    )> {
        // The commit class, as for every step of this write operation.
        let mut permit = self.director.acquire(DbClass::Commit).await?;
        let mut tx = permit.begin().await?;
        let base_row = sqlx::query_as::<_, (Vec<u8>, Option<i32>)>(
            "SELECT state_data, state_parts FROM workflow_hot WHERE run_key = $1",
        )
        .bind(base_run_key.0)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((first, parts)) = base_row else {
            tx.rollback().await?;
            bail!("base run not found: {:?}", base_run_key);
        };
        let base_state_data =
            run_value_parts::join_state(&mut tx, base_run_key, first, parts).await?;
        let base_state = codec::decode_workflow_state(base_run_key, &base_state_data)?;
        let history_rows = sqlx::query_as(super::load::READ_ALL_HISTORY_BATCHES_SQL)
            .bind(base_run_key.0)
            .fetch_all(&mut *tx)
            .await?;
        let history_rows =
            run_value_parts::join_batches(&mut tx, base_run_key, history_rows).await?;
        tx.commit().await?;

        // Reset materialization copies only the committed prefix BEFORE the
        // fork event: the fork is the WFT-FINISH event being reset, and v1.32.0
        // rebuilds mutable state to `WorkflowTaskFinishEventId - 1`
        // (`baseRebuildLastEventID`, resetworkflow/api.go:137 @ v1.32.0).
        // Replay then derives the successor state — ending with the reset WFT
        // still started, ready for the ResetWorkflow failure — avoiding a second
        // source of truth for reset snapshots.
        let mut events = Vec::new();
        let mut principals = Vec::new();
        for batch in history_rows {
            for attributed in super::load::decode_attributed_history_batch(
                base_run_key,
                &batch.events_data,
                batch.principals_data.as_deref(),
            )? {
                if attributed.event.event_id == fork_event_id {
                    codec::ensure_contiguous_prefix(base_run_key, &events)?;
                    return Ok((base_state, events, principals));
                }
                events.push(attributed.event);
                principals.push(attributed.principal);
            }
        }
        bail!(
            "fork_event_id {} outside committed history for {:?}",
            fork_event_id,
            base_run_key
        )
    }

    /// Record that the successor is being materialized, while it has no
    /// mutable state.
    pub(super) async fn record_materialization(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        fence: &WriteFence,
    ) -> Result<()> {
        let mut permit = self.director.acquire(DbClass::Commit).await?;
        let mut tx = permit.begin().await?;
        if let Some(lost) = Self::check_fence(&mut tx, fence, run_key).await? {
            tx.rollback().await?;
            return Err(lost.into());
        }
        super::preparation::claim_creation(&mut tx, run_key, run_key.0).await?;
        let existing = sqlx::query(load::PROBE_HOT_RUN)
            .bind(run_key.0)
            .fetch_optional(&mut *tx)
            .await?;
        if existing.is_some() {
            tx.rollback().await?;
            bail!("successor run already exists: {run_key:?}");
        }
        // A plain insert: a record already present belongs to another attempt
        // for the same successor, which this one must not take over.
        sqlx::query(
            "INSERT INTO run_bulk_write (run_key, shard_id, phase, created_at)
             VALUES ($1, $2, $3, now())",
        )
        .bind(run_key.0)
        .bind(Self::shard_id_to_uuid(shard_id))
        .bind(BulkWritePhase::Materializing.to_db_smallint())
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Fail unless the run's record still says it is being materialized. The
    /// read is `FOR UPDATE`, which is what fences this transaction against a
    /// switch of the record to purging.
    async fn ensure_materializing(
        tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        run_key: RunKey,
    ) -> Result<()> {
        let phase = sqlx::query_as::<_, (i16,)>(SELECT_RECORD_FOR_UPDATE)
            .bind(run_key.0)
            .fetch_optional(&mut **tx)
            .await?;
        match phase
            .map(|(phase,)| BulkWritePhase::from_db_smallint(phase))
            .transpose()?
        {
            Some(BulkWritePhase::Materializing) => Ok(()),
            _ => bail!("the materialization of {run_key:?} was abandoned"),
        }
    }

    async fn clear_materialization_activity_page(
        &self,
        run: RunKey,
        fence: &WriteFence,
    ) -> Result<bool> {
        let mut permit = self.director.acquire(DbClass::Commit).await?;
        let mut tx = permit.begin().await?;
        if let Some(lost) = Self::check_fence(&mut tx, fence, run).await? {
            tx.rollback().await?;
            return Err(lost.into());
        }
        Self::ensure_materializing(&mut tx, run).await?;
        // The target has no hot state and its materialization guard excludes
        // writers. Raw run binding prevents cleanup of another hash slot; the
        // fixed key page keeps orphan cleanup out of final publication's budget.
        let keys: Vec<(Uuid,)> = sqlx::query_as(
            "SELECT key FROM activity_dispatch WHERE run_key=$1 ORDER BY key LIMIT 64",
        )
        .bind(run.0)
        .fetch_all(&mut *tx)
        .await?;
        for (key,) in &keys {
            sqlx::query("DELETE FROM activity_dispatch WHERE key=$1 AND run_key=$2")
                .bind(key)
                .bind(run.0)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(!keys.is_empty())
    }

    pub(super) async fn copy_materialization_page(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        transition_seq: TransitionSeq,
        items: &[CopyItem<'_>],
        fence: &WriteFence,
    ) -> Result<()> {
        #[cfg(all(test, feature = "dsql-integration"))]
        super::pause_point::reached(super::pause_point::PauseKey::Page(run_key)).await;
        let mut permit = self.director.acquire(DbClass::Commit).await?;
        let mut tx = permit.begin().await?;
        let mut written = Written::default();
        if let Some(lost) = Self::check_fence(&mut tx, fence, run_key).await? {
            tx.rollback().await?;
            return Err(lost.into());
        }
        Self::ensure_materializing(&mut tx, run_key).await?;
        for item in items {
            match item {
                CopyItem::Batch {
                    first_event_id,
                    last_event_id,
                    events_data,
                    principals_data,
                } => {
                    // Keeping what is there makes a repeated page a no-op: a
                    // batch's bytes, and so its parts, are a function of the
                    // copied events alone.
                    commit::write_history_batch(
                        &mut tx,
                        run_key,
                        *first_event_id,
                        *last_event_id,
                        transition_seq,
                        events_data,
                        principals_data.as_deref(),
                        OnConflict::Keep,
                    )
                    .await?;
                }
                CopyItem::Activity(row) => {
                    super::activity_dispatch::upsert(&mut tx, &mut written, row).await?;
                }
                CopyItem::Timer(timer) => {
                    commit::upsert_timer(&mut tx, run_key, shard_id, timer).await?;
                }
                // The state is encoded once per materialization, so a repeated
                // page writes the same part.
                CopyItem::StatePart { part_no, data } => {
                    run_value_parts::write_part(
                        &mut tx,
                        run_key,
                        RunValueKind::State,
                        STATE_VALUE_KEY,
                        *part_no,
                        data,
                        OnConflict::Keep,
                    )
                    .await?;
                }
            }
        }
        commit_and_tell(tx, &self.wakes, written).await?;
        Ok(())
    }

    async fn finish_materialization(
        &self,
        run_key: RunKey,
        shard_id: ShardId,
        state: &WorkflowState,
        state_data: &Split<'_>,
        history_size: i64,
        expected_current: Option<RunKey>,
        fence: &WriteFence,
    ) -> Result<()> {
        let mut permit = self.director.acquire(DbClass::Commit).await?;
        let mut tx = permit.begin().await?;
        if let Some(lost) = Self::check_fence(&mut tx, fence, run_key).await? {
            tx.rollback().await?;
            return Err(lost.into());
        }
        Self::ensure_materializing(&mut tx, run_key).await?;
        // v1.32.0 moves the current pointer to a reset's run only while the
        // pointer names the run its reset updates
        // (`assertRunIDAndUpdateCurrentExecution`,
        // common/persistence/sql/execution_util.go:966-1010 @ v1.32.0). Here
        // that is the run the pointer named when the reset was admitted: a start
        // that landed since keeps the pointer, and the materialization fails.
        let current = sqlx::query_as::<_, (Uuid,)>(
            "SELECT run_key FROM current_execution WHERE key = $1 FOR UPDATE",
        )
        .bind(Self::current_execution_key(
            state.namespace_id,
            &state.workflow_id,
        ))
        .fetch_optional(&mut *tx)
        .await?
        .map(|(run_key,)| RunKey(run_key));
        if current != expected_current {
            tx.rollback().await?;
            bail!(
                "the current run of workflow {:?} changed while its reset was materialized: \
                 expected {expected_current:?}, found {current:?}",
                state.workflow_id
            );
        }
        // The record stays unknown: the copy pages staged this run's activity
        // rows outside any commit, so its first commit must read them
        // (`dsql-derived-row-record` Requirement 3.2).
        commit::insert_workflow_hot(
            &mut tx,
            run_key,
            shard_id,
            state,
            state_data,
            history_size,
            None,
        )
        .await?;
        let mut written = Written::default();
        super::workflow_dispatch::maintain(&mut tx, &mut written, state, shard_id).await?;
        // Bounded cleanup and staging wrote exactly the desired activity set
        // under this same bulk-write guard. No activity fanout belongs in the
        // final visibility transaction, even for a reset with thousands of slots.
        commit::upsert_current_execution_start(&mut tx, run_key, state).await?;
        sqlx::query("DELETE FROM run_bulk_write WHERE run_key = $1")
            .bind(run_key.0)
            .execute(&mut *tx)
            .await?;
        commit_and_tell(tx, &self.wakes, written).await?;
        Ok(())
    }
}

/// A visible run or a preparation before reconciliation still owns its rows.
pub(super) const PURGE_PROTECTED: &str =
    "SELECT (SELECT transition_seq FROM workflow_hot WHERE run_key = $1) IS NOT NULL
         OR EXISTS (SELECT 1 FROM run_preparation WHERE target_run_key = $1 AND phase <> 5)";

/// Logical deletion cancels ordinary source operations. Live operations
/// still pin target proof, and open children pin every reset ancestor in
/// their parent's workflow until their terminal intent takes over.
/// The non-null sequence proves the source exists without allowing a
/// key-only join to scan a secondary index for all sources.
pub(super) const PURGE_TARGET_PINNED: &str =
    "SELECT EXISTS (SELECT 1 FROM run_operation
                    WHERE target_namespace = $1 AND target_workflow_id = $2
                      AND (SELECT transition_seq FROM workflow_hot WHERE run_key = run_operation.source_run_key) IS NOT NULL)
         OR EXISTS (SELECT 1 FROM run_intent WHERE target_namespace = $1 AND target_workflow_id = $2)
         OR EXISTS (SELECT 1 FROM outbound_parent_reference WHERE parent_namespace_id = $1 AND parent_workflow_id = $2)";

// Every purge page joins the visibility guard's OCC domain. In particular, a
// purger paused before an earlier generation finished cannot delete a new one.
async fn ordinary_purge_valid(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    run: RunKey,
) -> Result<bool> {
    let phase = sqlx::query_as::<_, (i16,)>(SELECT_RECORD_FOR_UPDATE)
        .bind(run.0)
        .fetch_optional(&mut **tx)
        .await?;
    if phase != Some((BulkWritePhase::Purging.to_db_smallint(),)) {
        return Ok(false);
    }
    let protected: bool = sqlx::query_scalar(PURGE_PROTECTED)
        .bind(run.0)
        .fetch_one(&mut **tx)
        .await?;
    if protected {
        return Ok(false);
    }
    let (source_pinned,) = sqlx::query_as::<_, (bool,)>(
        "SELECT EXISTS(SELECT 1 FROM run_intent WHERE source_run_key=$1)",
    )
    .bind(run.0)
    .fetch_one(&mut **tx)
    .await?;
    if source_pinned {
        return Ok(false);
    }
    let identity = sqlx::query_as::<_, (Uuid, String)>(
        "SELECT namespace_id,workflow_id FROM outbound_retained_run WHERE run_key=$1 FOR UPDATE",
    )
    .bind(run.0)
    .fetch_optional(&mut **tx)
    .await?;
    if let Some((namespace, workflow)) = identity {
        let pinned: bool = sqlx::query_scalar(PURGE_TARGET_PINNED)
            .bind(namespace)
            .bind(workflow)
            .fetch_one(&mut **tx)
            .await?;
        if pinned {
            return Ok(false);
        }
        sqlx::query("DELETE FROM outbound_retained_run WHERE run_key=$1")
            .bind(run.0)
            .execute(&mut **tx)
            .await?;
    }
    sqlx::query("DELETE FROM outbound_parent_reference WHERE child_run_key=$1")
        .bind(run.0)
        .execute(&mut **tx)
        .await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::{CopyItem, PURGE_TABLES};
    use crate::{dsql::value_parts::PART_BYTES, write_budget::WriteCost};

    #[test]
    fn a_copied_value_costs_a_row_for_each_of_its_parts() {
        let batch = CopyItem::Batch {
            first_event_id: 1,
            last_event_id: 1,
            events_data: vec![0; 2 * PART_BYTES + 1],
            principals_data: Some(vec![0; PART_BYTES + 1]),
        };
        assert_eq!(
            batch.cost().expect("cost"),
            WriteCost {
                rows: 3 + 1,
                bytes: 3 * PART_BYTES + 2,
            }
        );
        let whole = CopyItem::Batch {
            first_event_id: 1,
            last_event_id: 1,
            events_data: vec![0; PART_BYTES],
            principals_data: Some(vec![0; 16]),
        };
        assert_eq!(
            whole.cost().expect("cost"),
            WriteCost::write(PART_BYTES + 16)
        );
        let part = CopyItem::StatePart {
            part_no: 1,
            data: &[0; 16],
        };
        assert_eq!(part.cost().expect("cost"), WriteCost::write(16));
    }

    #[test]
    fn purge_pages_sort_by_typed_source_columns() {
        for table in &PURGE_TABLES {
            let (select, tail) = table.select_page.split_once(" FROM ").unwrap();
            let (_, order) = tail.split_once(" ORDER BY ").unwrap();
            let (order, _) = order.split_once(" LIMIT ").unwrap();
            let columns = select
                .strip_prefix("SELECT ")
                .unwrap()
                .split(',')
                .map(|column| {
                    column
                        .trim()
                        .strip_suffix("::text")
                        .unwrap_or(column.trim())
                });
            let expected = columns
                .map(|column| format!("{}.{column}", table.table))
                .collect::<Vec<_>>();
            let actual = order.split(',').map(str::trim).collect::<Vec<_>>();
            assert_eq!(
                actual, expected,
                "{} must sort the source keys, never their text output names",
                table.table
            );
        }
    }

    #[test]
    fn the_purge_covers_every_run_owned_table_with_history_then_the_parts_last() {
        let tables = PURGE_TABLES
            .iter()
            .map(|table| table.table)
            .collect::<Vec<_>>();
        assert_eq!(
            tables,
            [
                "outbound_upgrade_state_part",
                "run_operation",
                "request_dedupe",
                "timer_bucket",
                "activity_dispatch",
                "dispatch_backlog",
                "history_batch",
                "run_value_part",
            ]
        );
        for table in &PURGE_TABLES {
            let run_column = if table.table == "run_operation" {
                "source_run_key"
            } else {
                "run_key"
            };
            assert!(
                table
                    .select_page
                    .contains(&format!("FROM {} WHERE {run_column} = $1", table.table))
            );
            assert!(table.delete_page.starts_with(&format!(
                "DELETE FROM {} WHERE {run_column} = $1",
                table.table
            )));
        }
    }
}
