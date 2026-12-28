//! DSQL-backed visibility store and projection sink.
//!
//! This implementation lives in the projection crate because the projection crate
//! owns the `ProjectionSink` and `VisibilityStore` traits. Storage provides the
//! DSQL connection foundation and codecs; projection owns how semantic projection
//! ops become visibility rows.

use std::{
    collections::{BTreeSet, HashMap},
    sync::{Arc, LazyLock},
    time::Instant,
};
use tokeira_storage::dsql::in_operation;

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use sqlx::{
    AssertSqlSafe, PgConnection, Postgres, Row,
    postgres::{PgArguments, PgRow},
    query::Query,
};
use tokeira_storage::{
    ConnectionDirector, DbClass, ProjectionRecord,
    dsql::{DsqlConnectionDirector, DsqlPermit, codec, value_parts},
    metrics as storage_metrics,
};
use tokeira_types::{
    ArchetypeId, ExecutionStatus, Memo, NamespaceId, RunKey, SearchAttrValue, SearchAttributes,
    TransitionSeq, VisibilityLifecycleState, dsql_spread_uuid,
};
use tracing::warn;
use uuid::Uuid;

use crate::{
    ApplyOutcome, ProjectionSink, VisibilityStore, metrics as projection_metrics,
    rollup::{ROLLUP_STRIPES, compute_rollup_deltas, stripe_for},
    types::{
        AttrDescriptor, AttrId, CompareOp, CompiledFilter, CountResult, ExecutionRow, FieldRef,
        FilterExpr, FilterValue, GroupByField, ListResult, NAMESPACE_DIVISION, PageBounds,
        PageToken, RollupCounter, RollupDelta, RollupDimension, SearchAttrType, SortOrder,
        SystemField, projected_value, search_attr_type_of, text_search_tokens,
        visibility_version_is_newer, workflow_status_from_keyword,
    },
};

/// Faults the live tests inject into an apply. Each is armed for one namespace or
/// run, and fires once.
#[cfg(all(test, feature = "dsql-integration"))]
mod apply_faults {
    use std::sync::Mutex;

    use anyhow::{Result, bail};
    use tokeira_types::{NamespaceId, RunKey};

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub(super) enum Fault {
        /// A rollup counter upsert fails, as when its write conflicts outlast the retries.
        RollupUpsert(NamespaceId),
        /// The read of a run's stored visibility row fails.
        StoredRowRead(RunKey),
        /// A batch of a staged apply's cells fails, as when the node stops mid-apply.
        CellBatch(RunKey),
    }

    static ARMED: Mutex<Vec<Fault>> = Mutex::new(Vec::new());

    pub(super) fn arm(fault: Fault) {
        ARMED.lock().expect("fault lock poisoned").push(fault);
    }

    pub(super) fn fire(fault: Fault) -> Result<()> {
        let mut armed = ARMED.lock().expect("fault lock poisoned");
        if let Some(index) = armed.iter().position(|candidate| *candidate == fault) {
            armed.remove(index);
            bail!("injected fault: {fault:?}");
        }
        Ok(())
    }
}

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_passes_tests.rs"]
mod passes_tests;

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_bounded_apply_tests.rs"]
mod bounded_apply_tests;

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_rebuild_tests.rs"]
mod rebuild_tests;

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_memo_read_pause.rs"]
mod memo_read_pause;

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_large_value_tests.rs"]
mod large_value_tests;

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_read_conflict_tests.rs"]
mod read_conflict_tests;

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_transaction_start_tests.rs"]
mod transaction_start_tests;

#[cfg(all(test, feature = "dsql-integration"))]
#[path = "dsql_division_tests.rs"]
mod division_tests;

#[cfg(test)]
#[path = "dsql_class_tests.rs"]
mod class_tests;

#[path = "dsql_memo_parts.rs"]
mod memo_parts;

#[path = "dsql_attributes.rs"]
mod attributes;
#[path = "dsql_rebuild.rs"]
mod rebuild;
#[path = "dsql_text_match.rs"]
mod text_match;
#[cfg(test)]
#[path = "dsql_text_match_tests.rs"]
mod text_match_tests;
#[path = "dsql_unresolved.rs"]
mod unresolved;
#[path = "dsql_upgrade.rs"]
mod upgrade;
#[path = "dsql_visibility_pass.rs"]
mod visibility_pass;
#[path = "dsql_visibility_pass_supervisor.rs"]
mod visibility_pass_supervisor;
pub use rebuild::VisibilityPass;
pub use unresolved::{
    RepairedRun, UnresolvedRun, VisibilityRepair, VisibilityRepairAction, VisibilityStatus,
};
pub use visibility_pass::{
    ActivityTextSource, UndecodableActivity, VisibilityPassCounts, VisibilityPassOutcome,
    VisibilityPassReport,
};
pub use visibility_pass_supervisor::supervise_visibility_pass;

use attributes::{
    ATTR_CELL_TABLE, ApplyPlan, ApplyRows, ImageAttributes, ImageCell, TRANSACTION_ROW_BUDGET,
    Version, cell_batches, count_below, delete_cells_below, delete_unresolved, delete_values_below,
    insert_cells, insert_values, retry_conflicts,
};
use text_match::{TextMatch, TextSwitch, WordTest};

/// The visibility rows of a DSQL cluster, in one of two forms that differ only in the
/// connections they ask for.
///
/// A client waits for what the *clients' store* does, so it reads in the `read` class and
/// writes in `commit`: the lists and counts, the look-ups of search attributes, an
/// activity's row, a deleted run's tombstone. No client waits for the *writer's store*,
/// which the projectors, the repair scan and the visibility pass hold, so everything it
/// does takes `projection`. A caller chooses by the form it is given, never by an argument.
#[derive(Clone, Debug)]
pub struct DsqlVisibilityStore {
    director: Arc<DsqlConnectionDirector>,
    /// Shared by both forms and every clone, so that one completed marker changes them all
    /// over and is never read again.
    text_switch: Arc<TextSwitch>,
    /// The class of what this form reads.
    reads: DbClass,
    /// The class of what this form writes.
    writes: DbClass,
    /// One lock per rollup stripe, shared by the clones of this form.
    ///
    /// A run's counters are in its stripe, and two applies that write one counter row at
    /// once fail each other with a write conflict. So an apply takes three things, always
    /// in this order:
    ///
    /// 1. its own form's lock for the stripe, which it keeps while it retries;
    /// 2. a connection;
    /// 3. the stripe's lock in `shared_stripes`, which both forms take.
    ///
    /// Only then does it open its transaction: one opened before it held the shared lock
    /// could read the counters as they were before the other form's commit, and would then
    /// conflict with it.
    ///
    /// The shared lock comes after the connection because the forms wait in different
    /// lines. If the writer took it and then waited for its turn at a connection, a client's
    /// delete of a run in the same stripe would wait out that turn too. As it is, whoever
    /// holds the shared lock has all it needs, so a client waits there for one
    /// transaction at most. This form's own lock comes first so that the transactions that
    /// count in one stripe queue without a connection each: at most one of them holds one,
    /// or waits for one. What else an apply does takes its connections outside this lock:
    /// the look-ups of search attributes, the batches of cells, the clean-up.
    ///
    /// Nothing that holds a connection or a shared lock ever waits for a lock of a form's
    /// own, so the order cannot turn into a circle. After a write conflict an apply gives
    /// back the shared lock and the connection before it pauses.
    stripes: Stripes,
    /// The locks that both forms take, in the order `stripes` gives.
    shared_stripes: Stripes,
}

type Stripes = Arc<[tokio::sync::Mutex<()>; ROLLUP_STRIPES as usize]>;

fn unlocked_stripes() -> Stripes {
    Arc::new(std::array::from_fn(|_| tokio::sync::Mutex::new(())))
}

/// The lock of `run_key`'s stripe, once it is free.
async fn lock_stripe(
    stripes: &Stripes,
    run_key: RunKey,
) -> Result<tokio::sync::MutexGuard<'_, ()>> {
    Ok(stripes[usize::try_from(stripe_for(run_key))?].lock().await)
}

// Read the marker before opening the page snapshot so a finished pass
// covers every row in it. Both reads borrow the same permit, and a conflict
// anywhere starts a fresh page within the same budget.
async fn read_with_text<T, M, Q>(
    switch: &TextSwitch,
    filter: &CompiledFilter,
    marker: impl Fn() -> M,
    query: impl Fn(TextMatch) -> Q,
) -> Result<T>
where
    M: std::future::Future<Output = Result<bool>>,
    Q: std::future::Future<Output = Result<T>>,
{
    retry_conflicts(Some(READ_ATTEMPTS), || async {
        let text = switch.choose(filter, marker()).await?;
        query(text).await
    })
    .await
}

impl DsqlVisibilityStore {
    /// The clients' store.
    pub fn new(director: Arc<DsqlConnectionDirector>) -> Self {
        Self {
            director,
            text_switch: Arc::default(),
            reads: DbClass::Read,
            writes: DbClass::Commit,
            stripes: unlocked_stripes(),
            shared_stripes: unlocked_stripes(),
        }
    }

    /// The writer's store over the same rows. Take it once and clone it: the clones share
    /// their stripes' locks, so that their transactions that count in one stripe take turns
    /// at one connection.
    pub fn writer(&self) -> Self {
        Self {
            director: Arc::clone(&self.director),
            text_switch: Arc::clone(&self.text_switch),
            reads: DbClass::Projection,
            writes: DbClass::Projection,
            stripes: unlocked_stripes(),
            shared_stripes: Arc::clone(&self.shared_stripes),
        }
    }

    /// A connection for something this form reads.
    async fn reading(&self) -> Result<DsqlPermit> {
        self.director.acquire(self.reads).await
    }

    /// The connection for all tries of one read with
    /// `retry_conflicts(Some(READ_ATTEMPTS), …)`.
    ///
    /// DSQL refuses a session's first statement after a schema change, a plain
    /// SELECT included. The same session has the new catalog at its next statement,
    /// while another connection may not have met the change yet, so a read keeps its
    /// connection. The lock never waits: the tries follow each other, and it only
    /// lets each of them borrow the permit.
    async fn reading_again(&self) -> Result<tokio::sync::Mutex<DsqlPermit>> {
        Ok(tokio::sync::Mutex::new(self.reading().await?))
    }

    /// A connection for something this form writes.
    async fn writing(&self) -> Result<DsqlPermit> {
        self.director.acquire(self.writes).await
    }

    /// The connection for all tries of one change that is safe to repeat, kept for
    /// the reason that `reading_again` gives.
    async fn writing_again(&self) -> Result<tokio::sync::Mutex<DsqlPermit>> {
        Ok(tokio::sync::Mutex::new(self.writing().await?))
    }

    async fn image_definitions(
        &self,
        namespace_id: NamespaceId,
        attributes: &SearchAttributes,
    ) -> Result<HashMap<String, AttrDescriptor>> {
        if attributes.0.is_empty() {
            return Ok(HashMap::new());
        }
        let names: Vec<_> = attributes.0.keys().map(String::as_str).collect();
        let mut permit = self.reading().await?;
        let rows = sqlx::query(
            "SELECT attr_name, attr_id, attr_type FROM sa_registry WHERE namespace_id = $1 AND attr_name = ANY($2)",
        )
        .bind(namespace_id.0)
        .bind(names)
        .fetch_all(permit.connection()?)
        .await?;
        rows.into_iter()
            .map(|row| Ok((row.try_get("attr_name")?, row_to_attr_descriptor(row)?)))
            .collect()
    }

    fn is_occ_conflict(error: &anyhow::Error) -> bool {
        error
            .chain()
            .find_map(|cause| cause.downcast_ref::<sqlx::Error>())
            .is_some_and(|error| {
                matches!(
                    error,
                    sqlx::Error::Database(database_error)
                        if matches!(database_error.code().as_deref(), Some("OC000" | "40001"))
                )
            })
    }

    fn retry_delay(attempt: u32) -> tokio::time::Duration {
        let jitter = u64::from(attempt.wrapping_mul(17) % 50);
        tokio::time::Duration::from_millis(10 * u64::from(attempt) + jitter)
    }

    async fn accumulate_rollup_striped(&self, entries: &[RollupDelta]) -> Result<()> {
        for entry in entries {
            let mut attempts = 0u32;
            loop {
                let mut permit = self.writing().await?;
                let result = match permit.connection() {
                    Ok(connection) => upsert_rollup_row(connection, entry).await,
                    Err(error) => Err(error),
                };
                drop(permit);

                match result {
                    Ok(()) => {
                        if attempts > 0 {
                            storage_metrics::record_dsql_retry(
                                tokeira_observability::StorageOperationLabel::AccumulateRollup,
                                tokeira_observability::RetryOutcomeLabel::Success,
                            );
                        }
                        break;
                    }
                    Err(error) if Self::is_occ_conflict(&error) && attempts < 5 => {
                        attempts += 1;
                        storage_metrics::record_dsql_occ_conflict(
                            tokeira_observability::StorageOperationLabel::AccumulateRollup,
                        );
                        tokio::time::sleep(Self::retry_delay(attempts)).await;
                    }
                    Err(error) if Self::is_occ_conflict(&error) => {
                        storage_metrics::record_dsql_retry(
                            tokeira_observability::StorageOperationLabel::AccumulateRollup,
                            tokeira_observability::RetryOutcomeLabel::Exhausted,
                        );
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Ok(())
    }

    /// Apply a deletion tombstone. It keeps only its version fence: the deleted
    /// context carries no search attributes, so the apply clears the run's index rows,
    /// and filtered queries stop seeing the deleted execution.
    async fn apply_tombstone(
        &self,
        tombstone: &ProjectionRecord,
        partition_id: u32,
    ) -> Result<ApplyOutcome> {
        if tombstone.context.lifecycle_state != VisibilityLifecycleState::Deleted {
            bail!("visibility deletion requires a Deleted projection record");
        }
        let row = ExecutionRow::from_projection_record(tombstone);
        self.apply_row(tombstone, &row, &[], partition_id).await
    }

    /// Apply one image (`projection-passes` criterion 2.8, `bounded-visibility-apply`).
    ///
    /// The image's cells and values are written at its version, and advancing the run's
    /// row to that version under the guard makes them the run's attributes. When
    /// everything fits in [`TRANSACTION_ROW_BUDGET`] rows, one transaction reads the
    /// stored row by its whole primary key, writes the image, deletes the run's rows
    /// below its version and adds its rollup deltas. Otherwise the cells go first, in
    /// transactions of their own, then the flip writes the row, the values and the
    /// deltas, and cleanup deletes the rows below the version. The read and the writes
    /// of the row's transaction commit together, so the deltas start from the row it
    /// replaced, and a failed read fails the apply rather than reading as no row.
    async fn apply_row(
        &self,
        record: &ProjectionRecord,
        row: &ExecutionRow,
        search_attrs: &[(AttrDescriptor, SearchAttrValue)],
        partition_id: u32,
    ) -> Result<ApplyOutcome> {
        let memo = codec::encode_memo(&row.memo)?;
        let image = ImageAttributes::build(search_attrs)?;
        let version = Version::of_row(row);
        let first = {
            let _stripe = lock_stripe(&self.stripes, row.run_key).await?;
            self.retry_apply(partition_id, || {
                self.apply_single(record, row, &memo, &image, version)
            })
            .await?
        };
        let Some(staged) = first else {
            return Ok(ApplyOutcome::Advanced);
        };
        if let SingleAttempt::Current = staged {
            return Ok(ApplyOutcome::Current);
        }
        for batch in cell_batches(image.cells.len()) {
            let cells = &image.cells[batch];
            self.retry_apply(partition_id, || self.write_cells(row, version, cells))
                .await?;
        }
        let outcome = {
            let _stripe = lock_stripe(&self.stripes, row.run_key).await?;
            self.retry_apply(partition_id, || {
                self.flip(record, row, &memo, &image, version)
            })
            .await?
        };
        if outcome == ApplyOutcome::Advanced
            && let Err(error) = self
                .cleanup_below(row.namespace_id, row.run_key, version)
                .await
        {
            attributes::warn_cleanup_failed(row.run_key, &error);
        }
        Ok(outcome)
    }

    /// Run one transaction of an apply, again on a write conflict, up to five retries,
    /// recording the conflicts and the outcome as the apply always has.
    async fn retry_apply<T, F, Fut>(&self, partition_id: u32, mut transaction: F) -> Result<T>
    where
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        let mut attempts = 0u32;
        loop {
            match transaction().await {
                Ok(value) => {
                    if attempts > 0 {
                        storage_metrics::record_dsql_retry(
                            tokeira_observability::StorageOperationLabel::ProjectionApplyTx,
                            tokeira_observability::RetryOutcomeLabel::Success,
                        );
                    }
                    return Ok(value);
                }
                Err(error) if Self::is_occ_conflict(&error) && attempts < 5 => {
                    attempts += 1;
                    storage_metrics::record_dsql_occ_conflict(
                        tokeira_observability::StorageOperationLabel::ProjectionApplyTx,
                    );
                    tokio::time::sleep(Self::retry_delay(attempts)).await;
                }
                Err(error) => {
                    if Self::is_occ_conflict(&error) {
                        storage_metrics::record_dsql_retry(
                            tokeira_observability::StorageOperationLabel::ProjectionApplyTx,
                            tokeira_observability::RetryOutcomeLabel::Exhausted,
                        );
                    }
                    projection_metrics::record_sink_error_with_kind(
                        partition_id,
                        tokeira_observability::ProjectionErrorKindLabel::Storage,
                    );
                    return Err(error);
                }
            }
        }
    }

    /// Read the run's stored row by its whole primary key, in `tx`.
    async fn read_stored_row(
        tx: &mut PgConnection,
        row: &ExecutionRow,
    ) -> Result<(Option<ExecutionRow>, Option<i32>)> {
        let started = Instant::now();
        let previous =
            read_execution_row(tx, row.namespace_id, row.archetype_id, row.run_key).await?;
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "read_execution",
            started.elapsed(),
        );
        Ok(previous)
    }

    /// Write the row under the guard, in `tx`. False when a newer row won.
    async fn write_guarded_row(
        tx: &mut PgConnection,
        row: &ExecutionRow,
        memo: &[u8],
        previous_parts: Option<i32>,
    ) -> Result<bool> {
        let started = Instant::now();
        let applied =
            upsert_execution_row(tx, row, Some(memo.to_vec()), previous_parts, false).await?;
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "upsert_execution",
            started.elapsed(),
        );
        Ok(applied)
    }

    /// The single transaction, when the image fits in it. Answers `None` when it
    /// committed, `Current` when the image isn't newer, and `TooLarge` when the image
    /// needs the staged apply, having written nothing.
    async fn apply_single(
        &self,
        record: &ProjectionRecord,
        row: &ExecutionRow,
        memo: &[u8],
        image: &ImageAttributes,
        version: Version,
    ) -> Result<Option<SingleAttempt>> {
        let mut permit = self.writing().await?;
        // Before the transaction, and after the connection: see `stripes`.
        let _shared = lock_stripe(&self.shared_stripes, row.run_key).await?;
        let mut tx = permit.begin().await?;
        let (previous, previous_parts) = Self::read_stored_row(&mut tx, row).await?;
        if !visibility_version_is_newer(
            previous.as_ref(),
            record.context.authority_epoch,
            record.transition_seq,
        ) {
            tx.rollback().await?;
            return Ok(Some(SingleAttempt::Current));
        }
        let deltas = compute_rollup_deltas(previous.as_ref(), row);
        let below = count_below(&mut tx, row.namespace_id, row.run_key, version).await?;
        let rows = ApplyRows {
            new_cells: image.cells.len(),
            new_values: image.values.len(),
            older_cells: below.cells,
            older_values: below.values,
            deltas: deltas.len(),
            memo_parts: memo_parts::replacement_rows(
                value_parts::parts_of(memo.len()),
                previous_parts,
            )?,
            unresolved: below.unresolved,
        };
        if rows.plan() == ApplyPlan::Staged {
            tx.rollback().await?;
            return Ok(Some(SingleAttempt::TooLarge));
        }
        // The guard sees the snapshot the read saw. Only an apply that wrote the row
        // may write its attributes or move its counters.
        if !Self::write_guarded_row(&mut tx, row, memo, previous_parts).await? {
            tx.rollback().await?;
            return Ok(Some(SingleAttempt::Current));
        }
        let started = Instant::now();
        insert_cells(
            &mut tx,
            row.namespace_id,
            row.run_key,
            version,
            &image.cells,
        )
        .await?;
        insert_values(
            &mut tx,
            row.namespace_id,
            row.run_key,
            version,
            &image.values,
        )
        .await?;
        delete_cells_below(&mut tx, row.namespace_id, row.run_key, version).await?;
        delete_values_below(&mut tx, row.namespace_id, row.run_key, version).await?;
        if below.unresolved > 0 {
            delete_unresolved(&mut tx, row.namespace_id, row.run_key).await?;
        }
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "upsert_search_attr",
            started.elapsed(),
        );
        for delta in deltas {
            upsert_rollup_row(&mut tx, &delta).await?;
        }
        tx.commit().await?;
        Ok(None)
    }

    /// One batch of a staged apply's cells, in a transaction of its own. Cells at a
    /// version the run's row hasn't reached match no query.
    async fn write_cells(
        &self,
        row: &ExecutionRow,
        version: Version,
        cells: &[ImageCell],
    ) -> Result<()> {
        #[cfg(all(test, feature = "dsql-integration"))]
        apply_faults::fire(apply_faults::Fault::CellBatch(row.run_key))?;
        let mut permit = self.writing().await?;
        let mut tx = permit.begin().await?;
        let started = Instant::now();
        insert_cells(&mut tx, row.namespace_id, row.run_key, version, cells).await?;
        storage_metrics::record_dsql_statement_duration(
            "projection_apply",
            "upsert_search_attr",
            started.elapsed(),
        );
        tx.commit().await?;
        Ok(())
    }

    /// The flip of a staged apply: the guarded row, the values at the version and the
    /// rollup deltas, and the values below the version when they fit.
    async fn flip(
        &self,
        record: &ProjectionRecord,
        row: &ExecutionRow,
        memo: &[u8],
        image: &ImageAttributes,
        version: Version,
    ) -> Result<ApplyOutcome> {
        let mut permit = self.writing().await?;
        // Before the transaction, and after the connection: see `stripes`.
        let _shared = lock_stripe(&self.shared_stripes, row.run_key).await?;
        let mut tx = permit.begin().await?;
        let (previous, previous_parts) = Self::read_stored_row(&mut tx, row).await?;
        if !visibility_version_is_newer(
            previous.as_ref(),
            record.context.authority_epoch,
            record.transition_seq,
        ) {
            tx.rollback().await?;
            return Ok(ApplyOutcome::Current);
        }
        let deltas = compute_rollup_deltas(previous.as_ref(), row);
        let below = count_below(&mut tx, row.namespace_id, row.run_key, version).await?;
        let rows = ApplyRows {
            new_cells: image.cells.len(),
            new_values: image.values.len(),
            older_cells: below.cells,
            older_values: below.values,
            deltas: deltas.len(),
            memo_parts: memo_parts::replacement_rows(
                value_parts::parts_of(memo.len()),
                previous_parts,
            )?,
            unresolved: below.unresolved,
        };
        anyhow::ensure!(
            rows.flip_fits(),
            "an image's {} values, {} rollup deltas and {} memo parts pass one transaction's {} rows",
            rows.new_values,
            rows.deltas,
            rows.memo_parts,
            TRANSACTION_ROW_BUDGET
        );
        if !Self::write_guarded_row(&mut tx, row, memo, previous_parts).await? {
            tx.rollback().await?;
            return Ok(ApplyOutcome::Current);
        }
        insert_values(
            &mut tx,
            row.namespace_id,
            row.run_key,
            version,
            &image.values,
        )
        .await?;
        if rows.flip_deletes_older_values() {
            delete_values_below(&mut tx, row.namespace_id, row.run_key, version).await?;
        }
        if below.unresolved > 0 {
            delete_unresolved(&mut tx, row.namespace_id, row.run_key).await?;
        }
        for delta in deltas {
            upsert_rollup_row(&mut tx, &delta).await?;
        }
        tx.commit().await?;
        Ok(ApplyOutcome::Advanced)
    }
}

/// The first transaction's answer when it didn't commit the image.
enum SingleAttempt {
    /// The stored row is as new as the image, or newer.
    Current,
    /// The image needs the staged apply.
    TooLarge,
}

// Every method runs in a span named `dsql.<store>.<method>`, the operation
// the process's statement accounting charges its round trips to
// (`tokeira_observability::statement_accounting`); a span added only for that
// is DEBUG, out of logs and traces at the default filter.
#[async_trait]
impl VisibilityStore for DsqlVisibilityStore {
    async fn upsert_execution(&self, row: &ExecutionRow) -> Result<()> {
        in_operation(
            tracing::info_span!("dsql.visibility.upsert_execution", run_key = %row.run_key.0),
            async move {
                let memo = codec::encode_memo(&row.memo)?;
                let mut permit = self.writing().await?;
                // Preserve the one-statement whole-value write. The extra guard refuses to
                // overwrite a split row here; that case must read its count and remove its
                // old tail in one transaction. A stale image never writes any parts.
                if memo.len() <= value_parts::PART_BYTES
                    && upsert_execution_row(
                        permit.connection()?,
                        row,
                        Some(memo.clone()),
                        None,
                        true,
                    )
                    .await?
                {
                    return Ok(());
                }
                let mut tx = permit.begin().await?;
                let (previous, count) = Self::read_stored_row(&mut tx, row).await?;
                if visibility_version_is_newer(
                    previous.as_ref(),
                    row.authority_epoch,
                    row.source_transition_seq,
                ) {
                    let cost =
                        memo_parts::replacement_rows(value_parts::parts_of(memo.len()), count)?;
                    anyhow::ensure!(
                        cost < TRANSACTION_ROW_BUDGET,
                        "memo replacement exceeds the row budget"
                    );
                    upsert_execution_row(&mut tx, row, Some(memo), count, false).await?;
                }
                tx.commit().await?;
                Ok(())
            },
        )
        .await
    }

    async fn apply_deletion(&self, tombstone: &ProjectionRecord) -> Result<()> {
        in_operation(
            tracing::info_span!(
                "dsql.visibility.apply_deletion",
                run_key = %tombstone.run_key.0
            ),
            async move {
                self.apply_tombstone(tombstone, tombstone.partition_id)
                    .await
                    .map(|_| ())
            },
        )
        .await
    }

    /// Replace one attribute's cells and value at the run's current version, in one
    /// transaction. Nothing on DSQL calls this outside tests: the apply writes a run's
    /// attributes with its row.
    async fn upsert_search_attr_index(
        &self,
        run_key: RunKey,
        namespace_id: NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
        value: &SearchAttrValue,
    ) -> Result<()> {
        in_operation(
            tracing::debug_span!("dsql.visibility.upsert_search_attr_index"),
            async move {
                let image = ImageAttributes::build(&[(
                    AttrDescriptor { attr_id, attr_type },
                    value.clone(),
                )])?;
                let mut permit = self.writing().await?;
                let mut tx = permit.begin().await?;
                let version = current_version_of(&mut tx, namespace_id, run_key).await?;
                delete_attribute_at(&mut tx, namespace_id, run_key, version, attr_id, attr_type)
                    .await?;
                insert_cells(&mut tx, namespace_id, run_key, version, &image.cells).await?;
                insert_values(&mut tx, namespace_id, run_key, version, &image.values).await?;
                tx.commit().await?;
                Ok(())
            },
        )
        .await
    }

    /// Delete one attribute's cells and value at the run's current version.
    async fn remove_search_attr_index(
        &self,
        run_key: RunKey,
        namespace_id: NamespaceId,
        attr_id: AttrId,
        attr_type: SearchAttrType,
    ) -> Result<()> {
        in_operation(
            tracing::debug_span!("dsql.visibility.remove_search_attr_index"),
            async move {
                let mut permit = self.writing().await?;
                let mut tx = permit.begin().await?;
                let version = current_version_of(&mut tx, namespace_id, run_key).await?;
                delete_attribute_at(&mut tx, namespace_id, run_key, version, attr_id, attr_type)
                    .await?;
                tx.commit().await?;
                Ok(())
            },
        )
        .await
    }

    /// Autocommit, one counter row at a time, so not atomic with any row's apply.
    /// DSQL applies go through `ProjectionSink::apply`, which commits the counters
    /// with the row (`projection-passes` criterion 2.8), and nothing on DSQL calls
    /// this. A sink composed from it would bring back counters after the commit.
    async fn accumulate_rollup(&self, entries: &[RollupDelta]) -> Result<()> {
        in_operation(
            tracing::debug_span!("dsql.visibility.accumulate_rollup"),
            async move { self.accumulate_rollup_striped(entries).await },
        )
        .await
    }

    async fn list_executions(
        &self,
        namespace_id: NamespaceId,
        filter: &CompiledFilter,
        sort: SortOrder,
        page: &PageBounds,
    ) -> Result<ListResult> {
        in_operation(
            tracing::debug_span!("dsql.visibility.list_executions"),
            async move {
                let permit = &self.reading_again().await?;
                read_with_text(
                    &self.text_switch,
                    filter,
                    || async {
                        Self::ordered_words_complete(permit.lock().await.connection()?).await
                    },
                    |text| async move {
                        let mut permit = permit.lock().await;
                        // A concurrent image flip can retire values or memo parts. Read
                        // the page, definitions and both kinds of data in one snapshot.
                        let mut tx = permit.begin_read_only().await?;
                        let (query, rows) =
                            list_rows(&mut tx, namespace_id, filter, text, sort, page).await?;
                        #[cfg(all(test, feature = "dsql-integration"))]
                        memo_read_pause::reached(namespace_id).await;
                        let result =
                            decode_list_page(&mut tx, rows, namespace_id, sort, query.limit)
                                .await?;
                        tx.commit().await?;
                        Ok(result)
                    },
                )
                .await
            },
        )
        .await
    }

    async fn count_executions(
        &self,
        namespace_id: NamespaceId,
        filter: &CompiledFilter,
        group_by: Option<GroupByField>,
    ) -> Result<CountResult> {
        in_operation(
            tracing::debug_span!("dsql.visibility.count_executions"),
            async move {
                let group_attr_type = match group_by.as_ref() {
                    Some(GroupByField::Custom { attr_type, .. }) => Some(*attr_type),
                    _ => None,
                };
                let referenced_tables =
                    referenced_search_attr_index_tables(filter, group_attr_type)?;
                let started = Instant::now();
                let permit = &self.reading_again().await?;
                let group_by = &group_by;
                let result = read_with_text(
                    &self.text_switch,
                    filter,
                    || async {
                        Self::ordered_words_complete(permit.lock().await.connection()?).await
                    },
                    |text| async move {
                        let mut permit = permit.lock().await;
                        let connection = permit.connection()?;
                        match group_by {
                            Some(GroupByField::Custom {
                                name,
                                attr_id,
                                attr_type,
                            }) => {
                                count_custom_group(
                                    connection,
                                    namespace_id,
                                    filter,
                                    text,
                                    name,
                                    *attr_id,
                                    *attr_type,
                                )
                                .await
                            }
                            Some(GroupByField::System(field)) => {
                                count_system_group(connection, namespace_id, filter, text, *field)
                                    .await
                            }
                            None => {
                                count_without_group(connection, namespace_id, filter, text).await
                            }
                        }
                    },
                )
                .await;
                let duration = started.elapsed();
                projection_metrics::record_visibility_query_duration("count", duration);
                for table in referenced_tables {
                    projection_metrics::record_sa_index_scan_duration(table, duration);
                }
                result
            },
        )
        .await
    }

    async fn count_from_rollup(
        &self,
        namespace_id: NamespaceId,
        archetype_id: ArchetypeId,
        dimension: RollupDimension,
    ) -> Result<CountResult> {
        in_operation(
            tracing::debug_span!("dsql.visibility.count_from_rollup"),
            async move {
                let permit = self.reading_again().await?;
                let rows = retry_conflicts(Some(READ_ATTEMPTS), || async {
                    let mut permit = permit.lock().await;
                    Ok(sqlx::query(ROLLUP_SQL)
                        .bind(namespace_id.0)
                        .bind(i64::from(archetype_id.0))
                        .bind(dimension.to_db_smallint())
                        .fetch_all(permit.connection()?)
                        .await?)
                })
                .await?;
                rows_to_count_result(rows, dimension == RollupDimension::ExecutionStatus)
            },
        )
        .await
    }

    fn division_attr_id(&self, namespace_id: NamespaceId) -> AttrId {
        // register_attr has always written this hash. A namespace that has
        // never registered the division has no matching cells to exclude.
        deterministic_attr_id(namespace_id, NAMESPACE_DIVISION)
    }

    async fn resolve_attr(
        &self,
        namespace_id: NamespaceId,
        name: &str,
    ) -> Result<Option<AttrDescriptor>> {
        in_operation(
            tracing::debug_span!("dsql.visibility.resolve_attr"),
            async move {
                let permit = self.reading_again().await?;
                let row = retry_conflicts(Some(READ_ATTEMPTS), || async {
                    let mut permit = permit.lock().await;
                    Ok(sqlx::query(
                        r#"
                SELECT attr_id, attr_type
                FROM sa_registry
                WHERE namespace_id = $1 AND attr_name = $2
                "#,
                    )
                    .bind(namespace_id.0)
                    .bind(name)
                    .fetch_optional(permit.connection()?)
                    .await?)
                })
                .await?;
                row.map(row_to_attr_descriptor).transpose()
            },
        )
        .await
    }

    async fn register_attr(
        &self,
        namespace_id: NamespaceId,
        name: String,
        attr_type: SearchAttrType,
    ) -> Result<AttrId> {
        in_operation(
            tracing::debug_span!("dsql.visibility.register_attr"),
            async move {
                let attr_id = deterministic_attr_id(namespace_id, &name);
                let attr_id_i64 = i64_from_u64(attr_id.0, "search attribute id")?;
                let permit = self.writing_again().await?;
                // Safe to repeat: a name that is already there stays as it is.
                retry_conflicts(Some(READ_ATTEMPTS), || async {
                    let mut permit = permit.lock().await;
                    let insert = sqlx::query(
                        r#"
                INSERT INTO sa_registry (attr_id, namespace_id, attr_name, attr_type)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (namespace_id, attr_name) DO NOTHING
                RETURNING attr_id
                "#,
                    )
                    .bind(attr_id_i64)
                    .bind(namespace_id.0)
                    .bind(&name)
                    .bind(attr_type.to_db_smallint())
                    .fetch_optional(permit.connection()?)
                    .await;

                    match insert {
                        Ok(Some(row)) => return attr_id_from_i64(row.try_get("attr_id")?),
                        Ok(None) => {}
                        Err(sqlx::Error::Database(error))
                            if error.constraint() == Some("sa_registry_pkey") =>
                        {
                            bail!(
                                "search attribute id hash collision for namespace {} attribute \
                                 {name}",
                                namespace_id.0
                            );
                        }
                        Err(error) => return Err(error.into()),
                    }

                    let row = sqlx::query(
                        r#"
                SELECT attr_id, attr_type
                FROM sa_registry
                WHERE namespace_id = $1 AND attr_name = $2
                "#,
                    )
                    .bind(namespace_id.0)
                    .bind(&name)
                    .fetch_one(permit.connection()?)
                    .await?;
                    let existing_type: i16 = row.try_get("attr_type")?;
                    let existing_type = SearchAttrType::try_from(existing_type)?;
                    if existing_type != attr_type {
                        bail!(
                            "search attribute {name} already registered as {:?}, not {:?}",
                            existing_type,
                            attr_type
                        );
                    }
                    attr_id_from_i64(row.try_get("attr_id")?)
                })
                .await
            },
        )
        .await
    }

    async fn registered_attrs(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<(String, SearchAttrType)>> {
        in_operation(tracing::debug_span!("dsql.visibility.registered_attrs"), async move {
            let permit = self.reading_again().await?;
            let rows = retry_conflicts(Some(READ_ATTEMPTS), || async {
                let mut permit = permit.lock().await;
                Ok(sqlx::query("SELECT attr_name, attr_type FROM sa_registry WHERE namespace_id = $1 ORDER BY attr_name")
                    .bind(namespace_id.0)
                    .fetch_all(permit.connection()?)
                    .await?)
            })
            .await?;
            rows.into_iter().map(|row| {
                let ty: i16 = row.try_get("attr_type")?;
                Ok((row.try_get("attr_name")?, SearchAttrType::try_from(ty)?))
            }).collect()
        }).await
    }

    async fn unregister_attrs(&self, namespace_id: NamespaceId, names: &[String]) -> Result<()> {
        in_operation(
            tracing::debug_span!("dsql.visibility.unregister_attrs"),
            async move {
                let permit = self.writing_again().await?;
                // One statement makes a multi-name removal atomic, and safe to
                // repeat. The unique (namespace_id, attr_name) index bounds the
                // keys by the request.
                // Keep the typed cells and values so a re-registration can recover them.
                retry_conflicts(Some(READ_ATTEMPTS), || async {
                    let mut permit = permit.lock().await;
                    sqlx::query(
                        "DELETE FROM sa_registry WHERE namespace_id = $1 AND attr_name = ANY($2)",
                    )
                    .bind(namespace_id.0)
                    .bind(names)
                    .execute(permit.connection()?)
                    .await?;
                    Ok(())
                })
                .await
            },
        )
        .await
    }

    // The trait returns Option, not Result, so transient DSQL errors
    // (connection timeout, OCC) are indistinguishable from "row not found."
    // This is a trait-level limitation — the warn! log is the best we can do.
    async fn get_row(&self, run_key: RunKey) -> Option<ExecutionRow> {
        in_operation(tracing::debug_span!("dsql.visibility.get_row"), async move {
            match self.reading_again().await {
                Ok(permit) => {
                    let row = retry_conflicts(Some(READ_ATTEMPTS), || async {
                        let mut permit = permit.lock().await;
                        get_execution_row(&mut permit, run_key).await
                    })
                    .await;
                    match row {
                        Ok(row) => row,
                        Err(error) => {
                            warn!(%error, run_key = %run_key.0, "failed to read DSQL visibility row");
                            None
                        }
                    }
                }
                Err(error) => {
                    warn!(%error, run_key = %run_key.0, "failed to get a DSQL connection to read a visibility row");
                    None
                }
            }
        })
        .await
    }
}

// Every method runs in a span named `dsql.<store>.<method>`, the operation
// the process's statement accounting charges its round trips to
// (`tokeira_observability::statement_accounting`); a span added only for that
// is DEBUG, out of logs and traces at the default filter.
#[async_trait]
impl ProjectionSink for DsqlVisibilityStore {
    async fn apply(&self, record: &ProjectionRecord, partition_id: u32) -> Result<ApplyOutcome> {
        in_operation(
            tracing::info_span!(
                "dsql.projection_sink.apply",
                run_key = %record.run_key.0,
                transition_seq = record.transition_seq.0
            ),
            self.apply_record(record, partition_id),
        )
        .await
    }
}

impl DsqlVisibilityStore {
    /// Apply one record: a deletion's tombstone, or the image of a run after a
    /// transition. The connections it takes, one after another, are the sink's
    /// operation's.
    async fn apply_record(
        &self,
        record: &ProjectionRecord,
        partition_id: u32,
    ) -> Result<ApplyOutcome> {
        let sink_started = Instant::now();
        if record.context.lifecycle_state == VisibilityLifecycleState::Deleted {
            let outcome = self.apply_tombstone(record, partition_id).await?;
            projection_metrics::record_sink_write_duration(partition_id, sink_started.elapsed());
            return Ok(outcome);
        }
        // Visibility rows are full post-transition snapshots, not deltas: every
        // column is taken from the context image, so the row is built directly
        // from `record.context` rather than cloned from the stored row and patched
        // field-by-field. Constructing from context makes it structurally
        // impossible to leave a column (e.g. the typed `status`, `close_time`)
        // frozen at its prior value across a superseding transition — the omission
        // failure mode Property 12 exercises. The stored row, read inside the
        // apply's transaction, decides only whether the image is newer and what the
        // rollup deltas are.
        let mut row = ExecutionRow::from_projection_record(record);
        // Schedules, standalone activities and older runs can carry only
        // the JSON shape. Resolve this image's names in one registry snapshot
        // before building either the index cells or the values returned by List
        // (common/persistence/visibility/store/sql/visibility_store.go:787-804 @ v1.32.0).
        let registered = self
            .image_definitions(row.namespace_id, &row.search_attributes)
            .await?;
        let resolved_search_attrs =
            resolve_image_attributes(row.namespace_id, &mut row.search_attributes, &registered);
        row.search_attr_version = resolved_search_attrs.len() as u64;

        let outcome = self
            .apply_row(record, &row, &resolved_search_attrs, partition_id)
            .await?;
        projection_metrics::record_sink_write_duration(partition_id, sink_started.elapsed());
        Ok(outcome)
    }
}

fn resolve_image_attributes(
    namespace_id: NamespaceId,
    attributes: &mut SearchAttributes,
    registered: &HashMap<String, AttrDescriptor>,
) -> Vec<(AttrDescriptor, SearchAttrValue)> {
    let mut resolved_search_attrs = Vec::with_capacity(attributes.0.len());
    attributes.0.retain(|name, value| {
        // Removal can race an already admitted image. The name-derived ID
        // keeps its cells private until a matching registration returns.
        let attr = registered
            .get(name)
            .cloned()
            .unwrap_or_else(|| AttrDescriptor {
                attr_id: deterministic_attr_id(namespace_id, name),
                attr_type: search_attr_type_of(value),
            });
        let Some(normalized) = projected_value(name, attr.attr_type, value) else {
            return false;
        };
        *value = normalized;
        resolved_search_attrs.push((attr, value.clone()));
        true
    });
    resolved_search_attrs
}

struct ListQuery {
    sql: String,
    values: Vec<SqlValue>,
    limit: usize,
}

async fn list_rows(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    filter: &CompiledFilter,
    text: TextMatch,
    sort: SortOrder,
    page: &PageBounds,
) -> Result<(ListQuery, Vec<PgRow>)> {
    let query = list_query(filter, text, sort, page)?;
    let referenced_tables = referenced_search_attr_index_tables(filter, None)?;
    let started = Instant::now();
    let rows = fetch_list_rows(
        connection,
        &query.sql,
        namespace_id,
        &query.values,
        query.limit,
    )
    .await?;
    let duration = started.elapsed();
    projection_metrics::record_visibility_query_duration("list", duration);
    for table in referenced_tables {
        projection_metrics::record_sa_index_scan_duration(table, duration);
    }
    Ok((query, rows))
}

fn list_query(
    filter: &CompiledFilter,
    text: TextMatch,
    sort: SortOrder,
    page: &PageBounds,
) -> Result<ListQuery> {
    let (filter_sql, mut values, next_param) = compile_filter(filter, text, 2)?;
    let (cursor_sql, cursor_values, next_param) =
        cursor_predicate(sort, page.after.as_ref(), next_param)?;
    values.extend(cursor_values);
    let archetype_sql = archetype_clause(filter);
    let limit = page.limit.min(crate::types::MAX_PAGE_SIZE);
    let sql = format!(
        r#"
            SELECT
                run_key,
                namespace_id,
                archetype_id,
                business_id,
                run_id,
                authority_epoch,
                source_transition_seq,
                status_keyword,
                lifecycle_state,
                start_time,
                update_time,
                close_time,
                execution_type,
                task_queue,
                transition_count,
                memo_blob,
                memo_parts,
                execution_time,
                execution_duration,
                history_length,
                history_size_bytes,
                parent_workflow_id,
                parent_run_id,
                root_workflow_id,
                root_run_id
            FROM execution_visibility_current
            WHERE namespace_id = $1
              AND lifecycle_state <> 2
              {archetype_sql}
              {filter_sql}
              {cursor_sql}
            ORDER BY {}
            LIMIT ${}
            "#,
        sort_clause(sort),
        next_param
    );
    Ok(ListQuery { sql, values, limit })
}

async fn fetch_list_rows(
    connection: &mut PgConnection,
    sql: &str,
    namespace_id: NamespaceId,
    values: &[SqlValue],
    limit: usize,
) -> Result<Vec<PgRow>> {
    // SQL safety: only the compiler's identifiers are interpolated; all request
    // values stay bound parameters, including the page's cursor and limit.
    let query = sqlx::query(AssertSqlSafe(sql.to_owned())).bind(namespace_id.0);
    Ok(bind_sql_values(query, values)
        .bind(i64::try_from(limit)?)
        .fetch_all(connection)
        .await?)
}

async fn decode_list_page(
    connection: &mut PgConnection,
    rows: Vec<PgRow>,
    namespace_id: NamespaceId,
    sort: SortOrder,
    limit: usize,
) -> Result<ListResult> {
    let mut executions = Vec::with_capacity(rows.len());
    for row in rows {
        executions.push(row_to_execution(connection, row).await?);
    }
    let next_page_token = PageToken::for_page(&executions, limit, sort);
    hydrate_attributes(connection, namespace_id, &mut executions).await?;
    Ok(ListResult {
        rows: executions,
        next_page_token,
    })
}

async fn hydrate_attributes(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    executions: &mut [ExecutionRow],
) -> Result<()> {
    if executions.is_empty() {
        return Ok(());
    }
    let run_keys: Vec<Uuid> = executions.iter().map(|row| row.run_key.0).collect();
    // Restrict the read to current images of this page. A removed name has
    // no registry row. A retyped name has the same ID but different type.
    let values = sqlx::query(
        "SELECT value.run_key, value.authority_epoch, value.source_transition_seq,
                registry.attr_name, value.value_data
         FROM execution_visibility_current current_row
         JOIN execution_visibility_attr_value value ON value.namespace_id = current_row.namespace_id
             AND value.run_key = current_row.run_key
             AND value.authority_epoch = current_row.authority_epoch
             AND value.source_transition_seq = current_row.source_transition_seq
         JOIN sa_registry registry ON registry.namespace_id = value.namespace_id
             AND registry.attr_id = value.attr_id AND registry.attr_type = value.attr_type
         WHERE current_row.namespace_id = $1 AND current_row.run_key = ANY($2)",
    )
    .bind(namespace_id.0)
    .bind(&run_keys)
    .fetch_all(connection)
    .await?;
    for value in values {
        let key: Uuid = value.try_get("run_key")?;
        let epoch: i64 = value.try_get("authority_epoch")?;
        let seq: i64 = value.try_get("source_transition_seq")?;
        let name: String = value.try_get("attr_name")?;
        let data: Vec<u8> = value.try_get("value_data")?;
        let Some(row) = executions
            .iter_mut()
            .find(|row| row.run_key.0 == key && Version::of_row(row) == Version { epoch, seq })
        else {
            continue;
        };
        let decoded: SearchAttrValue = codec::decode(&data)?;
        anyhow::ensure!(
            row.search_attributes.0.insert(name, decoded).is_none(),
            "conflicting visibility attribute images for run {key}"
        );
    }
    Ok(())
}

async fn upsert_execution_row(
    connection: &mut PgConnection,
    row: &ExecutionRow,
    memo: Option<Vec<u8>>,
    previous_parts: Option<i32>,
    whole_only: bool,
) -> Result<bool> {
    // Apply-iff-newer at the SQL level: the `ON CONFLICT ... DO UPDATE ... WHERE`
    // guard makes the upsert a no-op unless the incoming `(authority_epoch,
    // source_transition_seq)` is strictly newer than the stored one, so a retried
    // or out-of-order snapshot can neither regress the row nor double-apply
    // (reference/DECISION-visibility-dsql-schema.md). The row's version columns are
    // also the search-attribute generation pointer.
    let value = memo.as_deref().map(value_parts::split);
    let result = sqlx::query(
        r#"
        INSERT INTO execution_visibility_current (
            namespace_id,
            archetype_id,
            run_key,
            business_id,
            run_id,
            authority_epoch,
            source_transition_seq,
            status_keyword,
            lifecycle_state,
            start_time,
            update_time,
            close_time,
            execution_type,
            task_queue,
            transition_count,
            memo_blob,
            execution_time,
            execution_duration,
            history_length,
            history_size_bytes,
            parent_workflow_id,
            parent_run_id,
            root_workflow_id,
            root_run_id,
            memo_parts
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20, $21, $22, $23, $24, $25)
        ON CONFLICT (namespace_id, archetype_id, run_key) DO UPDATE
        SET business_id = EXCLUDED.business_id,
            run_id = EXCLUDED.run_id,
            authority_epoch = EXCLUDED.authority_epoch,
            source_transition_seq = EXCLUDED.source_transition_seq,
            status_keyword = EXCLUDED.status_keyword,
            lifecycle_state = EXCLUDED.lifecycle_state,
            start_time = EXCLUDED.start_time,
            update_time = EXCLUDED.update_time,
            close_time = EXCLUDED.close_time,
            execution_type = EXCLUDED.execution_type,
            task_queue = EXCLUDED.task_queue,
            transition_count = EXCLUDED.transition_count,
            memo_blob = COALESCE(EXCLUDED.memo_blob, execution_visibility_current.memo_blob),
            memo_parts = CASE WHEN EXCLUDED.memo_blob IS NULL
                THEN execution_visibility_current.memo_parts ELSE EXCLUDED.memo_parts END,
            execution_time = EXCLUDED.execution_time,
            execution_duration = EXCLUDED.execution_duration,
            history_length = EXCLUDED.history_length,
            history_size_bytes = EXCLUDED.history_size_bytes,
            parent_workflow_id = EXCLUDED.parent_workflow_id,
            parent_run_id = EXCLUDED.parent_run_id,
            root_workflow_id = EXCLUDED.root_workflow_id,
            root_run_id = EXCLUDED.root_run_id
        WHERE (NOT $26 OR execution_visibility_current.memo_parts IS NULL)
          AND (execution_visibility_current.authority_epoch < EXCLUDED.authority_epoch
           OR (execution_visibility_current.authority_epoch = EXCLUDED.authority_epoch
               AND execution_visibility_current.source_transition_seq
                   < EXCLUDED.source_transition_seq))
        "#,
    )
    .bind(row.namespace_id.0)
    .bind(i64::from(row.archetype_id.0))
    .bind(row.run_key.0)
    .bind(&row.business_id)
    .bind(row.run_id.0)
    .bind(row.authority_epoch)
    .bind(row.source_transition_seq.0 as i64)
    .bind(&row.status_keyword)
    .bind(row.lifecycle_state.to_db_smallint())
    .bind(row.start_time)
    .bind(row.update_time)
    .bind(row.close_time)
    .bind(&row.workflow_type.0)
    .bind(&row.task_queue.0)
    .bind(row.transition_count)
    .bind(value.as_ref().map(|value| value.first))
    .bind(row.execution_time)
    .bind(row.execution_duration)
    .bind(row.history_length)
    .bind(row.history_size_bytes)
    .bind(row.parent_workflow_id.as_ref().map(|value| value.0.as_str()))
    .bind(row.parent_run_id.map(|value| value.0))
    .bind(&row.root_workflow_id.0)
    .bind(row.root_run_id.0)
    .bind(value.as_ref().and_then(|value| value.count))
    .bind(whole_only)
    .execute(&mut *connection)
    .await?;
    let applied = result.rows_affected() > 0;
    if applied && let Some(value) = value {
        memo_parts::replace(connection, row, &value, previous_parts).await?;
    }
    Ok(applied)
}

/// One inverted-index row: a canonical `discriminator` (the PK component that makes
/// multi-value attributes unique) plus the single populated typed column.
#[derive(Default)]
struct AttrCell {
    discriminator: String,
    keyword_value: Option<String>,
    int_value: Option<i64>,
    bool_value: Option<bool>,
    double_value: Option<f64>,
    datetime_value: Option<time::OffsetDateTime>,
    text_token: Option<String>,
}

/// The inverted-index rows for a search-attribute value: one per single-valued
/// attribute, one per element/token for `KeywordList`/`Text`.
fn attr_cells(attr_type: SearchAttrType, value: &SearchAttrValue) -> Result<Vec<AttrCell>> {
    Ok(match (attr_type, value) {
        (SearchAttrType::Keyword, SearchAttrValue::Keyword(v)) => vec![AttrCell {
            discriminator: v.clone(),
            keyword_value: Some(v.clone()),
            ..AttrCell::default()
        }],
        (SearchAttrType::KeywordList, SearchAttrValue::KeywordList(values)) => values
            .iter()
            .map(|v| AttrCell {
                discriminator: v.clone(),
                keyword_value: Some(v.clone()),
                ..AttrCell::default()
            })
            .collect(),
        (SearchAttrType::Int, SearchAttrValue::Int(v)) => vec![AttrCell {
            discriminator: v.to_string(),
            int_value: Some(*v),
            ..AttrCell::default()
        }],
        (SearchAttrType::Bool, SearchAttrValue::Bool(v)) => vec![AttrCell {
            discriminator: v.to_string(),
            bool_value: Some(*v),
            ..AttrCell::default()
        }],
        (SearchAttrType::Double, SearchAttrValue::Double(v)) => vec![AttrCell {
            discriminator: format!("{v:.17}"),
            double_value: Some(*v),
            ..AttrCell::default()
        }],
        (SearchAttrType::Datetime, SearchAttrValue::Datetime(v)) => vec![AttrCell {
            discriminator: v.unix_timestamp_nanos().to_string(),
            datetime_value: Some(*v),
            ..AttrCell::default()
        }],
        (SearchAttrType::Text, SearchAttrValue::Text(v)) => text_search_tokens(v)
            .into_iter()
            .map(|token| AttrCell {
                discriminator: token.clone(),
                text_token: Some(token),
                ..AttrCell::default()
            })
            .collect(),
        (expected, actual) => bail!(
            "search attribute type mismatch: expected {:?}, got {:?}",
            expected,
            search_attr_type_of(actual)
        ),
    })
}

fn stored_attr_cells(attr_type: SearchAttrType, value: &SearchAttrValue) -> Result<Vec<AttrCell>> {
    let mut cells = attr_cells(attr_type, value)?;
    // An exact [] clears the key before projection. A nested [[]] decodes
    // to a present empty list. Like tokenless text it needs a cell for
    // IS NOT NULL without inventing a searchable element or token
    // (common/searchattribute/sadefs/encode_value.go:65-66,110-129,
    // schema/postgresql/v12/visibility/schema.sql:85-88 @ v1.32.0).
    if cells.is_empty() {
        cells.push(AttrCell::default());
    }
    if let SearchAttrValue::Text(text) = value {
        cells.push(AttrCell {
            discriminator: crate::text::ORDERED.into(),
            text_token: Some(crate::text::sequence(text)),
            ..AttrCell::default()
        });
    }
    Ok(cells)
}

/// The run's current version, read by namespace and run key, for the trait's
/// single-attribute writes, which aren't given the archetype.
async fn current_version_of(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
) -> Result<Version> {
    let (epoch, seq): (i64, i64) = sqlx::query_as(
        "SELECT authority_epoch, source_transition_seq FROM execution_visibility_current
         WHERE namespace_id = $1 AND run_key = $2",
    )
    .bind(namespace_id.0)
    .bind(run_key.0)
    .fetch_optional(connection)
    .await?
    .ok_or_else(|| anyhow!("no visibility row for run {}", run_key.0))?;
    Ok(Version { epoch, seq })
}

/// Delete one attribute's cells and value at `version`.
async fn delete_attribute_at(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    run_key: RunKey,
    version: Version,
    attr_id: AttrId,
    attr_type: SearchAttrType,
) -> Result<()> {
    let attr_id = i64_from_u64(attr_id.0, "search attribute id")?;
    for statement in [
        "DELETE FROM execution_visibility_attr_cell WHERE namespace_id = $1 AND run_key = $2
         AND authority_epoch = $3 AND source_transition_seq = $4 AND attr_id = $5 AND attr_type = $6",
        "DELETE FROM execution_visibility_attr_value WHERE namespace_id = $1 AND run_key = $2
         AND authority_epoch = $3 AND source_transition_seq = $4 AND attr_id = $5 AND attr_type = $6",
    ] {
        sqlx::query(statement)
            .bind(namespace_id.0)
            .bind(run_key.0)
            .bind(version.epoch)
            .bind(version.seq)
            .bind(attr_id)
            .bind(attr_type.to_db_smallint())
            .execute(&mut *connection)
            .await?;
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq)]
enum SqlValue {
    Bool(bool),
    Float(f64),
    Int(i64),
    OptionalTimestamp(Option<time::OffsetDateTime>),
    Text(String),
    Timestamp(time::OffsetDateTime),
    Uuid(Uuid),
    Bools(Vec<bool>),
    Floats(Vec<f64>),
    Ints(Vec<i64>),
    Strings(Vec<String>),
    Timestamps(Vec<time::OffsetDateTime>),
}

struct SqlCompiler {
    next_param: usize,
    values: Vec<SqlValue>,
}

impl SqlCompiler {
    fn new(param_offset: usize) -> Self {
        Self {
            next_param: param_offset,
            values: Vec::new(),
        }
    }

    fn push(&mut self, value: SqlValue) -> String {
        let placeholder = format!("${}", self.next_param);
        self.next_param += 1;
        self.values.push(value);
        placeholder
    }
}

fn compile_filter(
    filter: &CompiledFilter,
    text: TextMatch,
    param_offset: usize,
) -> Result<(String, Vec<SqlValue>, usize)> {
    let Some(expr) = &filter.expr else {
        return Ok((String::new(), Vec::new(), param_offset));
    };
    let mut compiler = SqlCompiler::new(param_offset);
    let sql = compile_polar(expr, false, text, &mut compiler)?;
    Ok((format!("AND {sql}"), compiler.values, compiler.next_param))
}

fn referenced_search_attr_index_tables(
    filter: &CompiledFilter,
    group_attr_type: Option<SearchAttrType>,
) -> Result<Vec<&'static str>> {
    let mut tables = BTreeSet::new();
    if let Some(expr) = &filter.expr {
        collect_referenced_tables(expr, &mut tables)?;
    }
    if let Some(attr_type) = group_attr_type {
        tables.insert(index_table(attr_type)?);
    }
    Ok(tables.into_iter().collect())
}

fn collect_referenced_tables(expr: &FilterExpr, tables: &mut BTreeSet<&'static str>) -> Result<()> {
    match expr {
        FilterExpr::And(lhs, rhs) | FilterExpr::Or(lhs, rhs) => {
            collect_referenced_tables(lhs, tables)?;
            collect_referenced_tables(rhs, tables)?;
        }
        FilterExpr::Not(expr) => collect_referenced_tables(expr, tables)?,
        FilterExpr::IsNull { field } => {
            if let FieldRef::Custom { attr_type, .. } = field {
                tables.insert(index_table(*attr_type)?);
            }
        }
        FilterExpr::Compare { field, .. }
        | FilterExpr::In { field, .. }
        | FilterExpr::Between { field, .. }
        | FilterExpr::StartsWith { field, .. } => {
            if let FieldRef::Custom { attr_type, .. } = field {
                tables.insert(index_table(*attr_type)?);
            }
        }
    }
    Ok(())
}

/// Compile `expr`, or its negation when `negated`, with SQL's three-valued meaning.
///
/// `1.32.0`'s SQL store keeps each search attribute in a column, so a run with no
/// value is SQL `NULL` and every comparison on it is unknown, negated or not
/// (`common/persistence/sql/sqlplugin/postgresql/query_converter.go:54-124 @
/// v1.32.0`). Here a custom attribute is a set of cells, and a membership test such
/// as `row IN (SELECT … cells …)` is never unknown: wrapping it in `NOT (…)` would
/// return runs that have no value at all. So `NOT` is never emitted; it is pushed
/// down to the comparisons (De Morgan over `AND`/`OR`), and each comparison is
/// compiled in its negated form directly — an inverted operator, `NOT IN`,
/// `NOT BETWEEN` or `NOT LIKE` evaluated *inside* the cell subquery, or, for the
/// multi-valued `KeywordList`/`Text`, a per-run count of matching cells that is
/// `NULL` when the run has no cells. Every negated comparison therefore still
/// requires the field to be present. System columns are real nullable columns, where
/// the inverted comparison is already unknown on `NULL`. `IS NULL` is never unknown,
/// so its negation is plain `IS NOT NULL`/`EXISTS`.
fn compile_polar(
    expr: &FilterExpr,
    negated: bool,
    text: TextMatch,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    match expr {
        FilterExpr::And(lhs, rhs) | FilterExpr::Or(lhs, rhs) => {
            let conjunction = matches!(expr, FilterExpr::And(..)) != negated;
            Ok(format!(
                "({} {} {})",
                compile_polar(lhs, negated, text, compiler)?,
                if conjunction { "AND" } else { "OR" },
                compile_polar(rhs, negated, text, compiler)?
            ))
        }
        FilterExpr::Not(expr) => compile_polar(expr, !negated, text, compiler),
        FilterExpr::IsNull { field } if negated => compile_presence(field, compiler),
        FilterExpr::IsNull { field } => compile_is_null(field, compiler),
        FilterExpr::Compare { field, op, value } => {
            let op = if negated { negate_compare_op(*op) } else { *op };
            compile_compare(field, op, value, text, compiler)
        }
        FilterExpr::In { field, values } => compile_in(field, values, negated, compiler),
        FilterExpr::Between { field, low, high } => {
            compile_between(field, low, high, negated, compiler)
        }
        FilterExpr::StartsWith { field, prefix } => {
            compile_starts_with(field, prefix, negated, compiler)
        }
    }
}

/// The operator whose result is the negation of `op` on any present value. Values
/// are totally ordered here (PostgreSQL orders `NaN` above every other double), so
/// `NOT (a < b)` is exactly `a >= b`.
fn negate_compare_op(op: CompareOp) -> CompareOp {
    match op {
        CompareOp::Eq => CompareOp::Ne,
        CompareOp::Ne => CompareOp::Eq,
        CompareOp::Lt => CompareOp::Ge,
        CompareOp::Le => CompareOp::Gt,
        CompareOp::Gt => CompareOp::Le,
        CompareOp::Ge => CompareOp::Lt,
    }
}

/// True when the run has a value for `field`: the negation of [`compile_is_null`].
fn compile_presence(field: &FieldRef, compiler: &mut SqlCompiler) -> Result<String> {
    match field {
        FieldRef::System(field) => Ok(format!("{} IS NOT NULL", system_column(*field))),
        FieldRef::Custom {
            attr_id, attr_type, ..
        } => {
            let type_id = attr_type.to_db_smallint();
            let attr = compiler.push(SqlValue::Int(i64_from_u64(
                attr_id.0,
                "search attribute id",
            )?));
            Ok(format!(
                "EXISTS (SELECT 1 FROM {ATTR_CELL_TABLE} idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = {attr} AND idx.attr_type = {type_id})"
            ))
        }
    }
}

/// True when the run has at least one `KeywordList`/`Text` cell for the attribute and
/// none satisfies `matching` (a predicate over `idx.<column>`); unknown — the count
/// is `NULL` — when it has none, as SQL's `NOT` over a `NULL` column is.
fn compile_multi_value_none(
    attr_type: SearchAttrType,
    attr_id: AttrId,
    matching: &str,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let attr = compiler.push(SqlValue::Int(i64_from_u64(
        attr_id.0,
        "search attribute id",
    )?));
    let type_id = attr_type.to_db_smallint();
    let scope = token_scope(attr_type);
    Ok(format!(
        "(SELECT SUM(CASE WHEN {matching} THEN 1 ELSE 0 END) FROM {ATTR_CELL_TABLE} idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = {attr} AND idx.attr_type = {type_id}{scope}) = 0"
    ))
}

fn compile_is_null(field: &FieldRef, compiler: &mut SqlCompiler) -> Result<String> {
    match field {
        FieldRef::System(field) => Ok(format!("{} IS NULL", system_column(*field))),
        FieldRef::Custom {
            attr_id, attr_type, ..
        } => {
            let type_id = attr_type.to_db_smallint();
            let attr = compiler.push(SqlValue::Int(i64_from_u64(
                attr_id.0,
                "search attribute id",
            )?));
            Ok(format!(
                "NOT EXISTS (SELECT 1 FROM {ATTR_CELL_TABLE} idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = {attr} AND idx.attr_type = {type_id})"
            ))
        }
    }
}

fn compile_compare(
    field: &FieldRef,
    op: CompareOp,
    value: &FilterValue,
    text: TextMatch,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    match field {
        FieldRef::System(field) => {
            let placeholder = compiler.push(sql_value_from_filter(value)?);
            Ok(format!(
                "{} {} {placeholder}",
                system_column(*field),
                compare_operator(op)
            ))
        }
        FieldRef::Custom {
            attr_id, attr_type, ..
        } => compile_custom_compare(*attr_id, *attr_type, op, value, text, compiler),
    }
}

fn compile_custom_compare(
    attr_id: AttrId,
    attr_type: SearchAttrType,
    op: CompareOp,
    value: &FilterValue,
    text: TextMatch,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    if matches!(
        attr_type,
        SearchAttrType::KeywordList | SearchAttrType::Text
    ) && matches!(
        op,
        CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge
    ) {
        bail!("{attr_type:?} does not support ordered comparison operators");
    }
    if attr_type == SearchAttrType::Text && text == TextMatch::OneWord {
        let test = WordTest::new(op, &expect_string_filter(value, attr_type)?);
        return compile_word_test(attr_id, test, compiler);
    }
    if attr_type == SearchAttrType::Text {
        // Require the ordered cell even for inequality. Negating ANY inside
        // EXISTS preserves absence through outer NOT and complements the OR,
        // including an empty array of alternatives (common/persistence/sql/
        // sqlplugin/postgresql/query_converter.go:105-124 @ v1.32.0).
        let patterns = crate::text::patterns(&expect_string_filter(value, attr_type)?);
        let attr = compiler.push(SqlValue::Int(i64_from_u64(
            attr_id.0,
            "search attribute id",
        )?));
        let array = compiler.push(SqlValue::Strings(patterns));
        let polarity = if op == CompareOp::Ne { "FALSE" } else { "TRUE" };
        let ordered = crate::text::ORDERED;
        return Ok(format!(
            "EXISTS (SELECT 1 FROM {ATTR_CELL_TABLE} idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = {attr} AND idx.attr_type = 6 AND idx.value_discriminator = '{ordered}' AND (idx.text_token LIKE ANY({array}::text[])) = {polarity})"
        ));
    }
    if attr_type == SearchAttrType::KeywordList {
        let value = expect_string_filter(value, attr_type)?;
        return compile_multi_value_compare(
            SearchAttrType::KeywordList,
            attr_id,
            op,
            SqlValue::Text(value),
            compiler,
        );
    }
    compile_scalar_custom_compare(attr_id, attr_type, op, value, compiler)
}

/// Each form is two-valued, as 0.9.1's are, so pushing `NOT` down to the operator gives
/// what its `NOT (...)` around the comparison gives. No scope excludes the ordered
/// words: they start with a slash, and a word has only letters and digits.
fn compile_word_test(
    attr_id: AttrId,
    test: WordTest,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    match test {
        WordTest::Never => Ok("FALSE".to_owned()),
        WordTest::Always => Ok("TRUE".to_owned()),
        WordTest::Has(word) => compile_multi_value_compare(
            SearchAttrType::Text,
            attr_id,
            CompareOp::Eq,
            SqlValue::Text(word),
            compiler,
        ),
        // Not `compile_multi_value_none`, which is unknown on a run without the
        // attribute. 0.9.1 returns that run.
        WordTest::Lacks(word) => {
            let attr = compiler.push(SqlValue::Int(i64_from_u64(
                attr_id.0,
                "search attribute id",
            )?));
            let word = compiler.push(SqlValue::Text(word));
            let type_id = SearchAttrType::Text.to_db_smallint();
            Ok(format!(
                "NOT EXISTS (SELECT 1 FROM {ATTR_CELL_TABLE} idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = {attr} AND idx.attr_type = {type_id} AND idx.text_token = {word})"
            ))
        }
    }
}

fn compile_multi_value_compare(
    attr_type: SearchAttrType,
    attr_id: AttrId,
    op: CompareOp,
    value: SqlValue,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let column = attr_value_column(attr_type);
    let type_id = attr_type.to_db_smallint();
    match op {
        CompareOp::Eq => {
            let attr = compiler.push(SqlValue::Int(i64_from_u64(
                attr_id.0,
                "search attribute id",
            )?));
            let value = compiler.push(value);
            Ok(format!(
                "{ROW_AT_VERSION} IN (SELECT {CELL_VERSION_COLUMNS} FROM {ATTR_CELL_TABLE} WHERE namespace_id = $1 AND attr_id = {attr} AND attr_type = {type_id} AND {column} = {value})"
            ))
        }
        CompareOp::Ne => {
            let value = compiler.push(value);
            compile_multi_value_none(
                attr_type,
                attr_id,
                &format!("idx.{column} = {value}"),
                compiler,
            )
        }
        CompareOp::Lt | CompareOp::Le | CompareOp::Gt | CompareOp::Ge => {
            bail!("multi-value search attributes do not support ordered comparison operators")
        }
    }
}

fn compile_scalar_custom_compare(
    attr_id: AttrId,
    attr_type: SearchAttrType,
    op: CompareOp,
    value: &FilterValue,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let table = index_table(attr_type)?;
    let column = attr_value_column(attr_type);
    let type_id = attr_type.to_db_smallint();
    let attr = compiler.push(SqlValue::Int(i64_from_u64(
        attr_id.0,
        "search attribute id",
    )?));
    let value = compiler.push(sql_value_for_attr(attr_type, value)?);
    Ok(format!(
        "{ROW_AT_VERSION} IN (SELECT {CELL_VERSION_COLUMNS} FROM {table} WHERE namespace_id = $1 AND attr_id = {attr} AND attr_type = {type_id} AND {column} {} {value})",
        compare_operator(op)
    ))
}

// The PostgreSQL Bind message has a 16-bit parameter count. Use the same
// array parameters as the run-key reads in this store, so list length never
// determines the number of parameters. An Int field also accepts fractions.
// Separate the two numeric types to avoid rounding large i64 candidates
// through f64. Negating a union of matches requires every set to miss.
fn compile_membership(
    column: &str,
    values: Vec<SqlValue>,
    negated: bool,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let mut strings = Vec::new();
    let mut ints = Vec::new();
    let mut floats = Vec::new();
    let mut bools = Vec::new();
    let mut times = Vec::new();
    for value in values {
        match value {
            SqlValue::Text(s) => strings.push(s),
            SqlValue::Int(i) => ints.push(i),
            SqlValue::Float(f) => floats.push(f),
            SqlValue::Bool(b) => bools.push(b),
            SqlValue::Timestamp(t) => times.push(t),
            _ => bail!("expected scalar search attribute candidates"),
        }
    }
    let mut tests = Vec::new();
    let operator = if negated { "<> ALL" } else { "= ANY" };
    for array in [
        (!strings.is_empty()).then_some(SqlValue::Strings(strings)),
        (!ints.is_empty()).then_some(SqlValue::Ints(ints)),
        (!floats.is_empty()).then_some(SqlValue::Floats(floats)),
        (!bools.is_empty()).then_some(SqlValue::Bools(bools)),
        (!times.is_empty()).then_some(SqlValue::Timestamps(times)),
    ]
    .into_iter()
    .flatten()
    {
        let bind = compiler.push(array);
        tests.push(format!("{column} {operator}({bind})"));
    }
    match tests.len() {
        0 => bail!("empty membership must be handled as a presence test"),
        1 => Ok(tests.remove(0)),
        _ => Ok(format!(
            "({})",
            tests.join(if negated { " AND " } else { " OR " })
        )),
    }
}

fn compile_in(
    field: &FieldRef,
    values: &[FilterValue],
    negated: bool,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    if values.is_empty() {
        return if negated {
            compile_presence(field, compiler)
        } else {
            Ok("FALSE".to_owned())
        };
    }
    match field {
        FieldRef::System(field) => {
            let values = values
                .iter()
                .map(sql_value_from_filter)
                .collect::<Result<Vec<_>>>()?;
            compile_membership(system_column(*field), values, negated, compiler)
        }
        FieldRef::Custom {
            attr_id, attr_type, ..
        } => compile_custom_in(*attr_id, *attr_type, values, negated, compiler),
    }
}

fn compile_custom_in(
    attr_id: AttrId,
    attr_type: SearchAttrType,
    values: &[FilterValue],
    negated: bool,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let sql_values = if attr_type == SearchAttrType::Text {
        values
            .iter()
            .filter_map(|value| {
                let FilterValue::String(value) = value else {
                    return None;
                };
                normalize_text_literal(value).map(SqlValue::Text)
            })
            .collect::<Vec<_>>()
    } else {
        values
            .iter()
            .map(|value| sql_value_for_attr(attr_type, value))
            .collect::<Result<Vec<_>>>()?
    };
    compile_cell_in(attr_id, attr_type, sql_values, negated, compiler)
}

// Internal Text membership and prefix filters still address the distinct
// ASCII tokens. Even an empty prefix must miss the ordered sequence.
fn token_scope(kind: SearchAttrType) -> &'static str {
    if kind == SearchAttrType::Text {
        " AND value_discriminator <> '~u1'"
    } else {
        ""
    }
}

fn compile_cell_in(
    attr_id: AttrId,
    attr_type: SearchAttrType,
    sql_values: Vec<SqlValue>,
    negated: bool,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let table = index_table(attr_type)?;
    let column = attr_value_column(attr_type);
    let type_id = attr_type.to_db_smallint();
    if sql_values.is_empty() {
        return if negated {
            compile_presence(
                &FieldRef::Custom {
                    name: String::new(),
                    attr_id,
                    attr_type,
                },
                compiler,
            )
        } else {
            Ok("FALSE".to_owned())
        };
    }
    if negated
        && matches!(
            attr_type,
            SearchAttrType::KeywordList | SearchAttrType::Text
        )
    {
        let matching = compile_membership(&format!("idx.{column}"), sql_values, false, compiler)?;
        return compile_multi_value_none(attr_type, attr_id, &matching, compiler);
    }
    let attr = compiler.push(SqlValue::Int(i64_from_u64(
        attr_id.0,
        "search attribute id",
    )?));
    let matching = compile_membership(column, sql_values, negated, compiler)?;
    let scope = token_scope(attr_type);
    Ok(format!(
        "{ROW_AT_VERSION} IN (SELECT {CELL_VERSION_COLUMNS} FROM {table} WHERE namespace_id = $1 AND attr_id = {attr} AND attr_type = {type_id}{scope} AND {matching})"
    ))
}

fn compile_between(
    field: &FieldRef,
    low: &FilterValue,
    high: &FilterValue,
    negated: bool,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let between = if negated { "NOT BETWEEN" } else { "BETWEEN" };
    match field {
        FieldRef::System(field) => {
            let low = compiler.push(sql_value_from_filter(low)?);
            let high = compiler.push(sql_value_from_filter(high)?);
            Ok(format!(
                "{} {between} {low} AND {high}",
                system_column(*field)
            ))
        }
        FieldRef::Custom {
            attr_id, attr_type, ..
        } if matches!(
            attr_type,
            SearchAttrType::KeywordList | SearchAttrType::Text
        ) =>
        {
            bail!("{attr_type:?} does not support BETWEEN")
        }
        FieldRef::Custom {
            attr_id, attr_type, ..
        } => {
            let table = index_table(*attr_type)?;
            let column = attr_value_column(*attr_type);
            let type_id = attr_type.to_db_smallint();
            let attr = compiler.push(SqlValue::Int(i64_from_u64(
                attr_id.0,
                "search attribute id",
            )?));
            let low = compiler.push(sql_value_for_attr(*attr_type, low)?);
            let high = compiler.push(sql_value_for_attr(*attr_type, high)?);
            Ok(format!(
                "{ROW_AT_VERSION} IN (SELECT {CELL_VERSION_COLUMNS} FROM {table} WHERE namespace_id = $1 AND attr_id = {attr} AND attr_type = {type_id} AND {column} {between} {low} AND {high})"
            ))
        }
    }
}

fn compile_starts_with(
    field: &FieldRef,
    prefix: &str,
    negated: bool,
    compiler: &mut SqlCompiler,
) -> Result<String> {
    let like = if negated { "NOT LIKE" } else { "LIKE" };
    match field {
        FieldRef::System(field) => {
            let pattern = compiler.push(SqlValue::Text(like_prefix(prefix)));
            Ok(format!(
                "{} {like} {pattern} ESCAPE '\\'",
                system_column(*field)
            ))
        }
        FieldRef::Custom {
            attr_id, attr_type, ..
        } => {
            if !matches!(
                attr_type,
                SearchAttrType::Keyword | SearchAttrType::KeywordList | SearchAttrType::Text
            ) {
                bail!("{attr_type:?} does not support STARTS_WITH");
            }
            let table = index_table(*attr_type)?;
            let column = attr_value_column(*attr_type);
            let type_id = attr_type.to_db_smallint();
            let scope = token_scope(*attr_type);
            let prefix = if *attr_type == SearchAttrType::Text {
                prefix.to_ascii_lowercase()
            } else {
                prefix.to_owned()
            };
            if negated && *attr_type != SearchAttrType::Keyword {
                let pattern = compiler.push(SqlValue::Text(like_prefix(&prefix)));
                let matching = format!("idx.{column} LIKE {pattern} ESCAPE '\\'");
                return compile_multi_value_none(*attr_type, *attr_id, &matching, compiler);
            }
            let attr = compiler.push(SqlValue::Int(i64_from_u64(
                attr_id.0,
                "search attribute id",
            )?));
            let pattern = compiler.push(SqlValue::Text(like_prefix(&prefix)));
            Ok(format!(
                "{ROW_AT_VERSION} IN (SELECT {CELL_VERSION_COLUMNS} FROM {table} WHERE namespace_id = $1 AND attr_id = {attr} AND attr_type = {type_id}{scope} AND {column} {like} {pattern} ESCAPE '\\')"
            ))
        }
    }
}

fn sql_value_from_filter(value: &FilterValue) -> Result<SqlValue> {
    Ok(match value {
        FilterValue::String(value) => SqlValue::Text(value.clone()),
        FilterValue::Int(value) => SqlValue::Int(*value),
        FilterValue::Float(value) => SqlValue::Float(*value),
        FilterValue::Bool(value) => SqlValue::Bool(*value),
        FilterValue::Datetime(value) => SqlValue::Timestamp(*value),
    })
}

fn sql_value_for_attr(attr_type: SearchAttrType, value: &FilterValue) -> Result<SqlValue> {
    match (attr_type, value) {
        (SearchAttrType::Keyword | SearchAttrType::KeywordList, FilterValue::String(value)) => {
            Ok(SqlValue::Text(value.clone()))
        }
        (SearchAttrType::Int, FilterValue::Int(value)) => Ok(SqlValue::Int(*value)),
        // `Int` and `Double` fields accept either number kind; PostgreSQL compares a
        // bigint column with a double parameter numerically
        // (`converter.go:664-671 @ v1.32.0`).
        (SearchAttrType::Int, FilterValue::Float(value)) => Ok(SqlValue::Float(*value)),
        (SearchAttrType::Bool, FilterValue::Bool(value)) => Ok(SqlValue::Bool(*value)),
        (SearchAttrType::Double, FilterValue::Float(value)) => Ok(SqlValue::Float(*value)),
        (SearchAttrType::Datetime, FilterValue::Datetime(value)) => Ok(SqlValue::Timestamp(*value)),
        (SearchAttrType::Text, FilterValue::String(value)) => normalize_text_literal(value)
            .map(SqlValue::Text)
            .ok_or_else(|| {
                anyhow!("Text equality predicates require a literal that normalizes to one token")
            }),
        _ => bail!("filter value type does not match {attr_type:?} search attribute"),
    }
}

fn expect_string_filter(value: &FilterValue, attr_type: SearchAttrType) -> Result<String> {
    let FilterValue::String(value) = value else {
        bail!("filter value type does not match {attr_type:?} search attribute");
    };
    Ok(value.clone())
}

fn normalize_text_literal(value: &str) -> Option<String> {
    let mut tokens = text_search_tokens(value);
    if tokens.len() == 1 {
        tokens.pop()
    } else {
        None
    }
}

fn like_prefix(prefix: &str) -> String {
    let mut escaped = String::with_capacity(prefix.len() + 1);
    for ch in prefix.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '%' => escaped.push_str("\\%"),
            '_' => escaped.push_str("\\_"),
            ch => escaped.push(ch),
        }
    }
    escaped.push('%');
    escaped
}

fn compare_operator(op: CompareOp) -> &'static str {
    match op {
        CompareOp::Eq => "=",
        CompareOp::Ne => "<>",
        CompareOp::Lt => "<",
        CompareOp::Le => "<=",
        CompareOp::Gt => ">",
        CompareOp::Ge => ">=",
    }
}

fn system_column(field: SystemField) -> &'static str {
    // Maps a queryable system field to its `execution_visibility_current` column.
    // The generalized table uses generic names (`business_id`/`execution_type`/
    // `status_keyword`/`transition_count`) where the workflow-only table used
    // workflow-shaped ones; the workflow query surface keeps the same field names.
    match field {
        SystemField::Archetype => "archetype_id",
        SystemField::ActivityDivision => {
            // WHERE and GROUP BY must see the same public keyword. The separate
            // equality on the stored key still scopes the scan. Only constants
            // enter the expression, so user values remain parameters.
            static DIVISION: LazyLock<String> = LazyLock::new(|| {
                format!(
                    "(CASE archetype_id WHEN {} THEN '{}' ELSE archetype_id::TEXT END)",
                    crate::STORED_ACTIVITY_ARCHETYPE.0,
                    crate::ACTIVITY_DIVISION,
                )
            });
            &DIVISION
        }
        SystemField::WorkflowId => "business_id",
        SystemField::RunId => "run_id::TEXT",
        SystemField::WorkflowType => "execution_type",
        SystemField::TaskQueue => "task_queue",
        SystemField::ExecutionStatus => "status_keyword",
        SystemField::StartTime => "start_time",
        SystemField::ExecutionTime => "execution_time",
        SystemField::CloseTime => "close_time",
        SystemField::HistoryLength => "history_length",
        SystemField::ExecutionDuration => "execution_duration",
        SystemField::StateTransitionCount => "transition_count",
        SystemField::HistorySizeBytes => "history_size_bytes",
        SystemField::ParentWorkflowId => "parent_workflow_id",
        SystemField::ParentRunId => "parent_run_id::TEXT",
        SystemField::RootWorkflowId => "root_workflow_id",
        SystemField::RootRunId => "root_run_id::TEXT",
    }
}

/// Correlates a cell subquery aliased `idx` with the outer visibility row at the row's
/// version: only those cells are the run's attributes (`bounded-visibility-apply`).
const CELL_AT_ROW_VERSION: &str = "idx.namespace_id = execution_visibility_current.namespace_id \
    AND idx.run_key = execution_visibility_current.run_key \
    AND idx.authority_epoch = execution_visibility_current.authority_epoch \
    AND idx.source_transition_seq = execution_visibility_current.source_transition_seq";

/// The outer row's key and version, matched against a cell subquery's
/// [`CELL_VERSION_COLUMNS`].
const ROW_AT_VERSION: &str = "(run_key, authority_epoch, source_transition_seq)";

/// A cell's run and version.
const CELL_VERSION_COLUMNS: &str = "run_key, authority_epoch, source_transition_seq";

/// The typed value column an attribute type is queried through in
/// [`ATTR_CELL_TABLE`]. `Keyword`/`KeywordList` share the keyword column.
fn attr_value_column(attr_type: SearchAttrType) -> &'static str {
    match attr_type {
        SearchAttrType::Keyword | SearchAttrType::KeywordList => "keyword_value",
        SearchAttrType::Int => "int_value",
        SearchAttrType::Bool => "bool_value",
        SearchAttrType::Double => "double_value",
        SearchAttrType::Datetime => "datetime_value",
        SearchAttrType::Text => "text_token",
    }
}

/// The table a custom-attribute predicate scans (one shared table now); retained so
/// the per-query scan metric still has a stable label.
fn index_table(_attr_type: SearchAttrType) -> Result<&'static str> {
    Ok(ATTR_CELL_TABLE)
}

fn sort_clause(sort: SortOrder) -> &'static str {
    match sort {
        SortOrder::Workflow => "close_time DESC NULLS FIRST, start_time DESC, run_id ASC",
        SortOrder::Default => "close_time DESC NULLS LAST, start_time DESC, run_key DESC",
        SortOrder::StartTimeAsc => "start_time ASC, run_key ASC",
        SortOrder::StartTimeDesc => "start_time DESC, run_key DESC",
        SortOrder::CloseTimeAsc => "close_time ASC NULLS FIRST, run_key ASC",
        SortOrder::CloseTimeDesc => "close_time DESC NULLS LAST, run_key DESC",
    }
}

fn cursor_predicate(
    sort: SortOrder,
    token: Option<&PageToken>,
    param_offset: usize,
) -> Result<(String, Vec<SqlValue>, usize)> {
    let Some(token) = token else {
        return Ok((String::new(), Vec::new(), param_offset));
    };
    token.check_order(sort)?;
    let mut compiler = SqlCompiler::new(param_offset);
    let sql = match sort {
        SortOrder::Workflow => {
            // The run id ascends while both times descend. A single tuple '<'
            // would skip or repeat tied runs across pages
            // (common/persistence/sql/sqlplugin/postgresql/query_converter.go:141-178 @ v1.32.0).
            let start = compiler.push(SqlValue::Timestamp(token.start_time));
            let run = compiler.push(SqlValue::Uuid(token.run_key.0));
            let later =
                format!("(start_time < {start} OR (start_time = {start} AND run_id > {run}))");
            match token.close_time {
                None => format!("AND (close_time IS NOT NULL OR {later})"),
                Some(time) => {
                    let close = compiler.push(SqlValue::Timestamp(time));
                    format!("AND (close_time < {close} OR (close_time = {close} AND {later}))")
                }
            }
        }
        SortOrder::Default => {
            let close = compiler.push(SqlValue::OptionalTimestamp(token.close_time));
            let start = compiler.push(SqlValue::Timestamp(token.start_time));
            let run_key = compiler.push(SqlValue::Uuid(token.run_key.0));
            format!(
                "AND (COALESCE(close_time, '-infinity'::timestamptz), start_time, run_key) < (COALESCE({close}, '-infinity'::timestamptz), {start}, {run_key})"
            )
        }
        SortOrder::StartTimeAsc => {
            let start = compiler.push(SqlValue::Timestamp(token.start_time));
            let run_key = compiler.push(SqlValue::Uuid(token.run_key.0));
            format!("AND (start_time, run_key) > ({start}, {run_key})")
        }
        SortOrder::StartTimeDesc => {
            let start = compiler.push(SqlValue::Timestamp(token.start_time));
            let run_key = compiler.push(SqlValue::Uuid(token.run_key.0));
            format!("AND (start_time, run_key) < ({start}, {run_key})")
        }
        SortOrder::CloseTimeAsc => {
            let close = compiler.push(SqlValue::OptionalTimestamp(token.close_time));
            let run_key = compiler.push(SqlValue::Uuid(token.run_key.0));
            format!(
                "AND (COALESCE(close_time, '-infinity'::timestamptz), run_key) > (COALESCE({close}, '-infinity'::timestamptz), {run_key})"
            )
        }
        SortOrder::CloseTimeDesc => {
            let close = compiler.push(SqlValue::OptionalTimestamp(token.close_time));
            let run_key = compiler.push(SqlValue::Uuid(token.run_key.0));
            format!(
                "AND (COALESCE(close_time, '-infinity'::timestamptz), run_key) < (COALESCE({close}, '-infinity'::timestamptz), {run_key})"
            )
        }
    };
    Ok((sql, compiler.values, compiler.next_param))
}

fn bind_sql_values<'q>(
    mut query: Query<'q, Postgres, PgArguments>,
    values: &[SqlValue],
) -> Query<'q, Postgres, PgArguments> {
    for value in values {
        query = match value {
            SqlValue::Bool(value) => query.bind(*value),
            SqlValue::Float(value) => query.bind(*value),
            SqlValue::Int(value) => query.bind(*value),
            SqlValue::OptionalTimestamp(value) => query.bind(*value),
            SqlValue::Text(value) => query.bind(value.clone()),
            SqlValue::Timestamp(value) => query.bind(*value),
            SqlValue::Uuid(value) => query.bind(*value),
            SqlValue::Bools(values) => query.bind(values),
            SqlValue::Floats(values) => query.bind(values),
            SqlValue::Ints(values) => query.bind(values),
            SqlValue::Strings(values) => query.bind(values),
            SqlValue::Timestamps(values) => query.bind(values),
        };
    }
    query
}

fn count_sql(filter: &CompiledFilter, text: TextMatch) -> Result<(String, Vec<SqlValue>)> {
    let (filter_sql, values, _next_param) = compile_filter(filter, text, 2)?;
    let archetype_sql = archetype_clause(filter);
    let sql = format!(
        r#"
        SELECT COUNT(*) AS total_count
        FROM execution_visibility_current
        WHERE namespace_id = $1
          AND lifecycle_state <> 2
          {archetype_sql}
          {filter_sql}
        "#
    );
    Ok((sql, values))
}

/// How often a read that a client's call begins with is tried before its
/// serialization conflict reaches the client, as storage's own reads are. A
/// change of the registered attributes is tried as often.
const READ_ATTEMPTS: u32 = 5;

async fn count_without_group(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    filter: &CompiledFilter,
    text: TextMatch,
) -> Result<CountResult> {
    let (sql, values) = count_sql(filter, text)?;

    // SQL safety: the compiler supplies every identifier. Request values only
    // reach the statement through bound parameters.
    let query = sqlx::query(AssertSqlSafe(sql.as_str())).bind(namespace_id.0);
    let query = bind_sql_values(query, &values);
    let row = query.fetch_one(connection).await?;

    Ok(CountResult {
        total_count: row.try_get("total_count")?,
        groups: Vec::new(),
    })
}

// SUM over BIGINT is NUMERIC. Cast the total of the stripes back to the
// counter's type before decoding it as i64.
const ROLLUP_SQL: &str = "
    SELECT value, SUM(counter)::BIGINT AS counter
    FROM execution_visibility_rollup
    WHERE namespace_id = $1 AND archetype_id = $2 AND dimension = $3
    GROUP BY value
    HAVING SUM(counter) <> 0";

/// A single statement gives both counts the same snapshot across concurrent
/// status changes and deletions. Start the deduction at the division lookup
/// index. A scalar keyword has one cell per run version, and matching the
/// current version excludes both staged cells and cells awaiting cleanup.
fn default_status_sql() -> String {
    format!(
        "SELECT totals.value, totals.counter - COALESCE(divided.n, 0) AS counter
         FROM ({ROLLUP_SQL}) totals
         LEFT JOIN (
             SELECT ve.status_keyword, COUNT(*) AS n
             FROM {ATTR_CELL_TABLE} idx
             JOIN execution_visibility_current ve
               ON ve.namespace_id = idx.namespace_id AND ve.run_key = idx.run_key
              AND ve.authority_epoch = idx.authority_epoch
              AND ve.source_transition_seq = idx.source_transition_seq
             WHERE idx.namespace_id = $1 AND idx.attr_id = $4 AND idx.attr_type = {}
               AND ve.archetype_id = $2 AND ve.lifecycle_state <> 2
             GROUP BY ve.status_keyword
         ) divided ON divided.status_keyword = totals.value
         WHERE totals.counter > COALESCE(divided.n, 0)",
        SearchAttrType::Keyword.to_db_smallint()
    )
}

async fn count_system_group(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    filter: &CompiledFilter,
    text: TextMatch,
    field: SystemField,
) -> Result<CountResult> {
    if field == SystemField::ExecutionStatus
        && let Some(division) = filter.default_division_id()
    {
        // SQL safety: the statement contains only fixed identifiers and type
        // constants. Both namespace and registry ids are bound.
        let rows = sqlx::query(AssertSqlSafe(default_status_sql()))
            .bind(namespace_id.0)
            .bind(i64::from(ArchetypeId::WORKFLOW.0))
            .bind(RollupDimension::ExecutionStatus.to_db_smallint())
            .bind(i64_from_u64(division.0, "division attribute id")?)
            .fetch_all(connection)
            .await?;
        return rows_to_count_result(rows, true);
    }
    let (filter_sql, values, _next_param) = compile_filter(filter, text, 2)?;
    let archetype_sql = archetype_clause(filter);
    let group_column = system_column(field);
    let sql = format!(
        r#"
        SELECT {group_column} AS group_value, COUNT(*) AS group_count
        FROM execution_visibility_current
        WHERE namespace_id = $1
          AND lifecycle_state <> 2
          {archetype_sql}
          {filter_sql}
        GROUP BY {group_column}
        "#
    );

    // SQL safety: the compiler supplies every identifier. Request values only
    // reach the statement through bound parameters.
    let query = sqlx::query(AssertSqlSafe(sql.as_str())).bind(namespace_id.0);
    let query = bind_sql_values(query, &values);
    let rows = query.fetch_all(connection).await?;
    let mut groups = Vec::new();
    for row in rows {
        let count = row.try_get("group_count")?;
        let value = system_group_value(field, &row)?;
        groups.push(RollupCounter { value, count });
    }
    Ok(CountResult::grouped(
        groups,
        field == SystemField::ExecutionStatus,
    ))
}

async fn count_custom_group(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    filter: &CompiledFilter,
    text: TextMatch,
    name: &str,
    attr_id: AttrId,
    attr_type: SearchAttrType,
) -> Result<CountResult> {
    let (sql, values) = custom_group_sql(filter, text, attr_id, attr_type)?;

    // SQL safety: the compiler supplies every identifier. Request values only
    // reach the statement through bound parameters.
    let query = sqlx::query(AssertSqlSafe(sql.as_str())).bind(namespace_id.0);
    let query = bind_sql_values(query, &values);
    let rows = query.fetch_all(connection).await?;
    let mut groups = Vec::with_capacity(rows.len());
    for row in rows {
        let count = row.try_get("group_count")?;
        groups.push((custom_group_value(attr_type, &row)?, count));
    }
    Ok(CountResult::grouped_attributes(name, groups))
}

/// The Count grouped by a custom attribute: each listed row joined with its attribute's
/// cell at the row's version.
fn custom_group_sql(
    filter: &CompiledFilter,
    text: TextMatch,
    attr_id: AttrId,
    attr_type: SearchAttrType,
) -> Result<(String, Vec<SqlValue>)> {
    if matches!(
        attr_type,
        SearchAttrType::KeywordList | SearchAttrType::Text
    ) {
        bail!("group-by is not supported for KeywordList or Text search attributes");
    }
    let table = index_table(attr_type)?;
    let column = attr_value_column(attr_type);
    // Keep NULL distinct from '' until CountResult::grouped_attributes formats
    // the buckets (common/persistence/sql/sqlplugin/visibility.go:217-223 @ v1.32.0).
    let type_id = attr_type.to_db_smallint();
    let (filter_sql, mut values, next_param) = compile_filter(filter, text, 2)?;
    let archetype_sql = archetype_clause(filter);
    let attr_placeholder = format!("${next_param}");
    values.push(SqlValue::Int(i64_from_u64(
        attr_id.0,
        "search attribute id",
    )?));
    let sql = format!(
        r#"
        SELECT idx.{column} AS group_value, COUNT(*) AS group_count
        FROM (
            SELECT *
            FROM execution_visibility_current
            WHERE namespace_id = $1
              AND lifecycle_state <> 2
              {archetype_sql}
              {filter_sql}
        ) ve
        LEFT JOIN {table} idx ON idx.run_key = ve.run_key
            AND idx.namespace_id = ve.namespace_id
            AND idx.authority_epoch = ve.authority_epoch
            AND idx.source_transition_seq = ve.source_transition_seq
            AND idx.attr_id = {attr_placeholder}
            AND idx.attr_type = {type_id}
        GROUP BY idx.{column}
        "#
    );
    Ok((sql, values))
}

fn system_group_value(field: SystemField, row: &PgRow) -> Result<String> {
    Ok(match field {
        // `ExecutionStatus` now groups by the generic `status_keyword` TEXT column,
        // so it falls through to the string branch below (no enum decode).
        SystemField::StartTime | SystemField::ExecutionTime | SystemField::CloseTime => row
            .try_get::<Option<time::OffsetDateTime>, _>("group_value")?
            .map(|value| value.to_string())
            .unwrap_or_default(),
        SystemField::HistoryLength
        | SystemField::ExecutionDuration
        | SystemField::StateTransitionCount
        | SystemField::HistorySizeBytes => row
            .try_get::<Option<i64>, _>("group_value")?
            .map(|value| value.to_string())
            .unwrap_or_default(),
        _ => row
            .try_get::<Option<String>, _>("group_value")?
            .unwrap_or_default(),
    })
}

fn custom_group_value(attr_type: SearchAttrType, row: &PgRow) -> Result<Option<String>> {
    Ok(match attr_type {
        SearchAttrType::Keyword => row.try_get("group_value")?,
        SearchAttrType::Int => row
            .try_get::<Option<i64>, _>("group_value")?
            .map(|value| value.to_string()),
        SearchAttrType::Bool => row
            .try_get::<Option<bool>, _>("group_value")?
            .map(|value| value.to_string()),
        SearchAttrType::Double => row
            .try_get::<Option<f64>, _>("group_value")?
            .map(|value| value.to_string()),
        SearchAttrType::Datetime => row
            .try_get::<Option<time::OffsetDateTime>, _>("group_value")?
            .map(|value| value.to_string()),
        SearchAttrType::KeywordList | SearchAttrType::Text => {
            bail!("group-by is not supported for KeywordList or Text search attributes")
        }
    })
}

fn rows_to_count_result(rows: Vec<PgRow>, status: bool) -> Result<CountResult> {
    let mut groups = Vec::new();
    for row in rows {
        let count = row.try_get("counter")?;
        groups.push(RollupCounter {
            value: row.try_get("value")?,
            count,
        });
    }
    Ok(CountResult::grouped(groups, status))
}

/// Selects a stored visibility row, filtered by `$filter`.
macro_rules! execution_row_select {
    ($filter:literal) => {
        concat!(
            "SELECT run_key, namespace_id, archetype_id, business_id, run_id, authority_epoch, ",
            "source_transition_seq, status_keyword, lifecycle_state, start_time, update_time, ",
            "close_time, execution_type, task_queue, transition_count, memo_blob, memo_parts, ",
            "execution_time, execution_duration, history_length, history_size_bytes, ",
            "parent_workflow_id, parent_run_id, root_workflow_id, root_run_id ",
            "FROM execution_visibility_current WHERE ",
            $filter
        )
    };
}

/// The apply's read of a run's stored row, by the table's whole primary key (V050).
const READ_EXECUTION_ROW_SQL: &str =
    execution_row_select!("namespace_id = $1 AND archetype_id = $2 AND run_key = $3");

async fn get_execution_row(
    permit: &mut DsqlPermit,
    run_key: RunKey,
) -> Result<Option<ExecutionRow>> {
    let sql = execution_row_select!("run_key = $1");
    let row = sqlx::query(sql)
        .bind(run_key.0)
        .fetch_optional(permit.connection()?)
        .await?;
    if row
        .as_ref()
        .map(|row| row.try_get::<Option<i32>, _>("memo_parts"))
        .transpose()?
        .flatten()
        .is_some()
    {
        // The probe cannot bind a split memo to its parts across autocommit reads.
        let mut tx = permit.begin_read_only().await?;
        let row = sqlx::query(sql)
            .bind(run_key.0)
            .fetch_optional(&mut *tx)
            .await?;
        let result = match row {
            Some(row) => Some(row_to_execution(&mut tx, row).await?),
            None => None,
        };
        tx.commit().await?;
        Ok(result)
    } else {
        match row {
            Some(row) => Ok(Some(row_to_execution(permit.connection()?, row).await?)),
            None => Ok(None),
        }
    }
}

async fn read_execution_row(
    connection: &mut PgConnection,
    namespace_id: NamespaceId,
    archetype_id: ArchetypeId,
    run_key: RunKey,
) -> Result<(Option<ExecutionRow>, Option<i32>)> {
    #[cfg(all(test, feature = "dsql-integration"))]
    apply_faults::fire(apply_faults::Fault::StoredRowRead(run_key))?;
    let row = sqlx::query(READ_EXECUTION_ROW_SQL)
        .bind(namespace_id.0)
        .bind(i64::from(archetype_id.0))
        .bind(run_key.0)
        .fetch_optional(&mut *connection)
        .await?;
    match row {
        Some(row) => {
            let parts = row.try_get("memo_parts")?;
            Ok((Some(row_to_execution(connection, row).await?), parts))
        }
        None => Ok((None, None)),
    }
}

/// Add one rollup delta to its striped counter row.
async fn upsert_rollup_row(connection: &mut PgConnection, entry: &RollupDelta) -> Result<()> {
    #[cfg(all(test, feature = "dsql-integration"))]
    apply_faults::fire(apply_faults::Fault::RollupUpsert(entry.namespace_id))?;
    let started = Instant::now();
    let result = sqlx::query(
        r#"
        INSERT INTO execution_visibility_rollup
            (namespace_id, archetype_id, dimension, value, stripe, counter)
        VALUES ($1, $2, $3, $4, $5, $6)
        ON CONFLICT (namespace_id, archetype_id, dimension, value, stripe) DO UPDATE
        SET counter = execution_visibility_rollup.counter + EXCLUDED.counter
        "#,
    )
    .bind(entry.namespace_id.0)
    .bind(i64::from(entry.archetype_id.0))
    .bind(entry.dimension.to_db_smallint())
    .bind(&entry.value)
    .bind(entry.stripe)
    .bind(entry.delta)
    .execute(connection)
    .await;
    storage_metrics::record_dsql_statement_duration(
        "projection_apply",
        "upsert_rollup",
        started.elapsed(),
    );
    result?;
    Ok(())
}

async fn row_to_execution(
    connection: &mut PgConnection,
    row: sqlx::postgres::PgRow,
) -> Result<ExecutionRow> {
    let memo = memo_parts::read(connection, &row).await?;
    let business_id: String = row.try_get("business_id")?;
    let run_id_uuid = row.try_get::<Uuid, _>("run_id")?;
    let status_keyword: String = row.try_get("status_keyword")?;
    let lifecycle_state =
        VisibilityLifecycleState::try_from(row.try_get::<i16, _>("lifecycle_state")?)?;
    let source_transition_seq = row.try_get::<i64, _>("source_transition_seq")?;
    let transition_count: i64 = row.try_get("transition_count")?;
    let close_time: Option<time::OffsetDateTime> = row.try_get("close_time")?;
    // The index queries by `status_keyword`; the typed `status` is derived for the
    // workflow archetype's ListInfo view only and is not the query key (Req 10.5).
    let status = workflow_status_from_keyword(&status_keyword).unwrap_or(ExecutionStatus::Running);
    Ok(ExecutionRow {
        run_key: RunKey(row.try_get::<Uuid, _>("run_key")?),
        namespace_id: NamespaceId(row.try_get::<Uuid, _>("namespace_id")?),
        archetype_id: ArchetypeId(u32::try_from(row.try_get::<i64, _>("archetype_id")?)?),
        business_id: business_id.clone(),
        workflow_id: tokeira_types::WorkflowId(business_id.clone()),
        run_id: tokeira_types::RunId(run_id_uuid),
        authority_epoch: row.try_get("authority_epoch")?,
        source_transition_seq: TransitionSeq(source_transition_seq as u64),
        status_keyword,
        lifecycle_state,
        workflow_type: tokeira_types::WorkflowType(
            row.try_get::<Option<String>, _>("execution_type")?
                .unwrap_or_default(),
        ),
        task_queue: tokeira_types::TaskQueueName(row.try_get("task_queue")?),
        status,
        start_time: row.try_get("start_time")?,
        update_time: row.try_get("update_time")?,
        execution_time: row.try_get("execution_time")?,
        close_time,
        history_length: row.try_get("history_length")?,
        execution_duration: row.try_get("execution_duration")?,
        state_transition_count: transition_count,
        history_size_bytes: row
            .try_get::<Option<i64>, _>("history_size_bytes")?
            .unwrap_or(0),
        parent_workflow_id: row
            .try_get::<Option<String>, _>("parent_workflow_id")?
            .map(tokeira_types::WorkflowId),
        parent_run_id: row
            .try_get::<Option<Uuid>, _>("parent_run_id")?
            .map(tokeira_types::RunId),
        root_workflow_id: tokeira_types::WorkflowId(
            row.try_get::<Option<String>, _>("root_workflow_id")?
                .unwrap_or(business_id),
        ),
        root_run_id: tokeira_types::RunId(
            row.try_get::<Option<Uuid>, _>("root_run_id")?
                .unwrap_or(run_id_uuid),
        ),
        memo,
        search_attributes: SearchAttributes::default(),
        transition_count,
        search_attr_generation: 0,
        search_attr_version: 0,
    })
}

fn row_to_attr_descriptor(row: PgRow) -> Result<AttrDescriptor> {
    let attr_id: i64 = row.try_get("attr_id")?;
    let attr_type: i16 = row.try_get("attr_type")?;
    Ok(AttrDescriptor {
        attr_id: attr_id_from_i64(attr_id)?,
        attr_type: SearchAttrType::try_from(attr_type)?,
    })
}

fn deterministic_attr_id(namespace_id: NamespaceId, name: &str) -> AttrId {
    let uuid = dsql_spread_uuid(&[b"search-attr", namespace_id.0.as_bytes(), name.as_bytes()]);
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&uuid.as_bytes()[8..]);
    let value = u64::from_be_bytes(bytes) & i64::MAX as u64;
    AttrId(value.max(1))
}

fn attr_id_from_i64(value: i64) -> Result<AttrId> {
    if value < 0 {
        bail!("search attribute id {value} is negative");
    }
    Ok(AttrId(value as u64))
}

fn decode_optional_memo(data: Option<Vec<u8>>) -> Result<Option<Memo>> {
    data.map(|bytes| codec::decode_memo(&bytes)).transpose()
}

#[cfg(test)]
fn merge_memo(existing: Option<Memo>, patch: &Memo) -> Memo {
    let mut memo = existing.unwrap_or_default();
    memo.0.extend(patch.0.clone());
    memo
}

#[cfg(test)]
fn resolve_final_vis_state(
    context: &tokeira_storage::ProjectionContext,
    run_key: RunKey,
) -> ExecutionRow {
    ExecutionRow {
        run_key,
        namespace_id: context.namespace_id,
        archetype_id: context.archetype_id,
        business_id: context.business_id.clone(),
        workflow_id: context.workflow_id.clone(),
        run_id: context.run_id,
        authority_epoch: context.authority_epoch,
        source_transition_seq: TransitionSeq(context.state_transition_count as u64),
        status_keyword: context.status_keyword.clone(),
        lifecycle_state: context.lifecycle_state,
        workflow_type: context.workflow_type.clone(),
        task_queue: context.task_queue.clone(),
        status: context.execution_status,
        start_time: context.start_time,
        update_time: context.update_time,
        execution_time: context.execution_time,
        close_time: context.close_time,
        history_length: context.history_length,
        execution_duration: context.execution_duration,
        state_transition_count: context.state_transition_count,
        history_size_bytes: context.history_size_bytes,
        parent_workflow_id: context.parent_workflow_id.clone(),
        parent_run_id: context.parent_run_id,
        root_workflow_id: context
            .root_workflow_id
            .clone()
            .unwrap_or_else(|| context.workflow_id.clone()),
        root_run_id: context.root_run_id.unwrap_or(context.run_id),
        memo: context.memo.clone(),
        search_attributes: context.search_attributes.clone(),
        transition_count: context.transition_count,
        search_attr_generation: context.search_attr_generation,
        search_attr_version: 0,
    }
}

/// SQL fragment that forces the query's archetype scope, or empty for an
/// all-archetype query. The id is inlined because it is trusted (an `ArchetypeId`
/// from our own code, never user input) — consistent with the other inlined
/// system-column predicates in this module.
fn archetype_clause(filter: &CompiledFilter) -> String {
    filter
        .archetype
        .map(|a| format!("AND archetype_id = {}", i64::from(a.0)))
        .unwrap_or_default()
}

fn i64_from_u64(value: u64, field: &str) -> Result<i64> {
    i64::try_from(value).map_err(|_| anyhow!("{field} {value} exceeds i64 range"))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use proptest::prelude::*;
    use sqlx::{Arguments, Execute};
    use time::OffsetDateTime;
    use tokeira_storage::ProjectionContext;
    #[cfg(feature = "dsql-integration")]
    use tokeira_storage::dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig};
    use tokeira_types::{
        Payload, RunId, SearchAttrValue, TaskQueueName, VisibilityLifecycleState, WorkflowId,
        WorkflowType,
    };

    use super::*;
    use crate::types::{workflow_lifecycle_state, workflow_status_keyword};

    #[tokio::test]
    async fn keyword_nul_never_reaches_a_dsql_bind() {
        let store = crate::InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::nil());
        store
            .register_attr(ns, "Tags".into(), SearchAttrType::KeywordList)
            .await
            .unwrap();
        let text = |value: &str| SqlValue::Text(value.to_owned());
        let keep = || SqlValue::Strings(vec!["keep".to_owned()]);
        for (query, binds) in [
            (r"WorkflowId = 'x\0'", vec![]),
            ("WorkflowId NOT STARTS_WITH 'x\0'", vec![]),
            (
                r"WorkflowId BETWEEN 'a\0' AND 'z\0'",
                vec![
                    ("business_id > $", text("a")),
                    ("business_id <= $", text("z")),
                ],
            ),
            (
                r"WorkflowId >= 'a\0b'",
                vec![("business_id > $", text("a"))],
            ),
            (
                r"WorkflowId < 'a\0b'",
                vec![("business_id <= $", text("a"))],
            ),
            (r"Tags != '\0'", vec![]),
            (
                r"Tags IN ('keep', 'x\0')",
                vec![("keyword_value = ANY($", keep())],
            ),
            (
                r"WorkflowId NOT IN ('x\0', 'keep')",
                vec![("business_id <> ALL($", keep())],
            ),
        ] {
            let filter =
                crate::compile_query(Some(query), ns, &store, crate::QuerySurface::Workflow)
                    .await
                    .unwrap()
                    .filter;
            let (sql, values, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();
            assert!(!sql.contains('\0'));
            let text_binds = values
                .iter()
                .filter(|value| matches!(value, SqlValue::Text(_) | SqlValue::Strings(_)))
                .count();
            assert_eq!(text_binds, binds.len(), "{query}: {sql}");
            for (operator, expected) in binds {
                let (_, rest) = sql
                    .split_once(operator)
                    .unwrap_or_else(|| panic!("{query}: {operator} missing from {sql}"));
                let param: usize = rest
                    .chars()
                    .take_while(char::is_ascii_digit)
                    .collect::<String>()
                    .parse()
                    .unwrap();
                assert_eq!(values[param - 2], expected, "{query}: {sql}");
            }
        }
    }

    #[tokio::test]
    async fn activity_division_sql_compares_and_groups_public_text_with_stored_scope() {
        let store = crate::InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::nil());
        let activity = ArchetypeId(356_119_067);
        for test in [
            "= '3332429922'",
            "!= '356119067'",
            "IN ('3332429922', 'x')",
            "NOT IN ('356119067', 'x')",
            "BETWEEN '33' AND '34'",
            "STARTS_WITH '333'",
        ] {
            let query = format!("TemporalNamespaceDivision {test} GROUP BY NamespaceDivision");
            let compiled = crate::compile_query(
                Some(&query),
                ns,
                &store,
                crate::QuerySurface::Activity(activity),
            )
            .await
            .unwrap();
            let mut filter = compiled.filter;
            filter.archetype = Some(activity);
            let (sql, _) = count_sql(&filter, TextMatch::Ordered).unwrap();
            let Some(GroupByField::System(group)) = compiled.group_by else {
                panic!("missing division")
            };
            let column = system_column(group);
            assert!(column.contains("3332429922"), "{column}");
            assert!(
                sql.contains(column) && sql.contains("AND archetype_id = 356119067"),
                "{sql}"
            );
        }
    }

    #[tokio::test]
    async fn workflow_division_sql_uses_only_the_current_version() {
        let store = crate::InMemoryVisibilityStore::default();
        let ns = NamespaceId(Uuid::nil());
        let division = store
            .register_attr(
                ns,
                "TemporalNamespaceDivision".into(),
                SearchAttrType::Keyword,
            )
            .await
            .unwrap();
        let mut filter = crate::compile_query(None, ns, &store, crate::QuerySurface::Workflow)
            .await
            .unwrap()
            .filter;
        filter.archetype = Some(ArchetypeId::WORKFLOW);
        assert_eq!(filter.default_division_id(), Some(division));
        let page = PageBounds {
            limit: 20,
            after: None,
        };
        let list = list_query(&filter, TextMatch::Ordered, SortOrder::Workflow, &page).unwrap();
        let count = count_sql(&filter, TextMatch::Ordered).unwrap();
        assert!(
            list.sql
                .contains("ORDER BY close_time DESC NULLS FIRST, start_time DESC, run_id ASC")
        );
        assert!(list.sql.contains("LIMIT $3"));
        for (sql, values) in [(list.sql, list.values), count] {
            assert!(sql.contains("AND archetype_id = 0"), "{sql}");
            let keyword = SearchAttrType::Keyword.to_db_smallint();
            assert!(sql.contains(&format!("NOT EXISTS (SELECT 1 FROM execution_visibility_attr_cell idx WHERE {CELL_AT_ROW_VERSION} AND idx.attr_id = $2 AND idx.attr_type = {keyword})")), "{sql}");
            assert_eq!(values, [SqlValue::Int(i64::try_from(division.0).unwrap())]);
        }
        let sql = default_status_sql();
        for part in [
            ROLLUP_SQL,
            "totals.counter - COALESCE(divided.n, 0)",
            "idx.namespace_id = $1 AND idx.attr_id = $4",
            "ve.archetype_id = $2 AND ve.lifecycle_state <> 2",
            "ve.authority_epoch = idx.authority_epoch",
            "ve.source_transition_seq = idx.source_transition_seq",
            "GROUP BY ve.status_keyword",
        ] {
            assert!(sql.contains(part), "{sql}");
        }
        let (sql, _) = custom_group_sql(
            &CompiledFilter::default(),
            TextMatch::Ordered,
            division,
            SearchAttrType::Keyword,
        )
        .unwrap();
        assert!(sql.contains("LEFT JOIN execution_visibility_attr_cell"));
        assert!(sql.contains("GROUP BY idx.keyword_value"));
        assert!(!sql.contains("COALESCE"));
    }

    #[test]
    fn workflow_cursor_seeks_past_tied_open_and_closed_runs() {
        for close_time in [None, Some(OffsetDateTime::UNIX_EPOCH)] {
            let token = PageToken {
                sort_order: SortOrder::Workflow,
                run_key: RunKey(Uuid::nil()),
                close_time,
                start_time: OffsetDateTime::UNIX_EPOCH,
            };
            let (sql, _, next) = cursor_predicate(SortOrder::Workflow, Some(&token), 3).unwrap();
            let old = PageToken {
                sort_order: SortOrder::Default,
                ..token
            };
            let error = cursor_predicate(SortOrder::Workflow, Some(&old), 3).unwrap_err();
            assert!(error.is::<crate::InvalidVisibilityPageToken>());
            assert!(sql.contains("start_time < $3 OR (start_time = $3 AND run_id > $4)"));
            if close_time.is_some() {
                assert!(sql.contains("close_time < $5 OR (close_time = $5"));
                assert_eq!(next, 6);
            } else {
                assert!(sql.contains("close_time IS NOT NULL OR"));
                assert_eq!(next, 5);
            }
        }
    }

    #[test]
    fn retyped_values_only_build_decodable_cells() -> Result<()> {
        let ns = NamespaceId(Uuid::nil());
        let definitions = ["Score", "Fraction", "Overflow", "Minimum", "Wrong"]
            .into_iter()
            .map(|name| {
                (
                    name.to_owned(),
                    AttrDescriptor {
                        attr_id: deterministic_attr_id(ns, name),
                        attr_type: SearchAttrType::Int,
                    },
                )
            })
            .collect();
        let mut attrs = SearchAttributes(
            [
                ("Score".into(), SearchAttrValue::Double(3.0)),
                ("Fraction".into(), SearchAttrValue::Double(3.25)),
                ("Overflow".into(), SearchAttrValue::Double(i64::MAX as f64)),
                ("Minimum".into(), SearchAttrValue::Double(i64::MIN as f64)),
                ("Wrong".into(), SearchAttrValue::Keyword("three".into())),
                ("Private".into(), SearchAttrValue::Bool(true)),
                ("Empty".into(), SearchAttrValue::KeywordList(vec![])),
            ]
            .into(),
        );
        let resolved = resolve_image_attributes(ns, &mut attrs, &definitions);
        assert_eq!(attrs.0.len(), 4);
        assert_eq!(attrs.0["Score"], SearchAttrValue::Int(3));
        assert_eq!(attrs.0["Minimum"], SearchAttrValue::Int(i64::MIN));
        assert_eq!(attrs.0["Private"], SearchAttrValue::Bool(true));
        assert!(resolved.iter().any(|(attr, _)| attr.attr_id
            == deterministic_attr_id(ns, "Private")
            && attr.attr_type == SearchAttrType::Bool));
        let image = ImageAttributes::build(&resolved)?;
        assert_eq!(image.cells.len(), 4);
        assert_eq!(image.values.len(), 4);
        Ok(())
    }

    #[test]
    fn untyped_strings_build_text_tokens_and_typed_list_values() -> Result<()> {
        let ns = NamespaceId(Uuid::nil());
        let name = "Report".to_owned();
        let attr_id = deterministic_attr_id(ns, &name);
        let definitions = HashMap::from([(
            name.clone(),
            AttrDescriptor {
                attr_id,
                attr_type: SearchAttrType::Text,
            },
        )]);
        let mut attrs = SearchAttributes(
            [(
                name.clone(),
                SearchAttrValue::Keyword("nightly report".into()),
            )]
            .into(),
        );
        let resolved = resolve_image_attributes(ns, &mut attrs, &definitions);
        let image = ImageAttributes::build(&resolved)?;
        assert!(
            image
                .cells
                .iter()
                .any(|c| c.cell.text_token.as_deref() == Some("nightly")
                    && c.attr_type == SearchAttrType::Text.to_db_smallint()
                    && c.attr_id == attr_id.0 as i64)
        );
        assert_eq!(image.values.len(), 1);
        assert_eq!(
            image.values[0].attr_type,
            SearchAttrType::Text.to_db_smallint()
        );
        let value: SearchAttrValue = codec::decode(&image.values[0].value_data)?;
        assert_eq!(value, SearchAttrValue::Text("nightly report".into()));
        assert_eq!(attrs.0[&name], value);
        Ok(())
    }

    #[test]
    fn null_and_presence_checks_require_the_registered_type() {
        let field = custom(SearchAttrType::Text);
        for compile in [compile_presence, compile_is_null] {
            let sql = compile(&field, &mut SqlCompiler::new(2)).unwrap();
            assert!(sql.contains(&format!(
                "idx.attr_type = {}",
                SearchAttrType::Text.to_db_smallint()
            )));
        }
    }

    #[test]
    fn empty_values_have_an_image_without_searchable_elements() -> Result<()> {
        for (kind, value) in [
            (
                SearchAttrType::KeywordList,
                SearchAttrValue::KeywordList(vec![]),
            ),
            (SearchAttrType::Text, SearchAttrValue::Text("  !!! ".into())),
        ] {
            let attr = AttrDescriptor {
                attr_id: AttrId(7),
                attr_type: kind,
            };
            let image = ImageAttributes::build(&[(attr, value.clone())])?;
            assert_eq!(
                image.cells.len(),
                if kind == SearchAttrType::Text { 2 } else { 1 }
            );
            assert!(image.cells[0].cell.keyword_value.is_none());
            assert!(image.cells[0].cell.text_token.is_none());
            assert_eq!(image.values.len(), 1);
            assert_eq!(
                codec::decode::<SearchAttrValue>(&image.values[0].value_data)?,
                value
            );
        }
        let actual_empty_keyword = stored_attr_cells(
            SearchAttrType::KeywordList,
            &SearchAttrValue::KeywordList(vec![String::new()]),
        )?;
        assert_eq!(actual_empty_keyword[0].keyword_value.as_deref(), Some(""));
        Ok(())
    }
    #[test]
    fn a_workflows_tokenless_text_keeps_a_value_no_token_can_match() {
        for text in ["", "  ", " !!! "] {
            let value = SearchAttrValue::Text(text.into());
            let cells = stored_attr_cells(SearchAttrType::Text, &value).unwrap();
            assert_eq!(cells.len(), 2, "{text:?}");
            assert_eq!(cells[1].discriminator, "~u1");
            assert_eq!(cells[1].text_token.as_deref(), Some("/"));
            assert!(cells[0].text_token.is_none());
            let image = ImageAttributes::build(&[(
                AttrDescriptor {
                    attr_id: AttrId(7),
                    attr_type: SearchAttrType::Text,
                },
                value,
            )])
            .unwrap();
            assert_eq!(image.values.len(), 1, "the value is kept for {text:?}");
        }
    }

    #[test]
    fn memo_patch_extends_existing_memo() {
        let mut existing_entries = BTreeMap::new();
        existing_entries.insert("one".to_owned(), Payload::new(b"1"));
        let mut patch_entries = BTreeMap::new();
        patch_entries.insert("two".to_owned(), Payload::new(b"2"));

        let merged = merge_memo(Some(Memo(existing_entries)), &Memo(patch_entries));

        assert_eq!(merged.0.len(), 2);
        assert!(merged.0.contains_key("one"));
        assert!(merged.0.contains_key("two"));
    }

    #[test]
    fn memo_patch_overwrites_existing_key() {
        let mut existing_entries = BTreeMap::new();
        existing_entries.insert("key".to_owned(), Payload::new(b"old"));
        let mut patch_entries = BTreeMap::new();
        patch_entries.insert("key".to_owned(), Payload::new(b"new"));

        let merged = merge_memo(Some(Memo(existing_entries)), &Memo(patch_entries));

        assert_eq!(merged.0["key"].data, b"new");
    }

    #[test]
    fn empty_memo_patch_preserves_existing_memo() {
        let mut existing_entries = BTreeMap::new();
        existing_entries.insert("key".to_owned(), Payload::new(b"value"));
        let existing = Memo(existing_entries.clone());

        let merged = merge_memo(Some(existing), &Memo::default());

        assert_eq!(merged, Memo(existing_entries));
    }

    #[test]
    fn projection_apply_uses_snapshot_context() {
        let context = test_projection_context(ExecutionStatus::Running);
        let run_key = RunKey(uuid_from_u128(10));

        let row = resolve_final_vis_state(&context, run_key);

        assert_eq!(row.status, ExecutionStatus::Running);
        assert_eq!(row.close_time, None);
        assert_eq!(
            row.status.to_db_smallint(),
            ExecutionStatus::Running.to_db_smallint()
        );
    }

    #[test]
    fn snapshot_context_produces_complete_closed_row_without_legacy_ops() {
        let mut context = test_projection_context(ExecutionStatus::Failed);
        let run_key = RunKey(uuid_from_u128(11));
        let closed_at = OffsetDateTime::from_unix_timestamp(300).unwrap();
        context.close_time = Some(closed_at);
        context.update_time = closed_at;
        context.status_keyword = workflow_status_keyword(ExecutionStatus::Failed);
        context.lifecycle_state = VisibilityLifecycleState::Closed;

        let row = resolve_final_vis_state(&context, run_key);

        assert_eq!(row.run_key, run_key);
        assert_eq!(row.namespace_id, context.namespace_id);
        assert_eq!(row.workflow_id, context.workflow_id);
        assert_eq!(row.run_id, context.run_id);
        assert_eq!(row.workflow_type, context.workflow_type);
        assert_eq!(row.task_queue, context.task_queue);
        assert_eq!(row.status, ExecutionStatus::Failed);
        assert_eq!(row.close_time, Some(closed_at));
    }

    #[test]
    fn keyword_list_ne_requires_a_value_and_no_match() {
        let attr_id = AttrId(7);
        let filter = CompiledFilter {
            archetype: None,
            expr: Some(FilterExpr::Compare {
                field: FieldRef::Custom {
                    name: "tags".to_owned(),
                    attr_id,
                    attr_type: SearchAttrType::KeywordList,
                },
                op: CompareOp::Ne,
                value: FilterValue::String("a".to_owned()),
            }),
        };

        let (sql, values, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();

        // A run with no cells sums to NULL, so `!=` is unknown on it, as SQL's `NOT`
        // over a NULL column is.
        assert!(!sql.contains("NOT EXISTS"), "{sql}");
        assert!(
            sql.contains("SUM(CASE WHEN idx.keyword_value = $2 THEN 1 ELSE 0 END)"),
            "{sql}"
        );
        assert!(sql.ends_with(") = 0"), "{sql}");
        assert_eq!(
            values,
            vec![SqlValue::Text("a".to_owned()), SqlValue::Int(7)]
        );
    }

    fn custom(attr_type: SearchAttrType) -> FieldRef {
        FieldRef::Custom {
            name: format!("{attr_type:?}"),
            attr_id: AttrId(9),
            attr_type,
        }
    }

    fn not(expr: FilterExpr) -> FilterExpr {
        FilterExpr::Not(Box::new(expr))
    }

    fn negated_comparisons() -> Vec<FilterExpr> {
        let keyword = || FilterValue::String("a".to_owned());
        let mut out = Vec::new();
        for attr_type in [
            SearchAttrType::Keyword,
            SearchAttrType::KeywordList,
            SearchAttrType::Text,
            SearchAttrType::Int,
        ] {
            let value = if attr_type == SearchAttrType::Int {
                FilterValue::Int(2)
            } else {
                keyword()
            };
            let field = custom(attr_type);
            out.push(FilterExpr::Compare {
                field: field.clone(),
                op: CompareOp::Ne,
                value: value.clone(),
            });
            out.push(not(FilterExpr::Compare {
                field: field.clone(),
                op: CompareOp::Eq,
                value: value.clone(),
            }));
            out.push(not(FilterExpr::In {
                field: field.clone(),
                values: vec![value.clone()],
            }));
            if matches!(attr_type, SearchAttrType::Keyword | SearchAttrType::Int) {
                out.push(not(FilterExpr::Between {
                    field: field.clone(),
                    low: value.clone(),
                    high: value.clone(),
                }));
                out.push(not(FilterExpr::Compare {
                    field: field.clone(),
                    op: CompareOp::Lt,
                    value: value.clone(),
                }));
            }
            if attr_type != SearchAttrType::Int {
                out.push(not(FilterExpr::StartsWith {
                    field,
                    prefix: "a".to_owned(),
                }));
            }
        }
        out
    }

    /// The forms that may stand in a three-valued compiled predicate for a negated
    /// comparison: a semijoin into the attribute's cells (which requires a cell), or a
    /// per-run count of matching cells (`NULL`, hence unknown, without one).
    fn requires_presence(sql: &str) -> bool {
        sql.starts_with("AND (run_key, authority_epoch, source_transition_seq) IN (SELECT ")
            || (sql.starts_with("AND EXISTS (SELECT ")
                && sql.contains("LIKE ANY(")
                && sql.ends_with("= FALSE)"))
            || (sql.starts_with("AND (SELECT SUM(CASE WHEN ") && sql.ends_with(") = 0"))
    }

    #[test]
    fn negated_comparisons_require_the_field_and_never_negate_a_two_valued_match() {
        for expr in negated_comparisons() {
            let filter = CompiledFilter {
                archetype: None,
                expr: Some(expr.clone()),
            };
            let (sql, _, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();
            assert!(!sql.contains("NOT ("), "{expr:?}: {sql}");
            assert!(!sql.contains("NOT EXISTS"), "{expr:?}: {sql}");
            assert!(requires_presence(&sql), "{expr:?}: {sql}");
        }
    }

    #[test]
    fn negated_system_comparisons_stay_null_aware_columns() {
        let close_time = FieldRef::System(SystemField::CloseTime);
        let at = FilterValue::Datetime(OffsetDateTime::UNIX_EPOCH);
        for (expr, expected) in [
            (
                not(FilterExpr::Compare {
                    field: close_time.clone(),
                    op: CompareOp::Eq,
                    value: at.clone(),
                }),
                "AND close_time <> $2",
            ),
            (
                not(FilterExpr::In {
                    field: close_time.clone(),
                    values: vec![at.clone()],
                }),
                "AND close_time <> ALL($2)",
            ),
            (
                not(FilterExpr::Between {
                    field: close_time.clone(),
                    low: at.clone(),
                    high: at.clone(),
                }),
                "AND close_time NOT BETWEEN $2 AND $3",
            ),
            (
                not(FilterExpr::IsNull {
                    field: close_time.clone(),
                }),
                "AND close_time IS NOT NULL",
            ),
            (
                not(FilterExpr::StartsWith {
                    field: FieldRef::System(SystemField::ParentWorkflowId),
                    prefix: "p".to_owned(),
                }),
                "AND parent_workflow_id NOT LIKE $2 ESCAPE '\\'",
            ),
        ] {
            let filter = CompiledFilter {
                archetype: None,
                expr: Some(expr),
            };
            assert_eq!(
                compile_filter(&filter, TextMatch::Ordered, 2).unwrap().0,
                expected
            );
        }
    }

    #[test]
    fn not_is_pushed_through_and_and_or() {
        let keyword = custom(SearchAttrType::Keyword);
        let eq = |value: &str| FilterExpr::Compare {
            field: keyword.clone(),
            op: CompareOp::Eq,
            value: FilterValue::String(value.to_owned()),
        };
        let filter = CompiledFilter {
            archetype: None,
            expr: Some(not(FilterExpr::And(
                Box::new(eq("a")),
                Box::new(not(FilterExpr::Or(Box::new(eq("b")), Box::new(eq("c"))))),
            ))),
        };
        let (sql, _, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();
        // NOT (a AND NOT (b OR c)) = (NOT a) OR (b OR c).
        assert!(!sql.contains("NOT ("), "{sql}");
        assert_eq!(sql.matches(" OR ").count(), 2, "{sql}");
        assert_eq!(sql.matches("keyword_value <> ").count(), 1, "{sql}");
        assert_eq!(sql.matches("keyword_value = ").count(), 2, "{sql}");
        // Custom `IS NULL` is the one place an anti-join is right: it is never unknown.
        let filter = CompiledFilter {
            archetype: None,
            expr: Some(not(not(FilterExpr::IsNull {
                field: keyword.clone(),
            }))),
        };
        assert!(
            compile_filter(&filter, TextMatch::Ordered, 2)
                .unwrap()
                .0
                .contains("NOT EXISTS")
        );
        let filter = CompiledFilter {
            archetype: None,
            expr: Some(not(FilterExpr::IsNull { field: keyword })),
        };
        let (sql, _, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();
        assert!(sql.starts_with("AND EXISTS ("), "{sql}");
    }

    fn arb_negatable() -> impl Strategy<Value = FilterExpr> {
        let leaf = prop::sample::select(negated_comparisons()).prop_map(|expr| match expr {
            FilterExpr::Not(inner) => *inner,
            other => other,
        });
        leaf.prop_recursive(4, 16, 2, |inner| {
            prop_oneof![
                inner.clone().prop_map(not),
                (inner.clone(), inner.clone())
                    .prop_map(|(l, r)| FilterExpr::And(Box::new(l), Box::new(r))),
                (inner.clone(), inner).prop_map(|(l, r)| FilterExpr::Or(Box::new(l), Box::new(r))),
            ]
        })
    }

    // Feature: v132-visibility-query-converter, Property 8: three-valued negation
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]
        #[test]
        fn prop_three_valued_negation_compiles_without_two_valued_not(expr in arb_negatable()) {
            let filter = CompiledFilter { archetype: None, expr: Some(expr.clone()) };
            let (sql, values, next_param) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();
            prop_assert!(!sql.contains("NOT ("), "{expr:?}: {sql}");
            prop_assert!(!sql.contains("NOT EXISTS"), "{expr:?}: {sql}");
            prop_assert_eq!(next_param, values.len() + 2);
        }
    }

    #[test]
    fn text_comparison_matches_any_phrase_and_negates_the_entire_match() {
        let field = FieldRef::Custom {
            name: "text".to_owned(),
            attr_id: AttrId(9),
            attr_type: SearchAttrType::Text,
        };
        let single = CompiledFilter {
            archetype: None,
            expr: Some(FilterExpr::Compare {
                field: field.clone(),
                op: CompareOp::Eq,
                value: FilterValue::String("Hello".to_owned()),
            }),
        };
        let multi = CompiledFilter {
            archetype: None,
            expr: Some(FilterExpr::Compare {
                field,
                op: CompareOp::Eq,
                value: FilterValue::String("hello world".to_owned()),
            }),
        };

        let (sql, values, _) = compile_filter(&single, TextMatch::Ordered, 2).unwrap();
        assert!(sql.contains("execution_visibility_attr_cell"));
        assert!(sql.contains("text_token"));
        assert_eq!(
            values,
            vec![
                SqlValue::Int(9),
                SqlValue::Strings(vec!["%/68656c6c6f/%".to_owned()])
            ]
        );
        let (sql, values, _) = compile_filter(&multi, TextMatch::Ordered, 2).unwrap();
        assert!(sql.contains("text_token LIKE ANY($3::text[])) = TRUE"));
        assert_eq!(values[0], SqlValue::Int(9));
        let SqlValue::Strings(tokens) = &values[1] else {
            panic!("expected text array")
        };
        assert_eq!(tokens.len(), 2);
        assert!(tokens.contains(&"%/68656c6c6f/%".into()));
        assert!(tokens.contains(&"%/776f726c64/%".into()));
        for expr in [
            not(multi.expr.unwrap()),
            FilterExpr::Compare {
                field: custom(SearchAttrType::Text),
                op: CompareOp::Ne,
                value: FilterValue::String("Hello world hello".into()),
            },
        ] {
            let (sql, values, _) = compile_filter(
                &CompiledFilter {
                    expr: Some(expr),
                    archetype: None,
                },
                TextMatch::Ordered,
                2,
            )
            .unwrap();
            assert!(sql.contains("idx.text_token LIKE ANY($3::text[])"));
            assert!(sql.ends_with("= FALSE)"));
            assert_eq!(values.len(), 2);
            assert_eq!(values[0], SqlValue::Int(9));
        }
    }

    #[test]
    fn mixed_numeric_membership_preserves_exact_integers() {
        let exact = 9_007_199_254_740_993;
        for (negated, expected) in [
            (false, "(value = ANY($2) OR value = ANY($3))"),
            (true, "(value <> ALL($2) AND value <> ALL($3))"),
        ] {
            let mut compiler = SqlCompiler::new(2);
            let sql = compile_membership(
                "value",
                vec![SqlValue::Int(exact), SqlValue::Float(0.5)],
                negated,
                &mut compiler,
            )
            .unwrap();
            assert_eq!(sql, expected);
            assert_eq!(
                compiler.values,
                [SqlValue::Ints(vec![exact]), SqlValue::Floats(vec![0.5])]
            );
        }
    }

    #[tokio::test]
    async fn large_memberships_bind_the_candidates_that_match_in_memory() {
        let store = crate::InMemoryVisibilityStore::default();
        let mut context = test_projection_context(ExecutionStatus::Running);
        let ns = context.namespace_id;
        let words = (0..70_000).map(|n| format!("word{n}")).collect::<Vec<_>>();
        let last = words.last().unwrap().clone();
        for (name, ty) in [
            ("Notes", SearchAttrType::Text),
            ("Kw", SearchAttrType::Keyword),
        ] {
            store.register_attr(ns, name.into(), ty).await.unwrap();
        }
        context.search_attributes = SearchAttributes(
            [
                ("Notes".into(), SearchAttrValue::Text(last.clone())),
                ("Kw".into(), SearchAttrValue::Keyword(last.clone())),
            ]
            .into(),
        );
        context.workflow_id = WorkflowId(last.clone());
        context.business_id = last.clone();
        let record = ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key: RunKey(Uuid::new_v4()),
            transition_seq: TransitionSeq(1),
            context,
        };
        crate::VisibilitySink::new(store.clone())
            .apply(&record, 0)
            .await
            .unwrap();
        for query in [
            format!("Notes = '{}'", words.join(" ")),
            format!("Kw IN ('{}')", words.join("','")),
            format!("WorkflowId IN ('{}')", words.join("','")),
        ] {
            let filter =
                crate::compile_query(Some(&query), ns, &store, crate::QuerySurface::Component)
                    .await
                    .unwrap()
                    .filter;
            let count = store.count_executions(ns, &filter, None).await.unwrap();
            assert_eq!(count.total_count, 1);
            let (sql, values, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();
            assert!(sql.contains("ANY("));
            assert!(values.len() <= 2);
            // Only exercise sqlx's argument encoding here. The filter is a
            // WHERE fragment and cannot execute on its own.
            assert!(sql.contains(&format!("${}", values.len() + 1)));
            let query = sqlx::query("SELECT $1").bind(ns.0);
            let mut query = bind_sql_values(query, &values);
            let arguments = query.take_arguments().unwrap().unwrap();
            assert_eq!(arguments.len(), values.len() + 1);
            let Some(SqlValue::Strings(array)) = values.last() else {
                panic!("expected a single text array")
            };
            assert_eq!(array.len(), words.len());
            assert!(
                array.contains(&last)
                    || array.contains(&format!("%{}%", crate::text::sequence(&last)))
            );
        }
    }

    #[test]
    fn internal_token_predicates_exclude_ordered_cells_in_both_directions() {
        let field = custom(SearchAttrType::Text);
        for term in [
            FilterExpr::In {
                field: field.clone(),
                values: vec![FilterValue::String("hello".into())],
            },
            FilterExpr::StartsWith {
                field,
                prefix: String::new(),
            },
        ] {
            for expr in [term.clone(), not(term)] {
                let (sql, _, _) = compile_filter(
                    &CompiledFilter {
                        archetype: None,
                        expr: Some(expr),
                    },
                    TextMatch::Ordered,
                    2,
                )
                .unwrap();
                assert!(sql.contains("value_discriminator <> '~u1'"), "{sql}");
            }
        }
    }

    #[test]
    fn text_in_ignores_invalid_candidates() {
        let filter = CompiledFilter {
            archetype: None,
            expr: Some(FilterExpr::In {
                field: FieldRef::Custom {
                    name: "text".to_owned(),
                    attr_id: AttrId(9),
                    attr_type: SearchAttrType::Text,
                },
                values: vec![
                    FilterValue::String("Hello".to_owned()),
                    FilterValue::String("two words".to_owned()),
                ],
            }),
        };

        let (sql, values, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();

        assert!(sql.contains("execution_visibility_attr_cell"));
        assert!(sql.contains("text_token"));
        assert_eq!(
            values,
            vec![
                SqlValue::Int(9),
                SqlValue::Strings(vec!["hello".to_owned()])
            ]
        );
    }

    /// Every compiled shape over custom attributes, one filter each.
    fn custom_attribute_filters() -> Vec<FilterExpr> {
        let field = |attr_type| FieldRef::Custom {
            name: "attribute".to_owned(),
            attr_id: AttrId(7),
            attr_type,
        };
        vec![
            FilterExpr::IsNull {
                field: field(SearchAttrType::Keyword),
            },
            FilterExpr::Compare {
                field: field(SearchAttrType::KeywordList),
                op: CompareOp::Eq,
                value: FilterValue::String("a".to_owned()),
            },
            FilterExpr::Compare {
                field: field(SearchAttrType::KeywordList),
                op: CompareOp::Ne,
                value: FilterValue::String("a".to_owned()),
            },
            FilterExpr::Compare {
                field: field(SearchAttrType::Text),
                op: CompareOp::Eq,
                value: FilterValue::String("word".to_owned()),
            },
            FilterExpr::Compare {
                field: field(SearchAttrType::Int),
                op: CompareOp::Gt,
                value: FilterValue::Int(3),
            },
            FilterExpr::In {
                field: field(SearchAttrType::Keyword),
                values: vec![
                    FilterValue::String("a".to_owned()),
                    FilterValue::String("b".to_owned()),
                ],
            },
            FilterExpr::Between {
                field: field(SearchAttrType::Int),
                low: FilterValue::Int(1),
                high: FilterValue::Int(9),
            },
            FilterExpr::StartsWith {
                field: field(SearchAttrType::Keyword),
                prefix: "pre".to_owned(),
            },
        ]
    }

    // `bounded-visibility-apply` criterion 2.2: a query matches only cells at the run's
    // current version, so it never sees two images of a run, or part of one.
    #[test]
    fn every_custom_attribute_query_matches_the_rows_version() {
        for expr in custom_attribute_filters() {
            let filter = CompiledFilter {
                archetype: None,
                expr: Some(expr.clone()),
            };
            let (sql, _, _) = compile_filter(&filter, TextMatch::Ordered, 2).unwrap();
            assert!(
                sql.contains("execution_visibility_attr_cell"),
                "{expr:?}: {sql}"
            );
            assert!(
                !sql.contains("execution_visibility_attr_index"),
                "{expr:?}: {sql}"
            );
            let correlated = sql.contains(CELL_AT_ROW_VERSION);
            let uncorrelated = sql.contains(&format!(
                "{ROW_AT_VERSION} IN (SELECT {CELL_VERSION_COLUMNS} FROM execution_visibility_attr_cell"
            ));
            assert!(
                correlated || uncorrelated,
                "{expr:?} matches the row's version: {sql}"
            );
        }
        let (sql, _) = custom_group_sql(
            &CompiledFilter::default(),
            TextMatch::Ordered,
            AttrId(7),
            SearchAttrType::Keyword,
        )
        .unwrap();
        assert!(
            sql.contains("idx.authority_epoch = ve.authority_epoch"),
            "{sql}"
        );
        assert!(
            sql.contains("idx.source_transition_seq = ve.source_transition_seq"),
            "{sql}"
        );
    }

    #[test]
    fn like_prefix_escapes_semantic_like_characters() {
        assert_eq!(like_prefix(""), "%");
        assert_eq!(like_prefix("abc"), "abc%");
        assert_eq!(like_prefix(r"%_\"), r"\%\_\\%");
        assert_eq!(like_prefix(r"a\b"), r"a\\b%");
    }

    prop_compose! {
        fn arb_search_attr_value()(
            variant in 0u8..7,
            text in "[a-zA-Z0-9 _%-]{0,24}",
            int_value in any::<i64>(),
            bool_value in any::<bool>(),
            double_value in any::<f64>(),
            timestamp in -1_000_000i64..1_000_000,
            list in proptest::collection::vec("[a-z]{0,8}", 0..6),
        ) -> SearchAttrValue {
            match variant {
                0 => SearchAttrValue::Keyword(text),
                1 => SearchAttrValue::KeywordList(list),
                2 => SearchAttrValue::Int(int_value),
                3 => SearchAttrValue::Bool(bool_value),
                4 => SearchAttrValue::Double(double_value),
                5 => SearchAttrValue::Datetime(
                    OffsetDateTime::from_unix_timestamp(timestamp).unwrap(),
                ),
                _ => SearchAttrValue::Text(text),
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: dsql-connector-sqlx-09, Property 2: SQL structure never contains request text.
        #[test]
        fn compiled_filter_keeps_text_in_ordered_binds(
            inputs in prop::collection::vec((any::<String>(), any::<bool>(), any::<u16>()), 1..16),
            offset in 2usize..20,
            disjunction in any::<bool>(),
            negate in any::<bool>(),
        ) {
            let mut expected = Vec::new();
            let mut request_text = Vec::new();
            let mut expressions = Vec::new();
            for (text, custom, attr_id) in inputs {
                let value = format!("~request-value:{text}~");
                let name = format!("~request-name:{text}~");
                let field = if custom {
                    expected.push(SqlValue::Int(i64::from(attr_id)));
                    FieldRef::Custom {
                        name: name.clone(),
                        attr_id: AttrId(u64::from(attr_id)),
                        attr_type: SearchAttrType::Keyword,
                    }
                } else {
                    FieldRef::System(SystemField::WorkflowId)
                };
                expected.push(SqlValue::Text(value.clone()));
                expressions.push(FilterExpr::Compare {
                    field,
                    op: CompareOp::Eq,
                    value: FilterValue::String(value.clone()),
                });
                request_text.extend([value, name]);
            }
            let expr = expressions.into_iter().reduce(|left, right| {
                if disjunction {
                    FilterExpr::Or(Box::new(left), Box::new(right))
                } else {
                    FilterExpr::And(Box::new(left), Box::new(right))
                }
            }).expect("strategy generates at least one expression");
            let filter = CompiledFilter {
                archetype: None,
                expr: Some(if negate { FilterExpr::Not(Box::new(expr)) } else { expr }),
            };
            let (sql, values, next_param) = compile_filter(&filter, TextMatch::Ordered, offset).unwrap();
            for text in request_text {
                prop_assert!(!sql.contains(&text), "request text leaked into SQL: {:?}", sql);
            }
            // $1 is the enclosing query's namespace bind, reused by custom-attribute subqueries.
            let placeholders: Vec<usize> = sql.split('$').skip(1).map(|suffix| {
                suffix.chars().take_while(char::is_ascii_digit)
                    .collect::<String>().parse::<usize>().unwrap()
            }).filter(|parameter| *parameter != 1).collect();
            prop_assert_eq!(placeholders, (offset..offset + expected.len()).collect::<Vec<_>>());
            prop_assert_eq!(next_param, offset + expected.len());
            prop_assert_eq!(values, expected);
        }

        #[test]
        fn search_attr_value_codec_round_trips(value in arb_search_attr_value()) {
            let encoded = codec::encode(&value).unwrap();
            let decoded = codec::decode::<SearchAttrValue>(&encoded).unwrap();
            prop_assert_eq!(decoded, value);
        }

        #[test]
        fn like_prefix_escape_property(prefix in "[%_\\\\a-zA-Z0-9]{0,32}") {
            let escaped = like_prefix(&prefix);
            prop_assert!(escaped.ends_with('%'));
            prop_assert_eq!(escaped.matches('%').count(), prefix.matches('%').count() + 1);
            prop_assert_eq!(escaped.matches('_').count(), prefix.matches('_').count());
            let expected_backslashes = prefix.matches('\\').count() * 2
                + prefix.matches('%').count()
                + prefix.matches('_').count();
            prop_assert_eq!(escaped.matches('\\').count(), expected_backslashes);
        }

        #[test]
        fn visibility_snapshot_context_is_authoritative(
            snapshot_status in arb_execution_status(),
            run_key in any::<u128>(),
        ) {
            let context = test_projection_context(snapshot_status);

            let row = resolve_final_vis_state(&context, RunKey(uuid_from_u128(run_key)));

            prop_assert_eq!(row.status, snapshot_status);
            prop_assert_eq!(row.close_time, context.close_time);
        }
    }

    fn uuid_from_u128(value: u128) -> uuid::Uuid {
        uuid::Uuid::from_u128(value)
    }

    pub(super) fn test_projection_context(status: ExecutionStatus) -> ProjectionContext {
        ProjectionContext {
            archetype_id: ArchetypeId::WORKFLOW,
            namespace_id: NamespaceId(uuid_from_u128(1)),
            business_id: "workflow".to_owned(),
            authority_epoch: 0,
            status_keyword: workflow_status_keyword(status),
            lifecycle_state: workflow_lifecycle_state(status),
            workflow_id: WorkflowId("workflow".to_owned()),
            run_id: RunId(uuid_from_u128(2)),
            workflow_type: WorkflowType("workflow_type".to_owned()),
            task_queue: TaskQueueName("queue".to_owned()),
            execution_status: status,
            start_time: OffsetDateTime::from_unix_timestamp(100).unwrap(),
            update_time: OffsetDateTime::from_unix_timestamp(100).unwrap(),
            execution_time: None,
            close_time: None,
            history_length: 1,
            execution_duration: None,
            state_transition_count: 1,
            transition_count: 1,
            history_size_bytes: 0,
            parent_workflow_id: None,
            parent_run_id: None,
            root_workflow_id: Some(WorkflowId("workflow".to_owned())),
            root_run_id: Some(RunId(uuid_from_u128(2))),
            search_attr_generation: 0,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
        }
    }

    fn arb_execution_status() -> impl Strategy<Value = ExecutionStatus> {
        prop_oneof![
            Just(ExecutionStatus::Running),
            Just(ExecutionStatus::Paused),
            Just(ExecutionStatus::Completed),
            Just(ExecutionStatus::Failed),
            Just(ExecutionStatus::Cancelled),
            Just(ExecutionStatus::Terminated),
            Just(ExecutionStatus::ContinuedAsNew),
            Just(ExecutionStatus::TimedOut),
        ]
    }

    // Feature: on-conflict-row-counts, Property 8: The visibility row follows the newest version
    // Checked where it is decided: `upsert_execution_row`'s answer gates every
    // replacement and clear of a run's search-attribute index rows, and the race
    // that lets a stale record past its caller's version check can't be staged
    // deterministically through the store's API.
    #[cfg(feature = "dsql-integration")]
    #[test]
    fn dsql_a_visibility_row_applies_only_a_newer_version() -> Result<()> {
        let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
            return Ok(());
        };
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let (pool, store) = runtime.block_on(async {
            let pool = sqlx::PgPool::connect(&url).await?;
            let config = DsqlPoolConfig {
                // nextest starts this test in its crate directory, not the workspace root.
                migration: MigrationConfig {
                    migrations_dir: std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                        .join("../tokeira-storage/migrations"),
                },
                ..DsqlPoolConfig::default()
            };
            let store = DsqlStore::from_database_url_for_tests(url.clone(), config).await?;
            store
                .migration_runner()
                .apply(&pool, DsqlPoolConfig::default().shard_count)
                .await?;
            Ok::<_, anyhow::Error>((pool, store))
        })?;
        // Every pair of stored and incoming versions, each an (authority epoch,
        // transition) pair, over two epochs and two transitions. The pairs include
        // equal, older and newer versions, and a newer epoch with an earlier
        // transition.
        let versions = [(1i64, 1u64), (1, 2), (2, 1), (2, 2)];
        let pairs = versions
            .into_iter()
            .flat_map(|stored| versions.into_iter().map(move |incoming| (stored, incoming)));
        for (stored, incoming) in pairs {
            runtime
                .block_on(async {
                    let run_key = RunKey(uuid::Uuid::new_v4());
                    let mut row = resolve_final_vis_state(
                        &test_projection_context(ExecutionStatus::Running),
                        run_key,
                    );
                    row.authority_epoch = stored.0;
                    row.source_transition_seq = TransitionSeq(stored.1);
                    row.task_queue = TaskQueueName("stored".to_owned());
                    let mut next = row.clone();
                    next.authority_epoch = incoming.0;
                    next.source_transition_seq = TransitionSeq(incoming.1);
                    next.task_queue = TaskQueueName("incoming".to_owned());
                    let mut connection = pool.acquire().await?;
                    anyhow::ensure!(
                        upsert_execution_row(&mut connection, &row, None, None, false).await?,
                        "the fixture row wasn't applied"
                    );
                    let applied =
                        upsert_execution_row(&mut connection, &next, None, None, false).await?;
                    let mut permit = store
                        .connection_director()
                        .acquire(DbClass::Projection)
                        .await?;
                    let kept = get_execution_row(&mut permit, run_key)
                        .await?
                        .ok_or_else(|| anyhow!("the row is stored"))?;
                    sqlx::query("DELETE FROM execution_visibility_current WHERE run_key = $1")
                        .bind(run_key.0)
                        .execute(&mut *connection)
                        .await?;
                    let newer = incoming > stored;
                    let expected = if newer { "incoming" } else { "stored" };
                    anyhow::ensure!(
                        applied == newer && kept.task_queue.0 == expected,
                        "answered applied {applied} and kept {}, expected {expected}",
                        kept.task_queue.0
                    );
                    Ok::<_, anyhow::Error>(())
                })
                .map_err(|error| anyhow!("stored {stored:?}, incoming {incoming:?}: {error:#}"))?;
        }
        runtime.block_on(async {
            pool.close().await;
            store.shutdown().await
        })
    }

    /// The live store over a migrated cluster, or none when no cluster is configured.
    #[cfg(feature = "dsql-integration")]
    async fn live_store() -> Result<Option<(DsqlStore, DsqlVisibilityStore)>> {
        let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
            return Ok(None);
        };
        let pool = sqlx::PgPool::connect(&url).await?;
        let config = DsqlPoolConfig {
            // nextest starts this test in its crate directory, not the workspace root.
            migration: MigrationConfig {
                migrations_dir: std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            ..DsqlPoolConfig::default()
        };
        let store = DsqlStore::from_database_url_for_tests(url, config).await?;
        store
            .migration_runner()
            .apply(&pool, DsqlPoolConfig::default().shard_count)
            .await?;
        pool.close().await;
        let visibility = DsqlVisibilityStore::new(store.connection_director_arc());
        Ok(Some((store, visibility)))
    }

    #[cfg(feature = "dsql-integration")]
    pub(super) fn live_image(
        run_key: RunKey,
        namespace_id: NamespaceId,
        transition_seq: u64,
        status: ExecutionStatus,
    ) -> ProjectionRecord {
        let mut context = test_projection_context(status);
        context.namespace_id = namespace_id;
        ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key,
            transition_seq: TransitionSeq(transition_seq),
            context,
        }
    }

    #[cfg(feature = "dsql-integration")]
    async fn status_counts(
        store: &DsqlVisibilityStore,
        namespace_id: NamespaceId,
    ) -> Result<BTreeMap<String, i64>> {
        Ok(store
            .count_from_rollup(
                namespace_id,
                ArchetypeId::WORKFLOW,
                RollupDimension::ExecutionStatus,
            )
            .await?
            .groups
            .into_iter()
            .map(|group| (group.value, group.count))
            .collect())
    }

    // `projection-passes` criterion 2.8: an apply's counters commit with its row, so a
    // counter that fails leaves nothing applied, and the retry counts the run.
    #[cfg(feature = "dsql-integration")]
    #[tokio::test]
    async fn dsql_counts_stay_exact_when_a_counter_upsert_fails() -> Result<()> {
        let Some((dsql, store)) = live_store().await? else {
            return Ok(());
        };
        let namespace_id = NamespaceId(uuid::Uuid::new_v4());
        let run_key = RunKey(uuid::Uuid::new_v4());
        let completed = live_image(run_key, namespace_id, 2, ExecutionStatus::Completed);
        store
            .apply(
                &live_image(run_key, namespace_id, 1, ExecutionStatus::Running),
                0,
            )
            .await?;
        apply_faults::arm(apply_faults::Fault::RollupUpsert(namespace_id));
        let failed = store.apply(&completed, 0).await.is_err();
        store.apply(&completed, 0).await?;
        let counts = status_counts(&store, namespace_id).await?;
        dsql.shutdown().await?;
        assert!(failed, "the injected counter failure fails the apply");
        assert_eq!(
            counts,
            BTreeMap::from([(workflow_status_keyword(ExecutionStatus::Completed), 1)]),
            "the retried apply counts the run in its new status only"
        );
        Ok(())
    }

    // `projection-passes` criterion 2.8: a failed read of the stored row fails the
    // apply, instead of reading as no row and counting the run twice.
    #[cfg(feature = "dsql-integration")]
    #[tokio::test]
    async fn dsql_a_failed_stored_row_read_fails_the_apply() -> Result<()> {
        let Some((dsql, store)) = live_store().await? else {
            return Ok(());
        };
        let namespace_id = NamespaceId(uuid::Uuid::new_v4());
        let run_key = RunKey(uuid::Uuid::new_v4());
        let completed = live_image(run_key, namespace_id, 2, ExecutionStatus::Completed);
        store
            .apply(
                &live_image(run_key, namespace_id, 1, ExecutionStatus::Running),
                0,
            )
            .await?;
        apply_faults::arm(apply_faults::Fault::StoredRowRead(run_key));
        let failed = store.apply(&completed, 0).await.is_err();
        store.apply(&completed, 0).await?;
        let counts = status_counts(&store, namespace_id).await?;
        dsql.shutdown().await?;
        assert_eq!(
            counts,
            BTreeMap::from([(workflow_status_keyword(ExecutionStatus::Completed), 1)]),
            "the run is counted once, in its new status"
        );
        assert!(failed, "the failed read fails the apply");
        Ok(())
    }

    // `projection-passes` criterion 2.8: the apply reads the stored row by the whole
    // primary key of `execution_visibility_current`, not by its run key alone.
    #[cfg(feature = "dsql-integration")]
    #[tokio::test]
    async fn dsql_the_apply_reads_its_row_by_the_primary_key() -> Result<()> {
        let Some((dsql, _store)) = live_store().await? else {
            return Ok(());
        };
        let url = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?;
        let pool = sqlx::PgPool::connect(&url).await?;
        let mut explain = sqlx::QueryBuilder::<sqlx::Postgres>::new("EXPLAIN ");
        explain.push(READ_EXECUTION_ROW_SQL);
        let plan = explain
            .build_query_as::<(String,)>()
            .bind(uuid::Uuid::new_v4())
            .bind(i64::from(ArchetypeId::WORKFLOW.0))
            .bind(uuid::Uuid::new_v4())
            .fetch_all(&pool)
            .await?;
        pool.close().await;
        dsql.shutdown().await?;
        let lines = plan.iter().map(|(line,)| line.as_str()).collect::<Vec<_>>();
        assert!(
            lines
                .iter()
                .any(|line| line.contains("using execution_visibility_current_pkey")),
            "a lookup through the primary key: {lines:#?}"
        );
        assert!(
            lines.iter().any(|line| line.contains("Index Cond:")
                && line.contains("namespace_id =")
                && line.contains("archetype_id =")
                && line.contains("run_key =")),
            "every key column in the index condition: {lines:#?}"
        );
        Ok(())
    }

    // Both forms of the store take one shared lock per rollup stripe, so concurrent
    // applies of runs in one stripe, the clients' and the writer's together, never fail
    // each other with a write conflict on a counter row, and each run is counted once.
    #[cfg(feature = "dsql-integration")]
    #[tokio::test]
    async fn dsql_concurrent_applies_in_one_stripe_never_conflict() -> Result<()> {
        let Some((dsql, store)) = live_store().await? else {
            return Ok(());
        };
        let namespace_id = NamespaceId(uuid::Uuid::new_v4());
        let mut images = Vec::new();
        while images.len() < 24 {
            let run_key = RunKey(uuid::Uuid::new_v4());
            if stripe_for(run_key) == 0 {
                images.push(live_image(
                    run_key,
                    namespace_id,
                    1,
                    ExecutionStatus::Running,
                ));
            }
        }
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let results = {
            // This runtime has one thread, so the applies all record to `recorder`.
            let _recorder = metrics::set_default_local_recorder(&recorder);
            let mut applies = tokio::task::JoinSet::new();
            let forms = [store.clone(), store.writer()];
            for (image, form) in images.into_iter().zip(forms.iter().cycle()) {
                let store = form.clone();
                applies.spawn(async move { store.apply(&image, 0).await });
            }
            applies.join_all().await
        };
        let counts = status_counts(&store, namespace_id).await?;
        dsql.shutdown().await?;
        for result in results {
            result?;
        }
        let conflicts: u64 = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, _, _, _)| key.key().name() == storage_metrics::DSQL_OCC_CONFLICT_TOTAL)
            .map(|(_, _, _, value)| match value {
                metrics_util::debugging::DebugValue::Counter(count) => count,
                _ => 0,
            })
            .sum();
        assert_eq!(
            counts,
            BTreeMap::from([(workflow_status_keyword(ExecutionStatus::Running), 24)]),
            "every run is counted once"
        );
        assert_eq!(
            conflicts, 0,
            "no apply failed another with a write conflict"
        );
        Ok(())
    }
}
