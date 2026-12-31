//! In-memory storage backend for development and tests.
//!
//! This store exercises the full `RunRepository` contract in a single process
//! without external dependencies. It is a reference model for behaviour, not a
//! template for a production engine. Key indexing structures: `execution_index`
//! maps `(namespace, workflow_id, run_id)` → `RunKey`, `current_open` tracks
//! the single open run per workflow, and `current_execution` retains the exact
//! current pointer after close without falling back to an older surviving run.
//!
//! For the embedded tier the store supports snapshot persist/restore: one
//! consistent, version-stamped cut of the durable-equivalent state
//! ([`InMemoryStore::snapshot`]) and a boot-only constructor that loads it
//! ([`InMemoryStore::from_snapshot`]). The format is deliberately unstable
//! across Tokeira versions. Restore selects an explicit positional layout
//! before decoding history, audit records or successor recipes.

mod batch_operation;
mod lease_faults;
mod namespace;
mod nexus_endpoint;
mod schedule;
mod upgrade;
pub use lease_faults::{CallFault, LeaseCall, LeaseFaultNews, PlannedFault};
#[cfg(any(test, feature = "test-support"))]
pub use upgrade::tokio_store_clock;

use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    ops::Bound,
    sync::Arc,
    time::Instant,
};

use lease_faults::faulty;

use crate::lease::{
    AUTOSCALER_LEASE_BUNDLE, FREE_SINCE, LeaseWarnings, RELEASED_OWNER, renewal_answer,
};
use anyhow::Result;
use async_trait::async_trait;
use time::{Duration, OffsetDateTime, PrimitiveDateTime};
use tokeira_kernel::{BasicKernel, LoadedRun, ReplayContext, TimerOp, Transition, WorkflowState};
use tokeira_types::{
    ExecutionRef, GenerationCounter, IncarnationId, NamespaceId, QueueKey, RequestId, RunId,
    RunKey, ShardEpoch, ShardId, TaskKind, TransitionSeq, WorkflowId, WorkflowRuleRecord,
    data_version::{DataVersion, own_data_version},
};
use tokio::sync::{Mutex, MutexGuard, watch};

#[cfg(test)]
use crate::DeliveryOrder;
use tokeira_clock::{Clock, system_clock};
#[cfg(test)]
use tokeira_kernel::{ActivityOp, DispatchOp};
#[cfg(test)]
use tokeira_types::ExecutionStatus;

mod activity_repair;
#[cfg(test)]
mod child_snapshot_tests;
#[cfg(test)]
mod close_batch_tests;
mod dispatch_rows;
#[cfg(test)]
mod growth_tests;
#[cfg(feature = "test-support")]
mod looks;
mod outbound;
#[cfg(test)]
mod outbound_tests;
mod preparation;
#[cfg(test)]
mod preparation_tests;
#[cfg(any(test, feature = "test-support"))]
pub mod previous_release_rows_tests;
#[cfg(test)]
mod snapshot_placement_tests;
mod successor;
#[cfg(test)]
pub(crate) mod successor_tests;
mod transition;
#[cfg(test)]
mod wakes_tests;
#[cfg(feature = "test-support")]
mod witness;

#[cfg(test)]
#[path = "activity_dispatch_memory_tests.rs"]
mod activity_dispatch_tests;
#[cfg(test)]
mod atomic_successors_tests;
use crate::{
    FailedTake, FinishWrite, IntentRow, NodeSighting, OperationRow, PlacementProgress, SharedForms,
    SharedFormsHandle, SightingWrite, TimerPosition, UpgradeRows,
    api::{
        ActivityDispatchIdentity, AttributedHistoryEvent, BacklogEntry, BacklogPersistError,
        BulkWritePhase, BundleLease, CommitResult, ConflictToken, ConnectionDirector,
        ControlRepository, CurrentExecutionConflictPolicy, DbClass, DbPermit, DeleteRunRequest,
        DeleteRunResult, DeploymentCasResult, DeploymentKey, DeploymentName,
        DispatchableActivityTask, DispatchableWorkflowTask, DueActivityDispatch, DueTimer,
        DueTimers, GenerationAdvanceResult, LeaseFenceLost, LeaseOutcome, LeaseRepository,
        ProjectionImageKey, ProjectionLog, ProjectionPage, ProjectionRecord, ProvenancePut,
        RequestRecord, RunBulkWrite, RunHistoryStats, RunLookup, RunRepository, StaleTimer,
        StoredTaskQueueConfig, StoredTaskQueueConfigKey, StoredWorkerDeployment,
        TaskQueueConfigCasResult, TaskQueueConfigRepository, TransitionAuditRecord,
        WorkerDeploymentRepository, WorkerDeploymentVersionKey, WorkerTaskProvenance,
        WorkerTaskProvenanceError, WorkerTaskProvenanceStore, WorkflowRuleCreateResult,
        WorkflowRuleDeleteResult, WriteFence, deleted_workflow_projection_context,
        dispatchable_workflow_task, prepare_workflow_projection,
        seed_workflow_projection_accumulator, workflow_is_open_and_pinned_to_version,
    },
    codec::{
        ExtensionSection, apply_state_extension, decode_exact, decode_extension, encode_extension,
        encode_state_extension,
    },
    metrics as storage_metrics,
    placement_upgrade::shard_uuid,
    recovery_index::{
        RecoveryCursor, RecoveryPage, RecoveryPhase, read_candidate_page, recovery_needed,
    },
    wakes::{StoreWakes, Written},
    workflow_dispatch::{
        WorkflowDiscoveryRange, WorkflowDispatchPage, WorkflowDispatchPosition,
        WorkflowDispatchRow, derive_workflow_dispatch,
    },
    write_budget::{MAX_RESET_BATCH_BYTES, TransactionModel, WriteBudget, WriteCost, pages},
};
#[cfg(feature = "test-support")]
use crate::{api::may_be_open_and_pinned_to_version, recovery_index::recovery_state};
#[cfg(feature = "test-support")]
pub use looks::{Look, LookedFor};
#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};

/// In-memory store intended for local development and semantic tests.
///
/// Insight: this store is not pretending to be DSQL. It exists so the rest of
/// the workspace can be exercised *before* a real storage backend is finished.
/// It deliberately favors readability over durability or lock efficiency.
///
/// Important difference from the earlier version of this store: we now keep the
/// authoritative history stream, request-dedupe records, and a transition audit
/// log instead of silently dropping them. That makes crash/recovery semantics
/// visible in tests and keeps the dev store aligned with the architecture docs.
#[derive(Clone)]
pub struct InMemoryStore {
    identities: Arc<dyn tokeira_types::IdentitySource>,
    inner: Arc<Mutex<StoreState>>,
    /// How long a lease lasts, when the store grants leases for a duration as
    /// DSQL does (`bundle-lease-fence`). Without one a lease lasts until it is
    /// released.
    lease_duration: Option<time::Duration>,
    lease_warnings: Arc<LeaseWarnings>,
    /// What expiries are judged against and what a reset successor's start is
    /// stamped with. It must be the clock the runtime and the edge stamp
    /// deadlines with; see [`tokeira_clock`].
    clock: Arc<dyn Clock>,
    /// What goes wrong with this handle's lease and control calls. Clones share
    /// it, so one runtime and the test driving it see one table;
    /// [`InMemoryStore::with_own_lease_faults`] gives a handle its own, so a
    /// harness can fail the calls of one node of several.
    lease_faults: Arc<lease_faults::LeaseFaults>,
    /// What this handle's writes tell its process's background loops. Clones share it;
    /// [`InMemoryStore::with_own_wakes`] gives a handle its own.
    wakes: Arc<StoreWakes>,
    /// Test hook: which pages the background loops have read. Every handle on the store
    /// shares it.
    #[cfg(feature = "test-support")]
    looks: Arc<looks::Looks>,
    /// Whether a commit of one run waits, as if the database didn't answer.
    /// Clones share it; see [`InMemoryStore::stall_commits`].
    commit_stall: Arc<watch::Sender<bool>>,
    /// The memory store has no commit budget, so it reports no ceiling unless
    /// a test asks for one with
    /// [`InMemoryStore::with_commit_concurrency_ceiling`].
    commit_concurrency_ceiling: Option<usize>,
    /// No earlier release shares a process's memory, so every form is allowed
    /// unless a test asks otherwise with [`InMemoryStore::with_shared_forms`].
    shared_forms: SharedFormsHandle,
}

impl Default for InMemoryStore {
    fn default() -> Self {
        Self::with_shard_count(0)
    }
}

// Manual impl: summarizes without taking the interior lock — a `Debug` that
// must lock the store invites deadlock from inside failure paths.
impl std::fmt::Debug for InMemoryStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InMemoryStore").finish_non_exhaustive()
    }
}

/// Lease row for one shard/bundle: `(owner, epoch, node_endpoint)`.
type BundleLeaseRow = (Option<String>, ShardEpoch, Option<String>);

/// Everything the store holds, under its one lock.
///
/// A map that gets an entry for every run is a `BTreeMap`, which grows a small
/// node at a time. A `HashMap` that is full moves all its entries to a bigger
/// table at once, and every request waits for that, for longer the more
/// entries it holds.
///
/// `runs` and `request_dedupe` are hash maps nevertheless. Each deleted run's
/// purge walks all of both, and a walk over a sorted map takes two to three
/// times as long. So requests still wait when one of the two grows. The second
/// grows with the requests and not only with the runs: a start, a signal or an
/// update, for example, each leaves a record until its run is purged.
#[derive(Default)]
struct StoreState {
    /// Current open run per workflow.
    ///
    /// Closed workflows are removed from this map, but remain present in
    /// `latest_run` and `execution_index` equivalents below.
    current_open: BTreeMap<(NamespaceId, String), RunKey>,
    /// Current run per workflow, retained after close until a successor starts
    /// or the pointed-to run is explicitly deleted.
    ///
    /// DSQL persists the same distinction in `current_execution.is_open`.
    /// Keeping a pointer here prevents deleting the newest run from exposing an
    /// arbitrary older survivor through `find_latest_run`.
    current_execution: BTreeMap<(NamespaceId, String), RunKey>,
    /// Durable run lookup by full execution identity.
    ///
    /// This mirrors the DSQL explicit-run path: older closed runs remain
    /// addressable even after a newer run becomes current.
    execution_index: BTreeMap<(NamespaceId, String, RunId), RunKey>,
    /// Materialized hot state by run key.
    ///
    /// Each state is more than 2 KB, so the map holds a pointer to it, and a
    /// growing map moves 24 bytes a run.
    runs: HashMap<RunKey, Box<WorkflowState>>,
    /// Deleted immutable state retained only for outstanding outbound proof.
    retained_runs: BTreeMap<RunKey, Vec<u8>>,
    outbound_upgrade: Option<crate::outbound_upgrade::OutboundUpgradeProgress>,
    /// Updated under the run-write lock; snapshots rebuild this derived view.
    workflow_dispatch: dispatch_rows::WorkflowDispatchRows,
    /// Reconstructible source operations, maintained with every run write.
    outbound_operations: BTreeMap<tokeira_kernel::OperationKey, crate::OperationRow>,
    /// Immutable close obligations; retirement is durable and never reconstructed.
    outbound_intents: BTreeMap<crate::IntentKey, crate::IntentRow>,
    preparations: BTreeMap<uuid::Uuid, crate::outbound::preparation::PreparationRecord>,
    successor_reservations:
        HashMap<(NamespaceId, String), crate::outbound::successor::SuccessorReservation>,
    /// Persisted History Size by run key: the sum of
    /// [`crate::codec::history_batch_encoded_len`] over every committed batch,
    /// maintained in the same lock acquisition as the batch so it mirrors the
    /// DSQL `workflow_hot.history_size_bytes` column.
    history_size: BTreeMap<RunKey, i64>,
    /// Worker Deployment registry records by namespace/name.
    worker_deployments: HashMap<DeploymentKey, StoredWorkerDeployment>,
    /// Durable namespace Workflow Rules in deterministic id order.
    workflow_rules: HashMap<NamespaceId, BTreeMap<String, WorkflowRuleRecord>>,
    /// Durable namespace records by immutable ID, tombstones included.
    namespaces: HashMap<NamespaceId, namespace::NamespaceRow>,
    /// The cluster's Nexus endpoints in the order that a listing gives them.
    nexus_endpoints: BTreeMap<uuid::Uuid, crate::NexusEndpointRecord>,
    /// Batch operations and the parts of their large values, encoded as rows.
    batch_operations: BTreeMap<batch_operation::BatchRowKey, batch_operation::BatchRow>,
    batch_operation_parts: BTreeMap<batch_operation::BatchPartKey, Vec<u8>>,
    schedules: BTreeMap<crate::schedule::ScheduleName, schedule::StoredRow>,
    schedule_values: BTreeMap<schedule::SchedulePartKey, Vec<u8>>,
    /// Public task-queue delivery policy, independent from workflow history.
    task_queue_configs: HashMap<StoredTaskQueueConfigKey, StoredTaskQueueConfig>,
    /// Scoped Worker token evidence, independent of authoritative run state.
    worker_task_provenance: HashMap<[u8; 32], WorkerTaskProvenance>,
    /// Per-deployment conflict-token high-water-mark.
    ///
    /// The conflict token must increase monotonically across the entire
    /// lifetime of a deployment *name*, including delete-then-recreate. In
    /// v1.32.0 the token is `workflow.Now(ctx).MarshalBinary()` of the
    /// deployment entity workflow (`service/worker/workerdeployment/workflow.go:294,548
    /// @ v1.32.0`); a recreated deployment runs a fresh entity workflow and so
    /// observes a strictly later time. We model that with a monotonic
    /// generation that survives record deletion — keyed by `DeploymentKey` and
    /// never reset — so a recreated deployment never reuses a prior token.
    deployment_token_hwm: HashMap<DeploymentKey, u64>,
    /// Authoritative event stream by run key.
    history: BTreeMap<RunKey, Vec<tokeira_kernel::HistoryEvent>>,
    /// Server-computed attribution aligned with the authoritative event stream.
    history_principals: BTreeMap<RunKey, Vec<Option<tokeira_types::EventPrincipal>>>,
    /// Workflow-scoped request dedupe records.
    request_dedupe: HashMap<(NamespaceId, String, String), RequestRecord>,
    /// Test/admin transition audit records.
    transition_audit: BTreeMap<RunKey, Vec<TransitionAuditRecord>>,
    /// First event to (last event, sequence), derived from the audit. Empty
    /// metadata transitions can occur between any two event batches, so the
    /// complete audit cannot be binary searched directly by event number.
    history_sequences: BTreeMap<RunKey, BTreeMap<i64, (i64, TransitionSeq)>>,
    /// Projection images awaiting projectors, in the DSQL log's key order.
    projection_log: BTreeMap<ProjectionLogKey, ProjectionRecord>,
    /// Disposable pointer to the latest projection image of each run.
    ///
    /// Keeping this outside the snapshot document avoids duplicating durable
    /// state. Restore reconstructs it from `projection_log` before the store is
    /// exposed.
    latest_projection_keys: BTreeMap<RunKey, ProjectionLogKey>,
    /// Counts actual image lookups without changing the production path.
    #[cfg(test)]
    projection_image_lookups: AtomicUsize,
    /// Shard lease state keyed by shard id.
    bundle_leases: HashMap<ShardId, BundleLeaseRow>,
    /// When each lease expires, under a lease duration, on the store's clock.
    /// Snapshots don't carry it.
    ///
    /// Expiries are judged where every node's calls meet, on one clock, as
    /// DSQL judges them on its own. Each caller's tokio clock would not do: a
    /// tokio `Instant` counts from its own runtime's start, so an expiry one
    /// node writes and another judges need not line up.
    bundle_lease_expiries: HashMap<ShardId, OffsetDateTime>,
    // Like the expiries, versions belong to the running store. Adding either
    // to BundleLeaseRow would change the positional snapshot format.
    bundle_lease_versions: HashMap<ShardId, DataVersion>,
    upgrade: upgrade::UpgradeState,
    /// Controller routing generation singleton.
    routing_generation: GenerationCounter,
    /// The version of the controller's connection-budget allocation, which
    /// nothing advances now that the engine manages its DSQL connections
    /// itself. Kept, and carried through snapshots, because the snapshot
    /// document is positional: dropping the slot would stop earlier
    /// snapshots decoding.
    budget_version: u64,
    /// Durable dispatch source for activity work.
    ///
    /// Do not infer dispatchability from run state: started, paused, or
    /// workflow-paused activities stay in `WorkflowState::activities` while
    /// being intentionally absent from this map.
    activity_dispatch: HashMap<(RunKey, String), ActivityDispatchEntry>,
    /// Ordered backlog for tasks that could not be immediately handed to a worker.
    dispatch_backlog: VecDeque<BacklogEntry>,
    #[cfg(feature = "test-support")]
    refuse_next_pair: bool,
    /// Test hook: a run's state as a row would hold it. Loads and recovery pages
    /// decode these bytes in place of the run's entry in `runs`.
    #[cfg(feature = "test-support")]
    state_blobs: HashMap<RunKey, Vec<u8>>,
    /// The runs of those bytes that recovery pages have logged, as on DSQL.
    #[cfg(feature = "test-support")]
    reported: crate::codec::ReportedRuns,
    #[cfg(feature = "test-support")]
    history_blobs: HashMap<RunKey, Vec<u8>>,
    /// Test hook for injecting OCC conflicts.
    conflict_injections: HashMap<RunKey, usize>,
    /// Current workflow-id conflict behavior for start transitions.
    conflict_policy: CurrentExecutionConflictPolicy,
    /// Timer sweep materialization. Activities have no counterpart: they live
    /// only in run state, as on DSQL (`activity-state-writes`).
    timer_bucket: BTreeMap<TimerPosition, tokeira_kernel::TimerState>,
    /// Deterministic run-to-shard mapping.
    run_shard_map: BTreeMap<RunKey, ShardId>,
    /// Total shard count for deterministic assignment.
    shard_count: u32,
    /// Bulk-write records by run (`bounded-bulk-writes`): the runs whose rows
    /// are being written or removed across transactions. A run is in `runs` or
    /// here, never both, as on DSQL.
    bulk_writes: BTreeMap<RunKey, RunBulkWrite>,
    /// Test hook: how many more transactions of covered writes succeed before
    /// the next one fails without changing anything.
    bulk_write_failure: Option<usize>,
    /// Test hook: how many of the next reads of one history event fail.
    history_event_read_failures: usize,
    #[cfg(test)]
    pair_failure: Option<usize>,
    /// Every covered write transaction's total, for the budget properties.
    #[cfg(test)]
    modeled_transactions: Vec<WriteCost>,
    /// Test override; production always uses the shared transaction budget.
    outbound_budget: Option<WriteBudget>,
    #[cfg(test)]
    modeled_outbound_transactions: Vec<WriteCost>,
}

fn timer_position(
    run_key: RunKey,
    shard: ShardId,
    timer: &tokeira_kernel::TimerState,
) -> TimerPosition {
    TimerPosition {
        shard: shard_uuid(shard),
        run_key,
        timer_id: timer.timer_id.clone(),
        fire_at: timer.fire_at,
    }
}

impl StoreState {
    #[cfg(test)]
    fn seed_snapshot_run(&mut self, run: WorkflowState) {
        let home = tokeira_types::execution_home_bundle(
            run.namespace_id.0.as_bytes(),
            run.workflow_id.0.as_bytes(),
            InMemoryStore::effective_shard_count(self),
        );
        self.run_shard_map.insert(run.run_key, home);
        self.runs.insert(run.run_key, Box::new(run));
    }

    fn outbound_budget(&self) -> WriteBudget {
        self.outbound_budget.unwrap_or(WriteBudget::TRANSACTION)
    }

    fn record_outbound_transaction(&mut self, model: &TransactionModel) {
        #[cfg(test)]
        self.modeled_outbound_transactions.push(model.total());
        #[cfg(not(test))]
        let _ = model;
    }

    /// Open one transaction of a covered write (`bounded-bulk-writes`). A
    /// failure injected for tests stops the write here, before the transaction
    /// changes anything, as a refused DSQL transaction does.
    fn begin_bulk_transaction(&mut self) -> Result<TransactionModel> {
        match self.bulk_write_failure {
            Some(0) => {
                self.bulk_write_failure = None;
                Err(anyhow::anyhow!("injected bulk-write transaction failure"))
            }
            Some(remaining) => {
                self.bulk_write_failure = Some(remaining - 1);
                Ok(TransactionModel::default())
            }
            None => Ok(TransactionModel::default()),
        }
    }

    /// Close a covered write's transaction once all its writes are declared and
    /// accepted, just before they are applied.
    #[cfg_attr(not(test), allow(clippy::unused_self))]
    fn commit_bulk_transaction(&mut self, model: &TransactionModel) {
        #[cfg(test)]
        self.modeled_transactions.push(model.total());
        #[cfg(not(test))]
        let _ = model;
    }

    /// Fail unless `run_key`'s record still says it is being materialized: the
    /// check every transaction of a materialization makes, as DSQL's read of the
    /// record `FOR UPDATE` does.
    fn ensure_materializing(&self, run_key: RunKey) -> Result<()> {
        match self.bulk_writes.get(&run_key) {
            Some(record) if record.phase == BulkWritePhase::Materializing => Ok(()),
            _ => Err(anyhow::anyhow!(
                "the materialization of {run_key:?} was abandoned"
            )),
        }
    }

    // A snapshot represents release with a null owner. Only the autoscaler
    // and an unmarked test row with its old expiry retain that form on read.
    fn lease_owner<'a>(&self, bundle: ShardId, owner: Option<&'a str>) -> Option<&'a str> {
        owner.or_else(|| {
            (bundle != AUTOSCALER_LEASE_BUNDLE && !self.bundle_lease_expiries.contains_key(&bundle))
                .then_some(RELEASED_OWNER)
        })
    }

    fn rejected_lease(&self, bundle: ShardId) -> LeaseOutcome {
        let row = self.bundle_leases.get(&bundle);
        LeaseOutcome::Rejected {
            current_owner: row
                .and_then(|(owner, _, _)| self.lease_owner(bundle, owner.as_deref()))
                .unwrap_or_default()
                .to_owned(),
            current_epoch: row.map_or(ShardEpoch::ZERO, |(_, epoch, _)| *epoch),
        }
    }

    fn bundle_lease(
        &self,
        bundle: ShardId,
        row: &BundleLeaseRow,
        now: OffsetDateTime,
    ) -> BundleLease {
        let (owner, epoch, endpoint) = row;
        BundleLease {
            bundle_id: bundle,
            owner_node_id: self
                .lease_owner(bundle, owner.as_deref())
                .map(str::to_owned),
            epoch: *epoch,
            lease_until: self
                .bundle_lease_expiries
                .get(&bundle)
                .copied()
                .unwrap_or(if owner.is_none() { FREE_SINCE } else { now }),
            data_version: self
                .bundle_lease_versions
                .get(&bundle)
                .copied()
                .unwrap_or_default(),
            node_endpoint: endpoint.clone(),
        }
    }

    /// The fence check of a write of a run's authoritative state
    /// (`bundle-lease-fence`): the lease must still name the fence's owner at
    /// its epoch. It runs under the store's lock, which orders it with every
    /// change of ownership, as DSQL's fence read does at commit.
    fn check_fence(&self, fence: &WriteFence) -> Result<(), LeaseFenceLost> {
        let WriteFence::Lease(fence) = fence else {
            return Ok(());
        };
        match self.bundle_leases.get(&fence.home) {
            Some((Some(owner), epoch, _endpoint))
                if *owner == fence.owner && *epoch == fence.epoch =>
            {
                Ok(())
            }
            found => Err(LeaseFenceLost {
                home: fence.home,
                epoch: fence.epoch,
                found: found.map(|(owner, epoch, _endpoint)| {
                    (
                        self.lease_owner(fence.home, owner.as_deref())
                            .unwrap_or_default()
                            .to_owned(),
                        *epoch,
                    )
                }),
            }),
        }
    }

    /// Remove a run's first `batches` history batches, as DSQL stores them: the
    /// first `batches` transition-audit records with events, the records
    /// without events among them, and their events from the run's history.
    fn purge_history_batches(&mut self, run_key: RunKey, batches: usize) {
        let mut removed_events = 0usize;
        if let Some(records) = self.transition_audit.get_mut(&run_key) {
            let mut taken = 0usize;
            let cut = records
                .iter()
                .position(|record| {
                    if !record.history_events.is_empty() {
                        if taken == batches {
                            return true;
                        }
                        taken += 1;
                        removed_events += record.history_events.len();
                    }
                    false
                })
                .unwrap_or(records.len());
            if let Some(index) = self.history_sequences.get_mut(&run_key) {
                for record in &records[..cut] {
                    if let Some(first) = record.history_events.first() {
                        index.remove(&first.event_id);
                    }
                }
            }
            records.drain(..cut);
        }
        if let Some(history) = self.history.get_mut(&run_key) {
            history.drain(..removed_events.min(history.len()));
        }
        if let Some(principals) = self.history_principals.get_mut(&run_key) {
            principals.drain(..removed_events.min(principals.len()));
        }
    }

    // A background loop looks for each of the rows that the next five methods put. Every
    // write puts them through these, so that `written` names them all. A restored snapshot
    // doesn't, because no loop runs yet.

    fn append_projection_record(&mut self, written: &mut Written, record: ProjectionRecord) {
        written.image(record.partition_id);
        let key = projection_log_key(&record);
        self.latest_projection_keys.insert(record.run_key, key);
        self.projection_log.insert(key, record);
    }

    fn put_workflow_task(&mut self, written: &mut Written, row: WorkflowDispatchRow) {
        written.workflow_task(&row);
        self.workflow_dispatch.insert(row);
    }

    fn put_activity_task(&mut self, written: &mut Written, row: ActivityDispatchEntry) {
        written.activity_task(&row.task.queue, row.dispatch_at);
        let key = (row.task.run_key, row.task.activity_id.clone());
        self.activity_dispatch.insert(key, row);
    }

    fn put_operation(&mut self, written: &mut Written, row: OperationRow) {
        written.operation(&row);
        self.outbound_operations.insert(row.incarnation.key, row);
    }

    fn put_intent(&mut self, written: &mut Written, row: IntentRow) {
        written.intent(&row);
        self.outbound_intents.insert(row.key, row);
    }

    fn rebuild_projection_indexes(&mut self) {
        self.latest_projection_keys.clear();
        // Key order puts each run's images in transition order, so the last one
        // seen is the run's latest.
        for key in self.projection_log.keys() {
            self.latest_projection_keys.insert(key.2, *key);
        }
    }

    fn latest_projection(&self, run_key: RunKey) -> Option<&ProjectionRecord> {
        #[cfg(test)]
        self.projection_image_lookups
            .fetch_add(1, Ordering::Relaxed);
        self.latest_projection_keys
            .get(&run_key)
            .and_then(|key| self.projection_log.get(key))
    }

    /// The latest image of `run_key`, without counting a lookup.
    #[cfg(test)]
    fn latest_image(&self, run_key: RunKey) -> Option<&ProjectionRecord> {
        self.latest_projection_keys
            .get(&run_key)
            .and_then(|key| self.projection_log.get(key))
    }

    fn projection_page(
        &self,
        partition_id: u32,
        fanout: u16,
        after: Option<ProjectionImageKey>,
        limit: usize,
    ) -> Vec<ProjectionRecord> {
        let start = match after {
            Some(after) => {
                Bound::Excluded((partition_id, fanout, after.run_key, after.transition_seq))
            }
            None => Bound::Included((
                partition_id,
                fanout,
                RunKey(uuid::Uuid::nil()),
                TransitionSeq(0),
            )),
        };
        let end = Bound::Included((
            partition_id,
            fanout,
            RunKey(uuid::Uuid::from_u128(u128::MAX)),
            TransitionSeq(u64::MAX),
        ));
        self.projection_log
            .range((start, end))
            .take(limit)
            .map(|(_, record)| record.clone())
            .collect()
    }

    /// Delete the named images, except the latest image of a run whose stored state
    /// is unseeded: its next load seeds the run's accumulator from that image
    /// (`projection-passes` criterion 2.4).
    fn delete_projection_images(
        &mut self,
        partition_id: u32,
        fanout: u16,
        keys: &[ProjectionImageKey],
    ) -> u64 {
        let mut deleted = 0;
        for image in keys {
            let key = (partition_id, fanout, image.run_key, image.transition_seq);
            let latest = self.latest_projection_keys.get(&image.run_key) == Some(&key);
            let unseeded = self
                .runs
                .get(&image.run_key)
                .is_some_and(|state| state.used_worker_deployment_versions.is_none());
            if (latest && unseeded) || self.projection_log.remove(&key).is_none() {
                continue;
            }
            deleted += 1;
            if latest {
                let run_images = (partition_id, fanout, image.run_key, TransitionSeq(0))
                    ..=(partition_id, fanout, image.run_key, TransitionSeq(u64::MAX));
                match self.projection_log.range(run_images).next_back() {
                    Some((newest, _)) => {
                        self.latest_projection_keys.insert(image.run_key, *newest);
                    }
                    None => {
                        self.latest_projection_keys.remove(&image.run_key);
                    }
                }
            }
        }
        deleted
    }
}

#[async_trait]
impl WorkerTaskProvenanceStore for InMemoryStore {
    async fn put(
        &self,
        record: WorkerTaskProvenance,
    ) -> Result<ProvenancePut, WorkerTaskProvenanceError> {
        let mut store = self.inner.lock().await;
        match store.worker_task_provenance.get(&record.token_digest) {
            Some(existing) if existing == &record => Ok(ProvenancePut::AlreadyPresent),
            Some(_) => Err(WorkerTaskProvenanceError::DigestConflict),
            None => {
                store
                    .worker_task_provenance
                    .insert(record.token_digest, record);
                Ok(ProvenancePut::Inserted)
            }
        }
    }

    async fn get(
        &self,
        token_digest: [u8; 32],
    ) -> Result<Option<WorkerTaskProvenance>, WorkerTaskProvenanceError> {
        let store = self.inner.lock().await;
        Ok(store
            .worker_task_provenance
            .get(&token_digest)
            .filter(|record| record.expires_at > self.clock.now())
            .cloned())
    }

    async fn delete(&self, token_digest: [u8; 32]) -> Result<(), WorkerTaskProvenanceError> {
        self.inner
            .lock()
            .await
            .worker_task_provenance
            .remove(&token_digest);
        Ok(())
    }

    async fn delete_expired(
        &self,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<usize, WorkerTaskProvenanceError> {
        let mut store = self.inner.lock().await;
        let mut expired = store
            .worker_task_provenance
            .values()
            .filter(|record| record.expires_at <= now)
            .map(|record| (record.expires_at, record.token_digest))
            .collect::<Vec<_>>();
        expired.sort_unstable();
        expired.truncate(limit);
        for (_, digest) in &expired {
            store.worker_task_provenance.remove(digest);
        }
        Ok(expired.len())
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
struct ActivityDispatchEntry {
    key: uuid::Uuid,
    execution_home: ShardId,
    queue_key: Option<String>,
    task: DispatchableActivityTask,
    /// Durable eligibility time: the row exists from commit, but delivery
    /// queries surface it only once `dispatch_at <= now` — the persisted
    /// analog of v1.32.0's activity retry timer firing time.
    dispatch_at: OffsetDateTime,
    schedule_to_close_timeout: Option<time::Duration>,
    schedule_to_start_timeout: Option<time::Duration>,
    start_to_close_timeout: Option<time::Duration>,
    heartbeat_timeout: Option<time::Duration>,
}

impl ActivityDispatchEntry {
    fn from_row(
        row: &crate::ActivityDispatchRow,
        activity: &tokeira_kernel::ActivityState,
    ) -> Self {
        Self {
            key: row.key,
            execution_home: row.execution_home,
            queue_key: Some(row.queue_key.clone()),
            task: row.task(),
            dispatch_at: row.dispatch_at,
            schedule_to_close_timeout: activity.schedule_to_close_timeout,
            schedule_to_start_timeout: activity.schedule_to_start_timeout,
            start_to_close_timeout: activity.start_to_close_timeout,
            heartbeat_timeout: activity.heartbeat_timeout,
        }
    }

    fn row(&self) -> Result<crate::ActivityDispatchRow, crate::ActivityDispatchDataError> {
        let row = crate::ActivityDispatchRow {
            key: self.key,
            incarnation: crate::ActivityIncarnation {
                run_key: self.task.run_key,
                activity_id: self.task.activity_id.clone(),
                schedule_event_id: self.task.schedule_event_id,
                attempt: self.task.attempt,
                stamp: self.task.stamp,
            },
            execution_home: self.execution_home,
            queue: self.task.queue.clone(),
            queue_key: self
                .queue_key
                .clone()
                .ok_or_else(|| crate::ActivityDispatchDataError {
                    run_key: self.task.run_key,
                    activity_id: self.task.activity_id.clone(),
                    reason: "legacy row requires fenced acquisition repair".into(),
                })?,
            priority: self.task.priority.clone(),
            dispatch_revision: self.task.dispatch_revision,
            dispatch_at: self.dispatch_at,
        };
        row.validate()?;
        Ok(row)
    }
}

impl StoreState {
    /// Allocate the next conflict token for `key`, advancing the per-key
    /// high-water-mark. The generation is monotonic for the lifetime of the
    /// deployment name and never resets on delete-then-recreate, mirroring the
    /// strictly-increasing timestamp token of v1.32.0's deployment entity
    /// workflow (`service/worker/workerdeployment/workflow.go:294,548 @ v1.32.0`).
    fn allocate_deployment_token(&mut self, key: &DeploymentKey) -> ConflictToken {
        let generation = self.deployment_token_hwm.entry(key.clone()).or_insert(0);
        *generation += 1;
        ConflictToken::from_generation(*generation)
    }
}

impl InMemoryStore {
    /// Capture every stored history at one lock boundary, including closed runs.
    /// Fixtures can inspect this cut after teardown, when service reads are no
    /// longer available, without dropping incomplete executions from comparison.
    #[cfg(feature = "test-support")]
    pub async fn history_snapshot(&self) -> BTreeMap<RunKey, Vec<tokeira_kernel::HistoryEvent>> {
        self.inner.lock().await.history.clone()
    }

    /// Reinsert the runs and the waiting activities in a chosen order without
    /// changing them. Fixtures use this only at quiescence to detect traversal
    /// leaks. The histories and the waiting workflow tasks have one order, by
    /// key.
    #[cfg(feature = "test-support")]
    pub async fn permute_host_maps(&self, reverse: bool) {
        let mut state = self.inner.lock().await;
        permute_map(&mut state.runs, reverse);
        permute_map(&mut state.activity_dispatch, reverse);
    }

    /// Exercise the recovery path without constructing a transaction large
    /// enough to exceed DSQL's limit. The next pair writes neither participant.
    #[cfg(feature = "test-support")]
    pub async fn refuse_next_pair_for_size(&self) {
        self.inner.lock().await.refuse_next_pair = true;
    }

    /// Give the run's stored state these bytes, as another release or a damaged
    /// row would. Whatever reads the state then gets the codec's own answer for
    /// them. Commits still work on the state the store holds, so a test can see
    /// that a refused read led to none.
    #[cfg(feature = "test-support")]
    pub async fn replace_state_blob(&self, run_key: RunKey, bytes: Vec<u8>) {
        self.inner.lock().await.state_blobs.insert(run_key, bytes);
    }

    /// Supply a single stored batch for attributed history reads. Both history
    /// directions can encounter an unknown batch even with readable hot state.
    #[cfg(feature = "test-support")]
    pub async fn replace_history_blob(&self, run_key: RunKey, bytes: Vec<u8>) {
        self.inner.lock().await.history_blobs.insert(run_key, bytes);
    }

    /// Write the run's state as `bytes` hold it, as another release would have.
    /// Every later read and commit goes on from there, whereas
    /// [`Self::replace_state_blob`] hides from readers what is committed after it.
    ///
    /// # Errors
    ///
    /// When the codec can't read `bytes`.
    #[cfg(feature = "test-support")]
    pub async fn rewrite_state(&self, run_key: RunKey, bytes: &[u8]) -> Result<()> {
        let state = crate::codec::decode_workflow_state(run_key, bytes)?;
        self.inner
            .lock()
            .await
            .runs
            .insert(run_key, Box::new(state));
        Ok(())
    }

    /// Lower the outbound budget for generated crash tests without changing production limits.
    pub async fn set_outbound_write_budget(&self, budget: WriteBudget) {
        assert!(budget.rows <= WriteBudget::TRANSACTION.rows);
        assert!(budget.bytes <= WriteBudget::TRANSACTION.bytes);
        self.inner.lock().await.outbound_budget = Some(budget);
    }

    /// Create a store with a configured shard count for
    /// shard-filtered queries.
    pub fn with_shard_count(shard_count: u32) -> Self {
        let state = StoreState {
            shard_count,
            ..StoreState::default()
        };
        Self {
            inner: Arc::new(Mutex::new(state)),
            lease_duration: None,
            lease_warnings: Arc::default(),
            clock: system_clock(),
            identities: Arc::new(tokeira_types::RandomIdentities),
            lease_faults: Arc::default(),
            wakes: Arc::default(),
            #[cfg(feature = "test-support")]
            looks: Arc::default(),
            commit_stall: Arc::new(watch::Sender::new(false)),
            commit_concurrency_ceiling: None,
            shared_forms: SharedFormsHandle::new(SharedForms::Current),
        }
    }

    /// Write shared data in the forms that `shared_forms` allows, as a DSQL
    /// store does while an upgrade runs.
    pub fn with_shared_forms(mut self, shared_forms: SharedFormsHandle) -> Self {
        self.shared_forms = shared_forms;
        self
    }

    /// The handle that this store's writers read. A node that serves the store
    /// gives it to its other writers too, so that all of them change together.
    pub fn shared_forms(&self) -> &SharedFormsHandle {
        &self.shared_forms
    }

    /// Grant leases for `duration`, as DSQL does: a lease its owner hasn't
    /// renewed in time can be taken over (`bundle-lease-fence`). Expiry is
    /// judged on the store's clock ([`InMemoryStore::with_clock`]).
    pub fn with_lease_duration(mut self, duration: time::Duration) -> Self {
        assert!(duration.is_positive(), "a lease duration must be positive");
        self.lease_duration = Some(duration);
        self
    }

    /// Report `ceiling` as this handle's commit concurrency ceiling, as a DSQL
    /// repository reports its commit allocation, so a test can size a
    /// runtime's activation slots above its lane count.
    pub fn with_commit_concurrency_ceiling(mut self, ceiling: usize) -> Self {
        self.commit_concurrency_ceiling = Some(ceiling);
        self
    }

    /// Share fixture entropy with the runtime before cloning store handles.
    /// Preparation generations must remain independent of host randomness.
    pub fn with_identity_source(
        mut self,
        identities: Arc<dyn tokeira_types::IdentitySource>,
    ) -> Self {
        self.identities = identities;
        self
    }

    /// Judge expiries and stamp reset successors with `clock` instead of the
    /// system clock, for a fixture that runs the store in simulated time.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// When a lease granted at `now` expires, under a lease duration.
    fn lease_expiry(&self, now: OffsetDateTime) -> Option<OffsetDateTime> {
        self.lease_duration.map(|duration| now + duration)
    }

    /// Inject `count` synthetic OCC conflicts for
    /// `run_key`. Each subsequent `commit_transition`
    /// call for that key will return
    /// [`CommitResult::Conflict`] until the counter
    /// reaches zero, and a deletion of the run
    /// [`DeleteRunResult::Conflict`]. Useful for
    /// testing retry logic.
    pub async fn inject_conflict(&self, run_key: RunKey, count: usize) {
        let mut store = self.inner.lock().await;
        store.conflict_injections.insert(run_key, count);
    }

    /// This handle on the same store, with planned faults and a renewal stall
    /// of its own: [`InMemoryStore::plan_lease_fault`] and
    /// [`InMemoryStore::stall_lease_renewals`] on it touch only the calls made
    /// through it. A harness gives each node such a handle, and the controller,
    /// to fail the calls of one of them and of nobody else.
    pub fn with_own_lease_faults(mut self) -> Self {
        self.lease_faults = Arc::default();
        self
    }

    /// This handle on the same store, with [`InMemoryStore::wakes`] of its own, which hear
    /// only of what is written through it. A server never hears of another one's commits, so
    /// where several share a store each needs such a handle.
    pub fn with_own_wakes(mut self) -> Self {
        self.wakes = Arc::new(self.wakes.for_another_process());
        self
    }

    /// What tells a process's background loops of the rows that are written through this
    /// handle and its clones.
    pub fn wakes(&self) -> Arc<StoreWakes> {
        Arc::clone(&self.wakes)
    }

    /// End a write: give the lock back, and then tell what was written. A loop that is woken
    /// finds the rows and doesn't have to wait for the lock.
    fn finish(&self, store: MutexGuard<'_, StoreState>, written: Written) {
        drop(store);
        self.wakes.tell(written);
    }

    /// Make every lease renewal through this handle, and its clones, wait
    /// until [`InMemoryStore::resume_lease_renewals`], as if its owner couldn't
    /// reach storage, so its lease lapses while it keeps working. Tests use it
    /// for the owner's local deadline and for a takeover (`bundle-lease-fence`).
    pub fn stall_lease_renewals(&self) {
        self.lease_faults.renewals_stalled.send_replace(true);
    }

    /// Let the renewals [`InMemoryStore::stall_lease_renewals`] holds go on.
    /// Each then runs as it would have arriving now, so it is refused if
    /// another owner took the lease over meanwhile.
    pub fn resume_lease_renewals(&self) {
        self.lease_faults.renewals_stalled.send_replace(false);
    }

    /// Make every commit of one run wait until
    /// [`InMemoryStore::resume_commits`], as if the database didn't answer.
    /// Reads go on. Tests use it to fill an engine's activation slots, which
    /// commits hold.
    pub fn stall_commits(&self) {
        self.commit_stall.send_replace(true);
    }

    /// Let the commits [`InMemoryStore::stall_commits`] holds go on.
    pub fn resume_commits(&self) {
        self.commit_stall.send_replace(false);
    }

    /// Make the covered bulk writes (`bounded-bulk-writes`) fail after
    /// `succeed` more of their transactions: the next one fails before it
    /// changes anything. Tests use it to stop a spill, a deletion, a purge or a
    /// materialization at any transaction.
    pub async fn fail_bulk_write_after(&self, succeed: usize) {
        self.inner.lock().await.bulk_write_failure = Some(succeed);
    }

    /// Make the next `count` reads of one history event
    /// ([`RunRepository::read_history_event`]) fail. Tests use it to show that
    /// an activity start whose read of its scheduled event fails changes nothing
    /// (`activity-inputs-from-history`).
    pub async fn fail_history_event_reads(&self, count: usize) {
        self.inner.lock().await.history_event_read_failures = count;
    }

    /// Override the current-execution conflict policy
    /// used by `commit_transition` when a new workflow
    /// start collides with an existing open execution.
    pub async fn set_conflict_policy(&self, policy: CurrentExecutionConflictPolicy) {
        let mut store = self.inner.lock().await;
        store.conflict_policy = policy;
    }

    fn effective_shard_count(store: &StoreState) -> u32 {
        store.shard_count.max(1)
    }

    /// Serialize the store's durable-equivalent state as one consistent cut.
    ///
    /// The whole `StoreState` is captured under a single acquisition of the
    /// store lock, so the snapshot can never observe a torn or interleaved
    /// view. Equal states produce byte-identical snapshots: maps are encoded
    /// in sorted-key order, so the bytes are independent of `HashMap`
    /// iteration order (the crate's standing determinism hazard).
    ///
    /// Version 8 embeds three-field events in history and the transition
    /// audit. Version 9 is required for an event in either copy with a part
    /// that those have no place for, a buffered stamped activity start,
    /// inherited or activity builds, a successor recipe, a routing revision or
    /// Nexus attempt data. Its
    /// extension frame is mandatory so losing the entire trailer cannot
    /// make a stopped Nexus delivery eligible for dispatch.
    /// Version 10 includes the close projection slot for each run and
    /// protects repeated child IDs. Every new close keeps the Describe
    /// fields, even for an empty list. A retained source counts like a live
    /// run for both versions.
    /// Test-only conflict injection and policy are omitted.
    pub async fn snapshot(&self) -> Result<Vec<u8>, SnapshotError> {
        let store = self.inner.lock().await;
        if store.runs.values().any(|run| {
            run.outbound
                .as_ref()
                .is_some_and(|outbound| outbound.version != tokeira_kernel::OUTBOUND_STATE_VERSION)
        }) {
            return Err(SnapshotError::Extension(
                "unsupported outbound state version".into(),
            ));
        }
        let version = snapshot_version(&store, &retained_states(&store)?);
        let extension = snapshot_extension(&store, version)?;
        // Capture both copies with the same layout while the lock is held.
        // Encoding the owned document need not block the next commit.
        let mut bytes = if version == SNAPSHOT_V8 {
            let doc = SnapshotDocV8Write::capture(&store);
            drop(store);
            postcard::to_allocvec(&(version, doc))
        } else if version == SNAPSHOT_V9 {
            let doc = SnapshotDocV9::capture(&store);
            drop(store);
            postcard::to_allocvec(&(version, doc))
        } else {
            let doc = SnapshotDocV10::capture(&store);
            drop(store);
            postcard::to_allocvec(&(version, doc))
        }
        .map_err(SnapshotError::Encode)?;
        bytes.extend_from_slice(&extension);
        Ok(bytes)
    }

    /// Construct a **new** store from bytes produced by
    /// [`InMemoryStore::snapshot`].
    ///
    /// Restore is boot-only by design: there is deliberately no way to load a
    /// snapshot into a live store, because swapping state under a running
    /// runtime would violate every lease and fencing assumption built on top
    /// of the repository. The normal recovery sweep
    /// then rebuilds derived dispatch state — the result
    /// is indistinguishable from a process restart against durable storage.
    ///
    /// Absolute-time semantics carry over: a timer whose fire time passed
    /// while the snapshot sat on disk fires immediately once recovery injects
    /// it. That is correct durable-timer behaviour (a real cluster restarted
    /// after downtime does the same), not a defect to compensate for.
    ///
    /// Test-only hooks are reset: the restored store has no injected OCC
    /// conflicts and the default [`CurrentExecutionConflictPolicy`].
    ///
    /// # Errors
    ///
    /// [`SnapshotError::VersionMismatch`] for stamps other than 8, 9 and 10
    /// (checked before any payload decoding). Version 8 supplies zero
    /// revisions and the default notification policy for successors.
    /// [`SnapshotError::UnfinishedConversion`] if the snapshot still needs
    /// placement or outbound recovery by Tokeira 0.9.1.
    /// [`SnapshotError::Decode`] for truncated or corrupt input;
    /// [`SnapshotError::TrailingBytes`] when decodable payload is followed by
    /// bytes that do not open a snapshot extension;
    /// [`SnapshotError::Extension`] when the snapshot extension is malformed.
    /// Never panics on any input.
    pub fn from_snapshot(bytes: &[u8]) -> Result<Self, SnapshotError> {
        let (found, rest) =
            postcard::take_from_bytes::<u32>(bytes).map_err(SnapshotError::Decode)?;
        // Postcard gives the nested events and intents no boundaries. A
        // default on a new field could consume the following record instead.
        let (mut state, legacy_runs, trailing) = match found {
            SNAPSHOT_V8 => {
                let (doc, trailing) = postcard::take_from_bytes::<SnapshotDocV8>(rest)
                    .map_err(SnapshotError::Decode)?;
                let legacy_runs = doc.legacy_runs.clone();
                (doc.into_state(), legacy_runs, trailing)
            }
            SNAPSHOT_V9 => {
                let (doc, trailing) = postcard::take_from_bytes::<SnapshotDocV9>(rest)
                    .map_err(SnapshotError::Decode)?;
                let legacy_runs = doc.legacy_runs.clone();
                (doc.into_state(), legacy_runs, trailing)
            }
            SNAPSHOT_FORMAT_VERSION => {
                let (doc, trailing) = postcard::take_from_bytes::<SnapshotDocV10>(rest)
                    .map_err(SnapshotError::Decode)?;
                let legacy_runs = doc.legacy_runs.clone();
                (doc.into_state(), legacy_runs, trailing)
            }
            _ => {
                return Err(SnapshotError::VersionMismatch {
                    found,
                    supported: SNAPSHOT_FORMAT_VERSION,
                });
            }
        };
        if !legacy_runs.is_empty()
            || state
                .outbound_upgrade
                .as_ref()
                .is_some_and(|progress| !progress.complete)
        {
            return Err(SnapshotError::UnfinishedConversion);
        }
        if !trailing.is_empty() {
            let opens_extension = matches!(
                postcard::take_from_bytes::<u32>(trailing),
                Ok((magic, _)) if magic == SNAPSHOT_EXTENSION_MAGIC
            );
            if !opens_extension {
                return Err(SnapshotError::TrailingBytes(trailing.len()));
            }
            if let Some(placement) =
                apply_snapshot_extension(&mut state, trailing).map_err(SnapshotError::Extension)?
            {
                placement.restore(&mut state)?;
            }
        }
        // A missing section is normal. Check every run even then, since a
        // misplaced hot row is invisible to the owner's recovery scan.
        for (key, run) in &state.runs {
            let home = tokeira_types::execution_home_bundle(
                run.namespace_id.0.as_bytes(),
                run.workflow_id.0.as_bytes(),
                Self::effective_shard_count(&state),
            );
            if state.run_shard_map.get(key) != Some(&home) {
                return Err(SnapshotError::UnfinishedConversion);
            }
        }
        let retained = retained_states(&state)?;
        // A released version 8 successor upgrades in memory, so comparing
        // its re-encoded version with the input stamp would reject valid
        // snapshots. Check only run data a version 8 writer cannot emit.
        if (found == SNAPSHOT_V8
            && (requires_v9_runs(&state, &retained) || requires_v10_runs(&state, &retained)))
            || (found != SNAPSHOT_V8
                && (trailing.is_empty() || snapshot_version(&state, &retained) != found))
        {
            return Err(SnapshotError::Extension(
                "snapshot contents and version disagree".into(),
            ));
        }
        for run in state.runs.values() {
            crate::codec::validate_children(run)
                .map_err(|err| SnapshotError::Extension(err.into()))?;
        }
        for (key, retained) in &retained {
            if retained.is_open()
                || state.runs.contains_key(key)
                || !state
                    .bulk_writes
                    .get(key)
                    .is_some_and(|record| record.phase == BulkWritePhase::Purging)
            {
                return Err(SnapshotError::Extension(
                    "retained source is not logically deleted".into(),
                ));
            }
        }
        // Every supported writer records legacy runs explicitly. An omitted
        // outbound extension on any other run means empty prepared metadata.
        for run in state.runs.values_mut() {
            if run
                .inherited_build_id
                .as_ref()
                .is_some_and(|id| id.0.is_empty())
            {
                return Err(SnapshotError::Extension(
                    "empty inherited build in run state".into(),
                ));
            }
            run.outbound.get_or_insert_with(Default::default);
        }
        for run in state.runs.values() {
            let home = tokeira_types::execution_home_bundle(
                run.namespace_id.0.as_bytes(),
                run.workflow_id.0.as_bytes(),
                Self::effective_shard_count(&state),
            );
            // Restore completes deferred deletions by rebuilding only current causes;
            // obsolete index rows carry no authoritative state.
            for row in crate::derive_operations(run, home).map_err(|_| {
                SnapshotError::Extension("invalid outbound operation metadata".into())
            })? {
                state.outbound_operations.insert(row.incarnation.key, row);
            }
        }
        // Reconstruct after applying every extension; the frozen snapshot layout
        // contains all authoritative inputs and needs no redundant row payload.
        state.workflow_dispatch = state
            .runs
            .values()
            .filter_map(|run| {
                let home = tokeira_types::execution_home_bundle(
                    run.namespace_id.0.as_bytes(),
                    run.workflow_id.0.as_bytes(),
                    Self::effective_shard_count(&state),
                );
                derive_workflow_dispatch(run, home)
            })
            .collect();
        Ok(Self {
            inner: Arc::new(Mutex::new(state)),
            lease_duration: None,
            lease_warnings: Arc::default(),
            clock: system_clock(),
            identities: Arc::new(tokeira_types::RandomIdentities),
            lease_faults: Arc::default(),
            wakes: Arc::default(),
            #[cfg(feature = "test-support")]
            looks: Arc::default(),
            commit_stall: Arc::new(watch::Sender::new(false)),
            commit_concurrency_ceiling: None,
            shared_forms: SharedFormsHandle::new(SharedForms::Current),
        })
    }
}

const SNAPSHOT_V8: u32 = 8;
const SNAPSHOT_V9: u32 = 9;

/// The runs whose logical deletion moved their encoded source out of `runs`
/// until purge finishes. An older reader must refuse their snapshot for what
/// they hold. Their bytes don't say it without being decoded.
fn retained_states(store: &StoreState) -> Result<HashMap<RunKey, WorkflowState>, SnapshotError> {
    store
        .retained_runs
        .iter()
        .map(|(key, bytes)| {
            crate::codec::decode_workflow_state(*key, bytes)
                .map(|state| (*key, state))
                .map_err(|_| SnapshotError::Extension("invalid retained outbound source".into()))
        })
        .collect()
}

fn requires_v10_runs(store: &StoreState, retained: &HashMap<RunKey, WorkflowState>) -> bool {
    store
        .runs
        .values()
        .map(Box::as_ref)
        .chain(retained.values())
        .any(crate::codec::has_newer_child_data)
}

fn requires_v9_state(run: &WorkflowState) -> bool {
    run.inherited_build_id.is_some()
        || crate::codec::has_activity_builds(run)
        || crate::codec::has_nexus_attempt_extension(run)
        || crate::codec::target_revisions(run).is_some()
        // Before flush neither history nor the audit contains this start.
        // Refuse the snapshot by version before an older reader sees the tag.
        || run.buffered_events.iter().any(|event| {
            matches!(event.kind, tokeira_kernel::HistoryEventKind::ActivityTaskStartedWithVersion { .. })
        })
}

fn requires_v9_runs(store: &StoreState, retained: &HashMap<RunKey, WorkflowState>) -> bool {
    store
        .runs
        .values()
        .map(Box::as_ref)
        .chain(retained.values())
        .any(requires_v9_state)
}

// History and audit can be retained independently. Version 8 has the events of
// 0.9.1 without the sections that a stored batch puts behind them, so one event
// with a part outside that layout moves both collections to the live one. The
// same applies to an embedded successor, whose recipe has no independent version
// tag.
fn snapshot_version(store: &StoreState, retained: &HashMap<RunKey, WorkflowState>) -> u32 {
    if requires_v10_runs(store, retained) {
        return SNAPSHOT_FORMAT_VERSION;
    }
    if requires_v9_runs(store, retained)
        || store
            .history
            .values()
            .flatten()
            .any(crate::codec::exceeds_snapshot_v8)
        || store
            .transition_audit
            .values()
            .flatten()
            .flat_map(|record| &record.history_events)
            .any(crate::codec::exceeds_snapshot_v8)
        || store
            .outbound_intents
            .values()
            .any(|row| crate::outbound::intent_codec::payload_version(&row.payload) != 1)
    {
        SNAPSHOT_V9
    } else {
        SNAPSHOT_V8
    }
}

/// Newest supported snapshot. A positional change to any nested
/// record needs a new version and an explicit reader for each retained layout.
// v2: `ActivityDispatchEntry.dispatch_at` and
// `ActivityState.last_attempt_complete_time` (durable activity dispatch).
// v3: retired the `TransitionAuditRecord.projection_ops` delta field. Version
// mismatch is checked before postcard decodes the changed document, so v2
// snapshots are refused with the existing actionable `VersionMismatch` error
// instead of being interpreted with the v3 layout.
// v4: the per-run `history_size` map, plus the continue-as-new advice fields on
// `WorkflowState` and `HistoryEventKind::WorkflowTaskStarted` that changed the
// positional layout of every `runs` and `history` entry.
// v5: `DispatchableActivityTask` and `DispatchOp::EnqueueActivityTask` lost their
// input, which changed the layout of the activity dispatch entries and of the
// transition audit records that hold the op (`activity-inputs-from-history`).
//
// Data carried in the snapshot extension after the document (each activity's
// last heartbeat time) does not change the document and needs no bump; releases
// without the extension refuse it as trailing bytes (activity-heartbeat-time,
// Requirement 7).
// v6: required outbound identities and child gates. A v5 reader would ignore the
// unknown state-extension tag and could release children or lose selected identities.
// v7: retained deleted sources and intent target lineage pins.
// v8: complete activity row coordinates and required start-request receipts.
// Old readers must not discard the receipt extension and start a request twice.
// v9: inherited and activity builds, events with all their fields, buffered stamped
// starts, successor recipes, routing revisions and Nexus attempt times or stops
// share one layout with a required trailer.
// v10: repeated child IDs and a mandatory option for pending children at close.
pub const SNAPSHOT_FORMAT_VERSION: u32 = 10;

/// Magic that opens the snapshot extension after a snapshot's document (`"TKSX"`).
pub const SNAPSHOT_EXTENSION_MAGIC: u32 = 0x544B_5358;

/// Snapshot-extension tag of the section listing each run's state extension.
///
/// The payload is a `Vec<(RunKey, Vec<u8>)>` in run-key order, holding exactly
/// the bytes the hot-state codec appends after that run's state.
pub const RUN_STATE_EXTENSION_SECTION: u32 = 1;

/// Snapshot-extension tag of the section listing the bulk-write records.
///
/// The payload is a postcard `Vec<RunBulkWrite>` in run-key order, a layout
/// frozen from its first release. A release without the section drops the
/// records, and with them its knowledge of the unfinished writes; their rows
/// stay unreachable, since a recorded run has no mutable state.
pub const BULK_WRITE_SECTION: u32 = 2;

/// Physical placement recorded by earlier releases. Only read on restore.
pub const PLACEMENT_SECTION: u32 = 3;

/// Namespace records as an earlier release wrote them: a postcard
/// `Vec<(NamespaceId, record)>` in ID order whose record has one `deleted` flag.
/// Still read, never written; its layout is frozen.
pub const NAMESPACE_SECTION: u32 = 4;

/// Namespace records in ID order, each a versioned namespace document, outside
/// the positional snapshot layout. A snapshot with neither namespace section
/// restores none, and startup seeds the default namespace.
pub const NAMESPACE_DOCUMENT_SECTION: u32 = 5;

/// A version byte then a postcard map from deployment keys to routing
/// tables. The version 1 layout is frozen. Earlier readers skip the section,
/// so no positional field moves in the embedded deployment records.
const QUEUE_ROUTING_SECTION: u32 = 6;

// Keep the token separate so a reader that knows only the routing section
// can still restore all deliveries when it skips this section.
const DEPLOYMENT_TOKEN_SECTION: u32 = 7;

/// Nexus endpoints in ID order: [`NEXUS_ENDPOINT_VERSION`], then a `Vec` of
/// [`crate::NexusEndpointRecord`]s. An earlier release skips the section and
/// starts without endpoints, as it always did.
const NEXUS_ENDPOINT_SECTION: u32 = 8;

/// The layout of [`crate::NexusEndpointRecord`] in a snapshot. A change of its
/// fields needs the next number, and the present layout stays readable.
///
/// A snapshot with another number is refused. The endpoints are nowhere else, so
/// a store that went on without them would lose them with its next snapshot.
const NEXUS_ENDPOINT_VERSION: u8 = 1;

/// Errors from the [`InMemoryStore`] snapshot persist/restore surface.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// Only an earlier release can complete these conversions safely.
    #[error(
        "the snapshot has an unfinished conversion from before 0.7.0; start Tokeira 0.9.1 on the snapshot first, then start this release"
    )]
    UnfinishedConversion,
    /// The snapshot was written under a different format version. The format
    /// is unstable across Tokeira versions; re-snapshot from a live store.
    #[error(
        "snapshot format version {found} is not supported (supported: 8 through {supported}); \
         load the snapshot with a compatible Tokeira release"
    )]
    VersionMismatch {
        /// Version stamped in the provided bytes.
        found: u32,
        /// The latest version this build can load.
        supported: u32,
    },
    /// The payload failed to decode (truncated or corrupt input).
    #[error("failed to decode snapshot: {0}")]
    Decode(postcard::Error),
    /// Decodable payload followed by leftover bytes that do not open a
    /// snapshot extension — the input is not a snapshot this build wrote.
    #[error("snapshot has {0} trailing bytes after the payload")]
    TrailingBytes(usize),
    /// The snapshot extension after the payload is malformed, or names a run
    /// the snapshot does not hold or names one twice.
    #[error("snapshot extension is malformed: {0}")]
    Extension(String),
    /// The state failed to encode.
    #[error("failed to encode snapshot: {0}")]
    Encode(postcard::Error),
}

// The shared WorkflowState layout is frozen at version 8. The inherited
// build and the activity builds follow each run, so restoring
// history stamps and offered builds needs neither the event log nor the
// discardable Describe observations.
#[derive(serde::Deserialize)]
#[serde(try_from = "SnapshotRunFields")]
struct SnapshotRunV9(WorkflowState);

type SnapshotRunFields = (
    WorkflowState,
    Option<tokeira_types::BuildId>,
    crate::codec::ActivityBuilds,
);

impl serde::Serialize for SnapshotRunV9 {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let run = &self.0;
        serde::Serialize::serialize(
            &(
                run,
                &run.inherited_build_id,
                crate::codec::ActivityBuilds::capture(run),
            ),
            serializer,
        )
    }
}

impl TryFrom<SnapshotRunFields> for SnapshotRunV9 {
    type Error = &'static str;

    fn try_from((mut run, inherited, builds): SnapshotRunFields) -> Result<Self, Self::Error> {
        builds.apply(&mut run)?;
        run.inherited_build_id = inherited;
        Ok(Self(run))
    }
}

impl From<WorkflowState> for SnapshotRunV9 {
    fn from(run: WorkflowState) -> Self {
        Self(run)
    }
}

impl From<SnapshotRunV9> for WorkflowState {
    fn from(run: SnapshotRunV9) -> Self {
        run.0
    }
}

// Nesting the frozen v9 tuple adds no framing in postcard. All runs
// have the option slot even if only a retained source selected v10.
#[derive(serde::Serialize, serde::Deserialize)]
struct SnapshotRunV10(SnapshotRunV9, Option<Vec<tokeira_kernel::ChildAtClose>>);

impl From<WorkflowState> for SnapshotRunV10 {
    fn from(mut run: WorkflowState) -> Self {
        let rows = run.closed_children_for_describe.take();
        Self(SnapshotRunV9(run), rows)
    }
}

impl From<SnapshotRunV10> for WorkflowState {
    fn from(SnapshotRunV10(SnapshotRunV9(mut run), rows): SnapshotRunV10) -> Self {
        run.closed_children_for_describe = rows;
        run
    }
}

/// The bytes after a well-formed snapshot's versioned document.
///
/// Decoding the document finds the trailer structurally, because the
/// extension magic can also occur inside run or history payloads.
///
/// # Panics
///
/// Panics if `snapshot` is not a version 8, 9 or 10 snapshot this release wrote.
#[cfg(any(test, feature = "test-support"))]
pub fn snapshot_trailer(snapshot: &[u8]) -> &[u8] {
    let (version, rest) = postcard::take_from_bytes::<u32>(snapshot).expect("snapshot version");
    match version {
        SNAPSHOT_V8 => {
            postcard::take_from_bytes::<SnapshotDocV8>(rest)
                .expect("version 8 document")
                .1
        }
        SNAPSHOT_FORMAT_VERSION => {
            postcard::take_from_bytes::<SnapshotDocV10>(rest)
                .expect("version 10 document")
                .1
        }
        SNAPSHOT_V9 => {
            postcard::take_from_bytes::<SnapshotDocV9>(rest)
                .expect("version 9 document")
                .1
        }
        _ => panic!("unexpected snapshot version"),
    }
}

type SnapshotDocV10 =
    SnapshotLayout<tokeira_kernel::HistoryEvent, TransitionAuditRecord, SnapshotRunV10>;
type SnapshotDocV9 =
    SnapshotLayout<tokeira_kernel::HistoryEvent, TransitionAuditRecord, SnapshotRunV9>;

// History appears twice in a snapshot. Both copies must consume the same
// legacy event layout or an audit entry can shift the whole document.
type SnapshotDocV8 = SnapshotLayout<
    crate::codec::SnapshotEventV8,
    LegacyAuditRecord,
    WorkflowState,
    crate::outbound::intent_codec::SnapshotIntent,
>;
// The writer can use live intents because snapshot_version excludes every
// recipe whose layout differs from version 1. The reader also needs to
// handle version 1 successors present in snapshots from earlier releases.
type SnapshotDocV8Write = SnapshotLayout<crate::codec::SnapshotEventV8, LegacyAuditRecord>;

#[derive(serde::Serialize, serde::Deserialize)]
struct LegacyAuditRecord {
    run_key: RunKey,
    transition_seq: tokeira_types::TransitionSeq,
    history_events: Vec<crate::codec::SnapshotEventV8>,
    activity_ops: Vec<tokeira_kernel::ActivityOp>,
    timer_ops: Vec<TimerOp>,
    dispatch_ops: Vec<tokeira_kernel::DispatchOp>,
}

impl From<TransitionAuditRecord> for LegacyAuditRecord {
    fn from(record: TransitionAuditRecord) -> Self {
        Self {
            run_key: record.run_key,
            transition_seq: record.transition_seq,
            history_events: record.history_events.into_iter().map(Into::into).collect(),
            activity_ops: record.activity_ops,
            timer_ops: record.timer_ops,
            dispatch_ops: record.dispatch_ops,
        }
    }
}

impl From<LegacyAuditRecord> for TransitionAuditRecord {
    fn from(old: LegacyAuditRecord) -> Self {
        Self {
            run_key: old.run_key,
            transition_seq: old.transition_seq,
            history_events: old.history_events.into_iter().map(Into::into).collect(),
            activity_ops: old.activity_ops,
            timer_ops: old.timer_ops,
            dispatch_ops: old.dispatch_ops,
        }
    }
}

/// Canonical serialization mirror of [`StoreState`].
///
/// Every map field becomes a `Vec` of pairs in sorted-key order, which is what
/// makes snapshot bytes deterministic for a given state (`HashMap` iteration
/// order is randomized per map instance). `dispatch_backlog` keeps queue
/// order — its order is meaningful, not incidental. The two test-only
/// `StoreState` fields (`conflict_injections`, `conflict_policy`) have no
/// counterpart here and are reset to defaults on restore.
#[derive(serde::Serialize, serde::Deserialize)]
struct SnapshotLayout<Event, Audit, Run = WorkflowState, Intent = crate::IntentRow> {
    legacy_runs: Vec<RunKey>,
    outbound_upgrade: Option<crate::outbound_upgrade::OutboundUpgradeProgress>,
    successor_reservations: Vec<(
        (NamespaceId, String),
        crate::outbound::successor::SuccessorReservation,
    )>,
    preparations: Vec<(uuid::Uuid, crate::outbound::preparation::PreparationRecord)>,
    outbound_intents: Vec<(crate::IntentKey, Intent)>,
    current_open: Vec<((NamespaceId, String), RunKey)>,
    current_execution: Vec<((NamespaceId, String), RunKey)>,
    execution_index: Vec<((NamespaceId, String, RunId), RunKey)>,
    runs: Vec<(RunKey, Run)>,
    retained_runs: Vec<(RunKey, Vec<u8>)>,
    history_size: Vec<(RunKey, i64)>,
    worker_deployments: Vec<(DeploymentKey, StoredWorkerDeployment)>,
    workflow_rules: Vec<(NamespaceId, Vec<(String, WorkflowRuleRecord)>)>,
    task_queue_configs: Vec<(StoredTaskQueueConfigKey, StoredTaskQueueConfig)>,
    worker_task_provenance: Vec<([u8; 32], WorkerTaskProvenance)>,
    deployment_token_hwm: Vec<(DeploymentKey, u64)>,
    history: Vec<(RunKey, Vec<Event>)>,
    history_principals: Vec<(RunKey, Vec<Option<tokeira_types::EventPrincipal>>)>,
    request_dedupe: Vec<((NamespaceId, String, String), RequestRecord)>,
    transition_audit: Vec<(RunKey, Vec<Audit>)>,
    projection_log: Vec<ProjectionRecord>,
    bundle_leases: Vec<(ShardId, BundleLeaseRow)>,
    routing_generation: GenerationCounter,
    budget_version: u64,
    activity_dispatch: Vec<((RunKey, String), ActivityDispatchEntry)>,
    dispatch_backlog: Vec<BacklogEntry>,
    /// Always written empty, and discarded on restore: the store keeps no
    /// activity state table (`activity-state-writes`). The slot keeps the
    /// document's layout, so snapshots decode across releases unchanged.
    activity_state_table: Vec<((RunKey, String), tokeira_kernel::ActivityState)>,
    timer_bucket: Vec<((RunKey, String), tokeira_kernel::TimerState)>,
    run_shard_map: Vec<(RunKey, ShardId)>,
    shard_count: u32,
}

/// Version 8 omits an empty extension. Version 9 always frames it because
/// the stamp alone cannot distinguish a revision from a Nexus delivery stop.
fn snapshot_extension(state: &StoreState, version: u32) -> Result<Vec<u8>, SnapshotError> {
    let mut run_keys = state.runs.keys().collect::<Vec<_>>();
    run_keys.sort_unstable();
    let mut runs = Vec::new();
    for run_key in run_keys {
        crate::codec::validate_state_extension(&state.runs[run_key])
            .map_err(|message| SnapshotError::Extension(message.into()))?;
        let extension =
            encode_state_extension(&state.runs[run_key]).map_err(SnapshotError::Encode)?;
        if !extension.is_empty() {
            runs.push((*run_key, extension));
        }
    }
    let mut sections = Vec::new();
    if !runs.is_empty() {
        sections.push(ExtensionSection {
            tag: RUN_STATE_EXTENSION_SECTION,
            payload: postcard::to_allocvec(&runs).map_err(SnapshotError::Encode)?,
        });
    }
    if !state.bulk_writes.is_empty() {
        let records = state.bulk_writes.values().copied().collect::<Vec<_>>();
        sections.push(ExtensionSection {
            tag: BULK_WRITE_SECTION,
            payload: postcard::to_allocvec(&records).map_err(SnapshotError::Encode)?,
        });
    }
    if !state.namespaces.is_empty() {
        let documents = sorted_pairs(&state.namespaces)
            .iter()
            // Only this release restores a snapshot, so it never needs the
            // older document that the row itself may hold.
            .map(|(_, row)| crate::namespace::encode_namespace_document(&row.record))
            .collect::<anyhow::Result<Vec<_>>>()
            .map_err(|_| SnapshotError::Extension("unencodable namespace record".into()))?;
        sections.push(ExtensionSection {
            tag: NAMESPACE_DOCUMENT_SECTION,
            payload: postcard::to_allocvec(&documents).map_err(SnapshotError::Encode)?,
        });
    }
    let routes = state
        .worker_deployments
        .iter()
        .filter(|(_, record)| !record.queue_routing.is_empty())
        .map(|(key, record)| crate::api::QueueRoutingTable::pack(record).map(|table| (key, table)))
        .collect::<anyhow::Result<BTreeMap<_, _>>>()
        .map_err(|error| SnapshotError::Extension(error.to_string()))?;
    if !routes.is_empty() {
        sections.push(ExtensionSection {
            tag: QUEUE_ROUTING_SECTION,
            payload: postcard::to_allocvec(&(crate::api::QUEUE_ROUTING_VERSION, &routes))
                .map_err(SnapshotError::Encode)?,
        });
    }
    let tokens = state
        .worker_deployments
        .iter()
        .filter_map(|(key, record)| record.public_conflict_token.map(|token| (key, token)))
        .collect::<BTreeMap<_, _>>();
    if !tokens.is_empty() {
        sections.push(ExtensionSection {
            tag: DEPLOYMENT_TOKEN_SECTION,
            payload: postcard::to_allocvec(&tokens).map_err(SnapshotError::Encode)?,
        });
    }
    if !state.nexus_endpoints.is_empty() {
        let endpoints = state.nexus_endpoints.values().collect::<Vec<_>>();
        sections.push(ExtensionSection {
            tag: NEXUS_ENDPOINT_SECTION,
            payload: postcard::to_allocvec(&(NEXUS_ENDPOINT_VERSION, endpoints))
                .map_err(SnapshotError::Encode)?,
        });
    }
    if matches!(version, SNAPSHOT_V9 | SNAPSHOT_FORMAT_VERSION) {
        postcard::to_allocvec(&(SNAPSHOT_EXTENSION_MAGIC, sections)).map_err(SnapshotError::Encode)
    } else {
        encode_extension(SNAPSHOT_EXTENSION_MAGIC, &sections).map_err(SnapshotError::Encode)
    }
}

/// Apply a snapshot extension to the store restored from the same snapshot.
fn apply_snapshot_extension(
    state: &mut StoreState,
    bytes: &[u8],
) -> Result<Option<PlacementSnapshot>, String> {
    let mut placement = None;
    for section in decode_extension(SNAPSHOT_EXTENSION_MAGIC, bytes)? {
        if section.tag == NAMESPACE_SECTION || section.tag == NAMESPACE_DOCUMENT_SECTION {
            let records: Vec<crate::StoredNamespace> = if section.tag == NAMESPACE_SECTION {
                decode_exact::<Vec<(NamespaceId, crate::namespace::NamespaceDocumentV1)>>(
                    &section.payload,
                )
                .ok_or("undecodable namespace section")?
                .into_iter()
                .map(|(id, record)| (id == record.namespace_id).then(|| record.into()))
                .collect::<Option<_>>()
                .ok_or("invalid or duplicate namespace in snapshot extension")?
            } else {
                decode_exact::<Vec<Vec<u8>>>(&section.payload)
                    .ok_or("undecodable namespace section")?
                    .iter()
                    .map(|document| crate::namespace::decode_namespace_document(document).ok())
                    .collect::<Option<_>>()
                    .ok_or("undecodable namespace section")?
            };
            // One snapshot holds one of the two sections, so names and IDs are
            // checked across both.
            for record in records {
                let row = namespace::NamespaceRow::current(record)
                    .map_err(|_| "invalid or duplicate namespace in snapshot extension")?;
                if state
                    .namespaces
                    .values()
                    .any(|stored| stored.record.name == row.record.name)
                    || state
                        .namespaces
                        .insert(row.record.namespace_id, row)
                        .is_some()
                {
                    return Err("invalid or duplicate namespace in snapshot extension".into());
                }
            }
            continue;
        }
        if section.tag == DEPLOYMENT_TOKEN_SECTION {
            let tokens = decode_exact::<Vec<(DeploymentKey, ConflictToken)>>(&section.payload)
                .ok_or("undecodable deployment token section")?;
            for (key, token) in tokens {
                let name = &key.deployment_name.0;
                let deployment = state
                    .worker_deployments
                    .get_mut(&key)
                    .ok_or_else(|| format!("conflict token names missing deployment {name}"))?;
                if deployment.public_conflict_token.replace(token).is_some() {
                    return Err(format!("duplicate conflict token for deployment {name}"));
                }
            }
            continue;
        }
        if section.tag == NEXUS_ENDPOINT_SECTION {
            let Some((&version, payload)) = section.payload.split_first() else {
                return Err("missing version of the Nexus endpoints".into());
            };
            if version != NEXUS_ENDPOINT_VERSION {
                return Err(format!(
                    "Nexus endpoints have version {version}, and this release reads version \
                     {NEXUS_ENDPOINT_VERSION}; start the release that wrote the snapshot"
                ));
            }
            let endpoints = decode_exact::<Vec<crate::NexusEndpointRecord>>(payload)
                .ok_or("undecodable Nexus endpoint section")?;
            for endpoint in endpoints {
                if !state.restore_nexus_endpoint(endpoint) {
                    return Err("invalid or duplicate Nexus endpoint in the snapshot".into());
                }
            }
            continue;
        }
        if section.tag == QUEUE_ROUTING_SECTION {
            let Some((&version, payload)) = section.payload.split_first() else {
                return Err("missing queue routing version".into());
            };
            if version != crate::api::QUEUE_ROUTING_VERSION {
                tracing::warn!(
                    version,
                    "Ignoring unknown snapshot queue routing version. Upgrade before changing routing."
                );
                continue;
            }
            // Decode each map after its key so a corrupt value identifies the
            // affected deployment even when it ends halfway through a field.
            let malformed = "undecodable queue routing section";
            let (count, mut rest) =
                postcard::take_from_bytes::<usize>(payload).map_err(|_| malformed)?;
            let mut listed = BTreeSet::new();
            for _ in 0..count {
                let (key, tail) =
                    postcard::take_from_bytes::<DeploymentKey>(rest).map_err(|_| malformed)?;
                let name = &key.deployment_name.0;
                let deployment = state
                    .worker_deployments
                    .get_mut(&key)
                    .ok_or_else(|| format!("queue routing names missing deployment {name}"))?;
                if !listed.insert(key.clone()) {
                    return Err(format!("duplicate queue routing for deployment {name}"));
                }
                let invalid = || format!("undecodable queue routing for deployment {name}");
                let (table, remaining) =
                    postcard::take_from_bytes::<crate::api::QueueRoutingTable>(tail)
                        .map_err(|_| invalid())?;
                deployment.queue_routing = table.unpack(deployment).ok_or_else(invalid)?;
                rest = remaining;
            }
            if !rest.is_empty() {
                return Err("trailing bytes in queue routing section".into());
            }
            continue;
        }
        if section.tag == PLACEMENT_SECTION {
            placement = Some(decode_exact(&section.payload).ok_or("invalid placement section")?);
            continue;
        }
        if section.tag == BULK_WRITE_SECTION {
            let records = decode_exact::<Vec<RunBulkWrite>>(&section.payload)
                .ok_or("undecodable bulk-write section")?;
            for record in records {
                if state.runs.contains_key(&record.run_key) {
                    return Err(
                        "snapshot extension records a bulk write for a run with state".into(),
                    );
                }
                if state.bulk_writes.insert(record.run_key, record).is_some() {
                    return Err("bulk write recorded twice in the snapshot extension".into());
                }
            }
            continue;
        }
        if section.tag != RUN_STATE_EXTENSION_SECTION {
            // A later release's section: its data is safe to drop by rule.
            continue;
        }
        let runs = decode_exact::<Vec<(RunKey, Vec<u8>)>>(&section.payload)
            .ok_or("undecodable run state extension section")?;
        let mut listed = BTreeSet::new();
        for (run_key, extension) in runs {
            if !listed.insert(run_key) {
                return Err("run listed twice in the snapshot extension".into());
            }
            let run = state
                .runs
                .get_mut(&run_key)
                .ok_or("snapshot extension names a run the snapshot does not hold")?;
            apply_state_extension(run, &extension)?;
        }
    }
    Ok(placement)
}

// The former physical section overrides the logical timer keys. Check it
// before discarding its progress, since the logical copy alone can make a
// timer on the wrong shard look correctly placed.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(serde::Serialize))]
struct PlacementSnapshot {
    progress: Option<PlacementProgress>,
    columns: BTreeMap<RunKey, (NamespaceId, WorkflowId)>,
    timers: Vec<(TimerPosition, tokeira_kernel::TimerState)>,
}

impl PlacementSnapshot {
    fn restore(self, state: &mut StoreState) -> Result<(), SnapshotError> {
        // A reset can stage timers before its successor exists. That alone
        // produces a physical section without a conversion in progress
        // (crates/tokeira-storage/src/memory/placement.rs:30-60 @ v0.9.1).
        if self.progress.is_some_and(|progress| !progress.complete()) {
            return Err(SnapshotError::UnfinishedConversion);
        }
        for (key, (namespace, workflow)) in self.columns {
            if !state
                .runs
                .get(&key)
                .is_some_and(|run| run.namespace_id == namespace && run.workflow_id == workflow)
            {
                return Err(SnapshotError::UnfinishedConversion);
            }
        }
        state.timer_bucket.clear();
        for (key, timer) in self.timers {
            // A deleted run can leave an orphan for the timer sweep. Only
            // timers with a live run have an execution home to compare.
            if state.runs.contains_key(&key.run_key)
                && !state
                    .run_shard_map
                    .get(&key.run_key)
                    .is_some_and(|home| key.shard == shard_uuid(*home))
            {
                return Err(SnapshotError::UnfinishedConversion);
            }
            if state.timer_bucket.insert(key, timer).is_some() {
                return Err(SnapshotError::Extension(
                    "physical timer key repeated in placement section".into(),
                ));
            }
        }
        Ok(())
    }
}

/// Clone a map into sorted-key pair order for canonical encoding.
fn sorted_pairs<'a, K: Ord + Clone + 'a, V: Clone + 'a>(
    map: impl IntoIterator<Item = (&'a K, &'a V)>,
) -> Vec<(K, V)> {
    let mut pairs = map
        .into_iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect::<Vec<_>>();
    // Keys are unique, so sorting on the key alone is a total order.
    pairs.sort_unstable_by(|a, b| a.0.cmp(&b.0));
    pairs
}

impl<Event, Audit, Run> SnapshotLayout<Event, Audit, Run>
where
    Run: From<WorkflowState>,
    Event: From<tokeira_kernel::HistoryEvent>,
    Audit: From<TransitionAuditRecord>,
{
    fn capture(state: &StoreState) -> Self {
        // Exhaustive destructuring, deliberately without a `..` rest pattern:
        // adding a field to `StoreState` must fail to compile here until the
        // new field is explicitly classified as persisted (added to the doc)
        // or test-only/derived (explicitly ignored). This is what keeps the
        // spec's state-policy table honest over time.
        let StoreState {
            current_open,
            current_execution,
            execution_index,
            runs,
            retained_runs,
            outbound_upgrade,
            workflow_dispatch: _,
            outbound_operations: _,
            outbound_budget: _,
            #[cfg(feature = "test-support")]
                refuse_next_pair: _,
            #[cfg(feature = "test-support")]
                state_blobs: _,
            #[cfg(feature = "test-support")]
                reported: _,
            #[cfg(feature = "test-support")]
                history_blobs: _,
            outbound_intents,
            preparations,
            successor_reservations,
            history_size,
            worker_deployments,
            workflow_rules,
            namespaces: _,
            nexus_endpoints: _,
            // A restored development store has no batches
            // (`crate::batch_operation`).
            batch_operations: _,
            batch_operation_parts: _,
            // Nor schedules (`crate::schedule`).
            schedules: _,
            schedule_values: _,
            task_queue_configs,
            worker_task_provenance,
            deployment_token_hwm,
            history,
            history_principals,
            request_dedupe,
            transition_audit,
            history_sequences: _,
            projection_log,
            latest_projection_keys: _,
            #[cfg(test)]
                projection_image_lookups: _,
            bundle_leases,
            bundle_lease_expiries: _,
            bundle_lease_versions: _,
            upgrade: _,
            routing_generation,
            budget_version,
            activity_dispatch,
            dispatch_backlog,
            conflict_injections: _,
            conflict_policy: _,
            timer_bucket,
            run_shard_map,
            shard_count,
            // Carried by the snapshot extension, after the document.
            bulk_writes: _,
            bulk_write_failure: _,
            history_event_read_failures: _,
            #[cfg(test)]
                pair_failure: _,
            #[cfg(test)]
                modeled_transactions: _,
            #[cfg(test)]
                modeled_outbound_transactions: _,
        } = state;
        Self {
            legacy_runs: {
                let mut keys = runs
                    .values()
                    .filter(|run| run.outbound.is_none())
                    .map(|run| run.run_key)
                    .collect::<Vec<_>>();
                keys.sort();
                keys
            },
            outbound_upgrade: outbound_upgrade.clone(),
            successor_reservations: sorted_pairs(successor_reservations),
            preparations: preparations
                .iter()
                .map(|(key, row)| (*key, row.clone()))
                .collect(),
            outbound_intents: outbound_intents
                .iter()
                .map(|(key, row)| (*key, row.clone()))
                .collect(),
            current_open: sorted_pairs(current_open),
            current_execution: sorted_pairs(current_execution),
            execution_index: sorted_pairs(execution_index),
            runs: sorted_pairs(runs)
                .into_iter()
                .map(|(key, run)| (key, (*run).into()))
                .collect(),
            retained_runs: sorted_pairs(retained_runs),
            history_size: sorted_pairs(history_size),
            worker_deployments: sorted_pairs(worker_deployments),
            workflow_rules: {
                let mut namespaces = workflow_rules
                    .iter()
                    .map(|(namespace_id, rules)| {
                        // The inner `BTreeMap` already iterates in key order.
                        let rules = rules
                            .iter()
                            .map(|(id, record)| (id.clone(), record.clone()))
                            .collect::<Vec<_>>();
                        (*namespace_id, rules)
                    })
                    .collect::<Vec<_>>();
                namespaces.sort_unstable_by_key(|entry| entry.0);
                namespaces
            },
            task_queue_configs: sorted_pairs(task_queue_configs),
            worker_task_provenance: sorted_pairs(worker_task_provenance),
            deployment_token_hwm: sorted_pairs(deployment_token_hwm),
            history: sorted_pairs(history)
                .into_iter()
                .map(|(key, rows)| (key, rows.into_iter().map(Into::into).collect()))
                .collect(),
            history_principals: sorted_pairs(history_principals),
            request_dedupe: sorted_pairs(request_dedupe),
            transition_audit: sorted_pairs(transition_audit)
                .into_iter()
                .map(|(key, rows)| (key, rows.into_iter().map(Into::into).collect()))
                .collect(),
            projection_log: projection_log.values().cloned().collect(),
            bundle_leases: sorted_pairs(bundle_leases),
            routing_generation: *routing_generation,
            budget_version: *budget_version,
            activity_dispatch: sorted_pairs(activity_dispatch),
            dispatch_backlog: dispatch_backlog.iter().cloned().collect(),
            activity_state_table: Vec::new(),
            // The frozen document retains a logical view. The extension
            // preserves physical duplicates and locations when they differ.
            timer_bucket: {
                let logical: BTreeMap<_, _> = timer_bucket
                    .iter()
                    .map(|(key, timer)| ((key.run_key, key.timer_id.clone()), timer.clone()))
                    .collect();
                logical.into_iter().collect()
            },
            run_shard_map: sorted_pairs(run_shard_map),
            shard_count: *shard_count,
        }
    }
}

impl<Event, Audit, Run, Intent> SnapshotLayout<Event, Audit, Run, Intent>
where
    Run: Into<WorkflowState>,
    Event: Into<tokeira_kernel::HistoryEvent>,
    Audit: Into<TransitionAuditRecord>,
    Intent: Into<crate::IntentRow>,
{
    fn into_state(self) -> StoreState {
        let run_shard_map: BTreeMap<_, _> = self.run_shard_map.into_iter().collect();
        let timer_bucket = self
            .timer_bucket
            .iter()
            .map(|((run_key, _), timer)| {
                let shard = run_shard_map.get(run_key).copied().unwrap_or(ShardId(0));
                (timer_position(*run_key, shard, timer), timer.clone())
            })
            .collect();
        let mut state = StoreState {
            current_open: self.current_open.into_iter().collect(),
            current_execution: self.current_execution.into_iter().collect(),
            execution_index: self.execution_index.into_iter().collect(),
            runs: self
                .runs
                .into_iter()
                .map(|(key, run)| (key, Box::new(run.into())))
                .collect(),
            retained_runs: self.retained_runs.into_iter().collect(),
            workflow_dispatch: Default::default(),
            outbound_operations: BTreeMap::new(),
            outbound_intents: self
                .outbound_intents
                .into_iter()
                .map(|(key, row)| (key, row.into()))
                .collect(),
            preparations: self.preparations.into_iter().collect(),
            successor_reservations: self.successor_reservations.into_iter().collect(),
            history_size: self.history_size.into_iter().collect(),
            worker_deployments: self.worker_deployments.into_iter().collect(),
            workflow_rules: self
                .workflow_rules
                .into_iter()
                .map(|(namespace_id, rules)| (namespace_id, rules.into_iter().collect()))
                .collect(),
            namespaces: HashMap::new(),
            nexus_endpoints: BTreeMap::new(),
            batch_operations: BTreeMap::new(),
            batch_operation_parts: BTreeMap::new(),
            schedules: BTreeMap::new(),
            schedule_values: BTreeMap::new(),
            task_queue_configs: self.task_queue_configs.into_iter().collect(),
            worker_task_provenance: self.worker_task_provenance.into_iter().collect(),
            deployment_token_hwm: self.deployment_token_hwm.into_iter().collect(),
            history: self
                .history
                .into_iter()
                .map(|(key, entries)| (key, entries.into_iter().map(Into::into).collect()))
                .collect(),
            history_principals: self.history_principals.into_iter().collect(),
            request_dedupe: self.request_dedupe.into_iter().collect(),
            history_sequences: BTreeMap::new(),
            transition_audit: self
                .transition_audit
                .into_iter()
                .map(|(key, entries)| (key, entries.into_iter().map(Into::into).collect()))
                .collect(),
            // Any order restores: the log's key order is the map's.
            projection_log: self
                .projection_log
                .into_iter()
                .map(|record| (projection_log_key(&record), record))
                .collect(),
            latest_projection_keys: BTreeMap::new(),
            #[cfg(test)]
            projection_image_lookups: AtomicUsize::new(0),
            bundle_leases: self.bundle_leases.into_iter().collect(),
            bundle_lease_expiries: HashMap::new(),
            bundle_lease_versions: HashMap::new(),
            upgrade: upgrade::UpgradeState::default(),
            routing_generation: self.routing_generation,
            budget_version: self.budget_version,
            activity_dispatch: self.activity_dispatch.into_iter().collect(),
            dispatch_backlog: self.dispatch_backlog.into(),
            // Test-only hooks never restore: a snapshot must behave like
            // durable state, and durable state has no synthetic conflicts.
            conflict_injections: HashMap::new(),
            conflict_policy: CurrentExecutionConflictPolicy::default(),
            // `self.activity_state_table` is discarded: entries there come from
            // earlier releases, and nothing reads them.
            timer_bucket,
            outbound_upgrade: self.outbound_upgrade,
            run_shard_map,
            shard_count: self.shard_count,
            // Restored from the snapshot extension when the snapshot has one.
            bulk_writes: BTreeMap::new(),
            bulk_write_failure: None,
            history_event_read_failures: 0,
            #[cfg(test)]
            pair_failure: None,
            #[cfg(test)]
            modeled_transactions: Vec::new(),
            #[cfg(test)]
            modeled_outbound_transactions: Vec::new(),
            outbound_budget: None,
            #[cfg(feature = "test-support")]
            refuse_next_pair: false,
            #[cfg(feature = "test-support")]
            state_blobs: HashMap::new(),
            #[cfg(feature = "test-support")]
            reported: Default::default(),
            #[cfg(feature = "test-support")]
            history_blobs: HashMap::new(),
        };
        // These maps only accelerate reads over the durable-equivalent log;
        // rebuilding them at boot preserves snapshot bytes and makes them
        // impossible to become a second source of truth.
        state.rebuild_projection_indexes();
        for (&key, records) in &state.transition_audit {
            for record in records {
                if let (Some(first), Some(last)) =
                    (record.history_events.first(), record.history_events.last())
                {
                    state
                        .history_sequences
                        .entry(key)
                        .or_default()
                        .insert(first.event_id, (last.event_id, record.transition_seq));
                }
            }
        }
        state
    }
}

#[async_trait]
impl RunRepository for InMemoryStore {
    #[cfg(feature = "test-support")]
    async fn witness_participants(
        &self,
        target: &crate::test_hooks::RunWriteTarget,
    ) -> Option<Vec<RunKey>> {
        self.witness_write_participants(target).await
    }

    fn commit_concurrency_ceiling(&self) -> Option<usize> {
        self.commit_concurrency_ceiling
    }

    fn wakes(&self) -> Arc<StoreWakes> {
        InMemoryStore::wakes(self)
    }

    async fn load_outbound_source(&self, run: RunKey) -> Result<LoadedRun> {
        let store = self.inner.lock().await;
        if let Some(state) = store.runs.get(&run) {
            return Ok(LoadedRun::Existing(WorkflowState::clone(state)));
        }
        store
            .retained_runs
            .get(&run)
            .map(|bytes| crate::codec::decode_workflow_state(run, bytes).map(LoadedRun::Existing))
            .unwrap_or(Ok(LoadedRun::Absent))
    }
    async fn read_published_preparations(
        &self,
        home: tokeira_types::ShardId,
        bound: crate::ScanBound<uuid::Uuid>,
        after: Option<uuid::Uuid>,
        limit: usize,
    ) -> anyhow::Result<crate::OutboundPage<uuid::Uuid, crate::PreparationToken>> {
        self.published_preparations(home, bound, after, limit).await
    }

    async fn complete_run_preparation(
        &self,
        token: crate::PreparationToken,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        self.complete_preparation(token, fence).await
    }

    async fn commit_successor_fallback(
        &self,
        run: tokeira_types::RunKey,
        closing: tokeira_kernel::Transition,
        start: Box<tokeira_kernel::StartRequest>,
        fence: crate::WriteFence,
    ) -> anyhow::Result<crate::CommitResult> {
        self.commit_fallback(run, closing, start, fence).await
    }

    async fn find_run_preparation(
        &self,
        request_key: &str,
    ) -> Result<Option<crate::PreparationToken>> {
        let store = self.inner.lock().await;
        let token = store
            .preparations
            .values()
            .find(|row| row.request_key == request_key)
            .map(|row| row.token.clone());
        #[cfg(feature = "test-support")]
        if let Some(token) = &token {
            store.observe_run(token.target_run);
        }
        Ok(token)
    }

    async fn prepare_run_publication(
        &self,
        preparation: Box<crate::RunPreparation>,
        fence: WriteFence,
    ) -> anyhow::Result<crate::PreparationToken> {
        self.prepare_publication(preparation, fence).await
    }

    async fn publish_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> anyhow::Result<crate::PublicationResult> {
        self.publish_preparation(token, fence).await
    }

    async fn abandon_prepared_run(
        &self,
        token: crate::PreparationToken,
        fence: WriteFence,
    ) -> anyhow::Result<bool> {
        self.abandon_preparation(token, fence).await
    }

    async fn read_operation_page(
        &self,
        home: ShardId,
        kind: tokeira_kernel::OperationKind,
        bound: crate::ScanBound<tokeira_kernel::OperationKey>,
        after: Option<tokeira_kernel::OperationKey>,
        limit: usize,
    ) -> Result<crate::OutboundPage<tokeira_kernel::OperationKey, crate::OperationRow>> {
        self.outbound_operation_page(home, kind, bound, after, limit)
            .await
    }
    async fn read_intent_page(
        &self,
        home: ShardId,
        bound: crate::ScanBound<crate::IntentKey>,
        after: Option<crate::IntentKey>,
        limit: usize,
    ) -> Result<crate::OutboundPage<crate::IntentKey, crate::IntentDescriptor>> {
        self.outbound_intent_page(home, bound, after, limit).await
    }
    async fn load_intent(&self, key: crate::IntentKey) -> Result<Option<crate::IntentRow>> {
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(key.source_run);
        Ok(store.outbound_intents.get(&key).cloned())
    }
    async fn reconcile_outbound_run(
        &self,
        home: ShardId,
        run: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        self.repair_outbound(home, run, fence).await
    }
    async fn expand_close_batch(
        &self,
        key: crate::IntentKey,
        fence: crate::WriteFence,
    ) -> anyhow::Result<bool> {
        self.expand_outbound_batch(key, fence).await
    }
    async fn retire_intent(
        &self,
        proof: crate::IntentRetirement,
        fence: WriteFence,
    ) -> Result<bool> {
        self.retire_outbound_intent(proof, fence).await
    }
    async fn commit_outbound_transition(
        &self,
        run: RunKey,
        transition: Transition,
        guard: crate::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        self.commit_guarded(run, transition, Some((guard, source_fence)), fence)
            .await
    }

    fn commit_transition_pair<'life0, 'async_trait>(
        &'life0 self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        fence: WriteFence,
    ) -> crate::api::ForwardedCommit<'async_trait, crate::PairCommitResult>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(self.commit_pair(run_key, closing, successor_run_key, successor, None, fence))
    }
    fn commit_outbound_transition_pair<'life0, 'async_trait>(
        &'life0 self,
        run_key: RunKey,
        closing: Transition,
        successor_run_key: RunKey,
        successor: Transition,
        guard: crate::DeliveryGuard,
        source_fence: WriteFence,
        fence: WriteFence,
    ) -> crate::api::ForwardedCommit<'async_trait, crate::PairCommitResult>
    where
        'life0: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(self.commit_pair(
            run_key,
            closing,
            successor_run_key,
            successor,
            Some((guard, source_fence)),
            fence,
        ))
    }
    fn recovery_is_empty(&self) -> bool {
        self.inner.try_lock().is_ok_and(|state| {
            state.runs.is_empty()
                && state.workflow_dispatch.is_empty()
                && state.timer_bucket.is_empty()
                && state.bulk_writes.is_empty()
        })
    }

    #[tracing::instrument(name = "storage.resolve_execution", skip(self), fields(namespace_id = %execution.namespace_id.0, workflow_id = %execution.workflow_id.0))]
    async fn resolve_execution(&self, execution: &ExecutionRef) -> Result<Option<RunKey>> {
        let _started = Instant::now();
        let store = self.inner.lock().await;
        let result = if let Some(run_id) = execution.run_id {
            Ok(store
                .execution_index
                .get(&(
                    execution.namespace_id,
                    execution.workflow_id.0.clone(),
                    run_id,
                ))
                .copied())
        } else {
            Ok(store
                .current_open
                .get(&(execution.namespace_id, execution.workflow_id.0.clone()))
                .copied())
        };
        #[cfg(feature = "test-support")]
        if let Ok(Some(run)) = &result {
            store.observe_run(*run);
        }
        storage_metrics::record_storage_operation("resolve_execution", "success");
        result
    }

    async fn find_latest_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
    ) -> Result<Option<RunKey>> {
        let store = self.inner.lock().await;
        let run = store
            .current_execution
            .get(&(namespace_id, workflow_id.0.clone()))
            .copied();
        #[cfg(feature = "test-support")]
        if let Some(run) = run {
            store.observe_run(run);
        }
        Ok(run)
    }

    async fn lookup_run(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<Option<RunLookup>> {
        let store = self.inner.lock().await;
        let workflow = || (namespace_id, workflow_id.0.clone());
        let lookup = if let Some(id) = run_id {
            // A named predecessor stays readable through its successor's publication.
            store
                .execution_index
                .get(&(namespace_id, workflow_id.0.clone(), id))
                .map(|&published| RunLookup {
                    published,
                    reserved: None,
                })
                .or_else(|| {
                    let reservation = store.successor_reservations.get(&workflow())?;
                    let requested = RunKey::derive(namespace_id, workflow_id, id);
                    (reservation.successor == requested).then_some(RunLookup {
                        published: reservation.intent.source_run,
                        reserved: Some(requested),
                    })
                })
        } else {
            let workflow = workflow();
            store.current_execution.get(&workflow).map(|&published| {
                let reserved = store
                    .successor_reservations
                    .get(&workflow)
                    .filter(|reservation| reservation.intent.source_run == published)
                    .map(|reservation| reservation.successor);
                RunLookup {
                    published,
                    reserved,
                }
            })
        };
        #[cfg(feature = "test-support")]
        if let Some(run) = lookup {
            store.observe_run(run.published);
        }
        Ok(lookup)
    }

    async fn list_runs_for_namespace(&self, namespace_id: NamespaceId) -> Result<Vec<RunKey>> {
        let store = self.inner.lock().await;
        let mut run_keys = store
            .runs
            .iter()
            .filter_map(|(run_key, state)| (state.namespace_id == namespace_id).then_some(*run_key))
            .collect::<Vec<_>>();
        run_keys.sort_by_key(|run_key| run_key.0);
        #[cfg(feature = "test-support")]
        store.observe_runs(run_keys.iter().copied());
        Ok(run_keys)
    }

    #[tracing::instrument(name = "storage.load_run", skip(self), fields(run_key = %run_key.0))]
    async fn load_run(&self, run_key: RunKey) -> Result<LoadedRun> {
        self.load_run_with_stats(run_key)
            .await
            .map(|(loaded, _)| loaded)
    }

    async fn load_run_identity(
        &self,
        run_key: RunKey,
    ) -> Result<Option<(NamespaceId, WorkflowId)>> {
        crate::read_probe::identity(run_key);
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        Ok(store
            .runs
            .get(&run_key)
            .map(|state| (state.namespace_id, state.workflow_id.clone())))
    }

    async fn validate_activity_start_observation(
        &self,
        observed: &WorkflowState,
        activity_id: &str,
        home: ShardId,
        fence: WriteFence,
    ) -> Result<bool> {
        fence.ensure_home(home)?;
        crate::read_probe::logical(observed.run_key);
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(observed.run_key);
        store.check_fence(&fence)?;
        let Some(current) = store.runs.get(&observed.run_key) else {
            return Ok(false);
        };
        anyhow::ensure!(
            tokeira_types::execution_home_bundle(
                current.namespace_id.0.as_bytes(),
                current.workflow_id.0.as_bytes(),
                Self::effective_shard_count(&store),
            ) == home,
            "activity start observation home mismatch"
        );
        Ok(
            crate::activity_dispatch::activity_start_observation_matches(
                observed,
                current,
                activity_id,
            ),
        )
    }

    async fn load_run_with_stats(&self, run_key: RunKey) -> Result<(LoadedRun, RunHistoryStats)> {
        crate::read_probe::logical(run_key);
        let started = Instant::now();
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        let stored = store
            .runs
            .get(&run_key)
            .map(|state| WorkflowState::clone(state));
        #[cfg(feature = "test-support")]
        let stored = match store.state_blobs.get(&run_key) {
            Some(bytes) => Some(crate::codec::decode_workflow_state(run_key, bytes)?),
            None => stored,
        };
        let loaded = match stored {
            Some(mut state) => {
                if state.used_worker_deployment_versions.is_none() {
                    // State, statistics and seed share this lock. Only the returned
                    // copy is ready: a load alone must not make pruning safe.
                    seed_workflow_projection_accumulator(
                        &mut state,
                        store.latest_projection(run_key),
                    )?;
                }
                if crate::codec::completed_updates_missing(&state) {
                    // The history read under the state's lock is the one the state
                    // belongs to.
                    state.completed_updates = tokeira_kernel::completed_update_ids(
                        store.history.get(&run_key).into_iter().flatten(),
                    );
                }
                LoadedRun::Existing(state)
            }
            None => LoadedRun::Absent,
        };
        let stats = RunHistoryStats {
            history_size_bytes: store.history_size.get(&run_key).copied().unwrap_or(0),
        };
        storage_metrics::record_load_run_duration(started.elapsed());
        storage_metrics::record_storage_operation("load_run", "success");
        Ok((loaded, stats))
    }

    #[tracing::instrument(name = "storage.read_history", skip(self), fields(run_key = %run_key.0, after_event_id, limit))]
    async fn read_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<tokeira_kernel::HistoryEvent>> {
        let started = Instant::now();
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        let result = if let Some(history) = store.history.get(&run_key) {
            Ok(history
                .iter()
                .filter(|event| event.event_id > after_event_id)
                .take(limit)
                .cloned()
                .collect())
        } else {
            Ok(Vec::new())
        };
        storage_metrics::record_read_history_duration(started.elapsed());
        storage_metrics::record_storage_operation("read_history", "success");
        result
    }

    async fn history_event_sequence(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<TransitionSeq>> {
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        Ok(store
            .history_sequences
            .get(&run_key)
            .and_then(|index| index.range(..=event_id).next_back())
            .and_then(|(_, &(last, seq))| (event_id <= last).then_some(seq)))
    }

    #[tracing::instrument(name = "storage.read_history_event", skip(self), fields(run_key = %run_key.0, event_id))]
    async fn read_history_event(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Option<tokeira_kernel::HistoryEvent>> {
        let mut store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        if store.history_event_read_failures > 0 {
            store.history_event_read_failures -= 1;
            anyhow::bail!(
                "injected failure reading event {event_id} of run {}",
                run_key.0
            );
        }
        // A run's history is held in event-id order.
        let event = store.history.get(&run_key).and_then(|history| {
            history
                .binary_search_by_key(&event_id, |event| event.event_id)
                .ok()
                .map(|index| history[index].clone())
        });
        storage_metrics::record_storage_operation("read_history_event", "success");
        Ok(event)
    }

    #[tracing::instrument(name = "storage.read_history_batch", skip(self), fields(run_key = %run_key.0, event_id))]
    async fn read_history_batch(
        &self,
        run_key: RunKey,
        event_id: i64,
    ) -> Result<Vec<tokeira_kernel::HistoryEvent>> {
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        let batch = store
            .history_sequences
            .get(&run_key)
            .and_then(|index| index.range(..=event_id).next_back())
            .filter(|(_, (last, _))| event_id <= *last);
        let events = match (batch, store.history.get(&run_key)) {
            (Some((first, (last, _))), Some(history)) => {
                // A run's history is held in event-id order.
                let from = history.partition_point(|event| event.event_id < *first);
                let to = history.partition_point(|event| event.event_id <= *last);
                history[from..to].to_vec()
            }
            _ => Vec::new(),
        };
        storage_metrics::record_storage_operation("read_history_batch", "success");
        Ok(events)
    }

    #[tracing::instrument(name = "storage.read_attributed_history", skip(self), fields(run_key = %run_key.0, after_event_id, limit))]
    async fn read_attributed_history(
        &self,
        run_key: RunKey,
        after_event_id: i64,
        limit: usize,
    ) -> Result<Vec<AttributedHistoryEvent>> {
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        let history = store.history.get(&run_key);
        #[cfg(feature = "test-support")]
        let decoded = store
            .history_blobs
            .get(&run_key)
            .map(|bytes| crate::codec::decode_history_events(run_key, bytes))
            .transpose()?;
        #[cfg(feature = "test-support")]
        let history = decoded.as_ref().or(history);
        let Some(history) = history else {
            return Ok(Vec::new());
        };
        let principals = store.history_principals.get(&run_key);
        if let Some(principals) = principals
            && principals.len() != history.len()
        {
            anyhow::bail!(
                "corrupt in-memory history: {} events but {} principal entries",
                history.len(),
                principals.len()
            );
        }
        Ok(history
            .iter()
            .enumerate()
            .filter(|(_, event)| event.event_id > after_event_id)
            .take(limit)
            .map(|(index, event)| AttributedHistoryEvent {
                event: event.clone(),
                principal: principals
                    .and_then(|values| values.get(index))
                    .cloned()
                    .flatten(),
            })
            .collect())
    }

    #[tracing::instrument(name = "storage.lookup_request_dedupe", skip(self), fields(namespace_id = %execution.namespace_id.0, workflow_id = %execution.workflow_id.0, request_id = %request_id.0))]
    async fn lookup_request_dedupe(
        &self,
        execution: &ExecutionRef,
        request_id: &RequestId,
    ) -> Result<Option<RequestRecord>> {
        let store = self.inner.lock().await;
        let key = (
            execution.namespace_id,
            execution.workflow_id.0.clone(),
            request_id.0.clone(),
        );
        let found = store.request_dedupe.get(&key).cloned();
        #[cfg(feature = "test-support")]
        if let Some(record) = &found {
            store.observe_run(record.run_key);
        }
        Ok(match (found, execution.run_id) {
            (Some(record), Some(run_id)) if record.run_id == run_id => Some(record),
            (Some(record), None) => Some(record),
            _ => None,
        })
    }

    async fn read_transition_audit(&self, run_key: RunKey) -> Result<Vec<TransitionAuditRecord>> {
        let store = self.inner.lock().await;
        #[cfg(feature = "test-support")]
        store.observe_run(run_key);
        Ok(store
            .transition_audit
            .get(&run_key)
            .cloned()
            .unwrap_or_default())
    }

    async fn has_open_pinned_workflows(
        &self,
        namespace_id: NamespaceId,
        version: &WorkerDeploymentVersionKey,
    ) -> Result<bool> {
        let store = self.inner.lock().await;
        // The boolean has no distinguished witness row. Record the namespace's
        // snapshot, so HashMap short-circuit order cannot select its evidence.
        #[cfg(feature = "test-support")]
        store.observe_runs(
            store
                .runs
                .values()
                .filter_map(|state| (state.namespace_id == namespace_id).then_some(state.run_key)),
        );
        for state in store.runs.values() {
            #[cfg(feature = "test-support")]
            if let Some(bytes) = store.state_blobs.get(&state.run_key)
                && state.namespace_id == namespace_id
            {
                let bytes = Ok(Some(bytes.clone()));
                if may_be_open_and_pinned_to_version(state.run_key, bytes, namespace_id, version)? {
                    return Ok(true);
                }
                continue;
            }
            if workflow_is_open_and_pinned_to_version(state, namespace_id, version) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn create_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule: WorkflowRuleRecord,
        max_rules: usize,
    ) -> Result<WorkflowRuleCreateResult> {
        let mut store = self.inner.lock().await;
        let rules = store.workflow_rules.entry(namespace_id).or_default();
        if rules.contains_key(&rule.id) {
            return Ok(WorkflowRuleCreateResult::AlreadyExists);
        }
        if rules.len() >= max_rules
            && let Some(eviction_id) = rules
                .values()
                .filter_map(|candidate| {
                    candidate
                        .expiration_time
                        .map(|expiration| (expiration, candidate.id.as_str()))
                })
                .min_by(|left, right| left.cmp(right))
                .map(|(_, id)| id.to_string())
        {
            // Temporal evicts the earliest expiring entry only when Create needs capacity; an
            // expired entry otherwise remains visible to Describe/List
            // (`service/frontend/namespace_handler.go @ v1.32.0`).
            rules.remove(&eviction_id);
        }
        if rules.len() >= max_rules {
            return Ok(WorkflowRuleCreateResult::LimitExceeded);
        }
        rules.insert(rule.id.clone(), rule);
        Ok(WorkflowRuleCreateResult::Created)
    }

    async fn get_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<Option<WorkflowRuleRecord>> {
        Ok(self
            .inner
            .lock()
            .await
            .workflow_rules
            .get(&namespace_id)
            .and_then(|rules| rules.get(rule_id))
            .cloned())
    }

    async fn delete_workflow_rule(
        &self,
        namespace_id: NamespaceId,
        rule_id: &str,
    ) -> Result<WorkflowRuleDeleteResult> {
        let mut store = self.inner.lock().await;
        let deleted = store
            .workflow_rules
            .get_mut(&namespace_id)
            .and_then(|rules| rules.remove(rule_id))
            .is_some();
        Ok(if deleted {
            WorkflowRuleDeleteResult::Deleted
        } else {
            WorkflowRuleDeleteResult::NotFound
        })
    }

    async fn list_workflow_rules(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<WorkflowRuleRecord>> {
        Ok(self
            .inner
            .lock()
            .await
            .workflow_rules
            .get(&namespace_id)
            .map(|rules| rules.values().cloned().collect())
            .unwrap_or_default())
    }

    async fn commit_transition(
        &self,
        run_key: RunKey,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        #[cfg(any(test, feature = "test-support"))]
        {
            let workflow = &transition.next_state.workflow_id;
            if let Some(fault) = self.lease_faults.meet(LeaseCall::Commit, workflow) {
                let store = self.inner.lock().await;
                let ahead = transition::written_ahead(&store, run_key, transition.clone());
                drop(store);
                let effect = self.commit_transition(run_key, transition, fence);
                return self.wakes.unanswered(ahead, fault.befall(effect)).await;
            }
        }
        self.commit_guarded(run_key, transition, None, fence).await
    }

    async fn commit_transition_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        transition: Transition,
        fence: WriteFence,
    ) -> Result<CommitResult> {
        // The fence passes through, so its check and the write happen under one
        // acquisition of the store's lock (`bundle-lease-fence`).
        fence.ensure_home(execution_home_bundle)?;
        self.commit_transition(run_key, transition, fence).await
    }

    #[tracing::instrument(
        name = "storage.delete_run_for_bundle",
        skip(self),
        fields(
            run_key = %run_key.0,
            bundle = execution_home_bundle.0,
            expected_seq = request.expected_seq.0,
            epoch = fence.epoch().0
        )
    )]
    async fn delete_run_for_bundle(
        &self,
        run_key: RunKey,
        execution_home_bundle: ShardId,
        request: DeleteRunRequest,
        fence: WriteFence,
    ) -> Result<DeleteRunResult> {
        fence.ensure_home(execution_home_bundle)?;
        let mut store = self.inner.lock().await;
        // The fence comes first, as DSQL's fence read is the first statement of
        // the deletion's transaction.
        store.check_fence(&fence)?;
        let Some(state) = store.runs.get(&run_key).cloned() else {
            return Ok(DeleteRunResult::NotFound);
        };

        let derived_bundle = tokeira_types::execution_home_bundle(
            state.namespace_id.0.as_bytes(),
            state.workflow_id.0.as_bytes(),
            Self::effective_shard_count(&store),
        );
        if derived_bundle != execution_home_bundle {
            return Ok(DeleteRunResult::Conflict {
                reason: format!(
                    "execution-home bundle mismatch for {run_key:?}: expected {derived_bundle:?}, got {execution_home_bundle:?}"
                ),
            });
        }

        if let Some(remaining) = store.conflict_injections.get_mut(&run_key)
            && *remaining > 0
        {
            *remaining -= 1;
            return Ok(DeleteRunResult::Conflict {
                reason: "injected deletion conflict".to_owned(),
            });
        }

        if state.transition_seq != request.expected_seq {
            return Ok(DeleteRunResult::Conflict {
                reason: format!(
                    "expected seq {:?}, found {:?}",
                    request.expected_seq, state.transition_seq
                ),
            });
        }
        if state.status.is_open() {
            return Ok(DeleteRunResult::Conflict {
                reason: "workflow must be closed before authoritative deletion".to_owned(),
            });
        }

        successor::guard_pointer(&store, &state)?;
        let retained = crate::codec::encode_workflow_state(&state)?;
        let tombstone_seq = state.transition_seq.next();
        let mut tombstone_state = state.clone();
        tombstone_state.transition_seq = tombstone_seq;
        let history_size_bytes = store.history_size.get(&run_key).copied().unwrap_or(0);
        let tombstone = ProjectionRecord {
            partition_id: partition_for(run_key),
            fanout: 1,
            run_key,
            transition_seq: tombstone_seq,
            context: deleted_workflow_projection_context(
                &tombstone_state,
                request.deleted_at,
                history_size_bytes,
            )?,
        };
        let workflow_key = (state.namespace_id, state.workflow_id.0.clone());
        let names_run = store.current_execution.get(&workflow_key) == Some(&run_key);
        // The first transaction of a deletion (`bounded-bulk-writes`): the
        // tombstone, the pointer when it names the run, the run's state and
        // dispatch row, and the record that the purge finishes from.
        let mut model = store.begin_bulk_transaction()?;
        model.write(&[crate::codec::encode_projection_context(&tombstone.context)?.len()]);
        model.delete(
            usize::from(names_run)
                + 1
                + usize::from(store.workflow_dispatch.contains_key(&run_key)),
        );
        // DSQL moves only the inline state part; existing overflow parts stay
        // in place. The value ceiling conservatively bounds that first part.
        model.write(&[retained
            .len()
            .min(crate::write_budget::DSQL_MAX_VALUE_BYTES)]);
        model.write(&[]);
        store.commit_bulk_transaction(&model);

        // The tombstone, the run's removal and its purge record share this lock
        // acquisition, as they share DSQL's transaction: no reader can observe
        // the run removed without its anti-resurrection record, and the rows the
        // purge removes later are already unreachable.
        let mut written = Written::default();
        store.append_projection_record(&mut written, tombstone.clone());
        if store.current_open.get(&workflow_key) == Some(&run_key) {
            store.current_open.remove(&workflow_key);
        }
        if names_run {
            store.current_execution.remove(&workflow_key);
        }
        store.execution_index.remove(&(
            state.namespace_id,
            state.workflow_id.0.clone(),
            state.run_id,
        ));
        store.retained_runs.insert(run_key, retained);
        store.runs.remove(&run_key);
        store.history_size.remove(&run_key);
        store.run_shard_map.remove(&run_key);
        store.conflict_injections.remove(&run_key);
        store.workflow_dispatch.remove(&run_key);
        store.bulk_writes.insert(
            run_key,
            RunBulkWrite {
                run_key,
                shard_id: execution_home_bundle,
                phase: BulkWritePhase::Purging,
            },
        );
        self.finish(store, written);

        Ok(DeleteRunResult::Deleted { tombstone })
    }

    async fn materialize_reset_successor(
        &self,
        base_run_key: RunKey,
        fork_event_id: i64,
        successor_run_id: RunId,
        expected_current: Option<RunKey>,
        fence: WriteFence,
    ) -> Result<()> {
        // The steps of DSQL's materialization (`bounded-bulk-writes`), each a
        // transaction of its own under the lock and the model, so a test can stop
        // the materialization between any two.
        let (base_state, copied_history, copied_principals, shard_count) = {
            let store = self.inner.lock().await;
            let base_state = store
                .runs
                .get(&base_run_key)
                .map(|state| WorkflowState::clone(state))
                .ok_or_else(|| anyhow::anyhow!("base run not found: {:?}", base_run_key))?;
            let base_history = store
                .history
                .get(&base_run_key)
                .ok_or_else(|| anyhow::anyhow!("base history not found: {:?}", base_run_key))?;
            // The fork event is the WFT-FINISH event being reset; the successor
            // branch keeps only the events BEFORE it — v1.32.0 rebuilds mutable
            // state to `WorkflowTaskFinishEventId - 1`
            // (`baseRebuildLastEventID`, resetworkflow/api.go:137 @ v1.32.0). The
            // replayed successor thus ends with that WFT still started; the reset
            // flow then fails it with cause ResetWorkflow and re-dispatches.
            let prefix_len = base_history
                .iter()
                .position(|event| event.event_id == fork_event_id)
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "fork_event_id {} outside committed history for {:?}",
                        fork_event_id,
                        base_run_key
                    )
                })?;
            let copied_history: Vec<_> = base_history[..prefix_len].to_vec();
            let copied_principals = store
                .history_principals
                .get(&base_run_key)
                .map(|principals| principals[..prefix_len].to_vec())
                .unwrap_or_else(|| vec![None; prefix_len]);
            (
                base_state,
                copied_history,
                copied_principals,
                Self::effective_shard_count(&store),
            )
        };
        crate::codec::ensure_contiguous_prefix(base_run_key, &copied_history)?;
        let successor_run_key = RunKey::derive(
            base_state.namespace_id,
            &base_state.workflow_id,
            successor_run_id,
        );

        let kernel = BasicKernel;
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
        let mut successor_state = kernel.replay_history_prefix(replay_ctx, &copied_history)?;
        // The reset run points back to the chain's origin: inherit the base's
        // `OriginalExecutionRunId` (or the base itself when the base is the origin),
        // so repeated resets all reference the same original run.
        successor_state.original_execution_run_id = base_state
            .original_execution_run_id
            .or(Some(base_state.run_id));
        // The successor's run/execution-timeout windows restart at reset time:
        // v1.32.0's resetter calls `RefreshExpirationTimeoutTask`, which
        // re-anchors BOTH expirations at now + timeout
        // (mutable_state_impl.go:9081 @ v1.32.0) — the replayed prefix's
        // original timestamps must not leave the successor born expired
        // (TestResetWorkflowAfterTimeout resets well past the base's 1s
        // window and still expects a usable successor). Tokeira's sweep
        // derives both deadlines from these two anchors.
        let materialized_at = self.clock.now();
        successor_state.started_at = materialized_at;
        successor_state.first_run_started_at = Some(materialized_at);
        let home = tokeira_types::execution_home_bundle(
            successor_state.namespace_id.0.as_bytes(),
            successor_state.workflow_id.0.as_bytes(),
            shard_count,
        );
        fence.ensure_home(home)?;
        let dispatch = derive_workflow_dispatch(&successor_state, home);
        if let Some(row) = &dispatch {
            row.validate()?;
        }

        // The copied history in batches DSQL can store; its History Size is the
        // sum of their encoded sizes, as for any run (`continue-as-new-advice`
        // Requirement 1.6).
        let batches = crate::codec::reset_history_batches(
            &copied_history,
            &copied_principals,
            MAX_RESET_BATCH_BYTES,
        )?;
        let mut costs = Vec::with_capacity(batches.len() + successor_state.timers.len());
        let mut history_size = 0i64;
        for batch in &batches {
            let events = crate::codec::encode_history_events(&copied_history[batch.clone()])?.len();
            history_size = history_size.saturating_add(i64::try_from(events).unwrap_or(i64::MAX));
            costs.push((
                WriteCost::write(events),
                principals_len(&copied_principals[batch.clone()])?,
            ));
        }
        let activities = crate::derive_activity_dispatch(&successor_state, home)?
            .into_values()
            .collect::<Vec<_>>();
        let timers = successor_state.timers.values().cloned().collect::<Vec<_>>();
        for timer in &timers {
            costs.push((
                WriteCost::write(crate::codec::encode_timer_state(timer)?.len()),
                0,
            ));
        }

        for row in &activities {
            costs.push((row.write_cost()?, 0));
        }

        {
            let mut store = self.inner.lock().await;
            store.check_fence(&fence)?;
            anyhow::ensure!(
                !store.runs.contains_key(&successor_run_key),
                "successor run already exists for {:?}: {:?}",
                successor_run_id,
                successor_run_key
            );
            anyhow::ensure!(
                !store.bulk_writes.contains_key(&successor_run_key),
                "successor run {successor_run_key:?} already has a bulk-write record"
            );
            anyhow::ensure!(
                !preparation::target_is_preparing(&store, successor_run_key),
                "successor has a preparation generation"
            );
            let mut model = store.begin_bulk_transaction()?;
            model.write(&[]);
            store.commit_bulk_transaction(&model);
            store.bulk_writes.insert(
                successor_run_key,
                RunBulkWrite {
                    run_key: successor_run_key,
                    shard_id: home,
                    phase: BulkWritePhase::Materializing,
                },
            );
        }

        // The unpublished target is exclusively held by its bulk-write guard.
        // Discard obsolete derived slots in bounded pages before staging the
        // desired set, keeping the final visibility transaction constant-sized.
        loop {
            let mut store = self.inner.lock().await;
            store.check_fence(&fence)?;
            store.ensure_materializing(successor_run_key)?;
            let mut keys: Vec<_> = store
                .activity_dispatch
                .keys()
                .filter(|(run, _)| *run == successor_run_key)
                .cloned()
                .collect();
            keys.sort();
            keys.truncate(crate::ACTIVITY_DISPATCH_PAGE_LIMIT as usize);
            if keys.is_empty() {
                break;
            }
            let mut model = store.begin_bulk_transaction()?;
            for _ in &keys {
                model.write(&[]);
            }
            store.commit_bulk_transaction(&model);
            for key in keys {
                store.activity_dispatch.remove(&key);
            }
            drop(store);
            tokio::task::yield_now().await;
        }

        // The batches, then the timer rows, in pages within the budget. The
        // pages count each batch's principals with its events.
        let page_costs = costs
            .iter()
            .map(|(cost, principals)| WriteCost {
                rows: cost.rows,
                bytes: cost.bytes + principals,
            })
            .collect::<Vec<_>>();
        for page in pages(&page_costs, WriteBudget::TRANSACTION) {
            // Let other operations run between transactions, as they can on DSQL.
            tokio::task::yield_now().await;
            let mut store = self.inner.lock().await;
            store.check_fence(&fence)?;
            store.ensure_materializing(successor_run_key)?;
            let wanted = page
                .clone()
                .filter_map(|index| {
                    index
                        .checked_sub(batches.len() + timers.len())
                        .and_then(|index| activities.get(index))
                })
                .map(|row| (row.key, row.clone()))
                .collect();
            transition::validate_activity_slots(&store, successor_run_key, &wanted)?;
            let mut model = store.begin_bulk_transaction()?;
            for (cost, principals) in &costs[page.clone()] {
                model.write(&[cost.bytes, *principals]);
            }
            store.commit_bulk_transaction(&model);
            let mut written = Written::default();
            for index in page {
                if let Some(batch) = batches.get(index) {
                    store
                        .history
                        .entry(successor_run_key)
                        .or_default()
                        .extend(copied_history[batch.clone()].iter().cloned());
                    store
                        .history_principals
                        .entry(successor_run_key)
                        .or_default()
                        .extend(copied_principals[batch.clone()].iter().cloned());
                    let events = &copied_history[batch.clone()];
                    if let (Some(first), Some(last)) = (events.first(), events.last()) {
                        store
                            .history_sequences
                            .entry(successor_run_key)
                            .or_default()
                            .insert(
                                first.event_id,
                                (last.event_id, successor_state.transition_seq),
                            );
                    }
                    store
                        .transition_audit
                        .entry(successor_run_key)
                        .or_default()
                        .push(TransitionAuditRecord {
                            run_key: successor_run_key,
                            transition_seq: successor_state.transition_seq,
                            history_events: copied_history[batch.clone()].to_vec(),
                            activity_ops: Vec::new(),
                            timer_ops: Vec::new(),
                            dispatch_ops: Vec::new(),
                        });
                } else if let Some(timer) = timers.get(index - batches.len()) {
                    store.timer_bucket.insert(
                        timer_position(successor_run_key, home, timer),
                        timer.clone(),
                    );
                } else {
                    let row = &activities[index - batches.len() - timers.len()];
                    let activity = &successor_state.activities[&row.incarnation.activity_id];
                    let row = ActivityDispatchEntry::from_row(row, activity);
                    store.put_activity_task(&mut written, row);
                }
            }
            self.finish(store, written);
        }

        // The final transaction makes the successor visible and current, only
        // while the pointer names the run it named when the reset was admitted
        // (v1.32.0 asserts the same, `assertRunIDAndUpdateCurrentExecution`,
        // common/persistence/sql/execution_util.go:966-1010 @ v1.32.0).
        tokio::task::yield_now().await;
        let mut store = self.inner.lock().await;
        store.check_fence(&fence)?;
        store.ensure_materializing(successor_run_key)?;
        let workflow_key = (
            successor_state.namespace_id,
            successor_state.workflow_id.0.clone(),
        );
        successor::guard_pointer(&store, &successor_state)?;
        let current = store.current_execution.get(&workflow_key).copied();
        anyhow::ensure!(
            current == expected_current,
            "the current run of workflow {:?} changed while its reset was materialized: \
             expected {:?}, found {:?}",
            successor_state.workflow_id,
            expected_current,
            current
        );
        let mut model = store.begin_bulk_transaction()?;
        model.write(&[crate::codec::encode_workflow_state(&successor_state)?.len()]);
        if dispatch.is_some() {
            model.write(&[]);
        }
        model.write(&[]);
        model.delete(1);
        store.commit_bulk_transaction(&model);
        let mut written = Written::default();
        if let Some(row) = dispatch {
            store.put_workflow_task(&mut written, row);
        } else {
            store.workflow_dispatch.remove(&successor_run_key);
        }
        store.history_size.insert(successor_run_key, history_size);
        store
            .runs
            .insert(successor_run_key, Box::new(successor_state.clone()));
        store.execution_index.insert(
            (
                successor_state.namespace_id,
                successor_state.workflow_id.0.clone(),
                successor_state.run_id,
            ),
            successor_run_key,
        );
        store
            .current_execution
            .insert(workflow_key.clone(), successor_run_key);
        if successor_state.status.is_open() {
            store.current_open.insert(workflow_key, successor_run_key);
        }
        store.run_shard_map.insert(successor_run_key, home);
        store.bulk_writes.remove(&successor_run_key);

        // The reset trait returns only unit. Capture the newly visible image
        // under this lock so instrumentation never needs a racing follow-up load.
        #[cfg(feature = "test-support")]
        crate::test_hooks::record_read(successor_run_key, Some(successor_state.transition_seq));
        self.finish(store, written);

        Ok(())
    }

    async fn reconcile_workflow_dispatch_run(
        &self,
        home: ShardId,
        run_key: RunKey,
        fence: WriteFence,
    ) -> Result<()> {
        fence.ensure_home(home)?;
        let mut store = self.inner.lock().await;
        store.check_fence(&fence)?;
        // The same critical section protects the authoritative read and its
        // derived replacement. Repair never replays a transition or folds the
        // projection accumulator.
        let row = if let Some(state) = store.runs.get(&run_key) {
            let actual = tokeira_types::execution_home_bundle(
                state.namespace_id.0.as_bytes(),
                state.workflow_id.0.as_bytes(),
                Self::effective_shard_count(&store),
            );
            anyhow::ensure!(
                actual == home,
                "workflow dispatch repair home mismatch for {run_key:?}"
            );
            derive_workflow_dispatch(state, home)
        } else {
            if let Some(row) = store.workflow_dispatch.get(&run_key) {
                anyhow::ensure!(
                    row.execution_home == home,
                    "orphan dispatch repair home mismatch for {run_key:?}"
                );
            }
            None
        };
        let mut written = Written::default();
        if let Some(row) = row {
            row.validate()?;
            store.put_workflow_task(&mut written, row);
        } else {
            store.workflow_dispatch.remove(&run_key);
        }
        self.finish(store, written);
        Ok(())
    }

    async fn reconcile_activity_dispatch_page(
        &self,
        home: ShardId,
        run_key: RunKey,
        after: Option<crate::ActivityRepairCursor>,
        fence: WriteFence,
    ) -> Result<crate::ActivityRepairPage> {
        self.repair_activities(home, run_key, after, fence).await
    }

    async fn abandon_materialization(&self, run_key: RunKey, fence: WriteFence) -> Result<()> {
        let mut store = self.inner.lock().await;
        store.check_fence(&fence)?;
        if store
            .preparations
            .values()
            .any(|record| record.token.target_run == run_key)
        {
            return Ok(());
        }
        if !store
            .bulk_writes
            .get(&run_key)
            .is_some_and(|record| record.phase == BulkWritePhase::Materializing)
        {
            return Ok(());
        }
        let mut model = store.begin_bulk_transaction()?;
        model.write(&[]);
        store.commit_bulk_transaction(&model);
        if let Some(record) = store.bulk_writes.get_mut(&run_key) {
            record.phase = BulkWritePhase::Purging;
        }
        Ok(())
    }

    async fn purge_run(&self, run_key: RunKey) -> Result<()> {
        // A purge runs from any node, so its own switch is unfenced.
        self.abandon_materialization(run_key, WriteFence::Unfenced)
            .await?;
        let budget = WriteBudget::TRANSACTION.rows - 1;
        loop {
            // Let other operations run between transactions, as they can on DSQL.
            tokio::task::yield_now().await;
            let mut store = self.inner.lock().await;
            if !store
                .bulk_writes
                .get(&run_key)
                .is_some_and(|record| record.phase == BulkWritePhase::Purging)
                || store.runs.contains_key(&run_key)
                || outbound::purge_pinned(&store, run_key)?
                || store.preparations.values().any(|record| {
                    record.token.target_run == run_key
                        && record.phase
                            != crate::outbound::preparation::PreparationPhase::Reconciled
                })
            {
                return Ok(());
            }
            if store.retained_runs.contains_key(&run_key) {
                let mut model = store.begin_bulk_transaction()?;
                model.delete(1);
                store.commit_bulk_transaction(&model);
                store.retained_runs.remove(&run_key);
                continue;
            }
            let operations: Vec<_> = store
                .outbound_operations
                .keys()
                .filter(|key| key.source_run == run_key)
                .take(budget)
                .copied()
                .collect();
            if !operations.is_empty() {
                let mut model = store.begin_bulk_transaction()?;
                model.delete(operations.len());
                store.commit_bulk_transaction(&model);
                for key in operations {
                    store.outbound_operations.remove(&key);
                }
                continue;
            }
            // One table per transaction, in DSQL's order. History is last here:
            // DSQL removes the parts of a run's values after it, and this store
            // holds none. Nothing recreates a row of a recorded run, so a table
            // once empty stays empty, and the record goes only with the last
            // history rows.
            let dedupe = store
                .request_dedupe
                .iter()
                .filter(|(_, record)| record.run_key == run_key)
                .map(|(key, _)| key.clone())
                .take(budget)
                .collect::<Vec<_>>();
            if !dedupe.is_empty() {
                let mut model = store.begin_bulk_transaction()?;
                model.delete(dedupe.len());
                store.commit_bulk_transaction(&model);
                for key in dedupe {
                    store.request_dedupe.remove(&key);
                }
                continue;
            }
            let timers = store
                .timer_bucket
                .keys()
                .filter(|key| key.run_key == run_key)
                .take(budget)
                .cloned()
                .collect::<Vec<_>>();
            if !timers.is_empty() {
                let mut model = store.begin_bulk_transaction()?;
                model.delete(timers.len());
                store.commit_bulk_transaction(&model);
                for key in timers {
                    store.timer_bucket.remove(&key);
                }
                continue;
            }
            let dispatch = store
                .activity_dispatch
                .keys()
                .filter(|(candidate, _)| *candidate == run_key)
                .take(budget)
                .cloned()
                .collect::<Vec<_>>();
            if !dispatch.is_empty() {
                let mut model = store.begin_bulk_transaction()?;
                model.delete(dispatch.len());
                store.commit_bulk_transaction(&model);
                for key in dispatch {
                    store.activity_dispatch.remove(&key);
                }
                continue;
            }
            let backlog = store
                .dispatch_backlog
                .iter()
                .filter(|entry| entry.run_key == run_key)
                .take(budget)
                .count();
            if backlog > 0 {
                let mut model = store.begin_bulk_transaction()?;
                model.delete(backlog);
                store.commit_bulk_transaction(&model);
                let mut left = backlog;
                store.dispatch_backlog.retain(|entry| {
                    if entry.run_key == run_key && left > 0 {
                        left -= 1;
                        false
                    } else {
                        true
                    }
                });
                continue;
            }
            let rows = history_rows(&store, run_key);
            let last = rows < budget;
            let page = if last { rows } else { budget };
            let mut model = store.begin_bulk_transaction()?;
            model.delete(page + 2 * usize::from(last));
            store.commit_bulk_transaction(&model);
            store.purge_history_batches(run_key, page);
            if last {
                store.transition_audit.remove(&run_key);
                store.history_sequences.remove(&run_key);
                store.history.remove(&run_key);
                store.history_principals.remove(&run_key);
                store.bulk_writes.remove(&run_key);
                store
                    .preparations
                    .retain(|_, record| record.token.target_run != run_key);
                return Ok(());
            }
        }
    }

    async fn list_run_bulk_writes(
        &self,
        shard_id: ShardId,
        after: Option<RunKey>,
        limit: usize,
    ) -> Result<Vec<RunBulkWrite>> {
        let store = self.inner.lock().await;
        let rows: Vec<RunBulkWrite> = store
            .bulk_writes
            .values()
            .filter(|record| {
                record.shard_id == shard_id && after.is_none_or(|after| record.run_key > after)
            })
            .take(limit)
            .copied()
            .collect();
        #[cfg(feature = "test-support")]
        store.observe_runs(rows.iter().map(|row| row.run_key));
        Ok(rows)
    }

    async fn list_activity_dispatch_page(
        &self,
        range: &crate::ActivityDiscoveryRange,
        cutoff: OffsetDateTime,
        after: Option<crate::ActivityDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityDispatchPage> {
        let store = self.inner.lock().await;
        let digest = range.lookup_key();
        let limit = limit.get().min(crate::ACTIVITY_DISPATCH_PAGE_LIMIT) as usize;
        let end = crate::api::look_ahead(cutoff);
        let mut next_due = None;
        let mut entries: Vec<_> = store
            .activity_dispatch
            .values()
            .filter(|entry| {
                entry.task.queue.namespace_id == range.namespace_id
                    && entry.queue_key.as_ref() == Some(&digest)
            })
            .filter_map(|entry| {
                let position = crate::ActivityDispatchPosition {
                    dispatch_at: entry.dispatch_at,
                    key: entry.key,
                };
                if entry.dispatch_at > cutoff {
                    // Only the first page says it.
                    if after.is_none() && entry.dispatch_at <= end {
                        let first = next_due.get_or_insert(entry.dispatch_at);
                        *first = entry.dispatch_at.min(*first);
                    }
                    return None;
                }
                let behind = after.is_none_or(|after| position > after);
                behind.then_some((position, entry))
            })
            .collect();
        entries.sort_unstable_by_key(|(position, _)| *position);
        entries.truncate(limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(entries.iter().map(|(_, entry)| entry.task.run_key));
        Ok(crate::ActivityDispatchPage {
            last_examined: entries.last().map(|(position, _)| *position),
            exhausted: entries.len() < limit,
            next_due,
            candidates: entries
                .into_iter()
                .map(|(position, entry)| crate::ActivityDispatchCandidate {
                    position,
                    row: entry.row().map_err(Into::into),
                })
                .collect(),
        })
    }

    async fn list_activity_dispatch_home_page(
        &self,
        home: ShardId,
        after: Option<crate::ActivityHomePosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::ActivityHomePage> {
        let store = self.inner.lock().await;
        let limit = limit.get().min(crate::ACTIVITY_DISPATCH_PAGE_LIMIT) as usize;
        let mut candidates: Vec<_> = store
            .activity_dispatch
            .values()
            .filter(|entry| entry.execution_home == home)
            .map(|entry| crate::ActivityHomePosition {
                run_key: entry.task.run_key,
                key: entry.key,
            })
            .filter(|position| after.is_none_or(|after| *position > after))
            .collect();
        candidates.sort_unstable();
        candidates.truncate(limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(candidates.iter().map(|position| position.run_key));
        Ok(crate::ActivityHomePage {
            last_examined: candidates.last().copied(),
            exhausted: candidates.len() < limit,
            candidates,
        })
    }

    async fn list_workflow_dispatch_page(
        &self,
        range: &WorkflowDiscoveryRange,
        after: Option<WorkflowDispatchPosition>,
        limit: std::num::NonZeroU32,
    ) -> Result<WorkflowDispatchPage> {
        let store = self.inner.lock().await;
        let page = store.workflow_dispatch.queue_page(range, after, limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(page.candidates.iter().map(|row| row.incarnation.run_key));
        Ok(page)
    }

    async fn list_workflow_dispatch_for_home(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<Vec<RunKey>> {
        let store = self.inner.lock().await;
        let keys = store.workflow_dispatch.home_page(home, after, limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(keys.iter().copied());
        Ok(keys)
    }

    async fn list_sticky_workflow_dispatch(
        &self,
        home: ShardId,
        after: Option<RunKey>,
        limit: std::num::NonZeroU32,
    ) -> Result<crate::StickyWorkflowDispatchPage> {
        let store = self.inner.lock().await;
        let page = store.workflow_dispatch.sticky_page(home, after, limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(page.candidates.iter().map(|row| row.incarnation.run_key));
        #[cfg(feature = "test-support")]
        self.looked(
            &store,
            home,
            LookedFor::StickyTasks,
            page.candidates.iter().map(|row| row.incarnation.run_key),
        );
        Ok(page)
    }

    async fn list_dispatchable_workflow_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableWorkflowTask>> {
        let store = self.inner.lock().await;
        let mut out = Vec::new();
        for state in store.runs.values() {
            let Some(task) = dispatchable_workflow_task(state) else {
                continue;
            };
            let scan_queue = task.normal_queue.as_ref().unwrap_or(&task.queue);
            if scan_queue != queue {
                continue;
            }
            out.push(task);
            if out.len() >= limit {
                break;
            }
        }
        #[cfg(feature = "test-support")]
        store.observe_runs(out.iter().map(|task| task.run_key));
        Ok(out)
    }

    async fn list_due_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        now: OffsetDateTime,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        let store = self.inner.lock().await;
        // Sorted before truncation: `HashMap` iteration order must not decide
        // which due rows a bounded query returns (crate determinism rule).
        let mut due = store
            .activity_dispatch
            .values()
            .filter(|entry| &entry.task.queue == queue && entry.dispatch_at <= now)
            .cloned()
            .collect::<Vec<_>>();
        due.sort_unstable_by_key(|entry| (entry.dispatch_at, entry.key));
        due.truncate(limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(due.iter().map(|entry| entry.task.run_key));
        Ok(due.into_iter().map(|entry| entry.task).collect())
    }

    async fn list_all_dispatchable_activity_tasks(
        &self,
        queue: &QueueKey,
        limit: usize,
    ) -> Result<Vec<DispatchableActivityTask>> {
        let store = self.inner.lock().await;
        let mut rows = store
            .activity_dispatch
            .values()
            .filter(|entry| &entry.task.queue == queue)
            .cloned()
            .collect::<Vec<_>>();
        rows.sort_unstable_by_key(|entry| (entry.dispatch_at, entry.key));
        rows.truncate(limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(rows.iter().map(|entry| entry.task.run_key));
        Ok(rows.into_iter().map(|entry| entry.task).collect())
    }

    async fn delete_activity_dispatch_if_matches(
        &self,
        candidate: &ActivityDispatchIdentity,
    ) -> Result<bool> {
        let mut store = self.inner.lock().await;
        let key = (candidate.run_key, candidate.activity_id.clone());
        // Compare the full observed row version under the store lock so a
        // concurrently replaced row (new attempt/stamp/eligibility/revision)
        // is never removed by stale-cleanup.
        let matches = store.activity_dispatch.get(&key).is_some_and(|entry| {
            entry.task.schedule_event_id == candidate.schedule_event_id
                && entry.task.attempt == candidate.attempt
                && entry.task.stamp == candidate.stamp
                && entry.task.dispatch_revision == candidate.dispatch_revision
                && entry.dispatch_at == candidate.dispatch_at
        });
        if matches {
            store.activity_dispatch.remove(&key);
        }
        Ok(matches)
    }

    async fn persist_to_backlog(
        &self,
        entries: Vec<BacklogEntry>,
    ) -> std::result::Result<(), BacklogPersistError> {
        let costs = entries
            .iter()
            .map(|entry| {
                crate::codec::encode_backlog_payload(&entry.payload, entry.priority.as_ref())
                    .map(|payload| WriteCost::write(payload.len()))
            })
            .collect::<Result<Vec<_>>>()
            .map_err(|source| BacklogPersistError {
                persisted: 0,
                source,
            })?;
        // The pages commit one by one, as DSQL's transactions do, so a failed
        // page leaves the pages before it stored.
        let mut entries = entries.into_iter();
        for page in pages(&costs, WriteBudget::TRANSACTION) {
            // Let other operations run between transactions, as they can on DSQL.
            tokio::task::yield_now().await;
            let mut store = self.inner.lock().await;
            let declared = store.begin_bulk_transaction().map(|mut model| {
                for cost in &costs[page.clone()] {
                    model.write(&[cost.bytes]);
                }
                model
            });
            let model = declared.map_err(|source| BacklogPersistError {
                persisted: page.start,
                source,
            })?;
            store.commit_bulk_transaction(&model);
            // An entry whose backlog identity is already held keeps the held
            // entry, as DSQL's `ON CONFLICT (key) DO NOTHING` does
            // (`runtime-durable-backlog` criterion 3.8).
            let mut held = store
                .dispatch_backlog
                .iter()
                .map(BacklogEntry::identity)
                .collect::<std::collections::HashSet<_>>();
            for entry in entries.by_ref().take(page.len()) {
                if held.insert(entry.identity()) {
                    store.dispatch_backlog.push_back(entry);
                }
            }
        }
        Ok(())
    }

    async fn drain_backlog(&self, queue: &QueueKey, limit: usize) -> Result<Vec<BacklogEntry>> {
        let mut store = self.inner.lock().await;
        let mut matching = Vec::new();
        let mut kept = VecDeque::new();
        while let Some(entry) = store.dispatch_backlog.pop_front() {
            if &entry.queue == queue {
                matching.push(entry);
            } else {
                kept.push_back(entry);
            }
        }
        matching.sort_by_key(|entry| entry.order);
        let remaining = matching.split_off(limit.min(matching.len()));
        let drained = matching;
        kept.extend(remaining);
        store.dispatch_backlog = kept;
        Ok(drained)
    }

    async fn dispose_workflow_backlog_page(
        &self,
        after: Option<uuid::Uuid>,
    ) -> Result<crate::WorkflowBacklogDisposal> {
        let mut store = self.inner.lock().await;
        let mut entries = store
            .dispatch_backlog
            .iter()
            .map(|entry| {
                // Memory has no SQL primary key; a stable identity digest gives
                // its disposable cursor the same seek/deferral contract.
                let queue = postcard::to_allocvec(&entry.queue)?;
                let payload = crate::codec::encode_backlog_payload(&entry.payload, None)?;
                let key = tokeira_types::dsql_spread_uuid(&[
                    &queue,
                    &payload,
                    entry.run_key.0.as_bytes(),
                ]);
                Ok((key, entry.clone()))
            })
            .collect::<Result<Vec<_>>>()?;
        entries.retain(|(key, _)| after.is_none_or(|after| *key > after));
        entries.sort_by_key(|(key, _)| *key);
        let exhausted = entries.len() <= crate::LEGACY_WORKFLOW_KEYS;
        entries.truncate(crate::LEGACY_WORKFLOW_KEYS);
        let mut removed = std::collections::HashSet::new();
        for (_, entry) in &entries {
            let state = store.runs.get(&entry.run_key);
            let home = state.map(|state| {
                tokeira_types::execution_home_bundle(
                    state.namespace_id.0.as_bytes(),
                    state.workflow_id.0.as_bytes(),
                    store.shard_count.max(1),
                )
            });
            let covered = match (&entry.queue.task_kind, &entry.payload) {
                (TaskKind::Workflow, _) => {
                    let expected = state.and_then(|state| {
                        crate::derive_workflow_dispatch(
                            state,
                            home.expect("existing state has home"),
                        )
                    });
                    store.workflow_dispatch.get(&entry.run_key) == expected.as_ref()
                }
                (
                    TaskKind::Activity,
                    crate::BacklogPayload::Activity {
                        activity_id,
                        schedule_event_id,
                        attempt,
                        ..
                    },
                ) if !activity_id.is_empty() && *schedule_event_id > 0 && *attempt > 0 => {
                    match state {
                        None => true,
                        Some(state) => match crate::derive_activity_dispatch(
                            state,
                            home.expect("existing state has home"),
                        ) {
                            Ok(desired) => {
                                let key = crate::activity_dispatch_key(entry.run_key, activity_id);
                                match store
                                    .activity_dispatch
                                    .values()
                                    .find(|entry| entry.key == key)
                                    .map(ActivityDispatchEntry::row)
                                    .transpose()
                                {
                                    Ok(current) => desired.get(&key) == current.as_ref(),
                                    Err(_) => false,
                                }
                            }
                            Err(_) => false,
                        },
                    }
                }
                _ => false,
            };
            if covered {
                removed.insert(entry.identity());
            }
        }
        let mut model = store.begin_bulk_transaction()?;
        model.delete(removed.len());
        store.commit_bulk_transaction(&model);
        store
            .dispatch_backlog
            .retain(|entry| !removed.contains(&entry.identity()));
        Ok(crate::WorkflowBacklogDisposal {
            last_examined: entries.last().map(|(key, _)| *key),
            examined: entries.len(),
            deleted: removed.len(),
            deferred: entries.len() - removed.len(),
            exhausted,
        })
    }

    async fn backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> Result<std::collections::BTreeMap<i16, crate::BacklogBandStats>> {
        let store = self.inner.lock().await;
        let mut stats = std::collections::BTreeMap::<i16, crate::BacklogBandStats>::new();
        for entry in store
            .dispatch_backlog
            .iter()
            .filter(|entry| &entry.queue == queue)
        {
            stats
                .entry(entry.order.priority_key)
                .and_modify(|band| {
                    band.count += 1;
                    band.oldest_scheduled_at = band.oldest_scheduled_at.min(entry.scheduled_at);
                })
                .or_insert(crate::BacklogBandStats {
                    count: 1,
                    oldest_scheduled_at: entry.scheduled_at,
                });
        }
        Ok(stats)
    }

    async fn list_versioned_backlog_queue_keys(&self) -> Result<Vec<QueueKey>> {
        let store = self.inner.lock().await;
        let mut queues = store
            .dispatch_backlog
            .iter()
            .filter(|entry| entry.queue.deployment.is_some() && entry.queue.build_id.is_some())
            .map(|entry| entry.queue.clone())
            .collect::<std::collections::HashSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        queues.sort_by(|left, right| {
            left.namespace_id
                .0
                .as_bytes()
                .cmp(right.namespace_id.0.as_bytes())
                .then_with(|| left.task_queue.0.cmp(&right.task_queue.0))
                .then_with(|| {
                    left.task_kind
                        .to_db_smallint()
                        .cmp(&right.task_kind.to_db_smallint())
                })
                .then_with(|| {
                    left.deployment
                        .as_ref()
                        .map(|value| value.0.as_str())
                        .cmp(&right.deployment.as_ref().map(|value| value.0.as_str()))
                })
                .then_with(|| {
                    left.build_id
                        .as_ref()
                        .map(|value| value.0.as_str())
                        .cmp(&right.build_id.as_ref().map(|value| value.0.as_str()))
                })
        });
        Ok(queues)
    }

    async fn list_due_timers(&self, now: OffsetDateTime, limit: usize) -> Result<Vec<DueTimer>> {
        let store = self.inner.lock().await;
        let mut due = Vec::new();
        for (position, timer) in &store.timer_bucket {
            if timer.fire_at <= now {
                #[cfg(feature = "test-support")]
                store.observe_run(position.run_key);
                due.push(DueTimer {
                    run_key: position.run_key,
                    timer_id: timer.timer_id.clone(),
                    fire_at: timer.fire_at,
                });
                if due.len() >= limit {
                    return Ok(due);
                }
            }
        }
        Ok(due)
    }

    async fn list_recovery_candidates_for_shard(
        &self,
        shard_id: ShardId,
        cursor: Option<&RecoveryCursor>,
        limit: usize,
    ) -> Result<RecoveryPage> {
        faulty!(
            self,
            ReadRecovery,
            Some(shard_id),
            self.list_recovery_candidates_for_shard(shard_id, cursor, limit)
        );
        let store = self.inner.lock().await;
        // Every state here is written with the current predicate, so there
        // are no legacy rows: the legacy phase is always empty and candidates
        // are the shard's runs whose state holds recovery work (recovery-index
        // Requirement 6), read through the same two-phase cursor as DSQL.
        let (rows, next) = read_candidate_page(cursor, limit, |phase, after, limit| {
            let rows: Vec<(RunKey, WorkflowState)> = match phase {
                RecoveryPhase::Legacy => Vec::new(),
                // The placements are in the page's order, so the walk ends with
                // the page and copies no other state. It passes over the runs
                // that need no recovery, all of them if they are too few to
                // fill the page.
                RecoveryPhase::Flagged => store
                    .run_shard_map
                    .range((
                        after.map_or(Bound::Unbounded, Bound::Excluded),
                        Bound::Unbounded,
                    ))
                    .inspect(|_| dispatch_rows::look_at_row())
                    .filter(|(_, home)| **home == shard_id)
                    .filter_map(|(run_key, _)| store.runs.get(run_key))
                    .filter(|state| recovery_needed(state))
                    .take(limit)
                    .map(|state| (state.run_key, WorkflowState::clone(state)))
                    .collect(),
            };
            std::future::ready(Ok(rows))
        })
        .await?;
        #[cfg(feature = "test-support")]
        store.observe_runs(rows.iter().map(|(run, _)| *run));
        #[cfg(feature = "test-support")]
        let rows = rows
            .into_iter()
            .filter_map(|(run_key, state)| match store.state_blobs.get(&run_key) {
                Some(bytes) => recovery_state(&store.reported, run_key, Ok(Some(bytes.clone())))
                    .map(|(run_key, state)| state.map(|state| (run_key, state)))
                    .transpose(),
                None => Some(Ok((run_key, state))),
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RecoveryPage {
            states: rows.into_iter().map(|(_, state)| state).collect(),
            next,
        })
    }

    async fn list_due_dispatchable_activity_tasks_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueActivityDispatch>,
        limit: usize,
    ) -> Result<Vec<DueActivityDispatch>> {
        let store = self.inner.lock().await;
        let mut due = store
            .activity_dispatch
            .values()
            .filter(|entry| {
                entry.execution_home == shard_id
                    && entry.dispatch_at <= now
                    && after.is_none_or(|after| {
                        (entry.dispatch_at, entry.key)
                            > (
                                after.dispatch_at,
                                crate::activity_dispatch_key(
                                    after.task.run_key,
                                    &after.task.activity_id,
                                ),
                            )
                    })
            })
            .cloned()
            .collect::<Vec<_>>();
        // Sorted before truncation (determinism rule); `dispatch_at` first so
        // a bounded reconciliation pass sees the longest-overdue rows and a
        // pruned stale head admits later rows next pass.
        due.sort_unstable_by_key(|entry| (entry.dispatch_at, entry.key));
        due.truncate(limit);
        #[cfg(feature = "test-support")]
        store.observe_runs(due.iter().map(|entry| entry.task.run_key));
        Ok(due
            .into_iter()
            .map(|entry| DueActivityDispatch {
                dispatch_at: entry.dispatch_at,
                task: entry.task,
            })
            .collect())
    }

    async fn list_due_timers_for_shard(
        &self,
        shard_id: ShardId,
        now: OffsetDateTime,
        after: Option<&DueTimer>,
        limit: usize,
    ) -> Result<DueTimers> {
        if limit == 0 {
            return Ok(DueTimers::default());
        }
        let store = self.inner.lock().await;
        let shard = shard_uuid(shard_id);
        // The first place that a timer of this time can have.
        let at = |fire_at| {
            Bound::Included(TimerPosition {
                shard,
                fire_at,
                run_key: RunKey(uuid::Uuid::nil()),
                timer_id: String::new(),
            })
        };
        let from = after.map_or_else(
            || at(PrimitiveDateTime::MIN.assume_utc()),
            |after| {
                Bound::Excluded(TimerPosition {
                    shard,
                    fire_at: after.fire_at,
                    run_key: after.run_key,
                    timer_id: after.timer_id.clone(),
                })
            },
        );
        // The map's own order is the DSQL listing's (`timer_bucket`'s primary
        // key), so a cursor resumes the same way in both stores. The timer
        // scanner reads this at least five times a second under the store's one
        // lock, so it stops at the first timer that isn't due, however many wait.
        let rows = |from| {
            let rows = store.timer_bucket.range((from, Bound::Unbounded));
            rows.inspect(|_| dispatch_rows::look_at_row())
                .take_while(|(position, _)| position.shard == shard)
        };
        let found = rows(from)
            .take_while(|(position, _)| position.fire_at <= now)
            .take(limit)
            .map(|(position, timer)| DueTimer {
                run_key: position.run_key,
                timer_id: timer.timer_id.clone(),
                fire_at: timer.fire_at,
            })
            .collect::<Vec<_>>();
        // A search of its own, because the walk above can end before it gets there.
        let later = now.checked_add(Duration::NANOSECOND);
        let later = later.filter(|_| after.is_none());
        let next = later.and_then(|later| rows(at(later)).next());
        let next = next.map(|(position, _)| position.fire_at);
        let next = next.filter(|next| *next <= crate::api::look_ahead(now));
        #[cfg(feature = "test-support")]
        store.observe_runs(found.iter().map(|timer| timer.run_key));
        #[cfg(feature = "test-support")]
        self.looked(
            &store,
            shard_id,
            LookedFor::DueTimers,
            found.iter().map(|timer| timer.run_key),
        );
        Ok(DueTimers { found, next })
    }

    async fn delete_due_timer_if_matches(
        &self,
        timer: &DueTimer,
        reason: StaleTimer,
    ) -> Result<bool> {
        let mut store = self.inner.lock().await;
        // A reset's successor holds its timer rows before its final transaction
        // makes it visible, so a timer whose run is missing keeps its row while
        // the run is being materialized, or once it exists.
        if reason == StaleTimer::RunMissing
            && (store.runs.contains_key(&timer.run_key)
                || store
                    .bulk_writes
                    .get(&timer.run_key)
                    .is_some_and(|record| record.phase == BulkWritePhase::Materializing))
        {
            return Ok(false);
        }
        let before = store.timer_bucket.len();
        store.timer_bucket.retain(|key, _| {
            key.run_key != timer.run_key
                || key.timer_id != timer.timer_id
                || key.fire_at != timer.fire_at
        });
        let matches = before != store.timer_bucket.len();
        Ok(matches)
    }
}

#[async_trait]
impl WorkerDeploymentRepository for InMemoryStore {
    async fn load_deployment(&self, key: &DeploymentKey) -> Result<Option<StoredWorkerDeployment>> {
        let store = self.inner.lock().await;
        Ok(store.worker_deployments.get(key).cloned())
    }

    async fn put_deployment(
        &self,
        mut record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> Result<DeploymentCasResult> {
        let mut store = self.inner.lock().await;
        let key = DeploymentKey {
            namespace_id: record.namespace_id,
            deployment_name: record.name.clone(),
        };

        match (store.worker_deployments.get(&key), expected) {
            (Some(_), None) => Ok(DeploymentCasResult::AlreadyExists),
            (None, None) => {
                let token = store.allocate_deployment_token(&key);
                record.conflict_token = token;
                store.worker_deployments.insert(key, record);
                Ok(DeploymentCasResult::Applied { token })
            }
            (None, Some(_)) => Ok(DeploymentCasResult::NotFound),
            (Some(current), Some(expected)) if current.conflict_token != expected => {
                Ok(DeploymentCasResult::Conflict)
            }
            (Some(_), Some(_)) => {
                let token = store.allocate_deployment_token(&key);
                record.conflict_token = token;
                store.worker_deployments.insert(key, record);
                Ok(DeploymentCasResult::Applied { token })
            }
        }
    }

    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> Result<DeploymentCasResult> {
        let mut store = self.inner.lock().await;
        let Some(current) = store.worker_deployments.get(key) else {
            return Ok(DeploymentCasResult::NotFound);
        };
        if current.conflict_token != expected {
            return Ok(DeploymentCasResult::Conflict);
        }
        let token = store.allocate_deployment_token(key);
        store.worker_deployments.remove(key);
        Ok(DeploymentCasResult::Applied { token })
    }

    async fn count_deployments(&self, namespace_id: NamespaceId, limit: usize) -> Result<usize> {
        let store = self.inner.lock().await;
        Ok(store
            .worker_deployments
            .keys()
            .filter(|key| key.namespace_id == namespace_id)
            .take(limit)
            .count())
    }

    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        let store = self.inner.lock().await;
        let mut records: Vec<_> = store
            .worker_deployments
            .values()
            .filter(|record| record.namespace_id == namespace_id)
            .filter(|record| after.is_none_or(|after| record.name > *after))
            .cloned()
            .collect();
        records.sort_by(|left, right| left.name.cmp(&right.name));
        records.truncate(limit);
        Ok(records)
    }

    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        let store = self.inner.lock().await;
        let mut records: Vec<_> = store
            .worker_deployments
            .values()
            .filter(|record| record.namespace_id == namespace_id)
            .cloned()
            .collect();
        records.sort_by(|left, right| left.name.cmp(&right.name));
        Ok(records)
    }
}

#[async_trait]
impl TaskQueueConfigRepository for InMemoryStore {
    async fn load_task_queue_config(
        &self,
        key: &StoredTaskQueueConfigKey,
    ) -> Result<Option<StoredTaskQueueConfig>> {
        Ok(self.inner.lock().await.task_queue_configs.get(key).cloned())
    }

    async fn compare_and_swap_task_queue_config(
        &self,
        mut record: StoredTaskQueueConfig,
        expected_revision: Option<u64>,
    ) -> Result<TaskQueueConfigCasResult> {
        let mut store = self.inner.lock().await;
        let key = record.key();
        let current_revision = store
            .task_queue_configs
            .get(&key)
            .map(|current| current.revision);
        if current_revision != expected_revision {
            return Ok(TaskQueueConfigCasResult::Conflict);
        }
        let revision = expected_revision
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("task-queue configuration revision overflow"))?;
        record.revision = revision;
        store.task_queue_configs.insert(key, record);
        Ok(TaskQueueConfigCasResult::Applied { revision })
    }

    async fn list_all_task_queue_configs(&self) -> Result<Vec<StoredTaskQueueConfig>> {
        let mut records = self
            .inner
            .lock()
            .await
            .task_queue_configs
            .values()
            .cloned()
            .collect::<Vec<_>>();
        records.sort_by(|left, right| {
            left.namespace_id
                .0
                .as_bytes()
                .cmp(right.namespace_id.0.as_bytes())
                .then_with(|| left.task_queue.0.cmp(&right.task_queue.0))
                .then_with(|| left.kind.cmp(&right.kind))
        });
        Ok(records)
    }
}

#[async_trait]
impl ProjectionLog for InMemoryStore {
    async fn read_page(
        &self,
        partition_id: u32,
        fanout: u16,
        after: Option<ProjectionImageKey>,
        limit: usize,
    ) -> Result<ProjectionPage> {
        let store = self.inner.lock().await;
        Ok(ProjectionPage {
            images: store.projection_page(partition_id, fanout, after, limit),
            oldest_written_at: None,
        })
    }

    async fn delete_images(
        &self,
        partition_id: u32,
        fanout: u16,
        keys: &[ProjectionImageKey],
    ) -> Result<u64> {
        let mut store = self.inner.lock().await;
        Ok(store.delete_projection_images(partition_id, fanout, keys))
    }
}

#[cfg(any(test, feature = "test-support"))]
impl InMemoryStore {
    /// Seed a previous or future writer's row without acquiring at this binary's version.
    pub async fn seed_lease(&self, lease: BundleLease) {
        let mut store = self.inner.lock().await;
        let id = lease.bundle_id;
        if id != AUTOSCALER_LEASE_BUNDLE {
            store.upgrade.record_migrations(lease.data_version);
        }
        let released = lease.is_marked() && lease.is_free();
        let owner = if released { None } else { lease.owner_node_id };
        store
            .bundle_leases
            .insert(id, (owner, lease.epoch, lease.node_endpoint));
        store.bundle_lease_versions.insert(id, lease.data_version);
        if released {
            store.bundle_lease_expiries.remove(&id);
        } else {
            store.bundle_lease_expiries.insert(id, lease.lease_until);
        }
    }
}

#[async_trait]
impl LeaseRepository for InMemoryStore {
    async fn prepare_to_take(&self) -> Result<()> {
        faulty!(self, PrepareToTake, None, self.prepare_to_take());
        let mut store = self.inner.lock().await;
        store.upgrade.record_migrations(own_data_version());
        Ok(())
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        self.lease_duration
    }

    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> Result<LeaseOutcome> {
        faulty!(
            self,
            Take,
            Some(bundle),
            self.try_acquire_bundle(bundle, owner, node_endpoint)
        );
        self.try_acquire_lease(bundle, owner, node_endpoint, false)
            .await
    }

    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        // No pool to wait for, so the whole renewal is the store's answer.
        renewal_answer(deadline, async {
            faulty!(
                self,
                Renew,
                Some(bundle),
                self.renew_bundle(bundle, owner, epoch, node_endpoint, deadline)
            );
            // A stalled renewal waits before it reaches the store, as a
            // statement that can't reach DSQL does, and runs as if it arrived
            // when it goes on: its expiry is stamped then, and its owner and
            // epoch are checked against the lease as it is then.
            self.lease_faults
                .renewals_stalled
                .subscribe()
                .wait_for(|stalled| !*stalled)
                .await
                .expect("the handle keeps its renewal stall's sender");
            let expiry = self.lease_expiry(self.clock.now());
            let mut guard = self.inner.lock().await;
            let StoreState {
                bundle_leases,
                bundle_lease_expiries,
                ..
            } = &mut *guard;
            // One conditional update, as DSQL's renewal: the owner at its epoch
            // extends its lease, and nothing else changes (`bundle-lease-fence`).
            match bundle_leases.get_mut(&bundle) {
                Some((current_owner, current_epoch, current_endpoint))
                    if current_owner.as_deref() == Some(owner.as_str())
                        && *current_epoch == epoch =>
                {
                    *current_endpoint = Some(node_endpoint);
                    if let Some(expiry) = expiry {
                        bundle_lease_expiries.insert(bundle, expiry);
                    }
                    Ok(LeaseOutcome::Renewed { epoch })
                }
                _ => Ok(guard.rejected_lease(bundle)),
            }
        })
        .await
    }

    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        faulty!(self, ListLeases, None, self.list_bundle_leases());
        let store = self.inner.lock().await;
        let now = self.clock.now();
        Ok(store
            .bundle_leases
            .iter()
            .map(|(id, row)| store.bundle_lease(*id, row, now))
            .collect())
    }

    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        faulty!(
            self,
            Release,
            Some(bundle),
            self.relinquish_bundle(bundle, owner, epoch)
        );
        self.relinquish_lease(bundle, owner, epoch, false).await
    }
}

impl InMemoryStore {
    async fn try_acquire_lease(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
        previous: bool,
    ) -> Result<LeaseOutcome> {
        let mut guard = self.inner.lock().await;
        let now = self.clock.now();
        let expiry = self.lease_expiry(now);
        let marked = !previous && bundle != AUTOSCALER_LEASE_BUNDLE;
        if marked && !guard.upgrade.is_recorded() {
            anyhow::bail!("call prepare_to_take before taking a marked lease");
        }
        let version = guard
            .bundle_lease_versions
            .get(&bundle)
            .copied()
            .unwrap_or_default();
        // Earlier nodes see a far expiry and a non-null owner even on
        // release. Their distinct incarnations can never refresh a mark.
        if previous && version != DataVersion::default() {
            return Ok(guard.rejected_lease(bundle));
        }
        if marked && version > own_data_version() {
            self.lease_warnings
                .newer_version(bundle, i64::from(version.0));
            return Ok(guard.rejected_lease(bundle));
        }
        let StoreState {
            bundle_leases,
            bundle_lease_expiries,
            ..
        } = &mut *guard;
        // DSQL's three statements (`bundle-lease-fence`): an insert at epoch 1,
        // a refresh by the owner of an unexpired lease that keeps the epoch, and
        // a takeover of a released or expired lease that advances it.
        let lapsed = bundle_lease_expiries
            .get(&bundle)
            .is_some_and(|expiry| *expiry <= now);
        let outcome = match bundle_leases.get_mut(&bundle) {
            Some((current_owner, current_epoch, current_endpoint)) => {
                if current_owner.as_deref() == Some(owner.as_str()) && !lapsed {
                    *current_endpoint = Some(node_endpoint);
                    LeaseOutcome::Acquired {
                        epoch: *current_epoch,
                    }
                } else if current_owner.is_none() || lapsed {
                    *current_epoch = current_epoch.next();
                    *current_owner = Some(owner);
                    *current_endpoint = Some(node_endpoint);
                    LeaseOutcome::Acquired {
                        epoch: *current_epoch,
                    }
                } else {
                    return Ok(LeaseOutcome::Rejected {
                        current_owner: current_owner.clone().unwrap_or_default(),
                        current_epoch: *current_epoch,
                    });
                }
            }
            None => {
                let epoch = ShardEpoch(1);
                bundle_leases.insert(bundle, (Some(owner), epoch, Some(node_endpoint)));
                LeaseOutcome::Acquired { epoch }
            }
        };
        if let Some(expiry) = expiry {
            bundle_lease_expiries.insert(bundle, expiry);
        } else {
            // A durationless takeover must not inherit the expired deadline
            // of a seeded lease or a handle with a different lease duration.
            bundle_lease_expiries.remove(&bundle);
        }
        if marked {
            guard
                .bundle_lease_versions
                .insert(bundle, own_data_version());
        }
        Ok(outcome)
    }

    async fn relinquish_lease(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        previous: bool,
    ) -> Result<LeaseOutcome> {
        let mut store = self.inner.lock().await;
        // A current release can also put the first mark on a legacy
        // lease by releasing it. Check only after the owner fence matches.
        let needs_recording =
            !previous && bundle != AUTOSCALER_LEASE_BUNDLE && !store.upgrade.is_recorded();
        let outcome = match store.bundle_leases.get_mut(&bundle) {
            Some((current_owner, current_epoch, current_endpoint))
                if current_owner.as_deref() == Some(owner.as_str()) && *current_epoch == epoch =>
            {
                if needs_recording {
                    anyhow::bail!("call prepare_to_take before marking a lease on release");
                }
                *current_owner = None;
                *current_epoch = current_epoch.next();
                *current_endpoint = None;
                LeaseOutcome::Acquired {
                    epoch: *current_epoch,
                }
            }
            _ => return Ok(store.rejected_lease(bundle)),
        };
        if previous {
            // The old release clears owner but leaves the expiry column
            // intact. A durationless lease has no entry until this point.
            store
                .bundle_lease_expiries
                .entry(bundle)
                .or_insert(crate::lease::FAR_EXPIRY);
        } else if bundle != AUTOSCALER_LEASE_BUNDLE {
            let version = store.bundle_lease_versions.entry(bundle).or_default();
            *version = (*version).max(own_data_version());
            store.bundle_lease_expiries.remove(&bundle);
        }
        Ok(outcome)
    }
}

#[async_trait]
impl ControlRepository for InMemoryStore {
    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        faulty!(self, ReadUpgrade, None, self.upgrade_rows());
        let store = self.inner.lock().await;
        Ok(store.upgrade_rows(self.clock.now()))
    }

    async fn placement_claim(&self) -> Result<Option<crate::ClaimHolder>> {
        // A private in-memory store has no ownership rows. Polling for
        // them must not enumerate the leases after the upgrade finishes.
        Ok(None)
    }

    async fn record_upgrade_finished(&self) -> Result<FinishWrite> {
        faulty!(self, FinishUpgrade, None, self.record_upgrade_finished());
        let mut store = self.inner.lock().await;
        Ok(store.upgrade.finish(self.clock.now()))
    }

    async fn record_sighting(
        &self,
        sighting: &NodeSighting,
        failures: &[FailedTake],
    ) -> Result<SightingWrite> {
        faulty!(
            self,
            RecordSighting,
            None,
            self.record_sighting(sighting, failures)
        );
        let entered = tokio::time::Instant::now();
        let mut store = self.inner.lock().await;
        store
            .upgrade
            .record(self.clock.now(), sighting, failures, entered)
    }

    async fn clear_take_failures(&self, shard: ShardId, owner: IncarnationId) -> Result<()> {
        faulty!(
            self,
            ClearFailures,
            Some(shard),
            self.clear_take_failures(shard, owner)
        );
        let mut store = self.inner.lock().await;
        if store
            .bundle_leases
            .get(&shard)
            .and_then(|row| row.0.as_deref())
            == Some(owner.to_string().as_str())
        {
            store.upgrade.failures.retain(|(id, _), _| *id != shard);
        }
        Ok(())
    }

    async fn forget_old_sightings(&self) -> Result<()> {
        faulty!(self, ForgetSightings, None, self.forget_old_sightings());
        let mut store = self.inner.lock().await;
        let cutoff = self.clock.now() - time::Duration::DAY;
        store
            .upgrade
            .sightings
            .retain(|_, row| row.heard_at >= cutoff);
        Ok(())
    }

    async fn advance_generation(
        &self,
        expected: GenerationCounter,
    ) -> Result<GenerationAdvanceResult> {
        faulty!(
            self,
            AdvanceGeneration,
            None,
            self.advance_generation(expected)
        );
        let mut store = self.inner.lock().await;
        if store.routing_generation == expected {
            store.routing_generation = store.routing_generation.next();
            Ok(GenerationAdvanceResult::Advanced(store.routing_generation))
        } else {
            Ok(GenerationAdvanceResult::Conflict(store.routing_generation))
        }
    }

    async fn current_generation(&self) -> Result<GenerationCounter> {
        faulty!(self, ReadGeneration, None, self.current_generation());
        Ok(self.inner.lock().await.routing_generation)
    }
}

#[async_trait]
impl ConnectionDirector for InMemoryStore {
    type Permit = DbPermit;

    async fn acquire(&self, class: DbClass) -> Result<DbPermit> {
        Ok(DbPermit { class })
    }
}

/// A projection image's place in the log: partition, fanout, run key, transition.
type ProjectionLogKey = (u32, u16, RunKey, TransitionSeq);

fn projection_log_key(record: &ProjectionRecord) -> ProjectionLogKey {
    (
        record.partition_id,
        record.fanout,
        record.run_key,
        record.transition_seq,
    )
}

fn partition_for(run_key: RunKey) -> u32 {
    // The in-memory store fixes the fanout at 16 for deterministic fixtures;
    // DSQL uses its configured projection_partition_count.
    let raw = run_key.0.as_u128();
    (raw as u32) % 16
}

/// The run's history rows as DSQL stores them: one per commit that recorded
/// events, which is one transition-audit record with events.
fn history_rows(store: &StoreState, run_key: RunKey) -> usize {
    store.transition_audit.get(&run_key).map_or(0, |records| {
        records
            .iter()
            .filter(|record| !record.history_events.is_empty())
            .count()
    })
}

/// The size of a history batch's principals as DSQL stores them: none when no
/// event has a principal (`insert_history_batch` writes NULL).
fn principals_len(principals: &[Option<tokeira_types::EventPrincipal>]) -> Result<usize> {
    if principals.iter().any(Option::is_some) {
        Ok(crate::codec::encode_history_principals(principals)?.len())
    } else {
        Ok(0)
    }
}

#[cfg(test)]
mod bounded_read_tests;
#[cfg(test)]
mod contract_tests;
#[cfg(test)]
#[path = "projection_accumulator_tests.rs"]
pub(crate) mod projection_accumulator_tests;

#[cfg(test)]
#[path = "used_deployment_versions_tests.rs"]
pub(crate) mod used_deployment_versions_tests;

#[cfg(test)]
#[path = "workflow_dispatch_memory_tests.rs"]
mod workflow_dispatch_tests;

#[cfg(test)]
#[path = "bulk_write_memory_tests.rs"]
mod bulk_write_tests;

#[cfg(test)]
#[path = "bulk_write_memory_properties.rs"]
mod bulk_write_properties;

#[cfg(test)]
#[path = "lease_fence_memory_tests.rs"]
pub(crate) mod lease_fence_tests;

#[cfg(feature = "test-support")]
fn permute_map<K: Ord + std::hash::Hash, V>(map: &mut HashMap<K, V>, reverse: bool) {
    let mut entries: Vec<_> = map.drain().collect();
    entries.sort_by(|(a, _), (b, _)| a.cmp(b));
    if reverse {
        entries.reverse();
    }
    // A fresh hasher varies bucket layout as well as insertion order.
    *map = entries.into_iter().collect();
}

#[cfg(test)]
mod tests {
    // These tests use `ShardEpoch::ZERO` intentionally: they validate storage
    // mechanics (transition_seq OCC, activity side-tables, timer side-tables,
    // workflow-id uniqueness) without a placement controller. Epoch fencing is
    // tested separately in the fencing-specific test suites.
    use std::collections::{BTreeMap, BTreeSet, HashMap};

    use proptest::prelude::*;
    use time::Duration;
    use tokeira_kernel::{
        ActivityPauseInfo, PauseInfo, PendingWorkflowTask, RequestDedupeOp,
        event::{HistoryEvent, HistoryEventKind},
        state::{VersioningOverride, WorkerDeploymentVersionRef, WorkflowVersioningInfo},
    };
    use tokeira_types::{
        BuildId, DeploymentId, EventPrincipal, ExecutionRef, ExecutionStatus, LogicalTaskSeq, Memo,
        NamespaceId, QueueKey, RequestId, RunId, RunKey, SearchAttrValue, SearchAttributes,
        TaskKind, TaskQueueName, TransitionSeq, VisibilityLifecycleState, WorkerIdentity,
        WorkerTaskClass, WorkerTaskOrigin, WorkflowId, WorkflowType,
    };
    use tracing::{
        Subscriber,
        span::{Attributes, Id},
    };
    use tracing_subscriber::{
        Layer,
        layer::{Context, SubscriberExt},
        registry::LookupSpan,
    };

    use crate::api::{
        RoutingConfigUpdateState, RunRepository, StoredRoutingConfig, StoredTaskQueueConfig,
        StoredTaskQueueConfigKind, TaskQueueConfigCasResult, TaskQueueConfigRepository,
        WorkerDeploymentRepository,
    };

    use super::*;

    #[derive(Clone, Default)]
    struct SpanNames(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

    impl<S> Layer<S> for SpanNames
    where
        S: Subscriber + for<'lookup> LookupSpan<'lookup>,
    {
        fn on_new_span(&self, _attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
            if let Some(span) = ctx.span(id) {
                self.0
                    .lock()
                    .unwrap()
                    .push(span.metadata().name().to_string());
            }
        }
    }

    fn fixed_now() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()
    }

    fn sample_queue(task_kind: TaskKind) -> QueueKey {
        QueueKey {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName("queue".into()),
            task_kind,
            deployment: None,
            build_id: None,
        }
    }

    fn sample_deployment(namespace_id: NamespaceId, name: &str) -> StoredWorkerDeployment {
        StoredWorkerDeployment {
            namespace_id,
            name: DeploymentName(name.to_owned()),
            create_time: fixed_now(),
            queue_routing: Default::default(),
            routing_config: StoredRoutingConfig::default(),
            last_modifier_identity: "tester".to_owned(),
            manager_identity: None,
            routing_config_update_state: RoutingConfigUpdateState::default(),
            versions: BTreeMap::new(),
            conflict_token: ConflictToken::default(),
            public_conflict_token: None,
            create_request_ids: BTreeSet::from([format!("create-{name}")]),
        }
    }

    fn deployment_key(namespace_id: NamespaceId, name: &str) -> DeploymentKey {
        DeploymentKey {
            namespace_id,
            deployment_name: DeploymentName(name.to_owned()),
        }
    }

    #[tokio::test]
    async fn snapshot_preserves_the_public_deployment_token_and_the_write_generation() {
        let ns = NamespaceId::new();
        let key = deployment_key(ns, "orders");
        let store = InMemoryStore::default();
        store
            .put_deployment(sample_deployment(ns, "orders"), None)
            .await
            .unwrap();
        let legacy = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
        let mut record = legacy.load_deployment(&key).await.unwrap().unwrap();
        let token = record.conflict_token;
        assert_eq!(record.public_conflict_token(), token);
        record.public_conflict_token = Some(token);
        legacy.put_deployment(record, Some(token)).await.unwrap();
        let restored = InMemoryStore::from_snapshot(&legacy.snapshot().await.unwrap()).unwrap();
        let loaded = restored.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(loaded.public_conflict_token(), token);
        assert_ne!(loaded.conflict_token, token);
        assert_eq!(loaded, legacy.load_deployment(&key).await.unwrap().unwrap());
    }

    #[tokio::test]
    async fn the_layout_of_the_nexus_endpoints_in_a_snapshot_is_fixed() {
        let empty = InMemoryStore::default().snapshot().await.unwrap();
        let with = |payload: Vec<u8>| {
            let section = ExtensionSection {
                tag: NEXUS_ENDPOINT_SECTION,
                payload,
            };
            let trailer = framed_snapshot_extension(SNAPSHOT_EXTENSION_MAGIC, &[section]);
            [empty.clone(), trailer].concat()
        };
        let ids = [
            "10000000-0000-4000-8000-000000000001",
            "10000000-0000-4000-8000-000000000002",
        ];
        let namespace = "20000000-0000-4000-8000-000000000000";
        // A length stands before each text, and a number is doubled.
        let fixed = [
            b"\x01\x02",
            // The first endpoint, with a URL.
            b"\x24".as_slice(),
            ids[0].as_bytes(),
            b"\x02\x05first\x02hi\x00\x0chttp://first\x02\x00",
            // The second one, with workers, after an update.
            b"\x24",
            ids[1].as_bytes(),
            b"\x04\x06second\x00\x01\x04shop\x24",
            namespace.as_bytes(),
            b"\x07charges\x04\x06",
        ]
        .concat();
        let expected = [
            crate::NexusEndpointRecord {
                id: ids[0].into(),
                version: 1,
                spec: crate::NexusEndpointSpec {
                    name: "first".into(),
                    description: b"hi".to_vec(),
                    target: crate::NexusEndpointSpecTarget::External {
                        url: "http://first".into(),
                    },
                },
                created_time_unix_nanos: 1,
                last_modified_time_unix_nanos: 0,
            },
            crate::NexusEndpointRecord {
                id: ids[1].into(),
                version: 2,
                spec: crate::NexusEndpointSpec {
                    name: "second".into(),
                    description: Vec::new(),
                    target: crate::NexusEndpointSpecTarget::Worker {
                        namespace_name: "shop".into(),
                        namespace_id: namespace.into(),
                        task_queue: "charges".into(),
                    },
                },
                created_time_unix_nanos: 2,
                last_modified_time_unix_nanos: 3,
            },
        ];
        let snapshot = with(fixed.clone());
        let restored = InMemoryStore::from_snapshot(&snapshot).unwrap();
        let page = crate::NexusEndpointStore::list(&restored, None, 10)
            .await
            .unwrap();
        assert_eq!(page.entries, expected);
        assert_eq!(restored.snapshot().await.unwrap(), snapshot);

        let refusal = |payload| match InMemoryStore::from_snapshot(&with(payload)) {
            Err(error) => error.to_string(),
            Ok(_) => panic!("the snapshot was accepted"),
        };
        let mut later = fixed.clone();
        later[0] = 2;
        assert!(refusal(later).contains("Nexus endpoints have version 2"));
        assert!(refusal(Vec::new()).contains("missing version of the Nexus endpoints"));
        let torn = fixed[..fixed.len() - 1].to_vec();
        assert!(refusal(torn).contains("undecodable Nexus endpoint section"));
    }

    #[tokio::test]
    async fn snapshot_queue_routing_rejects_corruption_and_missing_deployments_but_skips_future_versions()
     {
        let ns = NamespaceId::new();
        let key = deployment_key(ns, "orders");
        let store = InMemoryStore::default();
        let empty = store.snapshot().await.unwrap();
        store
            .put_deployment(sample_deployment(ns, "orders"), None)
            .await
            .unwrap();
        let snapshot = store.snapshot().await.unwrap();
        let restore = |base: &[u8], payload| {
            let mut bytes = base.to_vec();
            bytes.extend(framed_snapshot_extension(
                SNAPSHOT_EXTENSION_MAGIC,
                &[ExtensionSection {
                    tag: QUEUE_ROUTING_SECTION,
                    payload,
                }],
            ));
            InMemoryStore::from_snapshot(&bytes)
        };
        let version = crate::api::QUEUE_ROUTING_VERSION;
        let payload = postcard::to_allocvec(&(
            version,
            BTreeMap::from([(
                key.clone(),
                (Vec::<crate::StoredQueueRouting>::new(), Vec::<u32>::new()),
            )]),
        ))
        .unwrap();
        let missing = restore(&empty, payload.clone()).unwrap_err().to_string();
        assert!(missing.contains("missing deployment orders"));
        let corrupt = restore(&snapshot, payload[..payload.len() - 1].to_vec())
            .unwrap_err()
            .to_string();
        assert!(corrupt.contains("undecodable queue routing for deployment orders"));
        assert!(restore(&snapshot, vec![version, 0xff]).is_err());
        let restored = restore(&snapshot, vec![version + 1, 0xff]).unwrap();
        assert!(
            restored
                .load_deployment(&key)
                .await
                .unwrap()
                .unwrap()
                .queue_routing
                .is_empty()
        );
    }

    #[tokio::test]
    async fn worker_deployment_create_on_existing_returns_already_exists_without_mutation() {
        let store = InMemoryStore::default();
        let namespace_id = NamespaceId::new();
        let record = sample_deployment(namespace_id, "alpha");
        let key = deployment_key(namespace_id, "alpha");

        let applied = store.put_deployment(record.clone(), None).await.unwrap();
        let DeploymentCasResult::Applied { token } = applied else {
            panic!("fresh create should apply, got {applied:?}");
        };
        let duplicate = store.put_deployment(record, None).await.unwrap();

        assert_eq!(duplicate, DeploymentCasResult::AlreadyExists);
        let stored = store.load_deployment(&key).await.unwrap().unwrap();
        assert_eq!(stored.conflict_token, token);
        assert_eq!(stored.last_modifier_identity, "tester");
    }

    #[tokio::test]
    async fn worker_deployment_stale_token_write_conflicts_and_preserves_state() {
        let store = InMemoryStore::default();
        let namespace_id = NamespaceId::new();
        let key = deployment_key(namespace_id, "alpha");

        let created = store
            .put_deployment(sample_deployment(namespace_id, "alpha"), None)
            .await
            .unwrap();
        let DeploymentCasResult::Applied {
            token: create_token,
        } = created
        else {
            panic!("fresh create should apply, got {created:?}");
        };

        let mut current_update = sample_deployment(namespace_id, "alpha");
        current_update.last_modifier_identity = "current-writer".to_owned();
        let updated = store
            .put_deployment(current_update.clone(), Some(create_token))
            .await
            .unwrap();
        let DeploymentCasResult::Applied {
            token: update_token,
        } = updated
        else {
            panic!("current-token update should apply, got {updated:?}");
        };
        assert!(update_token.generation() > create_token.generation());
        current_update.conflict_token = update_token;

        let mut stale_update = sample_deployment(namespace_id, "alpha");
        stale_update.last_modifier_identity = "stale-writer".to_owned();
        let stale = store
            .put_deployment(stale_update, Some(create_token))
            .await
            .unwrap();

        assert_eq!(stale, DeploymentCasResult::Conflict);
        assert_eq!(
            store.load_deployment(&key).await.unwrap(),
            Some(current_update)
        );
    }

    #[tokio::test]
    async fn worker_deployment_none_and_current_token_writes_advance_generation() {
        let store = InMemoryStore::default();
        let namespace_id = NamespaceId::new();
        let key = deployment_key(namespace_id, "alpha");

        let created = store
            .put_deployment(sample_deployment(namespace_id, "alpha"), None)
            .await
            .unwrap();
        let DeploymentCasResult::Applied {
            token: create_token,
        } = created
        else {
            panic!("none-token create should apply, got {created:?}");
        };
        assert_eq!(create_token.generation(), 1);

        let mut updated_record = sample_deployment(namespace_id, "alpha");
        updated_record.manager_identity = Some("manager".to_owned());
        let updated = store
            .put_deployment(updated_record.clone(), Some(create_token))
            .await
            .unwrap();
        let DeploymentCasResult::Applied {
            token: update_token,
        } = updated
        else {
            panic!("current-token write should apply, got {updated:?}");
        };

        assert_eq!(update_token.generation(), create_token.generation() + 1);
        updated_record.conflict_token = update_token;
        assert_eq!(
            store.load_deployment(&key).await.unwrap(),
            Some(updated_record)
        );
    }

    #[tokio::test]
    async fn worker_deployment_list_pages_every_record_once_until_empty_page() {
        let store = InMemoryStore::default();
        let namespace_id = NamespaceId::new();
        let other_namespace_id = NamespaceId::new();
        for name in ["gamma", "alpha", "epsilon", "beta", "delta"] {
            let result = store
                .put_deployment(sample_deployment(namespace_id, name), None)
                .await
                .unwrap();
            assert!(matches!(result, DeploymentCasResult::Applied { .. }));
        }
        let other_result = store
            .put_deployment(sample_deployment(other_namespace_id, "alpha"), None)
            .await
            .unwrap();
        assert!(matches!(other_result, DeploymentCasResult::Applied { .. }));

        assert_eq!(store.count_deployments(namespace_id, 0).await.unwrap(), 0);
        assert_eq!(store.count_deployments(namespace_id, 3).await.unwrap(), 3);
        assert_eq!(store.count_deployments(namespace_id, 6).await.unwrap(), 5);

        let mut after = None;
        let mut seen = Vec::new();
        loop {
            let page = store
                .list_deployments(namespace_id, after.as_ref(), 2)
                .await
                .unwrap();
            if page.is_empty() {
                break;
            }
            after = page.last().map(|record| record.name.clone());
            seen.extend(page.into_iter().map(|record| record.name.0));
        }

        assert_eq!(seen, ["alpha", "beta", "delta", "epsilon", "gamma"]);
        assert_eq!(
            store
                .list_deployments(namespace_id, after.as_ref(), 2)
                .await
                .unwrap(),
            Vec::<StoredWorkerDeployment>::new()
        );
    }

    #[tokio::test]
    async fn worker_deployment_current_token_delete_applies_and_stale_delete_conflicts() {
        let store = InMemoryStore::default();
        let namespace_id = NamespaceId::new();
        let key = deployment_key(namespace_id, "alpha");

        let created = store
            .put_deployment(sample_deployment(namespace_id, "alpha"), None)
            .await
            .unwrap();
        let DeploymentCasResult::Applied {
            token: create_token,
        } = created
        else {
            panic!("fresh create should apply, got {created:?}");
        };
        let mut updated_record = sample_deployment(namespace_id, "alpha");
        updated_record.last_modifier_identity = "current-writer".to_owned();
        let updated = store
            .put_deployment(updated_record, Some(create_token))
            .await
            .unwrap();
        let DeploymentCasResult::Applied {
            token: update_token,
        } = updated
        else {
            panic!("current-token update should apply, got {updated:?}");
        };

        assert_eq!(
            store.delete_deployment(&key, create_token).await.unwrap(),
            DeploymentCasResult::Conflict
        );
        let deleted = store.delete_deployment(&key, update_token).await.unwrap();
        let DeploymentCasResult::Applied {
            token: delete_token,
        } = deleted
        else {
            panic!("current-token delete should apply, got {deleted:?}");
        };
        assert_eq!(delete_token.generation(), update_token.generation() + 1);
        assert_eq!(store.load_deployment(&key).await.unwrap(), None);
    }

    #[tokio::test]
    async fn worker_deployment_recreate_after_delete_issues_distinct_token() {
        // v1.32.0 derives the conflict token from the deployment entity
        // workflow's clock (`service/worker/workerdeployment/workflow.go:294,548
        // @ v1.32.0`), so a recreated deployment never reuses a prior token. The
        // per-name high-water-mark must not reset to 1 on delete-then-recreate.
        // Conformance: tests/worker_deployment_test.go
        // TestCreateWorkerDeployment_AfterDelete_CanRecreate @ v1.32.0.
        let store = InMemoryStore::default();
        let namespace_id = NamespaceId::new();
        let key = deployment_key(namespace_id, "alpha");

        let created = store
            .put_deployment(sample_deployment(namespace_id, "alpha"), None)
            .await
            .unwrap();
        let DeploymentCasResult::Applied { token: first_token } = created else {
            panic!("fresh create should apply, got {created:?}");
        };
        store.delete_deployment(&key, first_token).await.unwrap();

        let recreated = store
            .put_deployment(sample_deployment(namespace_id, "alpha"), None)
            .await
            .unwrap();
        let DeploymentCasResult::Applied {
            token: second_token,
        } = recreated
        else {
            panic!("recreate after delete should apply, got {recreated:?}");
        };

        assert_ne!(
            first_token, second_token,
            "recreated deployment must not reuse the prior conflict token"
        );
        assert!(
            second_token.generation() > first_token.generation(),
            "recreated token generation must advance monotonically"
        );
    }

    #[tokio::test]
    async fn released_lease_keeps_snapshot_bytes() {
        let store = InMemoryStore::default();
        store
            .try_acquire_bundle(ShardId(1), "owner".into(), "endpoint".into())
            .await
            .unwrap();
        store
            .relinquish_bundle(ShardId(1), "owner".into(), ShardEpoch(1))
            .await
            .unwrap();
        let bytes = store.snapshot().await.unwrap();
        // Captured from a release with the original snapshot layout.
        assert_eq!(
            bytes,
            [
                8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 2, 0, 0,
                0, 0, 0, 0, 0, 0, 0
            ]
        );
        let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
        let lease = restored.list_bundle_leases().await.unwrap().pop().unwrap();
        assert!(lease.is_free());
        assert_eq!(lease.owner_node_id.as_deref(), Some(RELEASED_OWNER));
        assert_eq!(lease.epoch, ShardEpoch(2));
        assert_eq!(lease.lease_until, FREE_SINCE);
        assert!(!lease.is_marked());
    }

    #[tokio::test]
    async fn lease_repository_lists_relinquishes_and_reacquires_unowned_bundles() {
        let store = InMemoryStore::default();
        let first = store
            .try_acquire_bundle(
                ShardId(1),
                "owner-a".to_owned(),
                "127.0.0.1:7233".to_owned(),
            )
            .await
            .unwrap();
        let LeaseOutcome::Acquired { epoch } = first else {
            panic!("expected initial acquire");
        };
        store
            .try_acquire_bundle(
                ShardId(2),
                "owner-b".to_owned(),
                "127.0.0.1:7234".to_owned(),
            )
            .await
            .unwrap();

        let leases = store.list_bundle_leases().await.unwrap();
        assert_eq!(leases.len(), 2);
        assert!(leases.iter().any(|lease| {
            lease.bundle_id == ShardId(1)
                && lease.owner_node_id.as_deref() == Some("owner-a")
                && lease.node_endpoint.as_deref() == Some("127.0.0.1:7233")
        }));

        let relinquished = store
            .relinquish_bundle(ShardId(1), "owner-a".to_owned(), epoch)
            .await
            .unwrap();
        let LeaseOutcome::Acquired {
            epoch: relinquished_epoch,
        } = relinquished
        else {
            panic!("expected relinquish to advance epoch");
        };
        assert!(relinquished_epoch.0 > epoch.0);

        let leases = store.list_bundle_leases().await.unwrap();
        let unowned = leases
            .iter()
            .find(|lease| lease.bundle_id == ShardId(1))
            .unwrap();
        assert_eq!(unowned.owner_node_id.as_deref(), Some(RELEASED_OWNER));
        assert!(unowned.is_free() && unowned.is_marked());
        assert_eq!(unowned.lease_until, FREE_SINCE);
        assert_eq!(unowned.node_endpoint, None);

        let reacquired = store
            .try_acquire_bundle(
                ShardId(1),
                "owner-c".to_owned(),
                "127.0.0.1:7235".to_owned(),
            )
            .await
            .unwrap();
        assert!(matches!(reacquired, LeaseOutcome::Acquired { .. }));
        let leases = store.list_bundle_leases().await.unwrap();
        assert!(leases.iter().any(|lease| {
            lease.bundle_id == ShardId(1)
                && lease.owner_node_id.as_deref() == Some("owner-c")
                && lease.node_endpoint.as_deref() == Some("127.0.0.1:7235")
        }));
    }

    #[tokio::test]
    async fn relinquish_rejects_stale_epoch_and_renew_updates_endpoint() {
        let store = InMemoryStore::default();
        let acquired = store
            .try_acquire_bundle(ShardId(7), "owner".to_owned(), "127.0.0.1:7233".to_owned())
            .await
            .unwrap();
        let LeaseOutcome::Acquired { epoch } = acquired else {
            panic!("expected acquire");
        };

        let stale = store
            .relinquish_bundle(ShardId(7), "owner".to_owned(), epoch.next())
            .await
            .unwrap();
        assert!(matches!(stale, LeaseOutcome::Rejected { .. }));

        let renewed = store
            .renew_bundle(
                ShardId(7),
                "owner".to_owned(),
                epoch,
                "127.0.0.1:9000".to_owned(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(renewed, LeaseOutcome::Renewed { epoch });
        let leases = store.list_bundle_leases().await.unwrap();
        assert!(leases.iter().any(|lease| {
            lease.bundle_id == ShardId(7)
                && lease.node_endpoint.as_deref() == Some("127.0.0.1:9000")
        }));
    }

    #[tokio::test]
    async fn control_repository_generation_and_budget_are_cas_protected() {
        let store = InMemoryStore::default();

        assert_eq!(
            store
                .advance_generation(GenerationCounter::ZERO)
                .await
                .unwrap(),
            GenerationAdvanceResult::Advanced(GenerationCounter(1))
        );
        assert_eq!(
            store
                .advance_generation(GenerationCounter::ZERO)
                .await
                .unwrap(),
            GenerationAdvanceResult::Conflict(GenerationCounter(1))
        );
    }

    pub(super) fn sample_state(run_key: RunKey) -> WorkflowState {
        WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key,
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("workflow".into()),
            run_id: RunId::new(),
            workflow_type: WorkflowType("wf".into()),
            task_queue: TaskQueueName("queue".into()),
            deployment: None,
            build_id: None,
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq(1),
            last_event_id: 0,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq(1),
            pending_workflow_task: Some(PendingWorkflowTask {
                original_scheduled_at: None,
                advice: Default::default(),
                task_type: tokeira_kernel::WorkflowTaskType::Normal,
                schedule_to_start_deadline: None,
                logical_seq: LogicalTaskSeq(1),
                scheduled_event_id: 1,
                scheduled_at: fixed_now(),
                started_event_id: None,
                started_at: None,
                attempt: 1,
                target_worker_deployment_version_changed: false,
                target_version_changed_enabled: false,
                target_revision_number: 0,
                target_deployment_version: None,
            }),
            previous_started_event_id: 0,
            workflow_task_attempt: 1,
            workflow_task_attempts_since_last_success: 0,
            workflow_task_build: None,
            workflow_task_redirect_counter: 0,
            last_workflow_task_problem: None,
            sticky: None,
            pause_info: None,
            cancel_requested: false,
            wft_stamp: 0,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            attempt: 1,
            first_execution_run_id: None,
            original_execution_run_id: None,
            reset_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            last_completion_result: None,
            activities: Default::default(),
            timers: Default::default(),
            children: Default::default(),
            closed_children_for_describe: None,
            pending_external_signals: Default::default(),
            pending_external_cancels: Default::default(),
            pending_updates: Default::default(),
            admitted_updates: Default::default(),
            history_admitted_updates: Default::default(),
            held_update_callbacks: Default::default(),
            completed_updates: Default::default(),
            pending_nexus_operations: Default::default(),
            versioning_info: None,
            worker_deployment_name: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            workflow_start_delay: None,
            priority: None,
            started_at: fixed_now(),
            first_run_started_at: None,
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: std::collections::BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        }
    }

    pub(super) fn start_transition(run_key: RunKey) -> Transition {
        Transition {
            expected_seq: TransitionSeq::ZERO,
            next_state: sample_state(run_key),
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: projection-accumulator, Property 1: no projection reads in commits
        // Ordinary commits never fetch an earlier projection image.
        #[test]
        fn projection_accumulator_commits_do_not_read_images(
            versions in prop::collection::vec(prop::option::of("[a-z]{1,4}"), 1..12),
            seed in prop::collection::vec("[ab]{0,8}", 0..12),
        ) {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                for bundle in [false, true] {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let mut transition = start_transition(run_key);
                transition.next_state.used_worker_deployment_versions = Some(seed.clone());
                for version in &versions {
                    transition.next_state.versioning_info = version.clone().map(|build_id| WorkflowVersioningInfo {
                        deployment_version: Some(WorkerDeploymentVersionRef {
                            deployment_name: "deployment".to_owned(),
                            build_id,
                        }),
                        ..Default::default()
                    });
                    let result = super::projection_accumulator_tests::commit(&store, transition.clone(), bundle, WriteFence::Unfenced).await.unwrap();
                    let CommitResult::Applied { new_state } = result else {
                        panic!("valid transition rejected: {result:?}");
                    };
                    transition.expected_seq = new_state.transition_seq;
                    prop_assert_eq!(store.load_run(run_key).await.unwrap(), LoadedRun::Existing(new_state.clone()));
                    transition.next_state = new_state;
                    transition.next_state.transition_seq.0 += 1;
                }
                prop_assert_eq!(store.inner.lock().await.projection_image_lookups.load(Ordering::Relaxed), 0);
                }
                Ok(())
            })?;
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: projection-accumulator, Property 5: extension compatibility
        // Snapshots retain absent/empty/value states and refuse malformed run payloads.
        #[test]
        fn projection_accumulator_snapshot_compatibility(
            versions in prop::option::of(prop::collection::vec("[ab]{0,6}", 0..16)),
        ) {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let mut state = sample_state(run_key);
                state.used_worker_deployment_versions = versions.clone();
                store.inner.lock().await.seed_snapshot_run(state.clone());
                let snapshot = store.snapshot().await.unwrap();
                let restored = InMemoryStore::from_snapshot(&snapshot).unwrap();
                assert_eq!(*restored.inner.lock().await.runs[&run_key], state);

                let doc = SnapshotDocV8Write::capture(&*store.inner.lock().await);
                let positional = postcard::to_allocvec(&(SNAPSHOT_V8, &doc)).unwrap();
                assert!(snapshot.starts_with(&positional));
                let mut broken_payload = postcard::to_allocvec(&versions.unwrap_or_default()).unwrap();
                broken_payload.push(0);
                let run_extension = encode_extension(crate::codec::WORKFLOW_STATE_EXTENSION_MAGIC, &[ExtensionSection {
                    tag: crate::codec::USED_WORKER_DEPLOYMENT_VERSIONS_SECTION,
                    payload: broken_payload,
                }]).unwrap();
                let mut broken = positional;
                broken.extend(framed_snapshot_extension(SNAPSHOT_EXTENSION_MAGIC, &[run_state_section(&[(run_key, run_extension)])]));
                assert!(matches!(InMemoryStore::from_snapshot(&broken), Err(SnapshotError::Extension(_))));
            });
        }
    }

    fn scheduled_events(first_event_id: i64, count: usize) -> Vec<HistoryEvent> {
        (0..count)
            .map(|offset| {
                let event_id = first_event_id + offset as i64;
                history_event(
                    event_id,
                    fixed_now(),
                    HistoryEventKind::WorkflowTaskScheduled {
                        logical_seq: LogicalTaskSeq(event_id as u64),
                        task_queue: TaskQueueName("queue".into()),
                        workflow_task_timeout: Duration::seconds(10),
                        attempt: 1,
                    },
                )
            })
            .collect()
    }

    // Feature: continue-as-new-advice, Property 1: History Size is a reference-model accumulator
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn history_size_is_a_reference_model_accumulator(
            batch_sizes in prop::collection::vec(0usize..4, 1..8),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async move {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let base = sample_state(run_key);
                let (_, fresh) = store.load_run_with_stats(run_key).await.expect("load");
                prop_assert_eq!(fresh.history_size_bytes, 0);

                let mut expected = 0i64;
                let mut previous = 0i64;
                let mut next_event_id = 1i64;
                let mut expected_seq = TransitionSeq::ZERO;
                let last_index = batch_sizes.len() - 1;
                for (index, batch) in batch_sizes.iter().enumerate() {
                    let events = scheduled_events(next_event_id, *batch);
                    next_event_id += *batch as i64;
                    let mut state = base.clone();
                    state.transition_seq = expected_seq.next();
                    state.last_event_id = next_event_id - 1;
                    if index == last_index {
                        state.status = ExecutionStatus::Completed;
                        state.closed_at = Some(fixed_now());
                        state.pending_workflow_task = None;
                    }
                    if !events.is_empty() {
                        expected += crate::codec::history_batch_encoded_len(&events)
                            .expect("batch size");
                    }
                    let principals = vec![None; events.len()];
                    let result = store
                        .commit_transition(
                            run_key,
                            Transition {
                                expected_seq,
                                next_state: state,
                                history_events: events.into(),
                                event_principals: principals.into(),
                                request_dedupe_ops: Default::default(),
                                activity_ops: Default::default(),
                                timer_ops: Default::default(),
                                dispatch_ops: Default::default(),
                                events_numbered_at_close: 0,
                                workflow_task_heartbeat_timed_out: false,
                                growth_limits: None, current_run_seen: None,
                            },
                            WriteFence::Unfenced,
                        )
                        .await
                        .expect("commit");
                    let applied = matches!(result, CommitResult::Applied { .. });
                    prop_assert!(applied);
                    expected_seq = expected_seq.next();

                    let (_, stats) = store.load_run_with_stats(run_key).await.expect("load");
                    prop_assert_eq!(stats.history_size_bytes, expected);
                    prop_assert!(stats.history_size_bytes >= previous);
                    previous = stats.history_size_bytes;
                    let projected = store
                        .inner
                        .lock()
                        .await
                        .latest_projection(run_key)
                        .map(|record| record.context.history_size_bytes);
                    prop_assert_eq!(projected, Some(expected));
                }

                let bundle = tokeira_types::execution_home_bundle(
                    base.namespace_id.0.as_bytes(),
                    base.workflow_id.0.as_bytes(),
                    1,
                );
                let deleted = store
                    .delete_run_for_bundle(
                        run_key,
                        bundle,
                        DeleteRunRequest {
                            expected_seq,
                            deleted_at: fixed_now(),
                        },
                        WriteFence::Unfenced,
                    )
                    .await
                    .expect("delete");
                let DeleteRunResult::Deleted { tombstone } = deleted else {
                    return Err(TestCaseError::fail(format!("delete failed: {deleted:?}")));
                };
                prop_assert_eq!(tombstone.context.history_size_bytes, expected);
                let (absent, stats) = store.load_run_with_stats(run_key).await.expect("load");
                prop_assert!(matches!(absent, LoadedRun::Absent));
                prop_assert_eq!(stats.history_size_bytes, 0);
                Ok(())
            })?;
        }
    }

    fn image_keys(page: &ProjectionPage) -> Vec<(RunKey, TransitionSeq)> {
        page.images
            .iter()
            .map(|record| (record.run_key, record.transition_seq))
            .collect()
    }

    fn image_key(run_key: RunKey, transition_seq: u64) -> ProjectionImageKey {
        ProjectionImageKey {
            run_key,
            transition_seq: TransitionSeq(transition_seq),
        }
    }

    async fn commit_second_transition(store: &InMemoryStore, run_key: RunKey) {
        let LoadedRun::Existing(mut state) = store.load_run(run_key).await.unwrap() else {
            panic!("the run exists");
        };
        state.transition_seq = state.transition_seq.next();
        store
            .commit_transition(
                run_key,
                Transition {
                    expected_seq: TransitionSeq(1),
                    next_state: state,
                    history_events: Default::default(),
                    event_principals: Default::default(),
                    request_dedupe_ops: Default::default(),
                    activity_ops: Default::default(),
                    timer_ops: Default::default(),
                    dispatch_ops: Default::default(),
                    events_numbered_at_close: 0,
                    workflow_task_heartbeat_timed_out: false,
                    growth_limits: None,
                    current_run_seen: None,
                },
                WriteFence::Unfenced,
            )
            .await
            .unwrap();
    }

    // `projection-passes` criterion 2.1: a partition's images are read in DSQL's key
    // order, whatever order they were committed in, before and after a snapshot.
    #[tokio::test]
    async fn projection_pages_follow_key_order_across_snapshot_restore() {
        let store = InMemoryStore::default();
        let run_b = RunKey(uuid::Uuid::from_u128(17));
        let other_partition = RunKey(uuid::Uuid::from_u128(2));
        let run_a = RunKey(uuid::Uuid::from_u128(1));
        for run_key in [run_b, other_partition, run_a] {
            store
                .commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced)
                .await
                .unwrap();
        }
        commit_second_transition(&store, run_a).await;

        let whole = store.read_page(1, 1, None, 10).await.unwrap();
        assert_eq!(
            image_keys(&whole),
            vec![
                (run_a, TransitionSeq(1)),
                (run_a, TransitionSeq(2)),
                (run_b, TransitionSeq(1)),
            ]
        );
        assert_eq!(whole.oldest_written_at, None);
        let first = store.read_page(1, 1, None, 2).await.unwrap();
        let rest = store
            .read_page(1, 1, Some(first.images[1].key()), 2)
            .await
            .unwrap();
        assert_eq!(image_keys(&first), image_keys(&whole)[..2]);
        assert_eq!(image_keys(&rest), image_keys(&whole)[2..]);
        assert!(
            store
                .read_page(1, 1, None, 0)
                .await
                .unwrap()
                .images
                .is_empty()
        );

        let restored = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
        assert_eq!(restored.read_page(1, 1, None, 10).await.unwrap(), whole);
        assert_eq!(
            restored
                .inner
                .lock()
                .await
                .latest_projection(run_a)
                .map(|record| record.transition_seq),
            Some(TransitionSeq(2))
        );
    }

    // `projection-passes` criterion 3.5: snapshots carry the log as a list, and any
    // order of that list restores the same log.
    #[tokio::test]
    async fn a_snapshot_log_restores_in_any_order() {
        let store = InMemoryStore::default();
        let run_keys = [17, 1, 33].map(|key| RunKey(uuid::Uuid::from_u128(key)));
        for run_key in run_keys {
            store
                .commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced)
                .await
                .unwrap();
            commit_second_transition(&store, run_key).await;
        }
        let state = store.inner.lock().await;
        let mut doc = SnapshotDocV9::capture(&state);
        doc.projection_log.reverse();
        let restored = doc.into_state();

        assert_eq!(restored.projection_log, state.projection_log);
        assert_eq!(
            restored.latest_projection_keys,
            state.latest_projection_keys
        );
    }

    // `projection-passes` criteria 2.3 and 2.4: a delete removes exactly the named
    // images, a key already gone deletes nothing, and the latest image of a run whose
    // stored state is unseeded stays until the run is ready.
    #[tokio::test]
    async fn deleting_images_keeps_only_an_unseeded_runs_latest_image() {
        let store = InMemoryStore::default();
        let ready = RunKey(uuid::Uuid::from_u128(1));
        let unseeded = RunKey(uuid::Uuid::from_u128(17));
        let untouched = RunKey(uuid::Uuid::from_u128(33));
        for run_key in [ready, unseeded, untouched] {
            store
                .commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced)
                .await
                .unwrap();
            commit_second_transition(&store, run_key).await;
        }
        store
            .inner
            .lock()
            .await
            .runs
            .get_mut(&unseeded)
            .unwrap()
            .used_worker_deployment_versions = None;
        let named = [
            image_key(ready, 1),
            image_key(ready, 2),
            image_key(unseeded, 1),
            image_key(unseeded, 2),
        ];

        assert_eq!(store.delete_images(1, 1, &named).await.unwrap(), 3);
        assert_eq!(store.delete_images(1, 1, &named).await.unwrap(), 0);
        assert_eq!(
            image_keys(&store.read_page(1, 1, None, 10).await.unwrap()),
            vec![
                (unseeded, TransitionSeq(2)),
                (untouched, TransitionSeq(1)),
                (untouched, TransitionSeq(2)),
            ]
        );
        {
            let inner = store.inner.lock().await;
            assert_eq!(inner.latest_image(ready), None);
            assert_eq!(
                inner
                    .latest_image(unseeded)
                    .map(|record| record.transition_seq),
                Some(TransitionSeq(2))
            );
        }
        let LoadedRun::Existing(loaded) = store.load_run(unseeded).await.unwrap() else {
            panic!("the unseeded run exists");
        };
        assert!(loaded.used_worker_deployment_versions.is_some());

        store
            .inner
            .lock()
            .await
            .runs
            .get_mut(&unseeded)
            .unwrap()
            .used_worker_deployment_versions = Some(Vec::new());
        assert_eq!(
            store
                .delete_images(1, 1, &[image_key(unseeded, 2), image_key(untouched, 1)])
                .await
                .unwrap(),
            2
        );
        let inner = store.inner.lock().await;
        assert_eq!(inner.latest_image(unseeded), None);
        assert_eq!(
            inner
                .latest_image(untouched)
                .map(|record| record.transition_seq),
            Some(TransitionSeq(2))
        );
    }

    /// Commit the run's next transition, carrying `versions` as its accumulator.
    async fn commit_with_versions(store: &InMemoryStore, run_key: RunKey, versions: Vec<String>) {
        let mut transition = start_transition(run_key);
        if let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() {
            transition.expected_seq = state.transition_seq;
            transition.next_state = state;
            transition.next_state.transition_seq = transition.expected_seq.next();
        }
        transition.next_state.used_worker_deployment_versions = Some(versions);
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // Feature: projection-passes, Property 2: Deleting is safe
        // Whatever images a projector asks the store to delete, every unseeded run
        // keeps its latest image, and its next load seeds that image's list.
        #[test]
        fn prop_deletes_keep_every_unseeded_runs_seed(
            runs in prop::collection::vec(
                (1u64..=3, prop::collection::vec("[a-c]", 0..4), any::<bool>()),
                1..6,
            ),
            rounds in prop::collection::vec(prop::collection::vec(any::<prop::sample::Index>(), 0..8), 1..4),
        ) {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let store = InMemoryStore::default();
                let mut expected = Vec::new();
                let mut keys = Vec::new();
                for (index, (transitions, versions, unseeded)) in runs.iter().enumerate() {
                    // Run keys ending in 1 put every run in partition 1.
                    let run_key = RunKey(uuid::Uuid::from_u128(index as u128 * 16 + 1));
                    for transition_seq in 1..=*transitions {
                        let seen = versions.len().min(transition_seq as usize);
                        commit_with_versions(&store, run_key, versions[..seen].to_vec()).await;
                        keys.push(image_key(run_key, transition_seq));
                    }
                    let seen = versions.len().min(*transitions as usize);
                    expected.push((run_key, *transitions, versions[..seen].to_vec(), *unseeded));
                }
                // Runs restored from a snapshot an earlier release wrote are unseeded.
                let store = InMemoryStore::from_snapshot(&store.snapshot().await.unwrap()).unwrap();
                for (run_key, _, _, unseeded) in &expected {
                    if *unseeded {
                        store.inner.lock().await.runs.get_mut(run_key).unwrap()
                            .used_worker_deployment_versions = None;
                    }
                }
                for round in &rounds {
                    let named = round.iter().map(|index| *index.get(&keys)).collect::<Vec<_>>();
                    store.delete_images(1, 1, &named).await.unwrap();
                    for (run_key, transitions, versions, unseeded) in &expected {
                        if !*unseeded {
                            continue;
                        }
                        let latest = store.inner.lock().await.latest_image(*run_key)
                            .map(|record| record.transition_seq);
                        prop_assert_eq!(latest, Some(TransitionSeq(*transitions)));
                        let LoadedRun::Existing(loaded) = store.load_run(*run_key).await.unwrap() else {
                            return Err(TestCaseError::fail("the run exists"));
                        };
                        prop_assert_eq!(loaded.used_worker_deployment_versions.as_ref(), Some(versions));
                    }
                }
                Ok(())
            })?;
        }
    }

    // Deleting a run's latest image leaves its newest remaining image as the latest.
    #[tokio::test]
    async fn deleting_a_latest_image_points_at_the_newest_left() {
        let store = InMemoryStore::default();
        let run_key = RunKey(uuid::Uuid::from_u128(1));
        store
            .commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced)
            .await
            .unwrap();
        commit_second_transition(&store, run_key).await;

        assert_eq!(
            store
                .delete_images(1, 1, &[image_key(run_key, 2)])
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            store
                .inner
                .lock()
                .await
                .latest_image(run_key)
                .map(|record| record.transition_seq),
            Some(TransitionSeq(1))
        );
        assert_eq!(
            store
                .delete_images(2, 1, &[image_key(run_key, 1)])
                .await
                .unwrap(),
            0,
            "a key names its partition"
        );
    }

    #[tokio::test]
    async fn attributed_history_commits_and_reads_as_one_aligned_batch() {
        // Feature: authorization-foundation, Property 5: the in-memory backend
        // mirrors DSQL's atomic event/sidecar pairing (Requirement 7.7).
        let store = InMemoryStore::default();
        let run_key = RunKey::new();
        let principal = EventPrincipal {
            principal_type: "jwt".into(),
            name: "operator".into(),
        };
        let mut transition = start_transition(run_key);
        transition.history_events.push(HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: 1,
            happened_at: fixed_now(),
            kind: HistoryEventKind::WorkflowTaskScheduled {
                logical_seq: LogicalTaskSeq(1),
                task_queue: TaskQueueName("queue".into()),
                workflow_task_timeout: Duration::seconds(10),
                attempt: 1,
            },
        });
        transition.event_principals.push(Some(principal.clone()));

        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .expect("commit attributed event");
        let attributed = store
            .read_attributed_history(run_key, 0, 10)
            .await
            .expect("read attributed event");

        assert_eq!(attributed.len(), 1);
        assert_eq!(attributed[0].principal, Some(principal));
        assert_eq!(attributed[0].event.event_id, 1);
    }

    #[test]
    fn pending_move_projects_like_a_pin_until_consumed() {
        let mut state = sample_state(RunKey::new());
        let target = WorkerDeploymentVersionRef {
            deployment_name: "next".into(),
            build_id: "v2".into(),
        };
        state.set_versioning_override(Some(VersioningOverride::Pinned {
            version: target.clone(),
        }));
        let pinned = prepare_workflow_projection(&state, 0).unwrap();
        state.set_versioning_override(Some(VersioningOverride::OneTime {
            target: target.clone(),
        }));
        let pending = prepare_workflow_projection(&state, 0).unwrap();
        assert_eq!(pending.search_attributes, pinned.search_attributes);
        state.apply_wft_versioning(
            tokeira_kernel::VersioningBehavior::AutoUpgrade,
            Some(target),
            Some("next".into()),
        );
        let consumed = prepare_workflow_projection(&state, 0).unwrap();
        assert_eq!(
            consumed
                .search_attributes
                .0
                .get("TemporalWorkflowVersioningBehavior"),
            Some(&SearchAttrValue::Keyword("AutoUpgrade".into()))
        );
        assert!(!consumed.search_attributes.0.contains_key("BuildIds"));
    }

    #[test]
    fn unversioned_options_name_is_visible_with_or_without_an_inherited_build() {
        // Pin the projection rule directly on state, without the completion's unversioned marker.
        let mut state = sample_state(RunKey::new());
        state.apply_wft_versioning(
            tokeira_kernel::VersioningBehavior::Unspecified,
            None,
            Some("orders".into()),
        );
        assert!(state.versioning_info.is_none());
        let attributes = prepare_workflow_projection(&state, 0)
            .unwrap()
            .search_attributes;
        assert_eq!(
            attributes.0.get("TemporalWorkerDeployment"),
            Some(&SearchAttrValue::Keyword("orders".into()))
        );
        assert!(!attributes.0.contains_key("TemporalWorkerDeploymentVersion"));
        assert!(
            !attributes
                .0
                .contains_key("TemporalWorkflowVersioningBehavior")
        );

        state.inherited_build_id = Some(tokeira_types::BuildId("parent".into()));
        assert_eq!(
            prepare_workflow_projection(&state, 0)
                .unwrap()
                .search_attributes,
            attributes
        );
    }

    proptest! {
        // Feature: temporal-v1.32-compatibility, Property 18
        // A close without task success preserves the last problem, while a fresh run starts clear.
        #[test]
        fn reported_problems_follow_the_run_through_close(attempts in 5u32..=u32::MAX, timeout in any::<bool>()) {
            let mut state = sample_state(RunKey::new());
            let (problem, category, cause) = if timeout {
                (tokeira_kernel::WorkflowTaskProblem::TimedOutStartToClose,
                 "category=WorkflowTaskTimedOut", "cause=WorkflowTaskTimedOutCauseStartToClose")
            } else {
                (tokeira_kernel::WorkflowTaskProblem::Failed(tokeira_kernel::WorkflowTaskFailedCause::ResetWorkflow),
                 "category=WorkflowTaskFailed", "cause=WorkflowTaskFailedCauseResetWorkflow")
            };
            let listed = |state: &WorkflowState| prepare_workflow_projection(state, 0)
                .unwrap().search_attributes.0.remove("TemporalReportedProblems");
            state.last_workflow_task_problem = Some(problem);
            state.workflow_task_attempts_since_last_success = 4;
            prop_assert_eq!(listed(&state), None);
            state.workflow_task_attempts_since_last_success = attempts;
            let pair = Some(SearchAttrValue::KeywordList(vec![category.into(), cause.into()]));
            prop_assert_eq!(listed(&state), pair.clone());
            state.status = ExecutionStatus::Terminated;
            state.closed_at = Some(state.started_at);
            prop_assert_eq!(listed(&state), pair);
            prop_assert!(!state.search_attributes.0.contains_key("TemporalReportedProblems"));
            let deleted = crate::deleted_workflow_projection_context(&state, state.started_at, 0).unwrap();
            prop_assert!(!deleted.search_attributes.0.contains_key("TemporalReportedProblems"));
            prop_assert_eq!(listed(&sample_state(RunKey::new())), None);
        }
    }

    #[test]
    fn projection_derives_pinned_worker_deployment_search_attributes() {
        let run_key = RunKey::new();
        let mut state = sample_state(run_key);
        state.versioning_info = Some(WorkflowVersioningInfo {
            versioning_override: Some(VersioningOverride::Pinned {
                version: WorkerDeploymentVersionRef {
                    deployment_name: "deployment".to_owned(),
                    build_id: "build-id".to_owned(),
                },
            }),
            ..WorkflowVersioningInfo::default()
        });

        let projection = prepare_workflow_projection(&state, 0).unwrap();
        assert_eq!(
            projection
                .search_attributes
                .0
                .get("TemporalWorkflowVersioningBehavior"),
            Some(&SearchAttrValue::Keyword("Pinned".to_owned()))
        );
        assert_eq!(
            projection
                .search_attributes
                .0
                .get("TemporalWorkerDeployment"),
            Some(&SearchAttrValue::Keyword("deployment".to_owned()))
        );
        assert_eq!(
            projection
                .search_attributes
                .0
                .get("TemporalWorkerDeploymentVersion"),
            Some(&SearchAttrValue::Keyword("deployment:build-id".to_owned()))
        );
        assert_eq!(
            projection.search_attributes.0.get("BuildIds"),
            Some(&SearchAttrValue::KeywordList(vec![
                "pinned:deployment:build-id".to_owned()
            ]))
        );
        assert!(
            !projection
                .search_attributes
                .0
                .contains_key("TemporalUsedWorkerDeploymentVersions"),
            "a pinned override adds nothing to the used-versions list"
        );
        assert!(
            !state
                .search_attributes
                .0
                .contains_key("TemporalWorkflowVersioningBehavior"),
            "server-managed visibility attributes must not mutate authoritative history state"
        );
    }

    // The image copies the run's used-versions list and leaves the attribute out
    // while the list is empty, whatever the stored deployment version says
    // (`used-deployment-versions` criterion 2.5).
    #[test]
    fn projection_copies_the_used_versions_list() {
        let run_key = RunKey::new();
        let mut state = sample_state(run_key);
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: tokeira_kernel::VersioningBehavior::AutoUpgrade,
            deployment_version: Some(WorkerDeploymentVersionRef {
                deployment_name: "deployment".to_owned(),
                build_id: "stored".to_owned(),
            }),
            ..WorkflowVersioningInfo::default()
        });
        let listed = |state: &WorkflowState| {
            prepare_workflow_projection(state, 0)
                .unwrap()
                .search_attributes
                .0
                .get("TemporalUsedWorkerDeploymentVersions")
                .cloned()
        };

        assert_eq!(listed(&state), None);
        state.used_worker_deployment_versions = Some(vec![
            "deployment:build-1".to_owned(),
            "deployment:build-2".to_owned(),
        ]);
        assert_eq!(
            listed(&state),
            Some(SearchAttrValue::KeywordList(vec![
                "deployment:build-1".to_owned(),
                "deployment:build-2".to_owned(),
            ]))
        );
        state.used_worker_deployment_versions = None;
        assert!(prepare_workflow_projection(&state, 0).is_err());
    }

    // The completion-callback sweep query must surface BOTH `Scheduled` (first delivery
    // lost to a crash) and `BackingOff` (awaiting retry) callbacks, and never a terminal
    // one — so the scanner index is fully rebuilt on shard takeover.
    #[tokio::test]
    async fn list_pending_completion_callbacks_includes_scheduled_and_backing_off() {
        use tokeira_kernel::{CallbackSpec, CallbackState, CallbackTrigger, CompletionCallback};
        let store = InMemoryStore::with_shard_count(1);
        let run_key = RunKey::new();
        let callback = |state: CallbackState| CompletionCallback {
            spec: CallbackSpec::Nexus {
                url: "temporal://system".into(),
                header: BTreeMap::new(),
            },
            links: Vec::new(),
            trigger: CallbackTrigger::WorkflowClosed,
            registration_time: None,
            state,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        };
        let mut transition = start_transition(run_key);
        transition.next_state.status = ExecutionStatus::Completed;
        transition.next_state.closed_at = Some(fixed_now());
        transition.next_state.pending_workflow_task = None;
        transition.next_state.completion_callbacks = vec![
            callback(CallbackState::Scheduled),
            callback(CallbackState::BackingOff),
            callback(CallbackState::Succeeded),
        ];
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();

        // The closed run is still a recovery candidate because it has callbacks
        // awaiting delivery, and its entries name exactly those callbacks.
        let page = store
            .list_recovery_candidates_for_shard(ShardId(0), None, 100)
            .await
            .unwrap();
        let state = page
            .states
            .iter()
            .find(|state| state.run_key == run_key)
            .expect("a closed run with pending callbacks is a candidate");
        let indices: BTreeSet<usize> = crate::recovery_entries(state)
            .completion_callbacks
            .iter()
            .map(|entry| entry.callback_index)
            .collect();
        assert_eq!(
            indices,
            BTreeSet::from([0, 1]),
            "Scheduled + BackingOff are pending; Succeeded is terminal"
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // Feature: recovery-index, Property 2: Paging returns every Candidate exactly once, in order
        #[test]
        fn property_candidate_paging_returns_every_candidate_once_in_order(
            runs in proptest::collection::vec(any::<bool>(), 0..16),
            limit in 1usize..6,
        ) {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let shard_count = 2;
                let store = InMemoryStore::with_shard_count(shard_count);
                let mut expected = Vec::new();
                for (index, needs_work) in runs.into_iter().enumerate() {
                    let run_key = RunKey::new();
                    let mut transition = start_transition(run_key);
                    transition.next_state.workflow_id = WorkflowId(format!("wf-{index}"));
                    if !needs_work {
                        transition.next_state.pending_workflow_task = None;
                    }
                    let home = tokeira_types::execution_home_bundle(
                        transition.next_state.namespace_id.0.as_bytes(),
                        transition.next_state.workflow_id.0.as_bytes(),
                        shard_count,
                    );
                    store
                        .commit_transition(run_key, transition, WriteFence::Unfenced)
                        .await
                        .unwrap();
                    if needs_work && home == ShardId(0) {
                        expected.push(run_key);
                    }
                }
                expected.sort();

                let mut listed = Vec::new();
                let mut cursor = None;
                loop {
                    let page = store
                        .list_recovery_candidates_for_shard(ShardId(0), cursor.as_ref(), limit)
                        .await
                        .unwrap();
                    prop_assert!(page.states.len() <= limit);
                    listed.extend(page.states.iter().map(|state| state.run_key));
                    match page.next {
                        Some(next) => cursor = Some(next),
                        None => break,
                    }
                }
                prop_assert_eq!(listed, expected);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }

        // Feature: recovery-index, Property 4: The stored flag matches the committed state
        #[test]
        fn property_a_run_is_listed_exactly_when_its_committed_state_needs_recovery(
            flags in proptest::collection::vec(any::<bool>(), 1..6),
        ) {
            let runtime = tokio::runtime::Runtime::new().unwrap();
            runtime.block_on(async {
                let store = InMemoryStore::with_shard_count(1);
                let run_key = RunKey::new();
                let base = sample_state(run_key);
                for (index, needs_work) in flags.into_iter().enumerate() {
                    let mut state = base.clone();
                    state.transition_seq = TransitionSeq(index as u64 + 1);
                    if !needs_work {
                        state.pending_workflow_task = None;
                    }
                    let mut transition = start_transition(run_key);
                    transition.expected_seq = TransitionSeq(index as u64);
                    transition.next_state = state.clone();
                    let result = store
                        .commit_transition(run_key, transition, WriteFence::Unfenced)
                        .await
                        .unwrap();
                    let applied = matches!(result, CommitResult::Applied { .. });
                    prop_assert!(applied);

                    let page = store
                        .list_recovery_candidates_for_shard(ShardId(0), None, 10)
                        .await
                        .unwrap();
                    let listed = page.states.iter().any(|listed| listed.run_key == run_key);
                    prop_assert_eq!(listed, recovery_needed(&state));
                }
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    pub(super) fn activity_state(activity_id: &str) -> tokeira_kernel::ActivityState {
        tokeira_kernel::ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: activity_id.into(),
            activity_type: "activity-type".into(),
            schedule_event_id: 7,
            task_queue: TaskQueueName("activity-q".into()),
            deployment: None,
            build_id: None,
            retired_input: Default::default(),
            retired_header: Default::default(),
            last_failure: None,
            heartbeat_details: None,
            attempt: 2,
            retry_policy: None,
            schedule_to_close_timeout: Some(Duration::seconds(30)),
            schedule_to_start_timeout: Some(Duration::seconds(10)),
            start_to_close_timeout: Some(Duration::seconds(20)),
            heartbeat_timeout: Some(Duration::seconds(5)),
            scheduled_at: fixed_now(),
            kept_retry_expiration: None,
            current_attempt_scheduled_at: Some(fixed_now()),
            started_at: None,
            started_event_id: None,
            pause_info: None,
            stamp: 0,
            priority: None,
            last_heartbeat_at: None,
        }
    }

    /// Commit one dispatch row for `activity-1` at `dispatch_at`, returning
    /// the run key and its queue.
    async fn seed_dispatch_row(
        store: &InMemoryStore,
        dispatch_at: OffsetDateTime,
        attempt: u32,
        stamp: u64,
    ) -> (RunKey, QueueKey) {
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        let queue = QueueKey {
            namespace_id: transition.next_state.namespace_id,
            task_queue: TaskQueueName("activity-q".into()),
            task_kind: TaskKind::Activity,
            deployment: None,
            build_id: None,
        };
        let mut activity = activity_state("activity-1");
        activity.attempt = attempt;
        activity.stamp = stamp;
        activity.current_attempt_scheduled_at = Some(dispatch_at);
        transition
            .activity_ops
            .push(ActivityOp::Upsert(activity.clone()));
        transition
            .next_state
            .activities
            .insert(activity.activity_id.clone(), activity);
        transition
            .dispatch_ops
            .push(DispatchOp::EnqueueActivityTask {
                queue: queue.clone(),
                activity_id: "activity-1".to_owned(),
                schedule_event_id: 7,
                attempt,
                dispatch_revision: 4,
                stamp,
                dispatch_at,
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                heartbeat_timeout: None,
                priority: None,
            });
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        (run_key, queue)
    }

    /// A cursor resumes the due-timer listing strictly after the row it
    /// names, in `(fire_at, run_key, timer_id)` order, even once that row is
    /// gone.
    #[tokio::test]
    async fn due_timer_listing_resumes_after_its_cursor() {
        let store = InMemoryStore::default();
        for (index, offset) in [0, 5, 0].into_iter().enumerate() {
            let run_key = RunKey::new();
            let mut transition = start_transition(run_key);
            let timer = timer_state(
                &format!("timer-{index}"),
                fixed_now() + Duration::seconds(offset),
            );
            transition.timer_ops.push(TimerOp::Upsert(timer.clone()));
            transition
                .next_state
                .timers
                .insert(timer.timer_id.clone(), timer);
            store
                .commit_transition(run_key, transition, WriteFence::Unfenced)
                .await
                .unwrap();
        }
        let due_at = fixed_now() + Duration::seconds(10);

        let all = store
            .list_due_timers_for_shard(ShardId(0), due_at, None, 10)
            .await
            .unwrap()
            .found;
        let key = |timer: &DueTimer| (timer.fire_at, timer.run_key, timer.timer_id.clone());
        assert_eq!(all.len(), 3);
        assert!(all.windows(2).all(|pair| key(&pair[0]) < key(&pair[1])));

        let mut paged = Vec::new();
        let mut after: Option<DueTimer> = None;
        loop {
            let page = store
                .list_due_timers_for_shard(ShardId(0), due_at, after.as_ref(), 1)
                .await
                .unwrap();
            let Some(row) = page.found.into_iter().next() else {
                break;
            };
            paged.push(row.clone());
            after = Some(row);
        }
        assert_eq!(paged, all);

        assert!(
            store
                .delete_due_timer_if_matches(&all[0], StaleTimer::RunClosed)
                .await
                .unwrap()
        );
        let rest = store
            .list_due_timers_for_shard(ShardId(0), due_at, Some(&all[0]), 10)
            .await
            .unwrap();
        assert_eq!(rest.found, all[1..]);
    }

    /// A cursor resumes the due activity-dispatch listing strictly after the
    /// row it names, even once that row is pruned.
    #[tokio::test]
    async fn due_activity_dispatch_listing_resumes_after_its_cursor() {
        let store = InMemoryStore::default();
        for offset in [0, 5, 0] {
            seed_dispatch_row(&store, fixed_now() + Duration::seconds(offset), 1, 0).await;
        }
        let due_at = fixed_now() + Duration::seconds(10);

        let all = store
            .list_due_dispatchable_activity_tasks_for_shard(ShardId(0), due_at, None, 10)
            .await
            .unwrap();
        assert_eq!(all.len(), 3);
        assert!(
            all.windows(2)
                .all(|pair| pair[0].dispatch_at <= pair[1].dispatch_at)
        );

        let mut paged = Vec::new();
        let mut after: Option<DueActivityDispatch> = None;
        loop {
            let page = store
                .list_due_dispatchable_activity_tasks_for_shard(
                    ShardId(0),
                    due_at,
                    after.as_ref(),
                    1,
                )
                .await
                .unwrap();
            let Some(row) = page.into_iter().next() else {
                break;
            };
            paged.push(row.clone());
            after = Some(row);
        }
        assert_eq!(paged, all);

        assert!(
            store
                .delete_activity_dispatch_if_matches(&all[0].identity())
                .await
                .unwrap()
        );
        let rest = store
            .list_due_dispatchable_activity_tasks_for_shard(ShardId(0), due_at, Some(&all[0]), 10)
            .await
            .unwrap();
        assert_eq!(rest, all[1..]);
    }

    #[tokio::test]
    async fn activity_dispatch_due_queries_respect_eligibility_time() {
        let store = InMemoryStore::default();
        let dispatch_at = fixed_now() + Duration::seconds(60);
        let (run_key, queue) = seed_dispatch_row(&store, dispatch_at, 2, 5).await;

        // Before eligibility: durable (inspection view) but not deliverable.
        assert!(
            store
                .list_due_dispatchable_activity_tasks(&queue, fixed_now(), 10)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(
            store
                .list_due_dispatchable_activity_tasks_for_shard(ShardId(0), fixed_now(), None, 10)
                .await
                .unwrap()
                .is_empty()
        );

        // At/after eligibility both due views return the row with its
        // identity fields intact.
        let due = store
            .list_due_dispatchable_activity_tasks(&queue, dispatch_at, 10)
            .await
            .unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].run_key, run_key);
        assert_eq!(due[0].attempt, 2);
        assert_eq!(due[0].stamp, 5);
        assert_eq!(due[0].dispatch_revision, 0);
        let due_for_shard = store
            .list_due_dispatchable_activity_tasks_for_shard(ShardId(0), dispatch_at, None, 10)
            .await
            .unwrap();
        assert_eq!(due_for_shard.len(), 1);
        assert_eq!(due_for_shard[0].dispatch_at, dispatch_at);
        assert_eq!(due_for_shard[0].task.run_key, run_key);
    }

    #[tokio::test]
    async fn activity_upsert_reanchors_dispatch_eligibility() {
        let store = InMemoryStore::default();
        let first_due = fixed_now() + Duration::seconds(10);
        let (run_key, queue) = seed_dispatch_row(&store, first_due, 2, 5).await;

        // An options/retry update re-anchors the row's eligibility from the
        // authoritative attempt schedule (and keeps stamp/attempt in step).
        let later_due = fixed_now() + Duration::seconds(120);
        let mut updated = activity_state("activity-1");
        updated.attempt = 2;
        updated.stamp = 6;
        updated.current_attempt_scheduled_at = Some(later_due);
        let mut update = start_transition(run_key);
        update.expected_seq = TransitionSeq(1);
        update.next_state.transition_seq = TransitionSeq(2);
        update.next_state.namespace_id = queue.namespace_id;
        update
            .next_state
            .activities
            .insert(updated.activity_id.clone(), updated.clone());
        update.activity_ops.push(ActivityOp::Upsert(updated));
        store
            .commit_transition(run_key, update, WriteFence::Unfenced)
            .await
            .unwrap();

        assert!(
            store
                .list_due_dispatchable_activity_tasks(&queue, first_due, 10)
                .await
                .unwrap()
                .is_empty(),
            "the old eligibility time no longer surfaces the row"
        );
        let due = store
            .list_due_dispatchable_activity_tasks(&queue, later_due, 10)
            .await
            .unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].stamp, 6, "the row's stamp follows the update");
    }

    #[tokio::test]
    async fn conditional_dispatch_delete_matches_exact_row_version_only() {
        let store = InMemoryStore::default();
        let first_due = fixed_now() + Duration::seconds(5);
        let (run_key, queue) = seed_dispatch_row(&store, first_due, 2, 5).await;
        let observed = store
            .list_due_dispatchable_activity_tasks_for_shard(ShardId(0), first_due, None, 10)
            .await
            .unwrap()
            .remove(0)
            .identity();

        // A concurrent retry replaces the row (new attempt/stamp/eligibility)
        // through the same enqueue upsert path.
        let replaced_due = fixed_now() + Duration::seconds(30);
        let mut replace = start_transition(run_key);
        replace.expected_seq = TransitionSeq(1);
        replace.next_state.transition_seq = TransitionSeq(2);
        replace.next_state.namespace_id = queue.namespace_id;
        let mut next_attempt = activity_state("activity-1");
        next_attempt.attempt = 3;
        next_attempt.stamp = 6;
        next_attempt.current_attempt_scheduled_at = Some(replaced_due);
        replace
            .next_state
            .activities
            .insert(next_attempt.activity_id.clone(), next_attempt.clone());
        replace.activity_ops.push(ActivityOp::Upsert(next_attempt));
        replace.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
            queue: queue.clone(),
            activity_id: "activity-1".to_owned(),
            schedule_event_id: 7,
            attempt: 3,
            dispatch_revision: 4,
            stamp: 6,
            dispatch_at: replaced_due,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            priority: None,
        });
        store
            .commit_transition(run_key, replace, WriteFence::Unfenced)
            .await
            .unwrap();

        // Stale cleanup with the OLD observed version must not remove the
        // replacement row.
        assert!(
            !store
                .delete_activity_dispatch_if_matches(&observed)
                .await
                .unwrap(),
            "a superseded observation deletes nothing"
        );
        let current = store
            .list_due_dispatchable_activity_tasks_for_shard(ShardId(0), replaced_due, None, 10)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(current.task.attempt, 3);

        // The exact current version deletes exactly once.
        let current_identity = current.identity();
        assert!(
            store
                .delete_activity_dispatch_if_matches(&current_identity)
                .await
                .unwrap()
        );
        assert!(
            !store
                .delete_activity_dispatch_if_matches(&current_identity)
                .await
                .unwrap(),
            "a second conditional delete finds nothing"
        );
        assert!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn started_activity_upsert_removes_dispatch_entry() {
        let store = InMemoryStore::default();
        let (run_key, queue) = seed_dispatch_row(&store, fixed_now(), 1, 0).await;
        assert_eq!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
            panic!("seeded run")
        };
        let mut transition = super::projection_accumulator_tests::following(&state);
        let activity = transition
            .next_state
            .activities
            .get_mut("activity-1")
            .unwrap();
        activity.started_at = Some(fixed_now());
        activity.started_event_id = Some(9);
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn still_dispatchable_activity_upsert_updates_existing_dispatch_entry() {
        let store = InMemoryStore::default();
        let (run_key, queue) = seed_dispatch_row(&store, fixed_now(), 1, 0).await;
        assert_eq!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
            panic!("seeded run")
        };
        let mut transition = super::projection_accumulator_tests::following(&state);
        let activity = transition
            .next_state
            .activities
            .get_mut("activity-1")
            .unwrap();
        activity.task_queue = TaskQueueName("new-queue".into());
        activity.attempt = 2;
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .is_empty()
        );
        let selected = QueueKey {
            task_queue: TaskQueueName("new-queue".into()),
            ..queue
        };
        let tasks = store
            .list_all_dispatchable_activity_tasks(&selected, 10)
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].attempt, 2);
    }

    #[tokio::test]
    async fn paused_activity_upsert_removes_dispatch_entry() {
        let store = InMemoryStore::default();
        let (run_key, queue) = seed_dispatch_row(&store, fixed_now(), 1, 0).await;
        assert_eq!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
            panic!("seeded run")
        };
        let mut transition = super::projection_accumulator_tests::following(&state);
        transition
            .next_state
            .activities
            .get_mut("activity-1")
            .unwrap()
            .pause_info = Some(ActivityPauseInfo {
            pause_time: fixed_now(),
            identity: "tester".into(),
            reason: "maintenance".into(),
            rule_id: None,
        });
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn workflow_pause_removes_activity_dispatch_entries_for_run() {
        let store = InMemoryStore::default();
        let (run_key, queue) = seed_dispatch_row(&store, fixed_now(), 1, 0).await;
        assert_eq!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
            panic!("seeded run")
        };
        let mut transition = super::projection_accumulator_tests::following(&state);
        let mut other = activity_state("activity-2");
        other.task_queue = queue.task_queue.clone();
        transition
            .next_state
            .activities
            .insert(other.activity_id.clone(), other);
        transition.next_state.status = ExecutionStatus::Paused;
        transition.next_state.pause_info = Some(PauseInfo {
            pause_time: fixed_now(),
            identity: "tester".into(),
            reason: "maintenance".into(),
            request_id: "pause-1".into(),
        });
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn unpaused_activity_reenqueue_restores_dispatch_entry() {
        let store = InMemoryStore::default();
        let (run_key, queue) = seed_dispatch_row(&store, fixed_now(), 1, 0).await;
        assert_eq!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .len(),
            1
        );
        let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
            panic!("seeded run")
        };
        let mut transition = super::projection_accumulator_tests::following(&state);
        transition
            .next_state
            .activities
            .get_mut("activity-1")
            .unwrap()
            .pause_info = Some(ActivityPauseInfo {
            pause_time: fixed_now(),
            identity: "tester".into(),
            reason: "maintenance".into(),
            rule_id: None,
        });
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(
            store
                .list_all_dispatchable_activity_tasks(&queue, 10)
                .await
                .unwrap()
                .is_empty()
        );
        let LoadedRun::Existing(state) = store.load_run(run_key).await.unwrap() else {
            panic!("paused activity")
        };
        let mut transition = super::projection_accumulator_tests::following(&state);
        transition
            .next_state
            .activities
            .get_mut("activity-1")
            .unwrap()
            .pause_info = None;
        store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        let tasks = store
            .list_all_dispatchable_activity_tasks(&queue, 10)
            .await
            .unwrap();
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].activity_id, "activity-1");
    }

    fn timer_state(timer_id: &str, fire_at: OffsetDateTime) -> tokeira_kernel::TimerState {
        tokeira_kernel::TimerState {
            timer_id: timer_id.into(),
            started_event_id: 11,
            fire_at,
        }
    }

    fn history_event(
        event_id: i64,
        happened_at: OffsetDateTime,
        kind: HistoryEventKind,
    ) -> HistoryEvent {
        HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id,
            happened_at,
            kind,
        }
    }

    async fn seed_base_run(
        store: &InMemoryStore,
        run_key: RunKey,
        state: WorkflowState,
        history: Vec<HistoryEvent>,
    ) {
        let mut inner = store.inner.lock().await;
        inner.runs.insert(run_key, Box::new(state.clone()));
        inner
            .history_principals
            .insert(run_key, vec![None; history.len()]);
        inner.history.insert(run_key, history);
        inner.execution_index.insert(
            (
                state.namespace_id,
                state.workflow_id.0.clone(),
                state.run_id,
            ),
            run_key,
        );
    }

    fn arb_activity_id() -> impl Strategy<Value = String> {
        "[a-z0-9]{1,8}".prop_map(|s| s)
    }

    proptest! {
        #[test]
        fn property_activity_dispatch_round_trip_fidelity(activity_id in arb_activity_id()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let mut transition = start_transition(run_key);
                let queue = QueueKey {
                    namespace_id: transition.next_state.namespace_id,
                    task_queue: TaskQueueName("queue".into()),
                    task_kind: TaskKind::Activity,
                    deployment: None,
                    build_id: None,
                };
                transition.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
                    queue: queue.clone(),
                    activity_id: activity_id.clone(),
                    schedule_event_id: 42,
                    attempt: 3,
                    dispatch_revision: 0,
                    stamp: 0,
                    dispatch_at: OffsetDateTime::UNIX_EPOCH,
                    schedule_to_close_timeout: Some(Duration::seconds(30)),
                    schedule_to_start_timeout: Some(Duration::seconds(10)),
                    start_to_close_timeout: Some(Duration::seconds(20)),
                    heartbeat_timeout: Some(Duration::seconds(5)),
                    priority: None,
                });

                let mut activity = activity_state(&activity_id);
                activity.task_queue = queue.task_queue.clone();
                activity.schedule_event_id = 42;
                activity.attempt = 3;
                activity.current_attempt_scheduled_at = Some(OffsetDateTime::UNIX_EPOCH);
                transition.next_state.activities.insert(activity_id.clone(), activity);
                let result = store.commit_transition(run_key, transition, WriteFence::Unfenced).await.unwrap();
                assert!(matches!(result, CommitResult::Applied { .. }));
                let tasks = store.list_all_dispatchable_activity_tasks(&queue, 10).await.unwrap();
                assert_eq!(tasks.len(), 1);
                assert_eq!(tasks[0].run_key, run_key);
                assert_eq!(tasks[0].activity_id, activity_id);
                assert_eq!(tasks[0].schedule_event_id, 42);
                assert_eq!(tasks[0].attempt, 3);
            });
        }

        #[test]
        fn property_activity_dispatch_cleanup_on_delete(activity_id in arb_activity_id()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let namespace_id = NamespaceId::new();
                let workflow_id = WorkflowId("workflow".into());
                let queue = QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue".into()),
                    task_kind: TaskKind::Activity,
                    deployment: None,
                    build_id: None,
                };

                let mut transition = start_transition(run_key);
                transition.next_state.namespace_id = namespace_id;
                transition.next_state.workflow_id = workflow_id.clone();
                transition.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
                    queue: queue.clone(),
                    activity_id: activity_id.clone(),
                    schedule_event_id: 42,
                    attempt: 3,
                    dispatch_revision: 0,
                    stamp: 0,
                    dispatch_at: OffsetDateTime::UNIX_EPOCH,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    priority: None,
                });
                transition.activity_ops.push(ActivityOp::Upsert(activity_state(&activity_id)));
                let _ = store.commit_transition(run_key, transition, WriteFence::Unfenced).await.unwrap();

                let mut delete_transition = Transition {
                    expected_seq: TransitionSeq(1),
                    next_state: sample_state(run_key),
                    history_events: Default::default(),
                    event_principals: Default::default(),
                    request_dedupe_ops: Default::default(),
                    activity_ops: Default::default(),
                    timer_ops: Default::default(),
                    dispatch_ops: Default::default(),
                    events_numbered_at_close: 0,
                    workflow_task_heartbeat_timed_out: false,
                    growth_limits: None, current_run_seen: None,
                };
                delete_transition.next_state.transition_seq = TransitionSeq(2);
                delete_transition
                    .activity_ops
                    .push(ActivityOp::Delete { activity_id: activity_id.clone() });
                let _ = store.commit_transition(run_key, delete_transition, WriteFence::Unfenced).await.unwrap();

                let tasks = store.list_all_dispatchable_activity_tasks(&queue, 10).await.unwrap();
                assert!(tasks.is_empty());
            });
        }

        #[test]
        fn property_failed_commits_leave_new_structures_unchanged(activity_id in arb_activity_id()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let queue = QueueKey {
                    namespace_id: NamespaceId::new(),
                    task_queue: TaskQueueName("queue".into()),
                    task_kind: TaskKind::Activity,
                    deployment: None,
                    build_id: None,
                };

                let mut first = start_transition(run_key);
                first.next_state.namespace_id = queue.namespace_id;
                first.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
                    queue: queue.clone(),
                    activity_id: activity_id.clone(),
                    schedule_event_id: 42,
                    attempt: 3,
                    dispatch_revision: 0,
                    stamp: 0,
                    dispatch_at: OffsetDateTime::UNIX_EPOCH,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    priority: None,
                });
                first.activity_ops.push(ActivityOp::Upsert(activity_state(&activity_id)));
                let _ = store.commit_transition(run_key, first, WriteFence::Unfenced).await.unwrap();
                let before = store.list_all_dispatchable_activity_tasks(&queue, 10).await.unwrap();

                store.inject_conflict(run_key, 1).await;
                let mut conflict = Transition {
                    expected_seq: TransitionSeq(1),
                    next_state: sample_state(run_key),
                    history_events: Default::default(),
                    event_principals: Default::default(),
                    request_dedupe_ops: Default::default(),
                    activity_ops: Default::default(),
                    timer_ops: Default::default(),
                    dispatch_ops: Default::default(),
                    events_numbered_at_close: 0,
                    workflow_task_heartbeat_timed_out: false,
                    growth_limits: None, current_run_seen: None,
                };
                conflict.next_state.namespace_id = queue.namespace_id;
                conflict.next_state.transition_seq = TransitionSeq(2);
                conflict.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
                    queue: queue.clone(),
                    activity_id: "other".into(),
                    schedule_event_id: 99,
                    attempt: 1,
                    dispatch_revision: 0,
                    stamp: 0,
                    dispatch_at: OffsetDateTime::UNIX_EPOCH,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    priority: None,
                });
                let result = store.commit_transition(run_key, conflict, WriteFence::Unfenced).await.unwrap();
                assert!(matches!(result, CommitResult::Conflict { .. }));

                let after = store.list_all_dispatchable_activity_tasks(&queue, 10).await.unwrap();
                assert_eq!(before, after);
            });
        }

        #[test]
        fn property_activity_sweep_returns_matching_tasks_up_to_limit(limit in 1usize..4usize) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let activity_queue = sample_queue(TaskKind::Activity);
                let other_queue = QueueKey { task_queue: TaskQueueName("other".into()), ..activity_queue.clone() };

                for idx in 0..5 {
                    let run_key = RunKey::new();
                    let mut transition = start_transition(run_key);
                    transition.next_state.namespace_id = activity_queue.namespace_id;
                    transition.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
                        queue: if idx % 2 == 0 { activity_queue.clone() } else { other_queue.clone() },
                        activity_id: format!("a{idx}"),
                        schedule_event_id: idx as i64 + 1,
                        attempt: 1,
                        dispatch_revision: 0,
                        stamp: 0,
                        dispatch_at: OffsetDateTime::UNIX_EPOCH,
                        schedule_to_close_timeout: None,
                        schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    priority: None,
                });
                    let _ = store.commit_transition(run_key, transition, WriteFence::Unfenced).await.unwrap();
                }

                let tasks = store.list_all_dispatchable_activity_tasks(&activity_queue, limit).await.unwrap();
                assert!(tasks.len() <= limit);
                assert!(tasks.iter().all(|task| task.queue == activity_queue));
            });
        }

        // Feature: task-queue-priority-fairness, Property 9
        #[test]
        fn property_backlog_delivery_order_matches_reference(
            orders in proptest::collection::vec((1i16..=5, 0i64..10_000, any::<u64>()), 0..32),
            limit in 0usize..40,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let queue = sample_queue(TaskKind::Workflow);
                let entries: Vec<_> = orders
                    .iter()
                    .enumerate()
                    .map(|(idx, &(priority_key, fair_pass, insertion_tie))| BacklogEntry {
                        run_key: RunKey::new(),
                        queue: queue.clone(),
                        payload: crate::api::BacklogPayload::Workflow {
                            logical_seq: LogicalTaskSeq(idx as u64 + 1),
                        },
                        priority: None,
                        scheduled_at: fixed_now(),
                        order: DeliveryOrder {
                            priority_key,
                            fair_pass,
                            insertion_tie,
                        },
                    })
                    .collect();
                store.persist_to_backlog(entries).await.unwrap();
                let drained = store.drain_backlog(&queue, limit).await.unwrap();
                let mut expected = orders
                    .into_iter()
                    .map(|(priority_key, fair_pass, insertion_tie)| DeliveryOrder {
                        priority_key,
                        fair_pass,
                        insertion_tie,
                    })
                    .collect::<Vec<_>>();
                expected.sort();
                expected.truncate(limit);
                let actual = drained.into_iter().map(|entry| entry.order).collect::<Vec<_>>();
                assert_eq!(actual, expected);
            });
        }

        // Feature: task-queue-priority-fairness, Property 15
        #[test]
        fn property_backlog_stats_group_exactly_once_by_priority(
            priority_keys in proptest::collection::vec(1i16..=5, 0..64),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let queue = sample_queue(TaskKind::Workflow);
                let mut expected = std::collections::BTreeMap::<
                    i16,
                    (usize, OffsetDateTime),
                >::new();
                let entries = priority_keys
                    .iter()
                    .enumerate()
                    .map(|(idx, priority_key)| {
                        let scheduled_at =
                            fixed_now() + time::Duration::seconds(idx as i64);
                        expected
                            .entry(*priority_key)
                            .and_modify(|band| {
                                band.0 += 1;
                                band.1 = band.1.min(scheduled_at);
                            })
                            .or_insert((1, scheduled_at));
                        BacklogEntry {
                            run_key: RunKey::new(),
                            queue: queue.clone(),
                            payload: crate::api::BacklogPayload::Workflow {
                                logical_seq: LogicalTaskSeq(idx as u64 + 1),
                            },
                            priority: None,
                            scheduled_at,
                            order: DeliveryOrder {
                                priority_key: *priority_key,
                                fair_pass: idx as i64,
                                insertion_tie: idx as u64,
                            },
                        }
                    })
                    .collect();
                store.persist_to_backlog(entries).await.unwrap();

                let actual = store.backlog_stats_by_priority(&queue).await.unwrap();
                assert_eq!(
                    actual
                        .into_iter()
                        .map(|(key, band)| (key, (band.count, band.oldest_scheduled_at)))
                        .collect::<std::collections::BTreeMap<_, _>>(),
                    expected
                );
            });
        }

        #[test]
        fn property_conflict_injection_lifecycle(count in 1usize..4usize) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                store.inject_conflict(run_key, count).await;
                for _ in 0..count {
                    let result = store.commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced).await.unwrap();
                    assert!(matches!(result, CommitResult::Conflict { .. }));
                }
                let result = store.commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced).await.unwrap();
                assert!(matches!(result, CommitResult::Applied { .. }));
            });
        }

        /// Authoritative namespace enumeration is complete, isolated, and sorted.
        // Feature: api-conformance-namespace-full, Property 3: namespace reclaim is complete and isolated
        #[test]
        fn property_list_runs_for_namespace_is_complete_and_isolated(
            target_count in 0_usize..12,
            other_count in 0_usize..12,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let target_namespace = NamespaceId::new();
                let other_namespace = NamespaceId::new();
                let mut expected = Vec::new();

                for (namespace_id, count, prefix) in [
                    (target_namespace, target_count, "target"),
                    (other_namespace, other_count, "other"),
                ] {
                    for index in 0..count {
                        let run_key = RunKey::new();
                        let mut transition = start_transition(run_key);
                        transition.next_state.namespace_id = namespace_id;
                        transition.next_state.workflow_id =
                            WorkflowId(format!("{prefix}-{index}"));
                        let result = store
                            .commit_transition(run_key, transition, WriteFence::Unfenced)
                            .await
                            .unwrap();
                        assert!(matches!(result, CommitResult::Applied { .. }));
                        if namespace_id == target_namespace {
                            expected.push(run_key);
                        }
                    }
                }

                expected.sort_by_key(|run_key| run_key.0);
                assert_eq!(
                    store
                        .list_runs_for_namespace(target_namespace)
                        .await
                        .unwrap(),
                    expected
                );
            });
        }

        #[test]
        fn property_reject_and_allow_after_close_block_when_open_exists(use_allow_after_close in any::<bool>()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                if use_allow_after_close {
                    store.set_conflict_policy(CurrentExecutionConflictPolicy::AllowAfterClose).await;
                }

                let namespace_id = NamespaceId::new();
                let workflow_id = WorkflowId("same".into());
                let run_key_1 = RunKey::new();
                let mut t1 = start_transition(run_key_1);
                t1.next_state.namespace_id = namespace_id;
                t1.next_state.workflow_id = workflow_id.clone();
                let _ = store.commit_transition(run_key_1, t1, WriteFence::Unfenced).await.unwrap();

                let run_key_2 = RunKey::new();
                let mut t2 = start_transition(run_key_2);
                t2.next_state.namespace_id = namespace_id;
                t2.next_state.workflow_id = workflow_id;
                let result = store.commit_transition(run_key_2, t2, WriteFence::Unfenced).await.unwrap();
                assert!(matches!(result, CommitResult::CurrentExecutionConflict { .. }));
            });
        }

        #[test]
        fn property_independent_activity_and_timer_state_upsert_delete(activity_id in arb_activity_id()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let mut upsert = start_transition(run_key);
                upsert.activity_ops.push(ActivityOp::Upsert(activity_state(&activity_id)));
                upsert.timer_ops.push(TimerOp::Upsert(timer_state("timer-1", fixed_now())));
                let _ = store.commit_transition(run_key, upsert, WriteFence::Unfenced).await.unwrap();
                assert_eq!(store.list_due_timers(fixed_now(), 10).await.unwrap().len(), 1);

                let mut delete = Transition {
                    expected_seq: TransitionSeq(1),
                    next_state: sample_state(run_key),
                    history_events: Default::default(),
                    event_principals: Default::default(),
                    request_dedupe_ops: Default::default(),
                    activity_ops: Default::default(),
                    timer_ops: Default::default(),
                    dispatch_ops: Default::default(),
                    events_numbered_at_close: 0,
                    workflow_task_heartbeat_timed_out: false,
                    growth_limits: None, current_run_seen: None,
                };
                delete.next_state.transition_seq = TransitionSeq(2);
                delete.activity_ops.push(ActivityOp::Delete { activity_id });
                delete.timer_ops.push(TimerOp::Delete { timer_id: "timer-1".into() });
                let _ = store.commit_transition(run_key, delete, WriteFence::Unfenced).await.unwrap();
                assert!(store.list_due_timers(fixed_now(), 10).await.unwrap().is_empty());
            });
        }

        // Feature: storage-memory-fidelity, Property 9: AllowAfterClose permits creation after close
        #[test]
        fn property_allow_after_close_permits_creation_after_close(activity_id in arb_activity_id()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                store.set_conflict_policy(CurrentExecutionConflictPolicy::AllowAfterClose).await;

                let namespace_id = NamespaceId::new();
                let workflow_id = WorkflowId(format!("wf-{activity_id}"));

                let run_key_1 = RunKey::new();
                let mut open = start_transition(run_key_1);
                open.next_state.namespace_id = namespace_id;
                open.next_state.workflow_id = workflow_id.clone();
                let _ = store.commit_transition(run_key_1, open, WriteFence::Unfenced).await.unwrap();

                let mut close = Transition {
                    expected_seq: TransitionSeq(1),
                    next_state: sample_state(run_key_1),
                    history_events: Default::default(),
                    event_principals: Default::default(),
                    request_dedupe_ops: Default::default(),
                    activity_ops: Default::default(),
                    timer_ops: Default::default(),
                    dispatch_ops: Default::default(),
                    events_numbered_at_close: 0,
                    workflow_task_heartbeat_timed_out: false,
                    growth_limits: None, current_run_seen: None,
                };
                close.next_state.namespace_id = namespace_id;
                close.next_state.workflow_id = workflow_id.clone();
                close.next_state.status = ExecutionStatus::Completed;
                close.next_state.closed_at = Some(fixed_now());
                close.next_state.pending_workflow_task = None;
                close.next_state.transition_seq = TransitionSeq(2);
                let _ = store.commit_transition(run_key_1, close, WriteFence::Unfenced).await.unwrap();

                let run_key_2 = RunKey::new();
                let mut reopen = start_transition(run_key_2);
                reopen.next_state.namespace_id = namespace_id;
                reopen.next_state.workflow_id = workflow_id;
                let result = store.commit_transition(run_key_2, reopen, WriteFence::Unfenced).await.unwrap();
                assert!(matches!(result, CommitResult::Applied { .. }));
            });
        }

        // Feature: storage-memory-fidelity, Property 11: Independent timer structure mirrors WorkflowState maps
        #[test]
        fn property_independent_structures_mirror_workflow_state(activity_id in arb_activity_id()) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let timer_id = format!("t-{activity_id}");

                let mut t1 = start_transition(run_key);
                let act = activity_state(&activity_id);
                let tmr = timer_state(&timer_id, fixed_now());
                t1.activity_ops.push(ActivityOp::Upsert(act.clone()));
                t1.timer_ops.push(TimerOp::Upsert(tmr.clone()));
                t1.next_state.activities.insert(activity_id.clone(), act);
                t1.next_state.timers.insert(timer_id.clone(), tmr);
                let _ = store.commit_transition(run_key, t1, WriteFence::Unfenced).await.unwrap();

                let inner = store.inner.lock().await;
                for (rk, state) in &inner.runs {
                    for tmr_state in state.timers.values() {
                        assert_eq!(inner.timer_bucket.get(&timer_position(*rk, inner.run_shard_map[rk], tmr_state)), Some(tmr_state));
                    }
                }
                assert_eq!(
                    inner.timer_bucket.len(),
                    inner.runs.values().map(|s| s.timers.len()).sum::<usize>()
                );
            });
        }

        #[test]
        fn property_backlog_size_invariant(first in 1usize..4usize, second in 0usize..3usize, drain in 0usize..5usize) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let queue = sample_queue(TaskKind::Workflow);

                let mk_entries = |count: usize| {
                    (0..count)
                        .map(|_| BacklogEntry {
                            run_key: RunKey::new(),
                            queue: queue.clone(),
                            payload: crate::api::BacklogPayload::Workflow {
                                logical_seq: LogicalTaskSeq::ONE,
                            },
                            priority: None,
                            scheduled_at: fixed_now(),
                            order: DeliveryOrder::default(),
                        })
                        .collect::<Vec<_>>()
                };

                store.persist_to_backlog(mk_entries(first)).await.unwrap();
                store.persist_to_backlog(mk_entries(second)).await.unwrap();
                let drained = store.drain_backlog(&queue, drain).await.unwrap();
                let remaining = store.drain_backlog(&queue, usize::MAX).await.unwrap();
                assert_eq!(remaining.len(), first + second - drained.len().min(first + second));
            });
        }

        // Feature: runtime-durable-backlog, Property 10: Backlog persistence is idempotent
        #[test]
        fn property_backlog_persistence_is_idempotent(
            batches in proptest::collection::vec(
                proptest::collection::vec((0usize..2, 0usize..2, 0usize..4, any::<u64>()), 0..6),
                0..6,
            ),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let workflow_queues =
                    [sample_queue(TaskKind::Workflow), sample_queue(TaskKind::Workflow)];
                let activity_queues =
                    [sample_queue(TaskKind::Activity), sample_queue(TaskKind::Activity)];
                let runs = [RunKey::new(), RunKey::new()];
                let mut first = HashMap::new();
                for batch in batches {
                    let entries: Vec<_> = batch
                        .into_iter()
                        .map(|(queue, run, task, tie)| {
                            let (queue, payload) = if task < 2 {
                                (
                                    workflow_queues[queue].clone(),
                                    crate::api::BacklogPayload::Workflow {
                                        logical_seq: LogicalTaskSeq(task as u64 + 1),
                                    },
                                )
                            } else {
                                (
                                    activity_queues[queue].clone(),
                                    crate::api::BacklogPayload::Activity {
                                        activity_id: "a1".into(),
                                        retired_input: Default::default(),
                                        schedule_event_id: 7,
                                        attempt: task as u32 - 1,
                                        dispatch_revision: 0,
                                        stamp: 0,
                                    },
                                )
                            };
                            BacklogEntry {
                                run_key: runs[run],
                                queue,
                                payload,
                                priority: None,
                                scheduled_at: fixed_now(),
                                // Outside the identity, so a duplicate differs from the
                                // entry it duplicates.
                                order: DeliveryOrder {
                                    priority_key: 3,
                                    fair_pass: 0,
                                    insertion_tie: tie,
                                },
                            }
                        })
                        .collect();
                    for entry in &entries {
                        first.entry(entry.identity()).or_insert_with(|| entry.clone());
                    }
                    // Every call succeeds, duplicates included.
                    store.persist_to_backlog(entries).await.unwrap();
                }

                // One entry per identity, and it is the first one persisted.
                let mut stored = Vec::new();
                for queue in workflow_queues.iter().chain(&activity_queues) {
                    stored.extend(store.drain_backlog(queue, usize::MAX).await.unwrap());
                }
                assert_eq!(stored.len(), first.len());
                for entry in &stored {
                    assert_eq!(first.get(&entry.identity()), Some(entry));
                }
            });
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]

        // Feature: history-pagination, Property 1: Pages concatenate to the history
        #[test]
        fn property_history_pages_concatenate_to_the_history(
            event_count in 0usize..=3_000,
            limit in 1usize..=2_000,
            start in 0usize..=3_000,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let run_key = RunKey::new();
                let history: Vec<HistoryEvent> = (1..=event_count as i64)
                    .map(|event_id| {
                        history_event(
                            event_id,
                            fixed_now(),
                            HistoryEventKind::WorkflowExecutionTerminated {
                                reason: format!("event-{event_id}"),
                                details: None,
                                identity: "history-test".to_string(),
                                links: Vec::new(),
                            },
                        )
                    })
                    .collect();
                store.inner.lock().await.history.insert(run_key, history.clone());

                // Pages from event 0, each after the previous page's last event.
                let mut pages = Vec::new();
                let mut cursor = 0;
                loop {
                    let page = store.read_history(run_key, cursor, limit).await.unwrap();
                    assert!(page.len() <= limit);
                    let short = page.len() < limit;
                    if let Some(last) = page.last() {
                        cursor = last.event_id;
                    }
                    pages.push(page);
                    if short {
                        break;
                    }
                }
                let (last_page, full_pages) = pages.split_last().unwrap();
                assert!(full_pages.iter().all(|page| page.len() == limit));
                assert!(last_page.len() < limit);
                let concatenated: Vec<HistoryEvent> = pages.concat();
                assert_eq!(concatenated, history);

                assert_eq!(store.read_history_to_end(run_key, 0).await.unwrap(), history);
                let after = start.min(event_count);
                assert_eq!(
                    store
                        .read_history_to_end(run_key, after as i64)
                        .await
                        .unwrap(),
                    history[after..].to_vec()
                );
            });
        }
    }

    #[tokio::test]
    async fn default_policy_is_reject() {
        let store = InMemoryStore::default();
        let namespace_id = NamespaceId::new();
        let workflow_id = WorkflowId("same".into());

        let run_key_1 = RunKey::new();
        let mut t1 = start_transition(run_key_1);
        t1.next_state.namespace_id = namespace_id;
        t1.next_state.workflow_id = workflow_id.clone();
        let _ = store
            .commit_transition(run_key_1, t1, WriteFence::Unfenced)
            .await
            .unwrap();

        let run_key_2 = RunKey::new();
        let mut t2 = start_transition(run_key_2);
        t2.next_state.namespace_id = namespace_id;
        t2.next_state.workflow_id = workflow_id;
        let result = store
            .commit_transition(run_key_2, t2, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(
            result,
            CommitResult::CurrentExecutionConflict { .. }
        ));
    }

    #[tokio::test]
    async fn allow_after_close_permits_new_execution_after_close() {
        let store = InMemoryStore::default();
        store
            .set_conflict_policy(CurrentExecutionConflictPolicy::AllowAfterClose)
            .await;

        let namespace_id = NamespaceId::new();
        let workflow_id = WorkflowId("same".into());

        let run_key_1 = RunKey::new();
        let mut open = start_transition(run_key_1);
        open.next_state.namespace_id = namespace_id;
        open.next_state.workflow_id = workflow_id.clone();
        let _ = store
            .commit_transition(run_key_1, open, WriteFence::Unfenced)
            .await
            .unwrap();

        let mut close = Transition {
            expected_seq: TransitionSeq(1),
            next_state: sample_state(run_key_1),
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        };
        close.next_state.namespace_id = namespace_id;
        close.next_state.workflow_id = workflow_id.clone();
        close.next_state.status = ExecutionStatus::Completed;
        close.next_state.closed_at = Some(fixed_now());
        close.next_state.pending_workflow_task = None;
        close.next_state.transition_seq = TransitionSeq(2);
        let _ = store
            .commit_transition(run_key_1, close, WriteFence::Unfenced)
            .await
            .unwrap();

        let run_key_2 = RunKey::new();
        let mut reopen = start_transition(run_key_2);
        reopen.next_state.namespace_id = namespace_id;
        reopen.next_state.workflow_id = workflow_id;
        let result = store
            .commit_transition(run_key_2, reopen, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }));
    }

    #[tokio::test]
    async fn list_due_timers_uses_timer_bucket() {
        let store = InMemoryStore::default();
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        transition
            .timer_ops
            .push(TimerOp::Upsert(timer_state("timer-1", fixed_now())));
        let _ = store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        let due = store.list_due_timers(fixed_now(), 10).await.unwrap();
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].timer_id, "timer-1");
    }

    #[tokio::test]
    async fn delete_due_timer_if_matches_spares_a_replacement_row() {
        let store = InMemoryStore::default();
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        transition
            .timer_ops
            .push(TimerOp::Upsert(timer_state("timer-1", fixed_now())));
        let _ = store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        let read = store
            .list_due_timers(fixed_now(), 10)
            .await
            .unwrap()
            .remove(0);
        assert_eq!(read.fire_at, fixed_now());

        let replacement = DueTimer {
            fire_at: fixed_now() + Duration::seconds(5),
            ..read.clone()
        };
        {
            let mut inner = store.inner.lock().await;
            inner.timer_bucket.retain(|key, _| key.run_key != run_key);
            let timer = timer_state("timer-1", replacement.fire_at);
            inner
                .timer_bucket
                .insert(timer_position(run_key, ShardId(0), &timer), timer);
        }

        assert!(
            !store
                .delete_due_timer_if_matches(&read, StaleTimer::RunClosed)
                .await
                .unwrap()
        );
        assert!(
            store
                .delete_due_timer_if_matches(&replacement, StaleTimer::RunClosed)
                .await
                .unwrap()
        );
        assert!(
            store
                .list_due_timers(fixed_now() + Duration::minutes(1), 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn empty_sweep_and_drain_return_empty() {
        let store = InMemoryStore::default();
        assert!(
            store
                .list_all_dispatchable_activity_tasks(&sample_queue(TaskKind::Activity), 10,)
                .await
                .unwrap()
                .is_empty()
        );
        assert!(
            store
                .drain_backlog(&sample_queue(TaskKind::Workflow), 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn inject_conflict_replaces_count() {
        let store = InMemoryStore::default();
        let run_key = RunKey::new();
        store.inject_conflict(run_key, 3).await;
        store.inject_conflict(run_key, 1).await;
        let first = store
            .commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced)
            .await
            .unwrap();
        let second = store
            .commit_transition(run_key, start_transition(run_key), WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(first, CommitResult::Conflict { .. }));
        assert!(matches!(second, CommitResult::Applied { .. }));
    }

    #[tokio::test]
    async fn backlog_delivery_order_overrides_input_order() {
        let store = InMemoryStore::default();
        let queue = sample_queue(TaskKind::Workflow);
        store
            .persist_to_backlog(vec![
                BacklogEntry {
                    run_key: RunKey::new(),
                    queue: queue.clone(),
                    payload: crate::api::BacklogPayload::Workflow {
                        logical_seq: LogicalTaskSeq::ONE,
                    },
                    priority: None,
                    scheduled_at: fixed_now(),
                    order: DeliveryOrder {
                        priority_key: 3,
                        fair_pass: 0,
                        insertion_tie: 1,
                    },
                },
                BacklogEntry {
                    run_key: RunKey::new(),
                    queue: queue.clone(),
                    payload: crate::api::BacklogPayload::Activity {
                        activity_id: "a1".into(),
                        retired_input: Default::default(),
                        schedule_event_id: 7,
                        attempt: 1,
                        dispatch_revision: 0,
                        stamp: 0,
                    },
                    priority: None,
                    scheduled_at: fixed_now(),
                    order: DeliveryOrder {
                        priority_key: 3,
                        fair_pass: 0,
                        insertion_tie: 0,
                    },
                },
            ])
            .await
            .unwrap();
        let drained = store.drain_backlog(&queue, 10).await.unwrap();
        assert_eq!(drained.len(), 2);
        assert!(matches!(
            drained[0].payload,
            crate::api::BacklogPayload::Activity { .. }
        ));
        assert!(matches!(
            drained[1].payload,
            crate::api::BacklogPayload::Workflow { .. }
        ));
    }

    #[tokio::test]
    async fn commit_transition_does_not_write_backlog() {
        let store = InMemoryStore::default();
        let run_key = RunKey::new();
        let mut transition = start_transition(run_key);
        transition
            .dispatch_ops
            .push(DispatchOp::EnqueueWorkflowTask {
                speculative: false,
                queue: sample_queue(TaskKind::Workflow),
                logical_seq: LogicalTaskSeq(1),
                sticky_preferred: None,
                normal_task_queue: None,
                priority: None,
            });
        transition
            .dispatch_ops
            .push(DispatchOp::EnqueueActivityTask {
                queue: sample_queue(TaskKind::Activity),
                activity_id: "a1".into(),
                schedule_event_id: 3,
                attempt: 1,
                dispatch_revision: 0,
                stamp: 0,
                dispatch_at: OffsetDateTime::UNIX_EPOCH,
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                heartbeat_timeout: None,
                priority: None,
            });
        let _ = store
            .commit_transition(run_key, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(
            store
                .drain_backlog(&sample_queue(TaskKind::Workflow), 10)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn duplicate_commit_leaves_new_structures_unchanged() {
        let store = InMemoryStore::default();
        let run_key = RunKey::new();
        let mut first = start_transition(run_key);
        let namespace_id = NamespaceId::new();
        let workflow_id = WorkflowId("workflow".into());
        first.next_state.namespace_id = namespace_id;
        first.next_state.workflow_id = workflow_id.clone();
        let run_id = first.next_state.run_id;
        first.request_dedupe_ops.push(RequestDedupeOp {
            request_id: RequestId("req-1".into()),
        });
        first.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
            queue: QueueKey {
                namespace_id,
                task_queue: TaskQueueName("queue".into()),
                task_kind: TaskKind::Activity,
                deployment: None,
                build_id: None,
            },
            activity_id: "a1".into(),
            schedule_event_id: 3,
            attempt: 1,
            dispatch_revision: 0,
            stamp: 0,
            dispatch_at: OffsetDateTime::UNIX_EPOCH,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            heartbeat_timeout: None,
            priority: None,
        });
        first
            .activity_ops
            .push(ActivityOp::Upsert(activity_state("a1")));
        let _ = store
            .commit_transition(run_key, first, WriteFence::Unfenced)
            .await
            .unwrap();

        let tasks_before = store
            .list_all_dispatchable_activity_tasks(&sample_queue(TaskKind::Activity), 10)
            .await
            .unwrap();

        let mut duplicate = Transition {
            expected_seq: TransitionSeq(1),
            next_state: sample_state(run_key),
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        };
        duplicate.next_state.namespace_id = namespace_id;
        duplicate.next_state.workflow_id = workflow_id;
        // Same RUN retrying the same request id — dedupe is run-scoped
        // (a different run reusing the id is fresh, per v1.32.0's per-run
        // request-id space).
        duplicate.next_state.run_id = run_id;
        duplicate.next_state.transition_seq = TransitionSeq(2);
        duplicate.request_dedupe_ops.push(RequestDedupeOp {
            request_id: RequestId("req-1".into()),
        });
        let result = store
            .commit_transition(run_key, duplicate, WriteFence::Unfenced)
            .await
            .unwrap();
        assert!(matches!(result, CommitResult::Duplicate));

        let tasks_after = store
            .list_all_dispatchable_activity_tasks(&sample_queue(TaskKind::Activity), 10)
            .await
            .unwrap();
        assert_eq!(tasks_before, tasks_after);
    }

    #[tokio::test]
    async fn materialize_reset_successor_replays_prefix_state() {
        let store = InMemoryStore::default();
        let base_run_key = RunKey::new();
        let successor_run_id = RunId::new();
        let mut base_state = sample_state(base_run_key);
        let successor_run_key = RunKey::derive(
            base_state.namespace_id,
            &base_state.workflow_id,
            successor_run_id,
        );
        base_state.status = ExecutionStatus::Terminated;
        base_state.closed_at = Some(fixed_now());
        base_state.pending_workflow_task = None;
        base_state.transition_seq = TransitionSeq(7);

        let history = vec![
            history_event(
                1,
                fixed_now(),
                HistoryEventKind::WorkflowExecutionStarted {
                    initiator: None,
                    workflow_type: base_state.workflow_type.clone(),
                    task_queue: base_state.task_queue.clone(),
                    input: tokeira_types::Payloads::default(),
                    memo: base_state.memo.clone(),
                    search_attributes: base_state.search_attributes.clone(),
                    request_id: "start".into(),
                    header: None,
                    workflow_start_delay: base_state.workflow_start_delay,
                    completion_callbacks: base_state.completion_callbacks.clone(),
                    user_metadata: base_state.user_metadata.clone(),
                    links: base_state.links.clone(),
                    identity: "starter".into(),
                    continued_execution_run_id: None,
                    first_execution_run_id: base_state.first_execution_run_id,
                    retry_policy: base_state.retry_policy.clone(),
                    attempt: base_state.attempt,
                    workflow_execution_timeout: base_state.workflow_execution_timeout,
                    workflow_run_timeout: base_state.workflow_run_timeout,
                    workflow_task_timeout: base_state.workflow_task_timeout,
                    parent_workflow_id: base_state.parent_workflow_id.clone(),
                    parent_run_id: base_state.parent_run_id,
                    parent_namespace_id: base_state.parent_namespace_id,
                    parent_namespace_name: None,
                    parent_initiated_event_id: base_state.parent_initiated_event_id,
                    root_workflow_id: base_state.root_workflow_id.clone(),
                    root_run_id: base_state.root_run_id,
                    original_execution_run_id: base_state.original_execution_run_id,
                    continued_failure: None,
                    cron_schedule: None,
                    last_completion_result: base_state.last_completion_result.clone(),
                    versioning_info: base_state.versioning_info.clone(),
                    worker_deployment_name: base_state.worker_deployment_name.clone(),
                    priority: base_state.priority.clone(),
                },
            ),
            history_event(
                2,
                fixed_now(),
                HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq: LogicalTaskSeq::ONE,
                    task_queue: base_state.task_queue.clone(),
                    workflow_task_timeout: base_state.workflow_task_timeout,
                    attempt: 1,
                },
            ),
            history_event(
                3,
                fixed_now(),
                HistoryEventKind::WorkflowTaskStarted {
                    worker_version: None,
                    build_id_redirect_counter: 0,
                    suggest_continue_as_new_reasons: Vec::new(),
                    logical_seq: LogicalTaskSeq::ONE,
                    scheduled_event_id: 2,
                    attempt: 1,
                    identity: WorkerIdentity("worker".into()),
                    request_id: "wft-start".into(),
                    history_size_bytes: 0,
                    suggest_continue_as_new: false,
                    target_worker_deployment_version_changed: false,
                    target_version_changed_enabled: false,
                    target_revision_number: 0,
                    target_deployment_version: None,
                },
            ),
            history_event(
                4,
                fixed_now(),
                HistoryEventKind::WorkflowTaskCompleted {
                    logical_seq: LogicalTaskSeq::ONE,
                    scheduled_event_id: 2,
                    started_event_id: 3,
                    identity: WorkerIdentity("worker".into()),
                    sdk_metadata: None,
                    metering_metadata: None,
                    worker_version: None,
                    versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                    deployment_version: None,
                    worker_deployment_name: None,
                },
            ),
            history_event(
                5,
                fixed_now(),
                HistoryEventKind::ActivityTaskScheduled {
                    use_workflow_build_id: false,
                    activity_id: "a1".into(),
                    activity_type: "activity".into(),
                    task_queue: TaskQueueName("activity-q".into()),
                    input: tokeira_types::Payloads::default(),
                    header: None,
                    workflow_task_completed_event_id: 4,
                    retry_policy: None,
                    schedule_to_close_timeout: Some(Duration::seconds(30)),
                    schedule_to_start_timeout: Some(Duration::seconds(10)),
                    start_to_close_timeout: Some(Duration::seconds(20)),
                    heartbeat_timeout: Some(Duration::seconds(5)),
                    priority: None,
                },
            ),
            history_event(
                6,
                fixed_now(),
                HistoryEventKind::TimerStarted {
                    timer_id: "t1".into(),
                    fire_at: fixed_now() + Duration::seconds(30),
                    workflow_task_completed_event_id: 4,
                },
            ),
        ];
        seed_base_run(&store, base_run_key, base_state.clone(), history).await;

        // Fork at the WFT-finish event 4: the successor keeps only events
        // 1..3 (v1.32.0 rebuilds to `WorkflowTaskFinishEventId - 1`,
        // resetworkflow/api.go:137) — the reset WFT is still STARTED and the
        // activity/timer it commanded (events 5/6) never happened on this
        // branch.
        let expected = RunRepository::find_latest_run(
            &store,
            base_state.namespace_id,
            &base_state.workflow_id,
        )
        .await
        .unwrap();
        RunRepository::materialize_reset_successor(
            &store,
            base_run_key,
            4,
            successor_run_id,
            expected,
            WriteFence::Unfenced,
        )
        .await
        .unwrap();

        let LoadedRun::Existing(successor) = RunRepository::load_run(&store, successor_run_key)
            .await
            .unwrap()
        else {
            panic!("expected successor run to exist");
        };

        assert_eq!(successor.run_id, successor_run_id);
        assert_eq!(successor.transition_seq, TransitionSeq::ZERO);
        assert_eq!(successor.last_event_id, 3);
        let pending = successor
            .pending_workflow_task
            .as_ref()
            .expect("the reset WFT is still started on the successor branch");
        assert_eq!(pending.scheduled_event_id, 2);
        assert_eq!(pending.started_event_id, Some(3));
        assert!(successor.activities.is_empty());
        assert!(successor.timers.is_empty());

        // Feature: continue-as-new-advice, Property 1 (reset leg): the successor
        // starts at the encoded size of its copied prefix, persisted as one batch.
        let prefix = RunRepository::read_history(&store, successor_run_key, 0, 100)
            .await
            .unwrap();
        assert_eq!(prefix.len(), 3);
        let (_, stats) = store.load_run_with_stats(successor_run_key).await.unwrap();
        assert_eq!(
            stats.history_size_bytes,
            crate::codec::history_batch_encoded_len(&prefix).unwrap()
        );
        assert!(stats.history_size_bytes > 0);
    }

    #[tokio::test]
    async fn materialize_reset_successor_rejects_invalid_fork_event_id() {
        let store = InMemoryStore::default();
        let base_run_key = RunKey::new();
        let mut base_state = sample_state(base_run_key);
        base_state.status = ExecutionStatus::Terminated;
        base_state.closed_at = Some(fixed_now());
        seed_base_run(
            &store,
            base_run_key,
            base_state.clone(),
            vec![history_event(
                1,
                fixed_now(),
                HistoryEventKind::WorkflowExecutionStarted {
                    initiator: None,
                    workflow_type: base_state.workflow_type.clone(),
                    task_queue: base_state.task_queue.clone(),
                    input: tokeira_types::Payloads::default(),
                    memo: base_state.memo.clone(),
                    search_attributes: base_state.search_attributes.clone(),
                    request_id: "start".into(),
                    header: None,
                    workflow_start_delay: base_state.workflow_start_delay,
                    completion_callbacks: base_state.completion_callbacks.clone(),
                    user_metadata: base_state.user_metadata.clone(),
                    links: base_state.links.clone(),
                    identity: "starter".into(),
                    continued_execution_run_id: None,
                    first_execution_run_id: base_state.first_execution_run_id,
                    retry_policy: base_state.retry_policy.clone(),
                    attempt: base_state.attempt,
                    workflow_execution_timeout: base_state.workflow_execution_timeout,
                    workflow_run_timeout: base_state.workflow_run_timeout,
                    workflow_task_timeout: base_state.workflow_task_timeout,
                    parent_workflow_id: base_state.parent_workflow_id.clone(),
                    parent_run_id: base_state.parent_run_id,
                    parent_namespace_id: base_state.parent_namespace_id,
                    parent_namespace_name: None,
                    parent_initiated_event_id: base_state.parent_initiated_event_id,
                    root_workflow_id: base_state.root_workflow_id.clone(),
                    root_run_id: base_state.root_run_id,
                    original_execution_run_id: base_state.original_execution_run_id,
                    continued_failure: None,
                    cron_schedule: None,
                    last_completion_result: base_state.last_completion_result.clone(),
                    versioning_info: base_state.versioning_info.clone(),
                    worker_deployment_name: base_state.worker_deployment_name.clone(),
                    priority: base_state.priority.clone(),
                },
            )],
        )
        .await;

        let err = RunRepository::materialize_reset_successor(
            &store,
            base_run_key,
            99,
            RunId::new(),
            Some(base_run_key),
            WriteFence::Unfenced,
        )
        .await
        .unwrap_err();

        assert!(err.to_string().contains("outside committed history"));
    }

    #[tokio::test]
    async fn materialize_reset_successor_is_durably_queryable() {
        let store = InMemoryStore::default();
        let base_run_key = RunKey::new();
        let successor_run_id = RunId::new();
        let mut base_state = sample_state(base_run_key);
        let successor_run_key = RunKey::derive(
            base_state.namespace_id,
            &base_state.workflow_id,
            successor_run_id,
        );
        base_state.status = ExecutionStatus::Terminated;
        base_state.closed_at = Some(fixed_now());
        base_state.pending_workflow_task = None;
        let base_namespace = base_state.namespace_id;
        let base_workflow_id = base_state.workflow_id.clone();
        seed_base_run(
            &store,
            base_run_key,
            base_state.clone(),
            vec![
                history_event(
                    1,
                    fixed_now(),
                    HistoryEventKind::WorkflowExecutionStarted {
                        initiator: None,
                        workflow_type: base_state.workflow_type.clone(),
                        task_queue: base_state.task_queue.clone(),
                        input: tokeira_types::Payloads::default(),
                        memo: base_state.memo.clone(),
                        search_attributes: base_state.search_attributes.clone(),
                        request_id: "start".into(),
                        header: None,
                        workflow_start_delay: base_state.workflow_start_delay,
                        completion_callbacks: base_state.completion_callbacks.clone(),
                        user_metadata: base_state.user_metadata.clone(),
                        links: base_state.links.clone(),
                        identity: "starter".into(),
                        continued_execution_run_id: None,
                        first_execution_run_id: base_state.first_execution_run_id,
                        retry_policy: base_state.retry_policy.clone(),
                        attempt: base_state.attempt,
                        workflow_execution_timeout: base_state.workflow_execution_timeout,
                        workflow_run_timeout: base_state.workflow_run_timeout,
                        workflow_task_timeout: base_state.workflow_task_timeout,
                        parent_workflow_id: base_state.parent_workflow_id.clone(),
                        parent_run_id: base_state.parent_run_id,
                        parent_namespace_id: base_state.parent_namespace_id,
                        parent_namespace_name: None,
                        parent_initiated_event_id: base_state.parent_initiated_event_id,
                        root_workflow_id: base_state.root_workflow_id.clone(),
                        root_run_id: base_state.root_run_id,
                        original_execution_run_id: base_state.original_execution_run_id,
                        continued_failure: None,
                        cron_schedule: None,
                        last_completion_result: base_state.last_completion_result.clone(),
                        versioning_info: base_state.versioning_info.clone(),
                        worker_deployment_name: base_state.worker_deployment_name.clone(),
                        priority: base_state.priority.clone(),
                    },
                ),
                history_event(
                    2,
                    fixed_now(),
                    HistoryEventKind::WorkflowTaskScheduled {
                        logical_seq: LogicalTaskSeq::ONE,
                        task_queue: base_state.task_queue.clone(),
                        workflow_task_timeout: base_state.workflow_task_timeout,
                        attempt: 1,
                    },
                ),
            ],
        )
        .await;

        let expected = RunRepository::find_latest_run(
            &store,
            base_state.namespace_id,
            &base_state.workflow_id,
        )
        .await
        .unwrap();
        RunRepository::materialize_reset_successor(
            &store,
            base_run_key,
            2,
            successor_run_id,
            expected,
            WriteFence::Unfenced,
        )
        .await
        .unwrap();

        let resolved = RunRepository::resolve_execution(
            &store,
            &ExecutionRef {
                namespace_id: base_namespace,
                workflow_id: base_workflow_id,
                run_id: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(resolved, Some(successor_run_key));

        // The cut is EXCLUSIVE of the fork event (v1.32.0 rebuilds to
        // `WorkflowTaskFinishEventId - 1`): only event 1 survives.
        let history = RunRepository::read_history(&store, successor_run_key, 0, 10)
            .await
            .unwrap();
        assert_eq!(history.len(), 1);
        assert_eq!(history[0].event_id, 1);
    }

    proptest! {
        #[test]
        fn property_reset_successor_key_consistency(
            namespace in any::<u128>(),
            workflow in "[a-z0-9-]{1,64}",
            successor in any::<u128>(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store = InMemoryStore::default();
                let base_run_key = RunKey::new();
                let successor_run_id = RunId(uuid::Uuid::from_u128(successor));
                let mut base_state = sample_state(base_run_key);
                base_state.namespace_id = NamespaceId(uuid::Uuid::from_u128(namespace));
                base_state.workflow_id = WorkflowId(workflow);
                base_state.status = ExecutionStatus::Terminated;
                base_state.closed_at = Some(fixed_now());
                base_state.pending_workflow_task = None;
                let expected_successor_key = RunKey::derive(
                    base_state.namespace_id,
                    &base_state.workflow_id,
                    successor_run_id,
                );

                seed_base_run(
                    &store,
                    base_run_key,
                    base_state.clone(),
                    vec![history_event(
                        1,
                        fixed_now(),
                        HistoryEventKind::WorkflowExecutionStarted {
                            initiator: None,
                            workflow_type: base_state.workflow_type.clone(),
                            task_queue: base_state.task_queue.clone(),
                            input: tokeira_types::Payloads::default(),
                            memo: base_state.memo.clone(),
                            search_attributes: base_state.search_attributes.clone(),
                            request_id: "start".into(),
                    header: None,
                    workflow_start_delay: base_state.workflow_start_delay,
                    completion_callbacks: base_state.completion_callbacks.clone(),
                    user_metadata: base_state.user_metadata.clone(),
                    links: base_state.links.clone(),
                    identity: "starter".into(),
                            continued_execution_run_id: None,
                            first_execution_run_id: base_state.first_execution_run_id,
                            retry_policy: base_state.retry_policy.clone(),
                            attempt: base_state.attempt,
                            workflow_execution_timeout: base_state.workflow_execution_timeout,
                            workflow_run_timeout: base_state.workflow_run_timeout,
                            workflow_task_timeout: base_state.workflow_task_timeout,
                            parent_workflow_id: base_state.parent_workflow_id.clone(),
                            parent_run_id: base_state.parent_run_id,
                            parent_namespace_id: base_state.parent_namespace_id,
                            parent_namespace_name: None,
                            parent_initiated_event_id: base_state.parent_initiated_event_id,
                            root_workflow_id: base_state.root_workflow_id.clone(),
                            root_run_id: base_state.root_run_id,
                            original_execution_run_id: base_state.original_execution_run_id,
                            continued_failure: None,
                            cron_schedule: None,
                            last_completion_result: base_state.last_completion_result.clone(),
                    versioning_info: base_state.versioning_info.clone(),
                    worker_deployment_name: base_state.worker_deployment_name.clone(),
                    priority: base_state.priority.clone(),
                        },
                    ),
                    history_event(
                        2,
                        fixed_now(),
                        HistoryEventKind::WorkflowTaskScheduled {
                            logical_seq: LogicalTaskSeq::ONE,
                            task_queue: base_state.task_queue.clone(),
                            workflow_task_timeout: base_state.workflow_task_timeout,
                            attempt: 1,
                        },
                    )],
                )
                .await;

                // Exclusive cut: forking at event 2 keeps only the start event.
                let expected = RunRepository::find_latest_run(
                    &store,
                    base_state.namespace_id,
                    &base_state.workflow_id,
                )
                .await
                .unwrap();
                RunRepository::materialize_reset_successor(
                    &store,
                    base_run_key,
                    2,
                    successor_run_id,
                    expected, WriteFence::Unfenced,
                )
                .await
                .unwrap();

                let loaded = RunRepository::load_run(&store, expected_successor_key)
                    .await
                    .unwrap();
                prop_assert!(matches!(loaded, LoadedRun::Existing(_)));
                Ok(())
            })?;
        }
    }

    // ── Property 17: Shard-filtered query correctness ──
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 14.3, 14.4, 14.5, 14.6**

    // ── Property 2: Epoch fencing rejects stale commits ─
    // Feature: runtime-sweeper-recovery
    // **Validates: Requirements 1.5**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn property_bundle_ownership_consistency(
            bundle_count in 1u32..16,
            owner_seed in any::<u64>(),
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async move {
                let store = InMemoryStore::default();
                let owner = format!("owner-{owner_seed}");
                let endpoint = "127.0.0.1:7233".to_owned();
                for bundle in 0..bundle_count {
                    let outcome = store
                        .try_acquire_bundle(ShardId(bundle), owner.clone(), endpoint.clone())
                        .await
                        .unwrap();
                    let acquired = matches!(outcome, LeaseOutcome::Acquired { .. });
                    prop_assert!(acquired);
                }
                let leases = store.list_bundle_leases().await.unwrap();
                prop_assert_eq!(leases.len(), bundle_count as usize);
                for lease in leases {
                    prop_assert_eq!(lease.owner_node_id.as_deref(), Some(owner.as_str()));
                    prop_assert_eq!(lease.node_endpoint.as_deref(), Some(endpoint.as_str()));
                    prop_assert!(lease.epoch.0 > 0);
                }
                Ok(())
            })?;
        }

        #[test]
        fn epoch_fencing_rejects_stale_commits(
            stale_epoch in 2u64..100,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let store =
                    InMemoryStore::with_shard_count(1);
                let shard_id = ShardId(0);
                let current_epoch = ShardEpoch(1);

                // Acquire a lease so the store knows
                // the current epoch.
                let outcome = store
                    .try_acquire_bundle(
                        shard_id,
                        "owner".into(),
                        "127.0.0.1:7233".into(),
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    outcome,
                    LeaseOutcome::Acquired { .. }
                ));

                let run_key = RunKey::new();
                let fence = |epoch| {
                    WriteFence::Lease(crate::ExecutionHomeFence {
                        home: shard_id,
                        owner: "owner".into(),
                        epoch,
                    })
                };
                // First commit with the correct fence
                let t = start_transition(run_key);
                let result = store
                    .commit_transition(
                        run_key,
                        t,
                        fence(current_epoch),
                    )
                    .await
                    .unwrap();
                assert!(matches!(
                    result,
                    CommitResult::Applied { .. }
                ));

                // Attempt commit with stale epoch
                let stale = ShardEpoch(stale_epoch);
                if stale != current_epoch {
                    let mut t2 = Transition {
                        expected_seq: TransitionSeq(1),
                        next_state: sample_state(run_key),
                        history_events: Default::default(),
                        event_principals: Default::default(),
                        request_dedupe_ops:
                            Default::default(),
                        activity_ops: Default::default(),
                        timer_ops: Default::default(),
                        dispatch_ops: Default::default(),
                        events_numbered_at_close: 0,
                        workflow_task_heartbeat_timed_out: false,
                        growth_limits: None, current_run_seen: None,
                    };
                    t2.next_state.transition_seq =
                        TransitionSeq(2);
                    let error = store
                        .commit_transition(
                            run_key,
                            t2,
                            fence(stale),
                        )
                        .await
                        .expect_err("a stale fence must not commit");
                    assert!(
                        error.downcast_ref::<LeaseFenceLost>().is_some(),
                        "{error:?}"
                    );
                }
            });
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn property_shard_filtered_query_correctness(
            run_count in 2usize..6usize,
        ) {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let shard_count: u32 = 4;
                let store =
                    InMemoryStore::with_shard_count(shard_count);
                let ns = NamespaceId::new();
                let mut run_shards: Vec<(RunKey, ShardId)> =
                    Vec::new();

                for idx in 0..run_count {
                    let run_key = RunKey::new();
                    let mut t = start_transition(run_key);
                    t.next_state.namespace_id = ns;
                    t.next_state.workflow_id =
                        WorkflowId(format!("wf-{idx}"));
                    let shard_id = tokeira_types::execution_home_bundle(
                        t.next_state.namespace_id.0.as_bytes(), t.next_state.workflow_id.0.as_bytes(), shard_count);
                    run_shards.push((run_key, shard_id));
                    t.next_state.workflow_execution_timeout =
                        Some(Duration::minutes(5));
                    t.next_state.workflow_run_timeout =
                        Some(Duration::minutes(10));

                    let act_id = format!("act-{idx}");
                    let act = tokeira_kernel::ActivityState {
                        last_attempt_complete_time: None,
                        cancel_requested: false,
                        pause_request_id: String::new(),
                        activity_reset: false,
                        reset_heartbeats: false,
                        started_identity: None,
                        worker_versioning: Default::default(),
                        retry_last_worker_identity: None,
                        activity_id: act_id.clone(),
                        activity_type: "activity-type".into(),
                        schedule_event_id: idx as i64 + 1,
                        task_queue: TaskQueueName(
                            "q".into(),
                        ),
                        deployment: None,
                        build_id: None,
                        retired_input: Default::default(),
                        retired_header: Default::default(),
                        last_failure: None,
                        heartbeat_details: None,
                        attempt: 1,
                        retry_policy: None,
                        schedule_to_close_timeout: Some(
                            Duration::seconds(30),
                        ),
                        schedule_to_start_timeout: None,
                        start_to_close_timeout: None,
                        heartbeat_timeout: None,
                        scheduled_at: fixed_now(),
                        kept_retry_expiration: None,
                        current_attempt_scheduled_at: Some(fixed_now()),
                        started_at: None,
                        started_event_id: None,
                        pause_info: None,
                        stamp: 0,
                        priority: None,
                        last_heartbeat_at: None,
                    };
                    t.activity_ops.push(
                        tokeira_kernel::ActivityOp::Upsert(
                            act.clone(),
                        ),
                    );
                    t.next_state
                        .activities
                        .insert(act_id.clone(), act);

                    let timer_id = format!("tmr-{idx}");
                    let tmr = timer_state(
                        &timer_id,
                        fixed_now(),
                    );
                    t.timer_ops.push(
                        tokeira_kernel::TimerOp::Upsert(
                            tmr.clone(),
                        ),
                    );
                    t.next_state
                        .timers
                        .insert(timer_id, tmr);

                    let queue = QueueKey {
                        namespace_id: ns,
                        task_queue: TaskQueueName(
                            "q".into(),
                        ),
                        task_kind: TaskKind::Activity,
                        deployment: None,
                        build_id: None,
                    };
                    t.dispatch_ops.push(
                        DispatchOp::EnqueueActivityTask {
                            queue,
                            activity_id: act_id,
                            schedule_event_id: idx as i64,
                            attempt: 1,
                            dispatch_revision: 0,
                            stamp: 0,
                            dispatch_at: OffsetDateTime::UNIX_EPOCH,
                            schedule_to_close_timeout: Some(
                                Duration::seconds(30),
                            ),
                            schedule_to_start_timeout: None,
                            start_to_close_timeout: None,
                            heartbeat_timeout: None,
                            priority: None,
                        },
                    );

                    let result = store
                        .commit_transition(
                            run_key,
                            t,
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                    assert!(matches!(
                        result,
                        CommitResult::Applied { .. }
                    ));
                }

                for target_shard_id in 0..shard_count {
                    let sid = ShardId(target_shard_id);
                    let expected_runs: Vec<RunKey> =
                        run_shards
                            .iter()
                            .filter(|(_, s)| *s == sid)
                            .map(|(rk, _)| *rk)
                            .collect();

                    let candidates = store
                        .list_recovery_candidates_for_shard(
                            sid,
                            None,
                            usize::MAX,
                        )
                        .await
                        .unwrap();
                    assert!(candidates.next.is_none());
                    let entries: Vec<_> = candidates
                        .states
                        .iter()
                        .map(crate::recovery_entries)
                        .collect();
                    let wf_tasks: Vec<_> = entries
                        .iter()
                        .filter_map(|entries| {
                            entries.dispatchable_workflow_task.as_ref()
                        })
                        .collect();
                    assert_eq!(
                        wf_tasks.len(),
                        expected_runs.len(),
                    );
                    for task in &wf_tasks {
                        assert!(
                            expected_runs
                                .contains(&task.run_key),
                        );
                    }

                    let act_tasks = store
                        .list_due_dispatchable_activity_tasks_for_shard(
                            sid,
                            OffsetDateTime::now_utc(),
                            None,
                            usize::MAX,
                        )
                        .await
                        .unwrap();
                    assert_eq!(
                        act_tasks.len(),
                        expected_runs.len(),
                    );
                    for task in &act_tasks {
                        assert!(
                            expected_runs
                                .contains(&task.task.run_key),
                        );
                    }

                    let timers = store
                        .list_due_timers_for_shard(
                            sid,
                            fixed_now(),
                            None,
                            usize::MAX,
                        )
                        .await
                        .unwrap()
                        .found;
                    assert_eq!(
                        timers.len(),
                        expected_runs.len(),
                    );
                    for timer in &timers {
                        assert!(
                            expected_runs
                                .contains(&timer.run_key),
                        );
                    }

                    let wf_timeouts: Vec<_> = entries
                        .iter()
                        .filter_map(|entries| entries.workflow_timeout.as_ref())
                        .collect();
                    assert_eq!(
                        wf_timeouts.len(),
                        expected_runs.len(),
                    );
                    for entry in &wf_timeouts {
                        assert!(
                            expected_runs
                                .contains(&entry.run_key),
                        );
                    }

                    let activities: Vec<_> = entries
                        .iter()
                        .flat_map(|entries| entries.activities.iter())
                        .collect();
                    assert_eq!(
                        activities.len(),
                        expected_runs.len(),
                    );
                    for entry in &activities {
                        assert!(
                            expected_runs
                                .contains(&entry.run_key),
                        );
                    }
                }
            });
        }
    }

    async fn commit_closed_lineage_run(
        store: &InMemoryStore,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_key: RunKey,
        run_id: RunId,
    ) {
        let mut start = start_transition(run_key);
        start.next_state.namespace_id = namespace_id;
        start.next_state.workflow_id = workflow_id.clone();
        start.next_state.run_id = run_id;
        let mut closed_state = start.next_state.clone();
        store
            .commit_transition(run_key, start, WriteFence::Unfenced)
            .await
            .unwrap();

        closed_state.transition_seq = TransitionSeq(2);
        closed_state.status = ExecutionStatus::Completed;
        closed_state.pending_workflow_task = None;
        closed_state.closed_at = Some(fixed_now());
        let close = Transition {
            expected_seq: TransitionSeq(1),
            next_state: closed_state,
            history_events: Default::default(),
            event_principals: Default::default(),
            request_dedupe_ops: Default::default(),
            activity_ops: Default::default(),
            timer_ops: Default::default(),
            dispatch_ops: Default::default(),
            events_numbered_at_close: 0,
            workflow_task_heartbeat_timed_out: false,
            growth_limits: None,
            current_run_seen: None,
        };
        store
            .commit_transition(run_key, close, WriteFence::Unfenced)
            .await
            .unwrap();
    }

    // Feature: temporal-ui-support, Property 5: authoritative workflow deletion
    // A successful purge removes every run-owned authoritative/dispatch row and
    // leaves exactly the newer Deleted projection high-water record.
    // **Validates: Requirements 9.1, 9.2, 9.4**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn property_authoritative_workflow_deletion(
            seed in any::<u128>(),
            side_row_count in 1usize..6,
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let store = InMemoryStore::with_shard_count(1);
                let run_key = RunKey(uuid::Uuid::from_u128(seed));
                let namespace_id = NamespaceId(uuid::Uuid::from_u128(seed.wrapping_add(1)));
                let workflow_id = WorkflowId(format!("delete-{seed}"));
                let run_id = RunId(uuid::Uuid::from_u128(seed.wrapping_add(2)));
                let activity_queue = QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("activity-q".to_string()),
                    task_kind: TaskKind::Activity,
                    deployment: None,
                    build_id: None,
                };

                let mut transition = start_transition(run_key);
                transition.next_state.namespace_id = namespace_id;
                transition.next_state.workflow_id = workflow_id.clone();
                transition.next_state.run_id = run_id;
                transition.next_state.status = ExecutionStatus::Terminated;
                transition.next_state.pending_workflow_task = None;
                transition.next_state.closed_at = Some(fixed_now());
                transition.next_state.last_event_id = side_row_count as i64;
                for index in 0..side_row_count {
                    let suffix = index.to_string();
                    transition.history_events.push(history_event(
                        index as i64 + 1,
                        fixed_now(),
                        HistoryEventKind::WorkflowExecutionTerminated {
                            reason: format!("terminated-{suffix}"),
                            details: None,
                            identity: "history-service".to_string(),
                            links: Vec::new(),
                        },
                    ));
                    transition.event_principals.push(None);
                    transition.request_dedupe_ops.push(RequestDedupeOp {
                        request_id: RequestId(format!("request-{suffix}")),
                    });
                    let activity_id = format!("activity-{suffix}");
                    let mut activity = activity_state(&activity_id);
                    activity.schedule_event_id = index as i64 + 1;
                    transition.activity_ops.push(ActivityOp::Upsert(activity));
                    transition.timer_ops.push(TimerOp::Upsert(timer_state(
                        &format!("timer-{suffix}"),
                        fixed_now() + Duration::minutes(1),
                    )));
                    transition.dispatch_ops.push(DispatchOp::EnqueueActivityTask {
                        queue: activity_queue.clone(),
                        activity_id,
                        schedule_event_id: index as i64 + 1,
                        attempt: 1,
                        dispatch_revision: 0,
                        stamp: 0,
                        dispatch_at: OffsetDateTime::UNIX_EPOCH,
                        schedule_to_close_timeout: None,
                        schedule_to_start_timeout: None,
                        start_to_close_timeout: None,
                        heartbeat_timeout: None,
                        priority: None,
                    });
                }
                let commit = store
                    .commit_transition(run_key, transition, WriteFence::Unfenced)
                    .await
                    .unwrap();
                prop_assert!(
                    matches!(commit, CommitResult::Applied { .. }),
                    "seed commit should apply",
                );

                store
                    .persist_to_backlog(
                        (0..side_row_count)
                            .map(|index| BacklogEntry {
                                run_key,
                                queue: activity_queue.clone(),
                                payload: crate::api::BacklogPayload::Activity {
                                    activity_id: format!("backlog-{index}"),
                                    retired_input: Default::default(),
                                    schedule_event_id: index as i64 + 1,
                                    attempt: 1,
                                    dispatch_revision: 0,
                                    stamp: 0,
                                },
                                priority: None,
                                scheduled_at: fixed_now(),
                                order: DeliveryOrder {
                                    priority_key: 3,
                                    fair_pass: 0,
                                    insertion_tie: index as u64,
                                },
                            })
                            .collect(),
                    )
                    .await
                    .unwrap();
                {
                    let mut inner = store.inner.lock().await;
                    for index in 0..side_row_count {
                        let id = format!("activity-{index}");
                        inner.activity_dispatch.insert((run_key, id.clone()), ActivityDispatchEntry {
                            key: crate::activity_dispatch_key(run_key, &id), execution_home: ShardId(0), queue_key: None,
                            task: DispatchableActivityTask {
                                run_key, queue: activity_queue.clone(), activity_id: id, schedule_event_id: index as i64 + 1,
                                attempt: 1, dispatch_revision: 0, stamp: 0, priority: None, order: None,
                            },
                            dispatch_at: fixed_now(), schedule_to_close_timeout: None, schedule_to_start_timeout: None,
                            start_to_close_timeout: None, heartbeat_timeout: None,
                        });
                    }
                }
                // An entry without a conflict left, which the deletion must remove too.
                store.inject_conflict(run_key, 0).await;

                {
                    let inner = store.inner.lock().await;
                    prop_assert_eq!(inner.history[&run_key].len(), side_row_count);
                    prop_assert_eq!(
                        inner
                            .request_dedupe
                            .values()
                            .filter(|record| record.run_key == run_key)
                            .count(),
                        side_row_count,
                    );
                    prop_assert_eq!(
                        inner
                            .timer_bucket
                            .keys()
                            .filter(|key| key.run_key == run_key)
                            .count(),
                        side_row_count,
                    );
                    prop_assert_eq!(
                        inner
                            .activity_dispatch
                            .keys()
                            .filter(|(candidate, _)| *candidate == run_key)
                            .count(),
                        side_row_count,
                    );
                    prop_assert_eq!(
                        inner
                            .dispatch_backlog
                            .iter()
                            .filter(|entry| entry.run_key == run_key)
                            .count(),
                        side_row_count,
                    );
                }

                let result = store
                    .delete_run_for_bundle(
                        run_key,
                        ShardId(0),
                        DeleteRunRequest {
                            expected_seq: TransitionSeq(1),
                            deleted_at: fixed_now() + Duration::seconds(1),
                        },
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                let DeleteRunResult::Deleted { tombstone } = result else {
                    prop_assert!(false, "closed run should be deleted: {result:?}");
                    return Ok(());
                };
                prop_assert_eq!(tombstone.transition_seq, TransitionSeq(2));
                prop_assert_eq!(
                    tombstone.context.lifecycle_state,
                    VisibilityLifecycleState::Deleted,
                );
                prop_assert!(tombstone.context.memo.0.is_empty());
                prop_assert!(tombstone.context.search_attributes.0.is_empty());

                // The first transaction leaves the run unreachable and recorded;
                // its purge removes the rest (`bounded-bulk-writes`).
                prop_assert!(matches!(
                    store.load_run(run_key).await.unwrap(),
                    LoadedRun::Absent
                ));
                store.purge_run(run_key).await.unwrap();
                prop_assert!(store.read_history_to_end(run_key, 0).await.unwrap().is_empty());
                prop_assert_eq!(
                    store
                        .resolve_execution(&ExecutionRef {
                            namespace_id,
                            workflow_id: workflow_id.clone(),
                            run_id: Some(run_id),
                        })
                        .await
                        .unwrap(),
                    None,
                );

                let inner = store.inner.lock().await;
                prop_assert!(!inner.runs.contains_key(&run_key));
                prop_assert!(!inner.history.contains_key(&run_key));
                prop_assert!(!inner.transition_audit.contains_key(&run_key));
                prop_assert!(!inner.run_shard_map.contains_key(&run_key));
                prop_assert!(!inner.conflict_injections.contains_key(&run_key));
                prop_assert!(inner.request_dedupe.values().all(|record| record.run_key != run_key));
                prop_assert!(inner.timer_bucket.keys().all(|key| key.run_key != run_key));
                prop_assert!(inner.activity_dispatch.keys().all(|(candidate, _)| *candidate != run_key));
                prop_assert!(inner.dispatch_backlog.iter().all(|entry| entry.run_key != run_key));
                prop_assert!(!inner.bulk_writes.contains_key(&run_key));
                prop_assert_eq!(inner.latest_image(run_key), Some(&tombstone));
                Ok(())
            })?;
        }
    }

    // Feature: temporal-ui-support, Property 10: current-execution pointer safety
    // Deleting the selected run conditionally clears only its pointer and never
    // exposes an older surviving execution as current.
    // **Validates: Requirements 9.3**
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        #[test]
        fn property_current_execution_pointer_safety(
            seed in any::<u128>(),
            older_count in 0usize..5,
            install_replacement in any::<bool>(),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async {
                let store = InMemoryStore::with_shard_count(1);
                store
                    .set_conflict_policy(CurrentExecutionConflictPolicy::AllowAfterClose)
                    .await;
                let namespace_id = NamespaceId(uuid::Uuid::from_u128(seed.wrapping_add(1)));
                let workflow_id = WorkflowId(format!("lineage-{seed}"));
                let mut older = Vec::new();

                for index in 0..older_count {
                    let run_key = RunKey(uuid::Uuid::from_u128(
                        seed.wrapping_add(100 + index as u128),
                    ));
                    let run_id = RunId(uuid::Uuid::from_u128(
                        seed.wrapping_add(200 + index as u128),
                    ));
                    commit_closed_lineage_run(
                        &store,
                        namespace_id,
                        &workflow_id,
                        run_key,
                        run_id,
                    )
                    .await;
                    older.push((run_key, run_id));
                }

                let target_key = RunKey(uuid::Uuid::from_u128(seed.wrapping_add(10_000)));
                let target_id = RunId(uuid::Uuid::from_u128(seed.wrapping_add(20_000)));
                commit_closed_lineage_run(
                    &store,
                    namespace_id,
                    &workflow_id,
                    target_key,
                    target_id,
                )
                .await;

                let replacement = if install_replacement {
                    let run_key = RunKey(uuid::Uuid::from_u128(seed.wrapping_add(30_000)));
                    let run_id = RunId(uuid::Uuid::from_u128(seed.wrapping_add(40_000)));
                    let mut start = start_transition(run_key);
                    start.next_state.namespace_id = namespace_id;
                    start.next_state.workflow_id = workflow_id.clone();
                    start.next_state.run_id = run_id;
                    let result = store
                        .commit_transition(run_key, start, WriteFence::Unfenced)
                        .await
                        .unwrap();
                    prop_assert!(
                        matches!(result, CommitResult::Applied { .. }),
                        "replacement start should apply",
                    );
                    Some((run_key, run_id))
                } else {
                    None
                };

                let result = store
                    .delete_run_for_bundle(
                        target_key,
                        ShardId(0),
                        DeleteRunRequest {
                            expected_seq: TransitionSeq(2),
                            deleted_at: fixed_now(),
                        },
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                prop_assert!(
                    matches!(result, DeleteRunResult::Deleted { .. }),
                    "target deletion should apply",
                );

                prop_assert_eq!(
                    store.find_latest_run(namespace_id, &workflow_id).await.unwrap(),
                    replacement.map(|(run_key, _)| run_key),
                );
                prop_assert_eq!(
                    store
                        .resolve_execution(&ExecutionRef {
                            namespace_id,
                            workflow_id: workflow_id.clone(),
                            run_id: None,
                        })
                        .await
                        .unwrap(),
                    replacement.map(|(run_key, _)| run_key),
                );
                prop_assert_eq!(
                    store
                        .resolve_execution(&ExecutionRef {
                            namespace_id,
                            workflow_id: workflow_id.clone(),
                            run_id: Some(target_id),
                        })
                        .await
                        .unwrap(),
                    None,
                );
                for (run_key, run_id) in older {
                    prop_assert_eq!(
                        store
                            .resolve_execution(&ExecutionRef {
                                namespace_id,
                                workflow_id: workflow_id.clone(),
                                run_id: Some(run_id),
                            })
                            .await
                            .unwrap(),
                        Some(run_key),
                    );
                }
                Ok(())
            })?;
        }
    }

    #[test]
    fn load_run_emits_storage_load_run_span() {
        // A thread-local tracing dispatch does not follow a future migrated to
        // another worker thread. Keep this instrumentation assertion on one
        // thread so parallel test load cannot make the span nondeterministic.
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let buffer = SpanNames::default();
        let subscriber = tracing_subscriber::registry().with(buffer.clone());
        // This test is the crate's sole subscriber installer. A global default
        // avoids the static-callsite interest race that a thread-local dispatch
        // has with parallel tests invoking `load_run` first.
        tracing::subscriber::set_global_default(subscriber)
            .expect("storage tests should install one tracing subscriber");

        rt.block_on(async {
            let store = InMemoryStore::default();
            let run_key = RunKey::new();
            seed_base_run(&store, run_key, sample_state(run_key), Vec::new()).await;

            let _ = store.load_run(run_key).await.unwrap();
        });

        let names = buffer.0.lock().unwrap().clone();
        assert!(names.iter().any(|name| name == "storage.load_run"));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: configuration-policy, Property 9: task-queue CAS concurrency
        #[test]
        fn task_queue_cas_admits_one_successor_and_retry_preserves_both_updates(
            namespace in any::<u128>(),
            first_weight in 0.001f32..1000.0,
            second_weight in 0.001f32..1000.0,
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let store = Arc::new(InMemoryStore::default());
                let base = StoredTaskQueueConfig {
                    namespace_id: NamespaceId(uuid::Uuid::from_u128(namespace)),
                    task_queue: TaskQueueName("cas-queue".to_owned()),
                    kind: StoredTaskQueueConfigKind::Activity,
                    revision: 999,
                    queue_rate_limit: None,
                    queue_rate_limit_metadata: None,
                    fairness_key_rate_limit_default: None,
                    fairness_key_rate_limit_metadata: None,
                    fairness_weight_overrides: BTreeMap::new(),
                };
                prop_assert_eq!(
                    store
                        .compare_and_swap_task_queue_config(base.clone(), None)
                        .await
                        .unwrap(),
                    TaskQueueConfigCasResult::Applied { revision: 1 }
                );

                let mut first = base.clone();
                first
                    .fairness_weight_overrides
                    .insert("first".to_owned(), first_weight);
                let mut second = base;
                second
                    .fairness_weight_overrides
                    .insert("second".to_owned(), second_weight);
                let (first_result, second_result) = tokio::join!(
                    store.compare_and_swap_task_queue_config(first.clone(), Some(1)),
                    store.compare_and_swap_task_queue_config(second.clone(), Some(1)),
                );
                let first_result = first_result.unwrap();
                let second_result = second_result.unwrap();
                prop_assert_eq!(
                    [first_result, second_result]
                        .into_iter()
                        .filter(|result| matches!(
                            result,
                            TaskQueueConfigCasResult::Applied { revision: 2 }
                        ))
                        .count(),
                    1
                );
                prop_assert_eq!(
                    [first_result, second_result]
                        .into_iter()
                        .filter(|result| matches!(result, TaskQueueConfigCasResult::Conflict))
                        .count(),
                    1
                );

                let key = first.key();
                let durable = store
                    .load_task_queue_config(&key)
                    .await
                    .unwrap()
                    .expect("winning record");
                prop_assert_eq!(durable.revision, 2);
                let retry = if first_result == TaskQueueConfigCasResult::Conflict {
                    first
                } else {
                    second
                };
                prop_assert_eq!(
                    store
                        .compare_and_swap_task_queue_config(retry, Some(2))
                        .await
                        .unwrap(),
                    TaskQueueConfigCasResult::Applied { revision: 3 }
                );
                prop_assert_eq!(
                    store
                        .load_task_queue_config(&key)
                        .await
                        .unwrap()
                        .expect("retried record")
                        .revision,
                    3
                );
                Ok(())
            })?;
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: scoped-worker-authorization, Property 6: Provenance-store state machine
        #[test]
        fn worker_task_provenance_store_matches_reference_state_machine(
            namespace in any::<u128>(),
            operations in prop::collection::vec((0u8..4, any::<u8>(), any::<bool>()), 1..80),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let store = InMemoryStore::default();
                let base = OffsetDateTime::now_utc();
                let mut reference = HashMap::<[u8; 32], WorkerTaskProvenance>::new();
                for (operation, token_seed, variant) in operations {
                    let token = [token_seed; 8];
                    let digest = crate::worker_task_token_digest(&token);
                    let record = WorkerTaskProvenance {
                        token_digest: digest,
                        origin: WorkerTaskOrigin {
                            namespace_id: NamespaceId(uuid::Uuid::from_u128(namespace)),
                            normal_task_queue: TaskQueueName(if variant {
                                "queue-a".to_owned()
                            } else {
                                "queue-b".to_owned()
                            }),
                            task_class: if variant {
                                WorkerTaskClass::Workflow
                            } else {
                                WorkerTaskClass::Activity
                            },
                            deployment: DeploymentId("payments".to_owned()),
                            build_id: BuildId("build-a".to_owned()),
                        },
                        expires_at: if variant {
                            base + Duration::hours(2)
                        } else {
                            base - Duration::hours(2)
                        },
                        created_at: base,
                    };
                    match operation {
                        0 => {
                            let expected = match reference.get(&digest) {
                                Some(existing) if existing == &record => Ok(ProvenancePut::AlreadyPresent),
                                Some(_) => Err(WorkerTaskProvenanceError::DigestConflict),
                                None => {
                                    reference.insert(digest, record.clone());
                                    Ok(ProvenancePut::Inserted)
                                }
                            };
                            prop_assert_eq!(
                                WorkerTaskProvenanceStore::put(&store, record).await,
                                expected
                            );
                        }
                        1 => {
                            let expected = reference
                                .get(&digest)
                                .filter(|record| record.expires_at > OffsetDateTime::now_utc())
                                .cloned();
                            prop_assert_eq!(
                                WorkerTaskProvenanceStore::get(&store, digest).await.unwrap(),
                                expected
                            );
                        }
                        2 => {
                            WorkerTaskProvenanceStore::delete(&store, digest)
                                .await
                                .unwrap();
                            reference.remove(&digest);
                        }
                        _ => {
                            let limit = usize::from(token_seed % 4);
                            let mut expired = reference
                                .values()
                                .filter(|record| record.expires_at <= base)
                                .map(|record| (record.expires_at, record.token_digest))
                                .collect::<Vec<_>>();
                            expired.sort_unstable();
                            expired.truncate(limit);
                            let removed = WorkerTaskProvenanceStore::delete_expired(
                                &store,
                                base,
                                limit,
                            )
                            .await
                            .unwrap();
                            prop_assert_eq!(removed, expired.len());
                            for (_, expired_digest) in expired {
                                reference.remove(&expired_digest);
                            }
                        }
                    }
                }
                for (digest, record) in reference {
                    let expected = (record.expires_at > OffsetDateTime::now_utc())
                        .then_some(record);
                    prop_assert_eq!(
                        WorkerTaskProvenanceStore::get(&store, digest).await.unwrap(),
                        expected
                    );
                }
                Ok(())
            })?;
        }
    }

    /// One generated mutation applied through the public repository surface
    /// when seeding a store for the snapshot properties.
    #[derive(Clone, Debug)]
    enum SnapshotSeedOp {
        StartRun {
            workflow_id: String,
            with_history: bool,
            with_timer: bool,
            with_activity: bool,
            with_dedupe: bool,
        },
        PutDeployment {
            name: String,
        },
        PutTaskQueueConfig {
            queue: String,
        },
        PutProvenance {
            digest_seed: u8,
        },
        AcquireLease {
            shard: u8,
            owner_seed: u8,
        },
    }

    fn snapshot_seed_op() -> impl Strategy<Value = SnapshotSeedOp> {
        prop_oneof![
            (
                "[a-z]{1,8}",
                any::<bool>(),
                any::<bool>(),
                any::<bool>(),
                any::<bool>(),
            )
                .prop_map(
                    |(workflow_id, with_history, with_timer, with_activity, with_dedupe)| {
                        SnapshotSeedOp::StartRun {
                            workflow_id,
                            with_history,
                            with_timer,
                            with_activity,
                            with_dedupe,
                        }
                    }
                ),
            "[a-z]{1,8}".prop_map(|name| SnapshotSeedOp::PutDeployment { name }),
            "[a-z]{1,8}".prop_map(|queue| SnapshotSeedOp::PutTaskQueueConfig { queue }),
            any::<u8>().prop_map(|digest_seed| SnapshotSeedOp::PutProvenance { digest_seed }),
            (0u8..8, any::<u8>())
                .prop_map(|(shard, owner_seed)| SnapshotSeedOp::AcquireLease { shard, owner_seed }),
        ]
    }

    fn seeded_start_transition(run_key: RunKey, op: &SnapshotSeedOp) -> Transition {
        let SnapshotSeedOp::StartRun {
            workflow_id,
            with_history,
            with_timer,
            with_activity,
            with_dedupe,
        } = op
        else {
            panic!("seeded_start_transition takes a StartRun op");
        };
        let mut transition = start_transition(run_key);
        transition.next_state.workflow_id = WorkflowId(workflow_id.clone());
        if *with_history {
            transition.history_events.push(HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 1,
                happened_at: fixed_now(),
                kind: HistoryEventKind::WorkflowTaskScheduled {
                    logical_seq: LogicalTaskSeq(1),
                    task_queue: TaskQueueName("queue".into()),
                    workflow_task_timeout: Duration::seconds(10),
                    attempt: 1,
                },
            });
            transition.event_principals.push(Some(EventPrincipal {
                principal_type: "jwt".into(),
                name: "operator".into(),
            }));
        }
        if *with_timer {
            transition
                .timer_ops
                .push(TimerOp::Upsert(tokeira_kernel::TimerState {
                    timer_id: "timer-1".into(),
                    started_event_id: 3,
                    fire_at: fixed_now(),
                }));
        }
        if *with_activity {
            transition
                .activity_ops
                .push(ActivityOp::Upsert(activity_state("activity-1")));
            transition
                .dispatch_ops
                .push(DispatchOp::EnqueueActivityTask {
                    queue: QueueKey {
                        namespace_id: transition.next_state.namespace_id,
                        task_queue: TaskQueueName("activity-q".into()),
                        task_kind: TaskKind::Activity,
                        deployment: None,
                        build_id: None,
                    },
                    activity_id: "activity-1".to_owned(),
                    schedule_event_id: 7,
                    attempt: 1,
                    dispatch_revision: 0,
                    stamp: 0,
                    dispatch_at: fixed_now(),
                    schedule_to_close_timeout: Some(Duration::seconds(30)),
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: Some(Duration::seconds(20)),
                    heartbeat_timeout: None,
                    priority: None,
                });
        }
        if *with_dedupe {
            transition.request_dedupe_ops.push(RequestDedupeOp {
                request_id: RequestId(format!("req-{workflow_id}")),
            });
        }
        transition
    }

    async fn apply_snapshot_seed_ops(store: &InMemoryStore, ops: &[SnapshotSeedOp]) {
        for op in ops {
            match op {
                SnapshotSeedOp::StartRun { .. } => {
                    let run_key = RunKey::new();
                    store
                        .commit_transition(
                            run_key,
                            seeded_start_transition(run_key, op),
                            WriteFence::Unfenced,
                        )
                        .await
                        .unwrap();
                }
                SnapshotSeedOp::PutDeployment { name } => {
                    store
                        .put_deployment(sample_deployment(NamespaceId::new(), name), None)
                        .await
                        .unwrap();
                }
                SnapshotSeedOp::PutTaskQueueConfig { queue } => {
                    store
                        .compare_and_swap_task_queue_config(
                            StoredTaskQueueConfig {
                                namespace_id: NamespaceId::new(),
                                task_queue: TaskQueueName(queue.clone()),
                                kind: StoredTaskQueueConfigKind::Workflow,
                                revision: 0,
                                queue_rate_limit: Some(7.5),
                                queue_rate_limit_metadata: None,
                                fairness_key_rate_limit_default: None,
                                fairness_key_rate_limit_metadata: None,
                                fairness_weight_overrides: BTreeMap::new(),
                            },
                            None,
                        )
                        .await
                        .unwrap();
                }
                SnapshotSeedOp::PutProvenance { digest_seed } => {
                    let _ = WorkerTaskProvenanceStore::put(
                        store,
                        WorkerTaskProvenance {
                            token_digest: [*digest_seed; 32],
                            origin: WorkerTaskOrigin {
                                namespace_id: NamespaceId::new(),
                                normal_task_queue: TaskQueueName("queue".into()),
                                task_class: WorkerTaskClass::Workflow,
                                deployment: DeploymentId("payments".to_owned()),
                                build_id: BuildId("build-a".to_owned()),
                            },
                            expires_at: fixed_now() + Duration::hours(2),
                            created_at: fixed_now(),
                        },
                    )
                    .await;
                }
                SnapshotSeedOp::AcquireLease { shard, owner_seed } => {
                    store
                        .try_acquire_bundle(
                            ShardId(u32::from(*shard)),
                            format!("owner-{owner_seed}"),
                            "127.0.0.1:7233".to_owned(),
                        )
                        .await
                        .unwrap();
                }
            }
        }
    }

    /// Commit one run per entry of `runs`, each holding the listed activities
    /// with their optional heartbeat times (seconds after `fixed_now`).
    async fn store_with_heartbeat_times(
        runs: &[BTreeMap<String, Option<i64>>],
    ) -> (
        InMemoryStore,
        Vec<(RunKey, BTreeMap<String, Option<OffsetDateTime>>)>,
    ) {
        let store = InMemoryStore::default();
        let mut expected = Vec::new();
        for activities in runs {
            let run_key = RunKey::new();
            let mut transition = start_transition(run_key);
            let mut times = BTreeMap::new();
            for (activity_id, offset) in activities {
                let mut activity = activity_state(activity_id);
                activity.last_heartbeat_at =
                    offset.map(|offset| fixed_now() + Duration::nanoseconds(offset));
                times.insert(activity_id.clone(), activity.last_heartbeat_at);
                transition
                    .next_state
                    .activities
                    .insert(activity_id.clone(), activity.clone());
                transition.activity_ops.push(ActivityOp::Upsert(activity));
            }
            store
                .commit_transition(run_key, transition, WriteFence::Unfenced)
                .await
                .unwrap();
            expected.push((run_key, times));
        }
        (store, expected)
    }

    fn framed_snapshot_extension(magic: u32, sections: &[ExtensionSection]) -> Vec<u8> {
        postcard::to_allocvec(&(magic, sections)).unwrap()
    }

    fn run_state_section(runs: &[(RunKey, Vec<u8>)]) -> ExtensionSection {
        ExtensionSection {
            tag: RUN_STATE_EXTENSION_SECTION,
            payload: postcard::to_allocvec(&runs).unwrap(),
        }
    }

    /// One way to make the bytes after a snapshot's document not a well-formed
    /// snapshot extension.
    #[derive(Clone, Debug)]
    enum MalformedSnapshotExtension {
        WrongMagic(u32),
        Truncated(prop::sample::Index),
        Trailing(Vec<u8>),
        RepeatedTag,
        UnknownRun,
        RunListedTwice,
        BadRunExtension(Vec<u8>),
    }

    fn arb_malformed_snapshot_extension() -> impl Strategy<Value = MalformedSnapshotExtension> {
        prop_oneof![
            any::<u32>()
                .prop_filter("not the magic", |magic| *magic != SNAPSHOT_EXTENSION_MAGIC)
                .prop_map(MalformedSnapshotExtension::WrongMagic),
            any::<prop::sample::Index>().prop_map(MalformedSnapshotExtension::Truncated),
            prop::collection::vec(any::<u8>(), 1..8).prop_map(MalformedSnapshotExtension::Trailing),
            Just(MalformedSnapshotExtension::RepeatedTag),
            Just(MalformedSnapshotExtension::UnknownRun),
            Just(MalformedSnapshotExtension::RunListedTwice),
            // Never a valid state extension: empty, or not opened by its magic.
            prop::collection::vec(any::<u8>(), 0..8)
                .prop_filter("not the state extension magic", |bytes| {
                    !matches!(
                        postcard::take_from_bytes::<u32>(bytes),
                        Ok((magic, _)) if magic == crate::codec::WORKFLOW_STATE_EXTENSION_MAGIC
                    )
                })
                .prop_map(MalformedSnapshotExtension::BadRunExtension),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // Feature: activity-heartbeat-time, Property 9: Snapshots carry the times and
        // stay compatible
        #[test]
        fn property_snapshots_carry_heartbeat_times(
            runs in prop::collection::vec(
                prop::collection::btree_map(
                    "[a-z]{1,6}",
                    prop::option::of(-1_000_000_000_000i64..1_000_000_000_000),
                    0..4,
                ),
                0..4,
            ),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let (store, expected) = store_with_heartbeat_times(&runs).await;
                let snapshot = store.snapshot().await.unwrap();
                let restored = InMemoryStore::from_snapshot(&snapshot).unwrap();
                for (run_key, times) in &expected {
                    let LoadedRun::Existing(state) = restored.load_run(*run_key).await.unwrap()
                    else {
                        panic!("restored run {run_key:?} is missing");
                    };
                    for (activity_id, time) in times {
                        prop_assert_eq!(state.activities[activity_id].last_heartbeat_at, *time);
                    }
                }
                prop_assert_eq!(&restored.snapshot().await.unwrap(), &snapshot);
                // Ready runs carry tag 3 even without heartbeat times; an empty
                // store still needs no snapshot extension.
                prop_assert_eq!(snapshot_trailer(&snapshot).is_empty(), expected.is_empty());
                Ok(())
            })?;
        }

        // Feature: activity-heartbeat-time, Property 10: Malformed snapshot
        // extensions are rejected
        #[test]
        fn property_malformed_snapshot_extensions_are_rejected(
            malformed in arb_malformed_snapshot_extension(),
            unknown_tag in (NEXUS_ENDPOINT_SECTION + 1)..64,
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let runs = [BTreeMap::from([("a".to_owned(), Some(5))])];
                let (store, expected) = store_with_heartbeat_times(&runs).await;
                let run_key = expected[0].0;
                let snapshot = store.snapshot().await.unwrap();
                let document = &snapshot[..snapshot.len() - snapshot_trailer(&snapshot).len()];
                let run_extension = encode_state_extension(
                    &match store.load_run(run_key).await.unwrap() {
                        LoadedRun::Existing(state) => state,
                        LoadedRun::Absent => panic!("seeded run is missing"),
                    },
                )
                .unwrap();
                let valid = run_state_section(&[(run_key, run_extension.clone())]);

                // An unknown tag next to the known section is ignored.
                let mut tolerant = document.to_vec();
                tolerant.extend(framed_snapshot_extension(
                    SNAPSHOT_EXTENSION_MAGIC,
                    &[
                        valid.clone(),
                        ExtensionSection { tag: unknown_tag, payload: vec![1, 2, 3] },
                    ],
                ));
                prop_assert!(InMemoryStore::from_snapshot(&tolerant).is_ok());

                let full = framed_snapshot_extension(SNAPSHOT_EXTENSION_MAGIC, std::slice::from_ref(&valid));
                let magic_len = postcard::to_allocvec(&SNAPSHOT_EXTENSION_MAGIC).unwrap().len();
                let suffix = match &malformed {
                    MalformedSnapshotExtension::WrongMagic(magic) => {
                        framed_snapshot_extension(*magic, std::slice::from_ref(&valid))
                    }
                    // Cut after the magic, so the bytes still open an extension.
                    MalformedSnapshotExtension::Truncated(cut) => {
                        full[..magic_len + cut.index(full.len() - magic_len)].to_vec()
                    }
                    MalformedSnapshotExtension::Trailing(extra) => {
                        let mut bytes = full.clone();
                        bytes.extend_from_slice(extra);
                        bytes
                    }
                    MalformedSnapshotExtension::RepeatedTag => framed_snapshot_extension(
                        SNAPSHOT_EXTENSION_MAGIC,
                        &[valid.clone(), valid.clone()],
                    ),
                    MalformedSnapshotExtension::UnknownRun => framed_snapshot_extension(
                        SNAPSHOT_EXTENSION_MAGIC,
                        &[run_state_section(&[(RunKey::new(), run_extension.clone())])],
                    ),
                    MalformedSnapshotExtension::RunListedTwice => framed_snapshot_extension(
                        SNAPSHOT_EXTENSION_MAGIC,
                        &[run_state_section(&[
                            (run_key, run_extension.clone()),
                            (run_key, run_extension.clone()),
                        ])],
                    ),
                    MalformedSnapshotExtension::BadRunExtension(bytes) => {
                        framed_snapshot_extension(
                            SNAPSHOT_EXTENSION_MAGIC,
                            &[run_state_section(&[(run_key, bytes.clone())])],
                        )
                    }
                };
                let mut bytes = document.to_vec();
                bytes.extend_from_slice(&suffix);
                let result = InMemoryStore::from_snapshot(&bytes);
                if matches!(malformed, MalformedSnapshotExtension::WrongMagic(_)) {
                    // Bytes that do not open an extension are refused as before.
                    prop_assert!(
                        matches!(result, Err(SnapshotError::TrailingBytes(count)) if count == suffix.len())
                    );
                } else {
                    prop_assert!(
                        matches!(result, Err(SnapshotError::Extension(_))),
                        "expected an extension error, got {:?}",
                        result.err()
                    );
                }
                Ok(())
            })?;
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: inmemory-store-snapshots, Property 1: snapshot round-trip identity
        #[test]
        fn property_snapshot_round_trip_identity(
            ops in prop::collection::vec(snapshot_seed_op(), 0..12),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let store = InMemoryStore::default();
                apply_snapshot_seed_ops(&store, &ops).await;
                let first = store.snapshot().await.unwrap();
                // Same store, no writes in between: bytes are deterministic.
                prop_assert_eq!(&first, &store.snapshot().await.unwrap());
                // Restored store holds fresh HashMap instances with new random
                // iteration order; canonical sorted-pair encoding makes byte
                // identity the state-identity check.
                let restored = InMemoryStore::from_snapshot(&first).unwrap();
                prop_assert_eq!(first, restored.snapshot().await.unwrap());
                Ok(())
            })?;
        }

        // Feature: inmemory-store-snapshots, Property 2: malformed input refused
        #[test]
        fn property_snapshot_malformed_input_refused(
            ops in prop::collection::vec(snapshot_seed_op(), 0..4),
            other_version in any::<u32>(),
            garbage in prop::collection::vec(any::<u8>(), 0..64),
            trailing in prop::collection::vec(any::<u8>(), 1..16),
            cut in any::<prop::sample::Index>(),
        ) {
            prop_assume!(!matches!(other_version, SNAPSHOT_FORMAT_VERSION | SNAPSHOT_V9 | SNAPSHOT_V8));
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let store = InMemoryStore::default();
                apply_snapshot_seed_ops(&store, &ops).await;
                let snapshot = store.snapshot().await.unwrap();

                // (a) Same payload re-stamped with another version: refused by
                // the version check alone, naming both versions.
                let (_, payload) = postcard::take_from_bytes::<u32>(&snapshot).unwrap();
                let mut restamped = postcard::to_allocvec(&other_version).unwrap();
                restamped.extend_from_slice(payload);
                match InMemoryStore::from_snapshot(&restamped) {
                    Err(SnapshotError::VersionMismatch { found, supported }) => {
                        prop_assert_eq!(found, other_version);
                        prop_assert_eq!(supported, SNAPSHOT_FORMAT_VERSION);
                    }
                    other => prop_assert!(false, "expected VersionMismatch, got {other:?}"),
                }

                // (b) Any proper prefix of the positional document fails to
                // decode. Removing the whole optional extension remains valid.
                let trailer = snapshot_trailer(&snapshot);
                let cut_at = cut.index(snapshot.len() - trailer.len());
                prop_assert!(matches!(
                    InMemoryStore::from_snapshot(&snapshot[..cut_at]),
                    Err(SnapshotError::Decode(_))
                ));

                // (c) Trailing bytes after a decodable payload are refused.
                let mut padded = snapshot.clone();
                padded.extend_from_slice(&trailing);
                if trailer.is_empty() {
                    prop_assert!(matches!(
                        InMemoryStore::from_snapshot(&padded),
                        Err(SnapshotError::TrailingBytes(count)) if count == trailing.len()
                    ));
                } else {
                    prop_assert!(matches!(InMemoryStore::from_snapshot(&padded), Err(SnapshotError::Extension(_))));
                }

                // (d) Arbitrary bytes never panic (any Result is acceptable).
                let _ = InMemoryStore::from_snapshot(&garbage);
                Ok(())
            })?;
        }

        // Feature: inmemory-store-snapshots, Property 3: test-only state reset
        #[test]
        fn property_test_only_state_never_survives_restore(
            ops in prop::collection::vec(snapshot_seed_op(), 1..8),
            injected_conflicts in 1usize..5,
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async {
                let store = InMemoryStore::default();
                apply_snapshot_seed_ops(&store, &ops).await;
                let clean = store.snapshot().await.unwrap();

                let injected_key = RunKey::new();
                store.inject_conflict(injected_key, injected_conflicts).await;
                store
                    .set_conflict_policy(CurrentExecutionConflictPolicy::AllowAfterClose)
                    .await;
                let injected = store.snapshot().await.unwrap();
                // Test-only hooks are invisible in the bytes.
                prop_assert_eq!(&clean, &injected);

                let restored = InMemoryStore::from_snapshot(&injected).unwrap();
                {
                    let state = restored.inner.lock().await;
                    prop_assert!(state.conflict_injections.is_empty());
                    prop_assert_eq!(
                        state.conflict_policy,
                        CurrentExecutionConflictPolicy::default()
                    );
                }
                // Behavioral check: a commit against the key that had injected
                // conflicts applies cleanly on the restored store.
                let result = restored
                    .commit_transition(
                        injected_key,
                        start_transition(injected_key),
                        WriteFence::Unfenced,
                    )
                    .await
                    .unwrap();
                let applied = matches!(result, CommitResult::Applied { .. });
                prop_assert!(applied);
                Ok(())
            })?;
        }
    }

    #[tokio::test]
    async fn memory_activity_retry_expirations_survive_snapshot() {
        let store = InMemoryStore::default();
        let mut state = crate::activity_dispatch_tests::retry_expiration_round_trip(&store).await;
        let bytes = store.snapshot().await.unwrap();
        assert_eq!(u32::from(bytes[0]), SNAPSHOT_V8);
        let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
        assert_eq!(
            restored.load_run(state.run_key).await.unwrap(),
            LoadedRun::Existing(state.clone())
        );

        // Relabel only the nested run tag to exercise an older snapshot
        // reader's unknown-section path while retaining its other run data.
        let magic = crate::codec::WORKFLOW_STATE_EXTENSION_MAGIC;
        let mut sections =
            decode_extension(magic, &encode_state_extension(&state).unwrap()).unwrap();
        sections
            .iter_mut()
            .find(|s| s.tag == crate::codec::ACTIVITY_RETRY_EXPIRATIONS_SECTION)
            .unwrap()
            .tag = u32::MAX;
        let run =
            run_state_section(&[(state.run_key, encode_extension(magic, &sections).unwrap())]);
        let mut old = bytes[..bytes.len() - snapshot_trailer(&bytes).len()].to_vec();
        old.extend(framed_snapshot_extension(SNAPSHOT_EXTENSION_MAGIC, &[run]));
        for activity in state.activities.values_mut() {
            activity.kept_retry_expiration = None;
        }
        let previous = InMemoryStore::from_snapshot(&old).unwrap();
        assert_eq!(
            previous.load_run(state.run_key).await.unwrap(),
            LoadedRun::Existing(state)
        );
    }

    #[tokio::test]
    async fn empty_store_snapshot_round_trips() {
        let store = InMemoryStore::default();
        let snapshot = store.snapshot().await.unwrap();
        let restored = InMemoryStore::from_snapshot(&snapshot).unwrap();
        assert_eq!(restored.snapshot().await.unwrap(), snapshot);
    }

    // Changing the stamp alone can fail in the positional decoder because
    // each version 9 run has an inherited build slot. Use the target layout
    // too, so the extension check itself must reject the mismatched data.
    async fn assert_snapshot_version_disagreement(store: &InMemoryStore, mut bytes: Vec<u8>) {
        let state = store.inner.lock().await;
        let mut mismatch = if u32::from(bytes[0]) == SNAPSHOT_V8 {
            postcard::to_allocvec(&(SNAPSHOT_V9, SnapshotDocV9::capture(&state))).unwrap()
        } else {
            postcard::to_allocvec(&(SNAPSHOT_V8, SnapshotDocV8Write::capture(&state))).unwrap()
        };
        mismatch.extend_from_slice(snapshot_trailer(&bytes));
        assert!(matches!(
            InMemoryStore::from_snapshot(&mismatch),
            Err(SnapshotError::Extension(_))
        ));
        bytes[0] = mismatch[0];
        assert!(InMemoryStore::from_snapshot(&bytes).is_err());
    }

    #[tokio::test]
    async fn nexus_attempt_snapshot_protects_the_required_extension() {
        let store = InMemoryStore::default();
        let key = RunKey::new();
        let mut run = sample_state(key);
        let now = run.started_at;
        run.admitted_updates.insert("u".into());
        run.held_update_callbacks.insert(
            "u".into(),
            vec![tokeira_kernel::WorkflowUpdateOptionsUpdate {
                update_id: "u".into(),
                attached_request_id: "r".into(),
                attached_completion_callbacks: vec![vec![0, 255]],
            }],
        );
        run.pending_nexus_operations.insert(
            "op".into(),
            tokeira_kernel::PendingNexusOperation {
                delivery_stopped: false,
                operation_id: "op".into(),
                scheduled_event_id: 7,
                endpoint: "e".into(),
                service: "s".into(),
                operation: "n".into(),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
                scheduled_at: now,
                started: true,
                started_at: Some(now),
                attempt: 1,
                last_attempt_complete_time: None,
                last_attempt_failure: None,
                next_attempt_at: None,
                operation_token: "token".into(),
                input: Default::default(),
                cancellation: None,
            },
        );
        store.inner.lock().await.seed_snapshot_run(run);
        let old = store.snapshot().await.unwrap();
        assert_eq!(old[0], 8);
        assert_snapshot_version_disagreement(&store, old.clone()).await;
        assert!(
            InMemoryStore::from_snapshot(&old)
                .unwrap()
                .inner
                .lock()
                .await
                .runs[&key]
                .pending_nexus_operations["op"]
                .last_attempt_complete_time
                .is_none()
        );
        for (time, stopped) in [(Some(now), false), (None, true), (Some(now), true)] {
            {
                let mut inner = store.inner.lock().await;
                let op = inner
                    .runs
                    .get_mut(&key)
                    .unwrap()
                    .pending_nexus_operations
                    .get_mut("op")
                    .unwrap();
                op.last_attempt_complete_time = time;
                op.started = !stopped;
                op.started_at = (!stopped).then_some(now);
                op.delivery_stopped = stopped;
            }
            let snapshot = store.snapshot().await.unwrap();
            assert_eq!(snapshot[0], 9);
            let restored = InMemoryStore::from_snapshot(&snapshot).unwrap();
            {
                let inner = restored.inner.lock().await;
                let run = &inner.runs[&key];
                assert_eq!(run.held_update_callbacks["u"][0].attached_request_id, "r");
                let op = &run.pending_nexus_operations["op"];
                assert_eq!(op.last_attempt_complete_time, time);
                assert_eq!(op.delivery_stopped, stopped);
            }
            assert_eq!(restored.snapshot().await.unwrap(), snapshot);
            let positional = &snapshot[..snapshot.len() - snapshot_trailer(&snapshot).len()];
            assert!(matches!(
                InMemoryStore::from_snapshot(positional),
                Err(SnapshotError::Extension(_))
            ));
            assert_snapshot_version_disagreement(&store, snapshot).await;
        }

        // A second reason to choose 9 must not mask a lost delivery stop.
        {
            let mut inner = store.inner.lock().await;
            inner.runs.get_mut(&key).unwrap().versioning_info = Some(WorkflowVersioningInfo {
                declined_target_version_upgrade: Some(tokeira_kernel::VersionTarget::Unversioned),
                declined_revision: 7,
                ..Default::default()
            });
            let mut events = scheduled_events(1, 1);
            events[0].kind = HistoryEventKind::NexusOperationCanceledWithFailure {
                operation_id: "other".into(),
                scheduled_event_id: 2,
                failure: tokeira_types::Payload::new(vec![1, 2, 3]),
            };
            inner.history.insert(key, events);
        }
        let mixed = store.snapshot().await.unwrap();
        assert_eq!(mixed[0], 9);
        let restored = InMemoryStore::from_snapshot(&mixed).unwrap();
        let inner = restored.inner.lock().await;
        let run = &inner.runs[&key];
        assert_eq!(run.versioning_info.as_ref().unwrap().declined_revision, 7);
        assert!(run.pending_nexus_operations["op"].delivery_stopped);
        assert!(matches!(
            inner.history[&key][0].kind,
            HistoryEventKind::NexusOperationCanceledWithFailure { .. }
        ));
        assert!(matches!(
            InMemoryStore::from_snapshot(&mixed[..mixed.len() - snapshot_trailer(&mixed).len()]),
            Err(SnapshotError::Extension(_))
        ));
    }

    // Version 8 on the release branch embeds the three-field TKH2 event
    // twice. The second event starts immediately after the first one's
    // target option. No annotation bytes or revision precede its ID.
    pub(super) fn released_snapshot_8(key: RunKey, successor: bool) -> Vec<u8> {
        let mut bytes = vec![8, 0, 0, 0, 0, u8::from(successor)];
        if successor {
            let intent = crate::IntentKey {
                source_run: key,
                close_seq: TransitionSeq(2),
                kind: crate::IntentKind::Successor,
                ordinal: 0,
            };
            bytes.extend(
                postcard::to_allocvec(&(intent, intent, ShardId(0), fixed_now(), false)).unwrap(),
            );
            bytes.extend_from_slice(
                &crate::outbound::intent_codec::tests::released_successor()[1..],
            );
        }
        bytes.extend([0; 11]);
        let events: &[u8] = &[
            2, 2, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 8, 1, 2, 1, 0, 0, 0, 0, 0, 1, 1, 0, 4, 228, 30,
            1, 0, 0, 0, 0, 0, 0, 0, 41, 2, 111, 112, 14, 1, 101, 1, 115, 1, 110, 0,
        ];
        bytes.extend(postcard::to_allocvec(&(1u32, key)).unwrap());
        bytes.extend_from_slice(events);
        bytes.extend([0; 2]);
        bytes.extend(postcard::to_allocvec(&(1u32, key, 1u32, key, TransitionSeq(1))).unwrap());
        bytes.extend_from_slice(events);
        bytes.extend([0; 12]);
        bytes.push(1);
        bytes
    }

    #[tokio::test]
    async fn released_snapshot_8_restores_history_audit_and_successor() {
        let key = RunKey(uuid::Uuid::nil());
        for successor in [false, true] {
            let bytes = released_snapshot_8(key, successor);
            let store = InMemoryStore::from_snapshot(&bytes).unwrap();
            {
                let mut inner = store.inner.lock().await;
                let events = &inner.history[&key];
                assert_eq!(events, &inner.transition_audit[&key][0].history_events);
                assert!(matches!(
                    events[0].kind,
                    HistoryEventKind::WorkflowTaskStarted {
                        target_revision_number: 0,
                        ..
                    }
                ));
                assert!(events[0].event_group_markers.is_empty());
                assert!(events[0].user_metadata.is_none());
                assert!(matches!(
                    events[1].kind,
                    HistoryEventKind::NexusOperationCanceled { .. }
                ));
                if successor {
                    let crate::IntentPayload::Successor { start } =
                        &mut inner.outbound_intents.values_mut().next().unwrap().payload
                    else {
                        panic!("expected successor")
                    };
                    assert!(start.advice_policy.target_version_changed_enabled);
                    assert_eq!(
                        start
                            .inherited_versioning_info
                            .as_ref()
                            .unwrap()
                            .declined_revision,
                        0
                    );
                    assert_eq!(start.input.0[0].metadata["encoding"], b"raw");
                    start.input.0[0].metadata.get_mut("encoding").unwrap()[0] = 255;
                }
            }
            let rewritten = store.snapshot().await.unwrap();
            if successor {
                // The version is followed directly by the four empty fields
                // and intent count. The required TKSX frame has no sections.
                assert_eq!(&rewritten[..6], &[9, 0, 0, 0, 0, 1]);
                assert_eq!(
                    snapshot_trailer(&rewritten),
                    &[0xd8, 0xa6, 0xad, 0xa2, 0x05, 0]
                );
                let restored = InMemoryStore::from_snapshot(&rewritten).unwrap();
                assert_eq!(restored.snapshot().await.unwrap(), rewritten);
            } else {
                assert_eq!(rewritten, bytes);
            }
        }
    }

    #[tokio::test]
    async fn activity_assignment_alone_selects_snapshot_9() {
        let store = InMemoryStore::default();
        let key = RunKey(uuid::Uuid::nil());
        let mut run = sample_state(key);
        let mut activity = activity_state("worker");
        activity.worker_versioning.assignment =
            Some(tokeira_kernel::state::ActivityBuildAssignment::Workflow);
        run.activities
            .insert(activity.activity_id.clone(), activity);
        store.inner.lock().await.seed_snapshot_run(run.clone());
        let bytes = store.snapshot().await.unwrap();
        assert_eq!(u32::from(bytes[0]), SNAPSHOT_V9);
        let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
        assert_eq!(*restored.inner.lock().await.runs[&key], run);
    }

    // The reader refuses an offer on a started attempt, so the commit must
    // refuse it first rather than store a run nobody can load.
    #[tokio::test]
    async fn commit_refuses_an_offer_the_reader_would_refuse() {
        let store = InMemoryStore::default();
        let key = RunKey::new();
        let mut transition = start_transition(key);
        let mut activity = activity_state("worker");
        activity.build_id = Some(BuildId(String::new()));
        activity.started_at = Some(transition.next_state.started_at);
        activity.worker_versioning.offered_build = Some(tokeira_kernel::OfferedBuild::Unversioned);
        transition
            .next_state
            .activities
            .insert(activity.activity_id.clone(), activity);
        let error = store
            .commit_transition(key, transition, WriteFence::Unfenced)
            .await
            .unwrap_err();
        assert_eq!(
            error
                .downcast_ref::<crate::codec::StateExtensionError>()
                .unwrap()
                .defect,
            "offered build without a pending compatible attempt"
        );
        assert!(!store.inner.lock().await.runs.contains_key(&key));
    }

    // A version 9 run is the frozen version 8 state, then the inherited
    // build and the activity builds as in section 17 of a stored run.
    #[test]
    fn snapshot_9_run_layout_has_stable_bytes() {
        let key = RunKey(uuid::Uuid::nil());
        let mut run = sample_state(key);
        run.inherited_build_id = Some(BuildId("parent".into()));
        let mut activity = activity_state("worker");
        activity.build_id = Some(BuildId(String::new()));
        activity.worker_versioning.offered_build = Some(tokeira_kernel::OfferedBuild::Unversioned);
        run.activities
            .insert(activity.activity_id.clone(), activity);
        let mut frozen = postcard::to_allocvec(&run).unwrap();
        frozen.extend_from_slice(&[
            0x01, 0x06, b'p', b'a', b'r', b'e', b'n', b't', // inherited build
            0x01, 0x06, b'w', b'o', b'r', b'k', b'e', b'r', // one activity build
            0x0e, 0x00, 0x00, 0x01, 0x00, // schedule 7, no assignment, unseen, unversioned
        ]);
        assert_eq!(
            postcard::to_allocvec(&SnapshotRunV9(run.clone())).unwrap(),
            frozen
        );
        // Extension fields travel in the snapshot's run-state section.
        let (restored, rest) = postcard::take_from_bytes::<SnapshotRunV9>(&frozen).unwrap();
        assert!(rest.is_empty());
        let restored = WorkflowState::from(restored);
        assert_eq!(restored.inherited_build_id, run.inherited_build_id);
        assert_eq!(restored.activities, run.activities);
    }

    // A due retry of an unversioned run's compatible activity needs nothing
    // beyond version 8 for its run. A whole store with that run's history
    // still writes version 9, because the scheduled event's compatible flag
    // has no place in version 8, so only the run's own requirement is observable
    // here.
    #[tokio::test]
    async fn unversioned_compatible_activity_keeps_snapshot_8() {
        let store = InMemoryStore::default();
        let key = RunKey(uuid::Uuid::nil());
        let mut run = sample_state(key);
        let mut activity = activity_state("worker");
        activity.build_id = Some(BuildId(String::new()));
        run.activities
            .insert(activity.activity_id.clone(), activity);
        store.inner.lock().await.seed_snapshot_run(run.clone());
        let bytes = store.snapshot().await.unwrap();
        assert_eq!(u32::from(bytes[0]), SNAPSHOT_V8);
        let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
        assert_eq!(*restored.inner.lock().await.runs[&key], run);
    }

    #[tokio::test]
    async fn inherited_build_alone_selects_snapshot_9_and_survives_observation_loss() {
        let store = InMemoryStore::default();
        let key = RunKey(uuid::Uuid::nil());
        let mut run = sample_state(key);
        run.build_id = Some(BuildId("current".into()));
        run.inherited_build_id = Some(BuildId("original".into()));
        store.inner.lock().await.seed_snapshot_run(run.clone());
        let bytes = store.snapshot().await.unwrap();
        assert_eq!(bytes[0], 9);
        let (doc, _) = postcard::take_from_bytes::<SnapshotDocV9>(&bytes[1..]).unwrap();
        let mut broken = postcard::to_allocvec(&(SNAPSHOT_V9, doc)).unwrap();
        let bad = encode_extension(
            crate::codec::WORKFLOW_STATE_EXTENSION_MAGIC,
            &[ExtensionSection {
                tag: crate::codec::WORKER_OBSERVATIONS_SECTION,
                payload: vec![0xff],
            }],
        )
        .unwrap();
        broken.extend(framed_snapshot_extension(
            SNAPSHOT_EXTENSION_MAGIC,
            &[run_state_section(&[(key, bad)])],
        ));
        let restored = InMemoryStore::from_snapshot(&broken).unwrap();
        assert_eq!(
            restored.inner.lock().await.runs[&key].inherited_build_id,
            run.inherited_build_id
        );
        assert_eq!(
            restored.inner.lock().await.runs[&key].build_id,
            run.build_id
        );
    }

    #[tokio::test]
    async fn snapshot_refuses_empty_inherited_build() {
        let store = InMemoryStore::default();
        let key = RunKey::new();
        let mut run = sample_state(key);
        run.inherited_build_id = Some(BuildId("b".into()));
        store.inner.lock().await.seed_snapshot_run(run);
        let original = store.snapshot().await.unwrap();
        let (mut doc, trailer) =
            postcard::take_from_bytes::<SnapshotDocV9>(&original[1..]).unwrap();
        doc.runs[0].1.0.inherited_build_id = Some(BuildId(String::new()));
        let mut bytes = postcard::to_allocvec(&(SNAPSHOT_V9, doc)).unwrap();
        bytes.extend_from_slice(trailer);
        assert!(matches!(InMemoryStore::from_snapshot(&bytes),
            Err(SnapshotError::Extension(reason)) if reason == "empty inherited build in run state"));
    }

    // The bytes of a retained run don't say in their first word what the run
    // holds, and an older reader must still refuse the snapshot around them.
    #[tokio::test]
    async fn retained_runs_choose_the_snapshot_version() {
        let key = RunKey::new();
        let mut plain = sample_state(key);
        plain.status = ExecutionStatus::Completed;
        let mut inherited = plain.clone();
        inherited.inherited_build_id = Some(BuildId("b".into()));
        let mut with_children = plain.clone();
        with_children.pending_workflow_task = None;
        with_children.closed_children_for_describe = Some(Vec::new());
        for (run, expected) in [
            (plain, SNAPSHOT_V8),
            (inherited, SNAPSHOT_V9),
            (with_children, SNAPSHOT_FORMAT_VERSION),
        ] {
            let store = InMemoryStore::default();
            {
                let mut state = store.inner.lock().await;
                state
                    .retained_runs
                    .insert(key, crate::codec::encode_workflow_state(&run).unwrap());
                state.bulk_writes.insert(
                    key,
                    RunBulkWrite {
                        run_key: key,
                        shard_id: ShardId(0),
                        phase: BulkWritePhase::Purging,
                    },
                );
            }
            let bytes = store.snapshot().await.unwrap();
            assert_eq!(u32::from(bytes[0]), expected);
            let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
            assert_eq!(restored.snapshot().await.unwrap(), bytes);
            assert_snapshot_version_disagreement(&store, bytes).await;
        }
    }

    #[tokio::test]
    async fn buffered_worker_stamp_alone_selects_snapshot_9() {
        let key = RunKey(uuid::Uuid::nil());
        let store = InMemoryStore::default();
        let mut run = sample_state(key);
        run.buffered_events.push(tokeira_kernel::BufferedEvent {
            admitted_at: run.started_at,
            kind: HistoryEventKind::ActivityTaskStartedWithVersion {
                activity_id: "a".into(),
                scheduled_event_id: 5,
                attempt: 1,
                identity: tokeira_types::WorkerIdentity("worker".into()),
                request_id: "start".into(),
                last_failure: None,
                worker_version: tokeira_kernel::WorkerVersionStamp {
                    build_id: "b".into(),
                    use_versioning: false,
                },
                build_id_redirect_counter: 0,
            },
            principal: None,
        });
        store.inner.lock().await.seed_snapshot_run(run.clone());
        let bytes = store.snapshot().await.unwrap();
        assert_eq!(bytes[0], 9);
        let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
        assert_eq!(*restored.inner.lock().await.runs[&key], run);
    }

    #[tokio::test]
    async fn either_history_copy_and_run_revisions_independently_select_snapshot_9() {
        let key = RunKey(uuid::Uuid::nil());
        for audit in [false, true] {
            let store = InMemoryStore::from_snapshot(&released_snapshot_8(key, false)).unwrap();
            {
                let mut inner = store.inner.lock().await;
                let events = if audit {
                    &mut inner.transition_audit.get_mut(&key).unwrap()[0].history_events
                } else {
                    inner.history.get_mut(&key).unwrap()
                };
                let HistoryEventKind::WorkflowTaskStarted {
                    target_revision_number,
                    ..
                } = &mut events[0].kind
                else {
                    panic!("expected task start")
                };
                *target_revision_number = 9;
            }
            let bytes = store.snapshot().await.unwrap();
            assert_eq!(bytes[0], 9);
            let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
            assert_eq!(restored.snapshot().await.unwrap(), bytes);
        }

        let store = InMemoryStore::default();
        let mut run = sample_state(key);
        run.versioning_info = Some(WorkflowVersioningInfo {
            declined_target_version_upgrade: Some(tokeira_kernel::VersionTarget::Unversioned),
            declined_revision: 7,
            ..Default::default()
        });
        store.inner.lock().await.seed_snapshot_run(run);
        let bytes = store.snapshot().await.unwrap();
        assert_eq!(bytes[0], 9);
        let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
        assert_eq!(restored.snapshot().await.unwrap(), bytes);
        assert_snapshot_version_disagreement(&store, bytes).await;
    }

    /// A store with one event of this kind, in its history or in its audit alone,
    /// has a snapshot of this version, which keeps the event as it is.
    async fn assert_event_selects_snapshot(kind: HistoryEventKind, version: u32) {
        let key = RunKey(uuid::Uuid::nil());
        for audit in [false, true] {
            let store = InMemoryStore::from_snapshot(&released_snapshot_8(key, false)).unwrap();
            {
                let mut inner = store.inner.lock().await;
                let events = if audit {
                    &mut inner.transition_audit.get_mut(&key).unwrap()[0].history_events
                } else {
                    inner.history.get_mut(&key).unwrap()
                };
                events[0].kind = kind.clone();
            }
            let bytes = store.snapshot().await.unwrap();
            assert_eq!(u32::from(bytes[0]), version);
            let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
            assert_eq!(restored.snapshot().await.unwrap(), bytes);
            let (inner, restored) = (store.inner.lock().await, restored.inner.lock().await);
            assert_eq!(restored.history[&key], inner.history[&key]);
            assert_eq!(
                restored.transition_audit[&key][0].history_events,
                inner.transition_audit[&key][0].history_events
            );
        }
    }

    #[tokio::test]
    async fn only_an_empty_update_outcome_selects_snapshot_9() {
        for (outcome, version) in [
            (
                tokeira_kernel::UpdateEventOutcome::Success(Default::default()),
                SNAPSHOT_V8,
            ),
            (tokeira_kernel::UpdateEventOutcome::Empty, SNAPSHOT_V9),
        ] {
            let kind = HistoryEventKind::WorkflowExecutionUpdateCompletedV3 {
                update_id: "u".into(),
                identity: "worker".into(),
                update_name: "set".into(),
                accepted_event_id: 7,
                outcome,
            };
            assert_event_selects_snapshot(kind, version).await;
        }
    }

    // Version 8 embeds the frozen events, which have no limit in the place of a
    // zero, and nothing after them that says so.
    #[tokio::test]
    async fn only_a_zero_workflow_limit_selects_snapshot_9() {
        let child = crate::codec::zero_limits_tests::child;
        let (zero, limited) = (Some(Duration::ZERO), Some(Duration::HOUR));
        assert_event_selects_snapshot(child(None, limited), SNAPSHOT_V8).await;
        assert_event_selects_snapshot(child(zero, limited), SNAPSHOT_V9).await;
        assert_event_selects_snapshot(child(None, zero), SNAPSHOT_V9).await;
    }

    #[test]
    fn from_snapshot_refuses_other_format_versions() {
        let bytes = postcard::to_allocvec(&(SNAPSHOT_FORMAT_VERSION + 1)).unwrap();
        match InMemoryStore::from_snapshot(&bytes) {
            Err(SnapshotError::VersionMismatch { found, supported }) => {
                assert_eq!(found, SNAPSHOT_FORMAT_VERSION + 1);
                assert_eq!(supported, SNAPSHOT_FORMAT_VERSION);
            }
            other => panic!("expected VersionMismatch, got {other:?}"),
        }
    }

    #[test]
    fn from_snapshot_refuses_v2_before_decoding_changed_document() {
        let bytes = postcard::to_allocvec(&2_u32).unwrap();
        match InMemoryStore::from_snapshot(&bytes) {
            Err(SnapshotError::VersionMismatch { found, supported }) => {
                assert_eq!(found, 2);
                assert_eq!(supported, SNAPSHOT_FORMAT_VERSION);
            }
            other => panic!("expected VersionMismatch, got {other:?}"),
        }
    }

    /// A snapshot of version 4, whose dispatch entries and enqueue ops carry an
    /// activity's input, is refused before its document is decoded
    /// (`activity-inputs-from-history`).
    #[test]
    fn from_snapshot_refuses_v4_whose_entries_carry_inputs() {
        let bytes = postcard::to_allocvec(&4_u32).unwrap();
        match InMemoryStore::from_snapshot(&bytes) {
            Err(SnapshotError::VersionMismatch { found, supported }) => {
                assert_eq!(found, 4);
                assert_eq!(supported, SNAPSHOT_FORMAT_VERSION);
            }
            other => panic!("expected VersionMismatch, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn truncated_and_padded_snapshots_are_refused() {
        let store = InMemoryStore::default();
        let snapshot = store.snapshot().await.unwrap();
        assert!(matches!(
            InMemoryStore::from_snapshot(&snapshot[..snapshot.len() - 1]),
            Err(SnapshotError::Decode(_))
        ));
        let mut padded = snapshot.clone();
        padded.push(0xFF);
        assert!(matches!(
            InMemoryStore::from_snapshot(&padded),
            Err(SnapshotError::TrailingBytes(1))
        ));
    }

    #[tokio::test]
    async fn snapshot_is_one_consistent_cut_under_concurrent_writes() {
        let store = InMemoryStore::default();
        let writer_store = store.clone();
        let writer = tokio::spawn(async move {
            for _ in 0..64 {
                let run_key = RunKey::new();
                let mut transition = start_transition(run_key);
                transition.history_events.push(HistoryEvent {
                    event_group_markers: Vec::new(),
                    user_metadata: None,
                    event_id: 1,
                    happened_at: fixed_now(),
                    kind: HistoryEventKind::WorkflowTaskScheduled {
                        logical_seq: LogicalTaskSeq(1),
                        task_queue: TaskQueueName("queue".into()),
                        workflow_task_timeout: Duration::seconds(10),
                        attempt: 1,
                    },
                });
                transition.event_principals.push(Some(EventPrincipal {
                    principal_type: "jwt".into(),
                    name: "operator".into(),
                }));
                writer_store
                    .commit_transition(run_key, transition, WriteFence::Unfenced)
                    .await
                    .unwrap();
            }
        });
        // No sleeps: interleave snapshots with the writer until it finishes,
        // yielding so the single-threaded test runtime can advance it.
        let mut cuts = Vec::new();
        while !writer.is_finished() {
            cuts.push(store.snapshot().await.unwrap());
            tokio::task::yield_now().await;
        }
        writer.await.unwrap();
        cuts.push(store.snapshot().await.unwrap());

        for cut in cuts {
            let restored = InMemoryStore::from_snapshot(&cut).unwrap();
            let state = restored.inner.lock().await;
            // Each commit writes run state, indexes, history, and the principal
            // sidecar under one lock acquisition; a torn cut would break these
            // pairings.
            for (run_key, history) in &state.history {
                let principals = state
                    .history_principals
                    .get(run_key)
                    .expect("principal sidecar accompanies every history stream");
                assert_eq!(principals.len(), history.len());
            }
            for run_key in state.current_open.values() {
                assert!(state.runs.contains_key(run_key));
            }
            assert_eq!(state.runs.len(), state.execution_index.len());
        }
    }

    // ── activity-state-writes ──

    /// One generated change to activity `index`: 0 schedules it, 1 starts it,
    /// 2 moves it to another task queue, 3 deletes it.
    fn arb_activity_steps() -> impl Strategy<Value = Vec<(usize, u8)>> {
        prop::collection::vec((0usize..3, 0u8..4), 1..24)
    }

    /// Commits a start and then one transition per step to a new run, and
    /// returns the run with the dispatch queue each activity should still
    /// have, by the dispatch rules of `dsql-side-tables` Requirement 19.
    async fn commit_activity_steps(
        store: &InMemoryStore,
        steps: &[(usize, u8)],
    ) -> (RunKey, BTreeMap<String, String>) {
        let run_key = RunKey::new();
        let base = sample_state(run_key);
        let mut start = start_transition(run_key);
        start.next_state = base.clone();
        let _ = store
            .commit_transition(run_key, start, WriteFence::Unfenced)
            .await
            .unwrap();

        let mut activities = BTreeMap::new();
        let mut expected_dispatch = BTreeMap::new();
        let mut seq = 1;
        for (index, action) in steps {
            let activity_id = format!("activity-{index}");
            let mut transition = start_transition(run_key);
            transition.expected_seq = TransitionSeq(seq);
            transition.next_state = base.clone();
            transition.next_state.transition_seq = TransitionSeq(seq + 1);
            match action {
                0 => {
                    let activity = activity_state(&activity_id);
                    transition
                        .dispatch_ops
                        .push(DispatchOp::EnqueueActivityTask {
                            queue: QueueKey {
                                namespace_id: base.namespace_id,
                                task_queue: activity.task_queue.clone(),
                                task_kind: TaskKind::Activity,
                                deployment: None,
                                build_id: None,
                            },
                            activity_id: activity_id.clone(),
                            schedule_event_id: activity.schedule_event_id,
                            attempt: activity.attempt,
                            dispatch_revision: 0,
                            stamp: activity.stamp,
                            dispatch_at: fixed_now(),
                            schedule_to_close_timeout: None,
                            schedule_to_start_timeout: None,
                            start_to_close_timeout: None,
                            heartbeat_timeout: None,
                            priority: None,
                        });
                    transition
                        .activity_ops
                        .push(ActivityOp::Upsert(activity.clone()));
                    expected_dispatch.insert(activity_id.clone(), activity.task_queue.0.clone());
                    activities.insert(activity_id, activity);
                }
                1 | 2 => {
                    let Some(mut activity) = activities.get(&activity_id).cloned() else {
                        continue;
                    };
                    if *action == 1 {
                        activity.started_at = Some(fixed_now());
                        activity.started_event_id = Some(9);
                        expected_dispatch.remove(&activity_id);
                    } else {
                        activity.task_queue = TaskQueueName("activity-q-moved".into());
                        if let Some(queue) = expected_dispatch.get_mut(&activity_id) {
                            queue.clone_from(&activity.task_queue.0);
                        }
                    }
                    transition
                        .activity_ops
                        .push(ActivityOp::Upsert(activity.clone()));
                    activities.insert(activity_id, activity);
                }
                _ => {
                    if activities.remove(&activity_id).is_none() {
                        continue;
                    }
                    transition.activity_ops.push(ActivityOp::Delete {
                        activity_id: activity_id.clone(),
                    });
                    expected_dispatch.remove(&activity_id);
                }
            }
            transition.next_state.activities = activities.clone().into_iter().collect();
            let result = store
                .commit_transition(run_key, transition, WriteFence::Unfenced)
                .await
                .unwrap();
            assert!(matches!(result, CommitResult::Applied { .. }));
            seq += 1;
        }
        (run_key, expected_dispatch)
    }

    /// The snapshot document a store writes, decoded.
    async fn snapshot_doc(store: &InMemoryStore) -> SnapshotDocV8Write {
        let bytes = store.snapshot().await.unwrap();
        let (_, rest) = postcard::take_from_bytes::<u32>(&bytes).unwrap();
        postcard::take_from_bytes::<SnapshotDocV8Write>(rest)
            .unwrap()
            .0
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // Feature: activity-state-writes, Property 1: No activity state outside run state
        #[test]
        fn property_activity_ops_record_nothing_outside_run_state(steps in arb_activity_steps()) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("test runtime");
            rt.block_on(async {
                let store = InMemoryStore::default();
                let (run_key, expected_dispatch) = commit_activity_steps(&store, &steps).await;

                let dispatch: BTreeMap<String, String> = store
                    .inner
                    .lock()
                    .await
                    .activity_dispatch
                    .iter()
                    .filter(|((candidate, _), _)| *candidate == run_key)
                    .map(|((_, activity_id), entry)| {
                        (activity_id.clone(), entry.task.queue.task_queue.0.clone())
                    })
                    .collect();
                prop_assert_eq!(dispatch, expected_dispatch);
                prop_assert!(snapshot_doc(&store).await.activity_state_table.is_empty());
                Ok(())
            })?;
        }

        // Feature: activity-state-writes, Property 2: Snapshots from earlier releases restore
        #[test]
        fn property_earlier_release_snapshots_restore(
            steps in arb_activity_steps(),
            earlier in prop::collection::vec(arb_activity_id(), 0..6),
        ) {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("test runtime");
            rt.block_on(async {
                let store = InMemoryStore::default();
                let (run_key, _) = commit_activity_steps(&store, &steps).await;
                let bytes = store.snapshot().await.unwrap();

                // The same snapshot, with the activity state table an earlier
                // release would have written.
                let (version, rest) = postcard::take_from_bytes::<u32>(&bytes).unwrap();
                let (mut doc, extension) = postcard::take_from_bytes::<SnapshotDocV8Write>(rest).unwrap();
                prop_assert!(doc.activity_state_table.is_empty());
                doc.activity_state_table = earlier
                    .iter()
                    .map(|activity_id| ((run_key, activity_id.clone()), activity_state(activity_id)))
                    .collect();
                let mut filled = postcard::to_allocvec(&version).unwrap();
                filled.extend_from_slice(&postcard::to_allocvec(&doc).unwrap());
                filled.extend_from_slice(extension);

                let from_filled = InMemoryStore::from_snapshot(&filled).unwrap();
                let from_empty = InMemoryStore::from_snapshot(&bytes).unwrap();
                prop_assert_eq!(from_filled.snapshot().await.unwrap(), bytes.clone());
                prop_assert_eq!(from_empty.snapshot().await.unwrap(), bytes);
                Ok(())
            })?;
        }
    }

    /// `run-growth-limits`: both stores check each commit against the limits
    /// the transition carries, in v1.32.0's order, and write nothing of a
    /// commit they refuse.
    mod run_growth {
        use tokeira_kernel::limits::{RunGrowthLimits, RunLimit, RunLimitExceeded};

        use super::*;
        use crate::growth::{CommitMeasures, check_commit};

        /// Limits small enough for generated values to fall on both sides.
        const LIMITS: RunGrowthLimits = RunGrowthLimits {
            history_size_error: 100,
            history_size_warn: 50,
            history_count_error: 100,
            history_count_warn: 50,
            state_size_error: 100,
            state_size_warn: 50,
            transaction_size: 100,
        };

        /// Limits that never refuse.
        const UNBOUNDED: RunGrowthLimits = RunGrowthLimits {
            history_size_error: usize::MAX,
            history_size_warn: usize::MAX,
            history_count_error: usize::MAX,
            history_count_warn: usize::MAX,
            state_size_error: usize::MAX,
            state_size_warn: usize::MAX,
            transaction_size: usize::MAX,
        };

        fn runtime() -> tokio::runtime::Runtime {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
        }

        fn checked(
            existing: bool,
            open: bool,
            last_event_id: i64,
            events_numbered_at_close: u32,
            growth_limits: Option<RunGrowthLimits>,
        ) -> Transition {
            let mut transition = start_transition(RunKey::new());
            if existing {
                transition.expected_seq = TransitionSeq(3);
            }
            transition.next_state.status = if open {
                ExecutionStatus::Running
            } else {
                ExecutionStatus::Completed
            };
            transition.next_state.last_event_id = last_event_id;
            transition.events_numbered_at_close = events_numbered_at_close;
            transition.growth_limits = growth_limits;
            transition
        }

        /// v1.32.0's outcome for one commit under [`LIMITS`]
        /// (`context.go:666-723`; `history_manager.go:362-373 @ v1.32.0`).
        fn v1_31_0_outcome(
            existing: bool,
            open: bool,
            prior: i64,
            count: i64,
            state: usize,
            batch: usize,
        ) -> Option<RunLimit> {
            if existing && open {
                if prior > 100 {
                    return Some(RunLimit::HistorySize);
                }
                if count > 100 {
                    return Some(RunLimit::HistoryCount);
                }
                if state > 100 {
                    return Some(RunLimit::StateSize);
                }
            }
            (batch > 100).then_some(RunLimit::TransactionSize)
        }

        /// The next commit of `state` with `count` new events.
        fn next_commit(
            state: &WorkflowState,
            count: usize,
            growth_limits: RunGrowthLimits,
        ) -> Transition {
            let mut next = state.clone();
            next.transition_seq = state.transition_seq.next();
            next.last_event_id = state.last_event_id + count as i64;
            let events = scheduled_events(state.last_event_id + 1, count);
            Transition {
                expected_seq: state.transition_seq,
                next_state: next,
                event_principals: vec![None; events.len()].into(),
                history_events: events.into(),
                request_dedupe_ops: Default::default(),
                activity_ops: Default::default(),
                timer_ops: Default::default(),
                dispatch_ops: Default::default(),
                events_numbered_at_close: 0,
                workflow_task_heartbeat_timed_out: false,
                growth_limits: Some(growth_limits),
                current_run_seen: None,
            }
        }

        fn refused(result: Result<CommitResult>) -> Option<RunLimitExceeded> {
            result.err()?.downcast_ref::<RunLimitExceeded>().cloned()
        }

        async fn current(store: &InMemoryStore, run_key: RunKey) -> (WorkflowState, i64, usize) {
            let (loaded, stats) = store.load_run_with_stats(run_key).await.expect("load");
            let LoadedRun::Existing(state) = loaded else {
                panic!("run is missing");
            };
            let events = store
                .inner
                .lock()
                .await
                .history
                .get(&run_key)
                .map_or(0, Vec::len);
            (state, stats.history_size_bytes, events)
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(256))]

            // Feature: run-growth-limits, Property 1: Growth checks match v1.32.0's
            #[test]
            fn property_1_growth_checks_match_v1_31_0(
                existing in any::<bool>(),
                open in any::<bool>(),
                prior in 0i64..200,
                last_event_id in 0i64..200,
                numbered in 0u32..20,
                state in 0usize..200,
                batch in 0usize..200,
            ) {
                let measures = CommitMeasures {
                    prior_history_size: prior,
                    measured_state_size: state,
                    batch_size: batch,
                };
                let unchecked = checked(existing, open, last_event_id, numbered, None);
                prop_assert_eq!(check_commit(RunKey::new(), &unchecked, measures), Ok(()));
                let limited = checked(existing, open, last_event_id, numbered, Some(LIMITS));
                let outcome = check_commit(RunKey::new(), &limited, measures)
                    .map_err(|breach| breach.limit);
                let count = last_event_id - i64::from(numbered);
                let want = v1_31_0_outcome(existing, open, prior, count, state, batch);
                prop_assert_eq!(outcome, want.map_or(Ok(()), Err));
            }
        }

        proptest! {
            #![proptest_config(ProptestConfig::with_cases(64))]

            // Feature: run-growth-limits, Property 1: Growth checks match v1.32.0's
            #[test]
            fn property_1_a_refused_commit_writes_nothing(
                batches in prop::collection::vec(0usize..5, 1..10),
                history_size_error in 0usize..1500,
                transaction_size in 0usize..400,
            ) {
                runtime().block_on(async move {
                    let store = InMemoryStore::default();
                    let run_key = RunKey::new();
                    let mut start = start_transition(run_key);
                    start.next_state.last_event_id = 1;
                    start.history_events = scheduled_events(1, 1).into();
                    start.event_principals = vec![None].into();
                    store
                        .commit_transition(run_key, start, WriteFence::Unfenced)
                        .await
                        .expect("start");
                    let limits = RunGrowthLimits {
                        history_size_error,
                        transaction_size,
                        ..UNBOUNDED
                    };
                    for count in batches {
                        let (state, history_size, events) = current(&store, run_key).await;
                        let transition = next_commit(&state, count, limits);
                        let batch = if count == 0 {
                            0
                        } else {
                            usize::try_from(
                                crate::codec::history_batch_encoded_len(&transition.history_events)
                                    .expect("batch size"),
                            )
                            .expect("size")
                        };
                        let want = if usize::try_from(history_size).expect("size") > history_size_error {
                            Some(RunLimit::HistorySize)
                        } else if batch > transaction_size {
                            Some(RunLimit::TransactionSize)
                        } else {
                            None
                        };
                        let result = store
                            .commit_transition(run_key, transition, WriteFence::Unfenced)
                            .await;
                        match want {
                            Some(limit) => {
                                let breach = refused(result);
                                prop_assert_eq!(breach.map(|breach| breach.limit), Some(limit));
                                let after = current(&store, run_key).await;
                                prop_assert_eq!(after.0.transition_seq, state.transition_seq);
                                prop_assert_eq!(after.1, history_size);
                                prop_assert_eq!(after.2, events);
                            }
                            None => {
                                let applied = matches!(result, Ok(CommitResult::Applied { .. }));
                                prop_assert!(applied);
                            }
                        }
                    }
                    Ok(())
                })?;
            }
        }

        #[test]
        fn each_breach_carries_v1_31_0_s_message() {
            let measures = |prior, state, batch| CommitMeasures {
                prior_history_size: prior,
                measured_state_size: state,
                batch_size: batch,
            };
            let open = checked(true, true, 1, 0, Some(LIMITS));
            assert_eq!(
                check_commit(RunKey::new(), &open, measures(101, 0, 0))
                    .unwrap_err()
                    .message,
                "Workflow history size exceeds limit."
            );
            assert_eq!(
                check_commit(
                    RunKey::new(),
                    &checked(true, true, 101, 0, Some(LIMITS)),
                    measures(0, 0, 0)
                )
                .unwrap_err()
                .message,
                "Workflow history count exceeds limit."
            );
            assert_eq!(
                check_commit(RunKey::new(), &open, measures(0, 101, 0))
                    .unwrap_err()
                    .message,
                "Workflow mutable state size exceeds limit."
            );
            assert_eq!(
                check_commit(RunKey::new(), &open, measures(0, 0, 101))
                    .unwrap_err()
                    .message,
                "transaction size of 101 bytes exceeds limit of 100 bytes"
            );
            assert_eq!(
                RunLimit::TransactionSize.termination_reason(),
                "Transaction size exceeds limit."
            );
        }

        #[test]
        fn the_measured_state_leaves_out_each_activitys_retired_fields() {
            let mut state = sample_state(RunKey::new());
            for index in 0..3 {
                let activity = activity_state(&format!("activity-{index}"));
                state
                    .activities
                    .insert(activity.activity_id.clone(), activity);
            }
            let encoded = crate::codec::encode_workflow_state(&state).expect("encode");
            assert_eq!(
                crate::codec::workflow_state_encoded_len(&state).expect("length"),
                encoded.len()
            );
            // An activity's empty input and absent header encode as one byte each.
            assert_eq!(
                crate::codec::measured_state_len(encoded.len(), &state).expect("measure"),
                encoded.len() - 2 * state.activities.len()
            );
        }

        #[tokio::test]
        async fn a_first_write_over_the_batch_limit_creates_nothing() {
            let store = InMemoryStore::default();
            let run_key = RunKey::new();
            let mut start = start_transition(run_key);
            start.next_state.last_event_id = 3;
            start.history_events = scheduled_events(1, 3).into();
            start.event_principals = vec![None; 3].into();
            start.growth_limits = Some(RunGrowthLimits {
                transaction_size: 10,
                ..UNBOUNDED
            });
            let breach = refused(
                store
                    .commit_transition(run_key, start, WriteFence::Unfenced)
                    .await,
            )
            .expect("refused");
            assert_eq!(breach.limit, RunLimit::TransactionSize);
            assert!(matches!(
                store.load_run(run_key).await.expect("load"),
                LoadedRun::Absent
            ));
        }

        #[tokio::test]
        async fn the_history_count_is_checked_at_the_limit_and_one_over() {
            let store = InMemoryStore::default();
            let run_key = RunKey::new();
            let mut start = start_transition(run_key);
            start.next_state.last_event_id = 99;
            store
                .commit_transition(run_key, start, WriteFence::Unfenced)
                .await
                .expect("start");
            let limits = RunGrowthLimits {
                history_count_error: 100,
                ..UNBOUNDED
            };

            let (state, _, _) = current(&store, run_key).await;
            let at_limit = store
                .commit_transition(
                    run_key,
                    next_commit(&state, 1, limits),
                    WriteFence::Unfenced,
                )
                .await
                .expect("commit");
            assert!(matches!(at_limit, CommitResult::Applied { .. }));

            let (state, _, _) = current(&store, run_key).await;
            let breach = refused(
                store
                    .commit_transition(
                        run_key,
                        next_commit(&state, 1, limits),
                        WriteFence::Unfenced,
                    )
                    .await,
            )
            .expect("refused");
            assert_eq!(breach.limit, RunLimit::HistoryCount);

            // The same event, numbered when v1.32.0 finishes the write, isn't
            // counted until the next one.
            let mut finishing = next_commit(&state, 1, limits);
            finishing.events_numbered_at_close = 1;
            let applied = store
                .commit_transition(run_key, finishing, WriteFence::Unfenced)
                .await
                .expect("commit");
            assert!(matches!(applied, CommitResult::Applied { .. }));
        }
    }
}

#[cfg(test)]
mod commit_ceiling_tests {
    use super::*;

    #[test]
    fn the_memory_store_reports_no_commit_ceiling() {
        assert_eq!(InMemoryStore::default().commit_concurrency_ceiling(), None);
        let shared = Arc::new(InMemoryStore::default().with_commit_concurrency_ceiling(7));
        assert_eq!(RunRepository::commit_concurrency_ceiling(&shared), Some(7));
    }
}

#[cfg(test)]
#[path = "memory/child_replacement_tests.rs"]
mod child_replacement_tests;
