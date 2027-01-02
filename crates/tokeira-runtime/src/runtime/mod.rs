//! Public runtime orchestration surface.
//!
//! This module is the narrow waist between transports and the kernel/storage
//! internals. Callers ask the runtime to start workflows, complete tasks,
//! buffer consistent queries, and manage background scanners; they do not
//! reach into lane execution or storage tables directly.
//!
//! The durable source of truth still lives below this layer. The runtime's job
//! is to route work, retry OCC conflicts, and keep the in-memory delivery and
//! timeout machinery aligned with authoritative history.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex, RwLock},
};

use anyhow::{Result, anyhow};
use smallvec::{SmallVec, smallvec};
use time::{Duration, OffsetDateTime};
use tokeira_clock::{Clock, system_clock};
use tokeira_kernel::{
    ActivityControlTarget, ActivityOp, ActivityResolution, ActivityResolvedRequest,
    ActivityRetryPolicyPatch, BasicKernel, Command, CronContinuation, CurrentRunSeen, DispatchOp,
    FieldChange, HistoryEventKind, LoadedRun, PauseActivityRequest, PauseWorkflowRequest,
    RetryState, SignalRequest, SignalWithStartRequest, StartRequest, StartWorkflowTaskRequest,
    TerminateRequest, Transition, UnpauseWorkflowRequest, UpdateExecutionOptionsRequest,
    UpdateRequest, VersioningOverrideChange, WorkflowCommand, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy, WorkflowState, WorkflowTaskCompletedRequest, merge_priority,
};
use tokeira_storage::{
    CommitResult, DeleteRunRequest, DeleteRunResult, DeploymentName, DispatchableActivityTask,
    DispatchableWorkflowTask, LeaseOutcome, LeaseRepository, ProjectionRecord, RunRepository,
    SharedForms, SharedFormsHandle, VersionTaskQueue, WorkerDeploymentRepository,
};
use tokeira_types::{
    ActivityTaskToken, BuildId, DeploymentId, ExecutionRef, ExecutionStatus, Headers,
    HeartbeatStore, IncarnationId, NamespaceId, Payload, Payloads, QueueKey, RequestContext,
    RequestId, RetryPolicy, RunId, RunKey, ShardEpoch, ShardId, TaskKind, TaskQueueName,
    TransitionSeq, WorkerIdentity, WorkerTaskClass, WorkerTaskOrigin, WorkflowTaskToken,
    execution_home_bundle,
};
use tokio::sync::{oneshot, watch};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[cfg(test)]
use crate::activity_discovery::ActivityDiscoverySource as _;
use crate::{
    activity_timeout::{
        ActivityTimeoutScannerConfig, ActivityTrackingState, run_activity_timeout_scanner,
    },
    broker::{InMemoryActivityBroker, InMemoryBroker, WorkflowPollResult},
    buffered_queries::{BufferedQuery, BufferedQueryRegistry},
    close_attempts::CloseAttempts,
    deployment_registry::DeploymentRegistry,
    drain::RuntimeDrain,
    errors::{
        ActivityTaskNotFound, ActivityTaskNotFoundCause, ActivityTokenResolutionError,
        NotShardOwner, WorkflowDeletionNotFound,
    },
    fairness::{DeliveryMetrics, FairnessState, run_control_loop},
    heartbeat::{InMemoryHeartbeatStore, spawn_heartbeat_maintenance},
    lane::{LaneConfig, LaneHandle, SubmitReservation},
    membership::{
        ConnectionHeadroom, ControllerRelease, HeartbeatInputs, MembershipClient, MembershipConfig,
        MembershipEnd, MembershipShardLifecycle, TakeEnd,
    },
    metrics as runtime_metrics,
    nexus::{
        CompletionCallbackTrackingState, NexusCompletionDeps, NexusEndpointRegistry,
        NexusHttpClient, NexusNamespaceResolver, NexusTaskBroker, NexusTimeoutScannerConfig,
        NexusTimeoutTrackingState, NoopNexusHttpClient, run_nexus_timeout_scanner,
    },
    publisher::{RuntimeDispatchPublisher, run_completion_callback_scanner},
    query::{QueryResult, QueryTask},
    recovery::{SweepResult, lease_rejected_error},
    retry::{RetryDecision, RetryExhaustedReason, evaluate_activity_retry},
    scanner::{
        TimerScannerConfig, lane_index_for_run_key, pick_lane_for_run_key, run_timer_scanner,
    },
    schedule::cron_initial_backoff,
    shard::ShardOwner,
    shutdown::RuntimeShutdownHandle,
    timeout::{
        WorkflowTimeoutScannerConfig, WorkflowTimeoutTrackingState, run_workflow_timeout_scanner,
    },
    update::{
        AdmittedUpdateRequest, UpdateLifecycleSnapshot, UpdateLifecycleStage, UpdateOutcome,
        UpdateRegistry, UpdateResolution, UpdateTransportResolution, UpdateWait, UpdateWaitPolicy,
    },
    wft_timeout::{WftTimeoutScannerConfig, WftTimeoutTrackingState, run_wft_timeout_scanner},
    worker_registry::WorkerRegistry,
    workflow_rules::{matching_pause_rule, pause_info_for_rule},
};

pub(crate) mod activity;
#[cfg(test)]
mod activity_attempt_timeout_tests;
#[cfg(test)]
mod activity_backlog_tests;
#[cfg(test)]
mod activity_cancel_retry_tests;
#[cfg(test)]
mod activity_completion_by_id_tests;
#[cfg(test)]
mod activity_deadline_tests;
#[cfg(test)]
mod activity_queue_home_delivery_exploration_tests;
#[cfg(test)]
mod activity_redirect_tests;
#[cfg(test)]
mod activity_retirement_tests;
#[cfg(test)]
mod activity_start_preservation_tests;
#[cfg(test)]
mod activity_timeout_commit_tests;
#[cfg(test)]
mod activity_timeout_read_tests;
#[cfg(test)]
mod activity_tracking_order_tests;
#[cfg(test)]
mod backlog_drain_tests;
#[cfg(test)]
mod buffered_force_close_tests;
#[cfg(test)]
mod callback_upgrade_tests;
mod commit;
#[cfg(test)]
mod completion_eager_tests;
#[cfg(test)]
mod completion_heartbeat_tests;
#[cfg(test)]
mod completion_inline_tests;
#[cfg(test)]
mod departed_poll_tests;
#[cfg(test)]
mod discovery_tests;
#[cfg(all(test, feature = "dsql-integration"))]
mod dsql_tests;
#[cfg(test)]
mod lane_end_tests;
#[cfg(test)]
mod lease_fence_tests;
pub(crate) mod lifecycle;
pub(crate) use lifecycle::{
    DeletionProgress, replacement_termination, run_records_request, signaled,
};
#[cfg(test)]
mod lost_publication_tests;
mod membership;
#[cfg(test)]
mod moving_shard_tests;
mod outbound_delivery;
#[cfg(test)]
mod outbound_tests;
#[cfg(test)]
mod paused_workflow_task_tests;
#[cfg(test)]
mod poll_start_budget_tests;
#[cfg(test)]
mod previous_release_routing_tests;
pub(crate) mod query;
#[cfg(test)]
mod queue_home_delivery_exploration_tests;
#[cfg(test)]
mod queue_home_preservation_tests;
pub(crate) mod queue_stats;
mod ramp;
#[cfg(test)]
mod ramp_tests;
#[cfg(test)]
mod recovery_wait_tests;
#[cfg(test)]
mod released_query_tests;
#[cfg(test)]
pub(crate) mod repair_tests;
#[cfg(test)]
mod reply_after_move_tests;
mod reset;
mod routing_change;
#[cfg(test)]
mod run_home_tests;
#[cfg(test)]
mod signal_admission_tests;
#[cfg(test)]
mod speculative_move_tests;
#[cfg(test)]
mod start_admission_tests;
#[cfg(test)]
mod start_routing_tests;
#[cfg(test)]
mod successor_semantics_tests;
#[cfg(test)]
mod timer_deadline_tests;
#[cfg(test)]
mod version_stats_tests;
#[cfg(test)]
mod waiting_query_tests;
pub(crate) mod workflow_task;

pub use query::resolve_published_run;
pub use queue_stats::{TaskQueueVersionStats, unversioned_share};
pub use ramp::fingerprint32;
pub use workflow_task::{PreparedWorkflowStart, continue_as_new_advice_policy};

pub(crate) use activity::{
    ActivityRetryDecision, ActivityRetryDeps, ActivityRetryOutcome, ActivityRetryTarget,
    activity_dispatch_task, activity_retry_decision,
    activity_start_rejected_by_in_flight_transition, commit_activity_retry,
    evaluate_activity_eligibility,
};
pub(crate) use query::DirectQueries;

pub use tokeira_storage::reported_problems::{
    REPORTED_PROBLEMS_THRESHOLD, WorkflowTaskReportedProblem, reported_problem_from_state,
};

/// v1.32.0 defaults worker-shutdown poll cancellation off
/// (`common/dynamicconfig/constants.go:3597-3602 @ v1.32.0`).
const CANCEL_WORKER_POLLS_ON_SHUTDOWN: bool = false;

/// Time a polled task's start may take once matching has handed it to the poll,
/// independent of what remains of the poll's wait. v1.32.0 gives a matched task's
/// `Record*TaskStarted` call a fresh context of this length under the caller's context,
/// because the long poll's own budget is unsuitable for the start
/// (`recordTaskStartedDefaultTimeout`, `newRecordTaskStartedContext` in
/// `service/matching/matching_engine.go @ v1.32.0`). Without it a task matched in the
/// poll's last moments fails to start.
///
/// v1.32.0 shortens this to one second for a sync-matched task, whose producer blocks
/// on the poll's reply (`recordTaskStartedSyncMatchTimeout`, `isSyncMatchTask` in
/// `service/matching/task.go @ v1.32.0`). Tokeira has no such producer: publication to
/// the broker never waits for a poll to start the task, and the reserved-poll hand-off
/// delivers a task its producer already started. Every start a poll makes is therefore
/// the backlog case, and takes this budget.
const POLLED_TASK_START_BUDGET: std::time::Duration = std::time::Duration::from_secs(10);

/// The instant a polled task's start must finish by: [`POLLED_TASK_START_BUDGET`] from
/// `now`, but never past the caller's deadline, since v1.32.0 derives the start's context
/// from the caller's.
fn polled_task_start_deadline(
    now: tokio::time::Instant,
    caller_deadline: Option<tokio::time::Instant>,
) -> tokio::time::Instant {
    let budget = now + POLLED_TASK_START_BUDGET;
    caller_deadline.map_or(budget, |caller| caller.min(budget))
}

/// A poll's wait after a discarded task for a caller with no wait of its own to
/// compute: whatever remains of `timeout_after` from now, so every iteration ends
/// together.
fn fixed_poll_wait(
    timeout_after: std::time::Duration,
) -> impl Fn() -> std::time::Duration + Send + Sync {
    let deadline = tokio::time::Instant::now() + timeout_after;
    move || deadline.saturating_duration_since(tokio::time::Instant::now())
}

#[cfg(not(feature = "conformance"))]
#[inline]
fn cancel_worker_polls_on_shutdown() -> bool {
    CANCEL_WORKER_POLLS_ON_SHUTDOWN
}

#[cfg(feature = "conformance")]
#[inline]
fn cancel_worker_polls_on_shutdown() -> bool {
    crate::conformance::reads()
        .get_bool("frontend.enableCancelWorkerPollsOnShutdown")
        .unwrap_or(CANCEL_WORKER_POLLS_ON_SHUTDOWN)
}

/// A node's active acquisition of a partition's home bundle.
#[derive(Clone, Debug)]
pub struct PartitionHome {
    /// The home bundle.
    pub bundle: ShardId,
    /// The acquisition's generation. A home lost and regained between two looks
    /// has a new generation, even when its lease epoch is unchanged.
    pub generation: u64,
    /// Cancelled when the acquisition ends.
    pub cancel: CancellationToken,
}

/// Public runtime facade.
///
/// This is intentionally small. The point is to expose the
/// core server actions without dragging transport or
/// authentication into the same crate.
///
/// See `docs/crates/runtime.md` for the full
/// orchestration flow and module map.
pub struct TokeiraRuntime<R> {
    /// All descendants share this allocation sequence; no source is reconstructed on a path.
    pub(crate) identities: Arc<dyn tokeira_types::IdentitySource>,
    #[cfg(feature = "test-support")]
    /// Prevent duplicate cursor owners from driving the same runtime independently.
    pub(crate) manual_passes_taken: std::sync::atomic::AtomicBool,
    #[cfg(feature = "test-support")]
    /// Explicit passes reuse the constructor settings after driver spawning is omitted.
    pub(crate) pass_configs: (
        TimerScannerConfig,
        WorkflowTimeoutScannerConfig,
        ActivityTimeoutScannerConfig,
    ),
    workflow_delivery: Arc<crate::workflow_delivery::WorkflowDelivery<R>>,
    activity_delivery: Arc<crate::activity_delivery::ActivityDelivery>,
    /// Shared handle to the durable run repository.
    repo: Arc<R>,
    /// Shared publisher for atomic reset completion and durable recovery wakeups.
    outbound_publisher: RuntimeDispatchPublisher<R>,
    /// In-memory workflow-task broker.
    broker: InMemoryBroker,
    discovery: (
        crate::discovery::DiscoveryRegistry,
        Arc<crate::discovery::PlacementQueueHomes>,
    ),
    startup: tokio::sync::watch::Receiver<Option<Result<(), String>>>,
    disposal_wake: Arc<tokio::sync::Notify>,
    task_starter: RwLock<Option<Arc<dyn crate::WorkflowTaskStarter>>>,
    activity_task_starter: RwLock<Option<Arc<dyn crate::ActivityTaskStarter>>>,
    /// In-memory activity-task broker.
    activity_broker: InMemoryActivityBroker,
    activity_discovery: crate::activity_discovery::ActivityDiscoveryRegistry,
    /// Lane executor handles (one per lane).
    lanes: Vec<LaneHandle>,
    /// Lane configuration shared across all lanes.
    config: LaneConfig,
    enable_activity_eager_execution: bool,
    /// Start admission that follows load: asked by a client's start where it
    /// is about to create a run. `None` when `emergency.start_admission` is
    /// `off`, and for runtimes the engine did not build.
    start_limit: Option<Arc<crate::admission::StartLimit>>,
    /// How long this node's runs wait for an activation slot, recorded by
    /// every lane.
    activation_waits: Arc<crate::lane::ActivationWaits>,
    /// Background timer scanner task.
    timer_scanner_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for the timer scanner loop.
    timer_scanner_cancel: CancellationToken,
    /// Runtime-local workflow timeout tracking.
    workflow_timeout_tracking: WorkflowTimeoutTrackingState,
    /// Runtime-local workflow-task timeout tracking.
    wft_timeout_tracking: WftTimeoutTrackingState,
    /// Runtime-local activity timeout tracking.
    activity_tracking: ActivityTrackingState,
    /// Background workflow-timeout scanner task.
    workflow_timeout_scanner_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for the workflow-timeout scanner.
    workflow_timeout_scanner_cancel: CancellationToken,
    /// Background workflow-task-timeout scanner task.
    wft_timeout_scanner_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for the workflow-task-timeout scanner.
    wft_timeout_scanner_cancel: CancellationToken,
    /// Runtime-local Nexus timeout tracking.
    nexus_timeout_tracking: NexusTimeoutTrackingState,
    /// Runs whose worker attempted to close past buffered events (an
    /// `UnhandledCommand`-rejected close). The lane clears a run's mark
    /// whenever a started task closes and sets it again only for an
    /// UnhandledCommand failure
    /// (service/history/workflow/workflow_task_state_machine.go:963, 1146
    /// @ v1.32.0).
    close_attempt_tracking: CloseAttempts,
    /// Runtime-local index of `BackingOff` completion callbacks to re-fire.
    completion_callback_tracking: CompletionCallbackTrackingState,
    /// In-memory Nexus worker-task broker.
    nexus_task_broker: NexusTaskBroker,
    /// Current endpoint routing table used by Nexus delivery and backlog recovery.
    nexus_registry: NexusEndpointRegistry,
    pub(crate) schedule_watchers: crate::schedule::ScheduleWatchers,
    /// In-memory update caller registry.
    update_registry: UpdateRegistry,
    /// Cancelled by [`Self::stop_polls`]: a caller that waits for an update's
    /// stage gets the answer of its own timeout.
    update_waits_stopped: CancellationToken,
    /// Run-local buffered consistent queries.
    buffered_queries: BufferedQueryRegistry,
    /// Observational registry of worker version metadata.
    worker_registry: WorkerRegistry,
    /// Latest worker-heartbeat observations for operator visibility.
    heartbeat_store: Arc<dyn HeartbeatStore>,
    /// Runtime-local delivery metrics for fairness/observability.
    delivery_metrics: DeliveryMetrics,
    /// Process-local exact-version counters consumed only by periodic capacity advice.
    worker_compute_queue_metrics: crate::WorkerComputeQueueMetrics,
    /// Runtime-local backlog fairness state.
    fairness_state: FairnessState,
    /// Share positive and negative membership observations across RPCs
    /// (common/worker_versioning/worker_versioning.go:711-743 @ v1.32.0).
    worker_deployment_registry: Arc<RwLock<Option<DeploymentRegistry>>>,
    /// Background Nexus-timeout scanner task.
    nexus_timeout_scanner_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for the Nexus-timeout scanner.
    nexus_timeout_scanner_cancel: CancellationToken,
    /// Background completion-callback retry scanner task.
    completion_callback_scanner_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for the completion-callback retry scanner.
    completion_callback_scanner_cancel: CancellationToken,
    /// Background activity-timeout scanner task.
    activity_timeout_scanner_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for the activity-timeout scanner.
    activity_timeout_scanner_cancel: CancellationToken,
    /// Background fairness control loop task.
    control_loop_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for the fairness control loop.
    control_loop_cancel: CancellationToken,
    /// Background worker-heartbeat maintenance task.
    heartbeat_maintenance_handle: Option<tokio::task::JoinHandle<()>>,
    /// Cancellation token for worker-heartbeat maintenance.
    heartbeat_maintenance_cancel: CancellationToken,
    /// Runtime-local shard ownership view.
    ///
    /// No guard may live across a call on the runtime, because many of its methods take
    /// this lock themselves. `std::sync::RwLock` lets a waiting writer go before new
    /// readers, so a thread that reads twice waits for a writer that waits for its first
    /// guard, and every later reader waits with them. Code that also needs a tracker's
    /// lock takes this one first.
    shard_owner: Arc<RwLock<ShardOwner>>,
    /// Shared runtime drain state used by membership and admission.
    runtime_drain: Arc<RuntimeDrain>,
    /// What the membership client learns of its controllers' release.
    controller_release: watch::Sender<ControllerRelease>,
    /// Stable owner identity for lease operations.
    owner_identity: String,
    /// Endpoint persisted with lease rows for controller-sourced routing.
    node_endpoint: String,
    /// Cancellation and join boundary shared by every runtime scanner.
    runtime_shutdown: RuntimeShutdownHandle,
    /// Finishes the purges of deleted runs and abandoned materializations.
    purger: crate::purge::RunPurger,
    /// The clock every deadline this runtime stamps or judges is read from:
    /// lanes, brokers, publishers and scanners all hold this one.
    clock: Arc<dyn Clock>,
}

// Manual impl: the runtime root aggregates trait-object stores and the
// generic repository, none of which carry `Debug` bounds.
impl<R> std::fmt::Debug for TokeiraRuntime<R> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TokeiraRuntime").finish_non_exhaustive()
    }
}

impl<R> Drop for TokeiraRuntime<R> {
    fn drop(&mut self) {
        self.runtime_shutdown.begin_shutdown();
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResetWorkflowResult {
    pub successor_run_key: RunKey,
    pub successor_run_id: RunId,
}

/// Runtime inputs for deleting one already-resolved workflow run.
#[derive(Clone, Debug, PartialEq)]
pub struct DeleteWorkflowRequest {
    /// Request identity persisted if an open target must first terminate.
    pub request: RequestContext,
    /// Stable admission time used by both termination and the deletion tombstone.
    pub now: OffsetDateTime,
    /// Purge the run's remaining rows before returning, instead of leaving them
    /// to the background purger (`bounded-bulk-writes` criterion 2.6).
    ///
    /// DeleteWorkflowExecution leaves it unset and returns once the run is
    /// unreachable. A batch delete and a namespace's reclaim set it, so each
    /// moves to its next run only once a run's rows are gone, and a large
    /// reclaim doesn't fill the purger's queue.
    pub purge_inline: bool,
}

/// Result of an authoritative workflow deletion.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowDeletion {
    /// Exact projection-log record persisted atomically with the purge.
    pub tombstone: ProjectionRecord,
}

#[derive(Clone, Debug, PartialEq)]
pub struct MutationMetadata {
    pub transition_seq: TransitionSeq,
    pub last_event_id: i64,
    pub execution_status: ExecutionStatus,
}

#[derive(Clone, Debug, PartialEq)]
pub enum StartWorkflowResult {
    Started {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
        mutation_metadata: MutationMetadata,
        /// First WFT committed as started for inline eager delivery.
        eager_workflow_task: Option<StartedWorkflowTask>,
    },
    UsedExisting {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
    },
    /// A start whose request ID the workflow's current run already records,
    /// open or closed, is answered from that run and starts nothing
    /// (`service/history/api/startworkflow/api.go:338-359 @ v1.32.0`).
    Deduped {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
        execution_status: ExecutionStatus,
        /// Whether the request ID authored the run's
        /// `WorkflowExecutionStarted` event. Such a call is a retry of the
        /// start and is answered as started. An ID the run records against
        /// another event, one that an earlier start attached to it or an
        /// update's, is answered as not started, with a link to the request
        /// ID in place of the start event's.
        started_by_request: bool,
        /// Still-live first WFT reconstructed for an eager request-id retry.
        eager_workflow_task: Option<StartedWorkflowTask>,
    },
    Rejected {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
        /// Request that authored the resolved run's start event.
        start_request_id: String,
        reason: StartRejectReason,
    },
}

/// Why a start (or signal-with-start) was rejected against the incumbent run.
/// The edge renders each as v1.32.0's exact `WorkflowExecutionAlreadyStarted`
/// message (`workflow_id_dedup.go:99-134 @ v1.32.0`) — the corpus asserts the
/// policy-specific suffixes verbatim.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StartRejectReason {
    /// `WorkflowIdConflictPolicy::Fail` against a RUNNING incumbent.
    ConflictPolicyFail,
    /// `WorkflowIdReusePolicy::RejectDuplicate` against a closed incumbent.
    ReuseRejectDuplicate,
    /// `WorkflowIdReusePolicy::AllowDuplicateFailedOnly` against an incumbent
    /// that finished successfully.
    ReuseAllowFailedOnly,
}

/// Result of the composed Update-with-Start (`ExecuteMultiOperation`,
/// exactly `[Start, Update]`): both legs' outcomes plus whether the start
/// created a new run (`multioperation/api.go @ v1.32.0`).
#[derive(Clone, Debug, PartialEq)]
pub struct MultiOperationResult {
    pub run_key: RunKey,
    pub run_id: RunId,
    /// Chain head of the run resolved by the start leg.
    pub first_execution_run_id: RunId,
    /// Whether the start leg created a new run (false on attach/dedup/replay).
    pub started: bool,
    /// The update had already completed on the run when the request arrived:
    /// neither leg changed anything, and `update` is the stored outcome. The
    /// edge answers this case without links
    /// (`service/history/api/multioperation/api.go:193-205 @ v1.32.0`).
    pub update_already_completed: bool,
    /// Execution status reported on the start response.
    pub execution_status: ExecutionStatus,
    /// The update leg's lifecycle snapshot (stage + outcome).
    pub update: UpdateLifecycleSnapshot,
}

/// Refusals of an Update-with-Start's start that apply only on some of the
/// call's paths. None applies where the call uses a workflow that exists and
/// starts no run: the return of an update the run has completed, and, on a
/// running workflow, a known update, a start whose request ID the run records
/// as its start, or USE_EXISTING.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct NewRunRefusals {
    /// A fault among the checks the history service makes of a start (its
    /// input, memo and versioning override). It is answered on every other
    /// path, a closed run's included, before the ID policies.
    pub history: Option<String>,
    /// Whether to check, after `history` and on the same paths, that the
    /// start's pinned version is present in its task queue: the last of
    /// history's checks of a start
    /// (`common/worker_versioning/worker_versioning.go:762-787 @ v1.32.0`).
    pub pinned_version_membership: bool,
    /// A refusal of Tokeira's own, of a field v1.32.0 does not check. It is
    /// answered only where a run is about to be started, after the ID
    /// policies and before any write.
    pub own: Option<String>,
}

/// A start or signal-with-start refused where it was about to start a run,
/// by a refusal of Tokeira's own that the caller handed in. Nothing has been
/// written. The message is the refusal's public text.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct NewRunRefused {
    pub message: String,
}

/// The failing leg of an Update-with-Start, so the edge can serialize the
/// per-operation `MultiOperationExecutionFailure`: the failing op carries its
/// own error, the sibling carries Aborted + `MultiOperationExecutionAborted`,
/// the top-level code is the first failing op's, and the message is
/// "Update-with-Start could not be executed."
/// (`serviceerror.MultiOperationExecution.Status()` @ v1.32.0).
#[derive(Debug, thiserror::Error)]
pub enum MultiOperationError {
    /// The START leg was rejected by conflict/reuse policy; the update leg
    /// aborts as the sibling.
    #[error("update-with-start start leg rejected: {reason:?}")]
    StartRejected {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the rejected incumbent.
        first_execution_run_id: RunId,
        /// Request that originally started the rejected incumbent.
        start_request_id: String,
        reason: StartRejectReason,
    },
    /// The START leg is refused by a check that applies only when the call
    /// would start a new run; the update leg aborts as the sibling. The
    /// message is the refusal's public text.
    #[error("update-with-start start leg refused: {message}")]
    StartRefused { message: String },
    /// The START leg pins a version that is not present in its task queue,
    /// found on a path where history checks the start; the update leg aborts
    /// as the sibling.
    #[error("update-with-start start leg refused: {0}")]
    StartVersionRefused(#[source] crate::deployment_registry::RegistryError),
    /// The workflow's latest run is closed and records the start's request
    /// ID as its start, so the start is deduplicated against that run and
    /// starts nothing, leaving no run for the update. The text is v1.32.0's
    /// error for the START leg, an Unavailable; the update leg aborts as the
    /// sibling (`service/history/api/multioperation/api.go:354-367`;
    /// `service/history/api/startworkflow/api.go:338-359, 887-900 @ v1.32.0`).
    #[error("Workflow was not started: StartDeduped")]
    StartDeduped,
    /// The START leg lost the workflow's current run to another call in every
    /// round it may take, and started nothing; the update leg aborts as the
    /// sibling. The caller gets Unavailable, as for a lost start, because a later
    /// try can succeed. That is a deliberate difference: when the store refuses the
    /// create, v1.32.0 answers Unknown and doesn't try again
    /// (`service/history/api/multioperation/api.go:344-353, 399-418`;
    /// `common/util.go:356-374 @ v1.32.0`).
    #[error("{}", crate::errors::START_LOST)]
    StartLost,
    /// The START leg would have created a run while the engine is
    /// overloaded; the update leg aborts as the sibling. Nothing was written.
    #[error("update-with-start start leg refused: {0}")]
    StartRefusedForLoad(#[from] crate::admission::StartRefusedForLoad),
    /// The UPDATE leg failed. `started` records whether the start leg
    /// created a run (its op serializes OK) or aborts as the sibling.
    #[error("update-with-start update leg failed: {source}")]
    UpdateFailed {
        started: bool,
        #[source]
        source: anyhow::Error,
    },
}

#[derive(Clone, Debug, PartialEq)]
pub enum SignalWithStartResult {
    Started {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
    },
    Signaled {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
    },
    Rejected {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
        /// Request that authored the resolved run's start event.
        start_request_id: String,
        reason: StartRejectReason,
    },
}

/// Aggregate runtime tuning passed to [`TokeiraRuntime`] at construction.
///
/// These are mechanical settings (lane count, scanner intervals, retry/drain
/// bounds), not deployment-environment knobs: `tokeirad` builds this from
/// `Default` rather than from TOML, leaving the values for auto-tune to own.
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeConfig {
    pub lane_count: usize,
    pub lane: LaneConfig,
    pub timer_scanner: TimerScannerConfig,
    pub workflow_timeout_scanner: WorkflowTimeoutScannerConfig,
    pub activity_timeout_scanner: ActivityTimeoutScannerConfig,
    pub nexus_timeout_scanner: NexusTimeoutScannerConfig,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            lane_count: 32,
            lane: LaneConfig::default(),
            timer_scanner: TimerScannerConfig::default(),
            workflow_timeout_scanner: WorkflowTimeoutScannerConfig::default(),
            activity_timeout_scanner: ActivityTimeoutScannerConfig::default(),
            nexus_timeout_scanner: NexusTimeoutScannerConfig::default(),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum ConflictResolution {
    /// The call may start a run: the workflow has none, or a closed one that
    /// the reuse policy lets another follow.
    StartNew {
        /// What the decision was made on. The start's commit compares it.
        seen: CurrentRunSeen,
    },
    UseExisting {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
    },
    TerminateAndStart {
        run_key: RunKey,
    },
    Rejected {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
        /// Request that authored the resolved run's start event.
        start_request_id: String,
        reason: StartRejectReason,
    },
    /// The current run, open or closed, records the incoming request ID: the
    /// start is deduplicated against that run before any conflict or reuse
    /// policy applies (`handleConflict`,
    /// `service/history/api/startworkflow/api.go:338-359 @ v1.32.0`).
    DedupRetried {
        run_key: RunKey,
        run_id: RunId,
        /// Chain head of the resolved run, retained across every successor.
        first_execution_run_id: RunId,
        execution_status: ExecutionStatus,
        /// Whether the ID authored the run's start event, which makes the call
        /// a retry of that start; otherwise the run records it against
        /// another event.
        started_by_request: bool,
    },
}

struct BufferedQueryCleanup {
    registry: BufferedQueryRegistry,
    run_key: RunKey,
    query_id: String,
    enabled: bool,
}

impl BufferedQueryCleanup {
    fn disarm(mut self) {
        self.enabled = false;
    }
}

impl Drop for BufferedQueryCleanup {
    fn drop(&mut self) {
        if self.enabled {
            let _ = self.registry.remove(self.run_key, &self.query_id);
        }
    }
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// Create a new runtime with `lane_count` parallel
    /// lane executors backed by `repo`.
    ///
    /// This is the entry point of a constructor ladder: each `new_with_*`
    /// overload fills in one more optional dependency (Nexus, shard
    /// ownership, node endpoint) and delegates inward, so all paths
    /// converge on `new_with_nexus_and_shards_and_endpoint`, the single place
    /// that actually wires brokers, lanes, and scanners.
    pub fn new(
        repo: Arc<R>,
        lane_count: usize,
        config: LaneConfig,
        timer_config: TimerScannerConfig,
        workflow_timeout_config: WorkflowTimeoutScannerConfig,
    ) -> Self {
        Self::new_with_nexus(
            repo,
            lane_count,
            config,
            timer_config,
            workflow_timeout_config,
            ActivityTimeoutScannerConfig::default(),
            NexusTimeoutScannerConfig::default(),
            NexusEndpointRegistry::default(),
            Arc::new(NoopNexusHttpClient),
            NexusCompletionDeps::default(),
        )
    }

    /// Construct using runtime configuration and the defaults of [`Self::new`].
    pub fn new_with_config(repo: Arc<R>, runtime_config: RuntimeConfig) -> Self {
        Self::new(
            repo,
            runtime_config.lane_count,
            runtime_config.lane,
            runtime_config.timer_scanner,
            runtime_config.workflow_timeout_scanner,
        )
    }

    /// Construct with explicit Nexus dependencies and a single seeded shard.
    pub fn new_with_nexus(
        repo: Arc<R>,
        lane_count: usize,
        config: LaneConfig,
        timer_config: TimerScannerConfig,
        workflow_timeout_config: WorkflowTimeoutScannerConfig,
        activity_timeout_config: ActivityTimeoutScannerConfig,
        nexus_timeout_config: NexusTimeoutScannerConfig,
        nexus_registry: NexusEndpointRegistry,
        nexus_client: Arc<dyn NexusHttpClient>,
        nexus_completion: NexusCompletionDeps,
    ) -> Self {
        Self::new_with_nexus_and_shards(
            repo,
            lane_count,
            config,
            timer_config,
            workflow_timeout_config,
            activity_timeout_config,
            nexus_timeout_config,
            nexus_registry,
            nexus_client,
            nexus_completion,
            1,
            IncarnationId::new().to_string(),
            true,
        )
    }

    /// Construct from runtime configuration and explicit Nexus dependencies.
    pub fn new_with_nexus_config(
        repo: Arc<R>,
        runtime_config: RuntimeConfig,
        nexus_registry: NexusEndpointRegistry,
        nexus_client: Arc<dyn NexusHttpClient>,
        nexus_completion: NexusCompletionDeps,
    ) -> Self {
        Self::new_with_nexus(
            repo,
            runtime_config.lane_count,
            runtime_config.lane,
            runtime_config.timer_scanner,
            runtime_config.workflow_timeout_scanner,
            runtime_config.activity_timeout_scanner,
            runtime_config.nexus_timeout_scanner,
            nexus_registry,
            nexus_client,
            nexus_completion,
        )
    }

    /// Construct with explicit shard ownership configuration.
    pub fn new_with_nexus_and_shards(
        repo: Arc<R>,
        lane_count: usize,
        config: LaneConfig,
        timer_config: TimerScannerConfig,
        workflow_timeout_config: WorkflowTimeoutScannerConfig,
        activity_timeout_config: ActivityTimeoutScannerConfig,
        nexus_timeout_config: NexusTimeoutScannerConfig,
        nexus_registry: NexusEndpointRegistry,
        nexus_client: Arc<dyn NexusHttpClient>,
        nexus_completion: NexusCompletionDeps,
        shard_count: u32,
        owner_identity: String,
        seed_default_shard: bool,
    ) -> Self {
        Self::new_with_nexus_and_shards_and_endpoint(
            repo,
            lane_count,
            config,
            timer_config,
            workflow_timeout_config,
            activity_timeout_config,
            nexus_timeout_config,
            nexus_registry,
            nexus_client,
            nexus_completion,
            shard_count,
            owner_identity,
            "127.0.0.1:0".to_owned(),
            seed_default_shard,
            None,
            system_clock(),
        )
    }

    /// Construct with explicit ownership, endpoint and namespace resolution.
    pub fn new_with_nexus_and_shards_and_endpoint(
        repo: Arc<R>,
        lane_count: usize,
        config: LaneConfig,
        timer_config: TimerScannerConfig,
        workflow_timeout_config: WorkflowTimeoutScannerConfig,
        activity_timeout_config: ActivityTimeoutScannerConfig,
        nexus_timeout_config: NexusTimeoutScannerConfig,
        nexus_registry: NexusEndpointRegistry,
        nexus_client: Arc<dyn NexusHttpClient>,
        nexus_completion: NexusCompletionDeps,
        shard_count: u32,
        owner_identity: String,
        node_endpoint: String,
        seed_default_shard: bool,
        // Resolves originator namespace names for the External-endpoint outbound metric;
        // wired by the server bootstrap, `None` for the simpler constructors and tests.
        namespace_resolver: Option<Arc<dyn NexusNamespaceResolver>>,
        // The clock deadlines are stamped and judged by. The simpler constructors
        // pass the system clock; a simulation passes one that follows its own time.
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self::new_with_construction(
            repo,
            lane_count,
            config,
            timer_config,
            workflow_timeout_config,
            activity_timeout_config,
            nexus_timeout_config,
            nexus_registry,
            nexus_client,
            nexus_completion,
            shard_count,
            owner_identity,
            node_endpoint,
            seed_default_shard,
            namespace_resolver,
            clock,
            crate::construction::RuntimeConstruction::default(),
        )
    }

    /// Construct the same serving graph with an explicit startup policy.
    pub fn new_with_construction(
        repo: Arc<R>,
        lane_count: usize,
        config: LaneConfig,
        timer_config: TimerScannerConfig,
        workflow_timeout_config: WorkflowTimeoutScannerConfig,
        activity_timeout_config: ActivityTimeoutScannerConfig,
        nexus_timeout_config: NexusTimeoutScannerConfig,
        nexus_registry: NexusEndpointRegistry,
        nexus_client: Arc<dyn NexusHttpClient>,
        nexus_completion: NexusCompletionDeps,
        shard_count: u32,
        owner_identity: String,
        node_endpoint: String,
        seed_default_shard: bool,
        // Resolves originator namespace names for the External-endpoint outbound metric;
        // wired by the server bootstrap, `None` for the simpler constructors and tests.
        namespace_resolver: Option<Arc<dyn NexusNamespaceResolver>>,
        // The clock deadlines are stamped and judged by. The simpler constructors
        // pass the system clock; a simulation passes one that follows its own time.
        clock: Arc<dyn Clock>,
        construction: crate::construction::RuntimeConstruction,
    ) -> Self {
        #[cfg(feature = "test-support")]
        let hint_gate = construction.hint_gate().cloned();
        let identities = construction.identities;
        let shard_count = shard_count.max(1);
        let shard_owner = Arc::new(RwLock::new(ShardOwner::new(shard_count)));
        let homes = Arc::new(crate::discovery::PlacementQueueHomes {
            owner: shard_owner.clone(),
            counts: RwLock::new((shard_count, shard_count)),
        });
        let broker = InMemoryBroker::with_discovery(homes.clone()).with_clock(clock.clone());
        let activity_broker = InMemoryActivityBroker::with_discovery(homes.clone())
            .with_identity_source(identities.clone());
        #[cfg(feature = "test-support")]
        let broker = broker.with_hint_gate(hint_gate.clone(), construction.tasks.clone());
        #[cfg(feature = "test-support")]
        let activity_broker =
            activity_broker.with_hint_gate(hint_gate.clone(), construction.tasks.clone());
        let activity_discovery = crate::activity_discovery::ActivityDiscoveryRegistry::default();
        #[cfg(feature = "test-support")]
        let activity_discovery = activity_discovery.with_hint_gate(hint_gate.clone());
        let workflow_discovery = crate::discovery::DiscoveryRegistry::default();
        #[cfg(feature = "test-support")]
        let workflow_discovery = workflow_discovery.with_hint_gate(hint_gate.clone());
        let discovery = (workflow_discovery, homes);
        let needs_recovery = seed_default_shard && !repo.recovery_is_empty();
        let (startup_tx, startup) =
            tokio::sync::watch::channel((!needs_recovery).then_some(Ok(())));
        let workflow_timeout_tracking = WorkflowTimeoutTrackingState::default();
        let wft_timeout_tracking = WftTimeoutTrackingState::default();
        #[cfg(feature = "test-support")]
        let wft_timeout_tracking = wft_timeout_tracking.with_hint_gate(hint_gate.clone());
        let close_attempt_tracking = CloseAttempts::default();
        let activity_tracking =
            ActivityTrackingState::default().with_metric_namespaces(namespace_resolver.clone());
        let nexus_timeout_tracking = NexusTimeoutTrackingState::default();
        let completion_callback_tracking =
            CompletionCallbackTrackingState::with_run_capacity(config.cache_max_entries);
        #[cfg(feature = "test-support")]
        {
            shard_owner
                .read()
                .expect("shard owner lock poisoned")
                .timer_wake
                .set_hint_gate(hint_gate.clone());
            workflow_timeout_tracking.wake.set_hint_gate(
                hint_gate.clone(),
                "workflow_deadline",
                "WorkflowTimeoutPass::run_once",
            );
            activity_tracking.wake.set_hint_gate(
                hint_gate.clone(),
                "activity_deadline",
                "ActivityTimeoutPass::run_once",
            );
            nexus_timeout_tracking.wake.set_hint_gate(
                hint_gate.clone(),
                "nexus_deadline",
                "scan_nexus_timeouts_at",
            );
            completion_callback_tracking.wake.set_hint_gate(
                hint_gate.clone(),
                "completion_callback_deadline",
                "scan_completion_callbacks_at",
            );
        }
        let NexusCompletionDeps {
            client: nexus_completion_client,
            config: nexus_completion_config,
            scanner: completion_callback_scanner_config,
        } = nexus_completion;
        let update_registry = UpdateRegistry::new();
        let schedule_watchers = crate::schedule::ScheduleWatchers::default();
        let buffered_queries = BufferedQueryRegistry::new(clock.clone());
        let worker_registry = WorkerRegistry::default();
        let worker_deployment_registry = Arc::new(RwLock::new(None));
        let runtime_shutdown = construction.tasks;
        let background = !runtime_shutdown.is_manual();
        let nexus_task_broker = NexusTaskBroker::default().with_stack(
            identities.clone(),
            runtime_shutdown.clone(),
            worker_deployment_registry.clone(),
        );
        #[cfg(feature = "test-support")]
        let nexus_task_broker = nexus_task_broker.with_hint_gate(hint_gate.clone());
        let nexus_timeout_tracking = NexusTimeoutTrackingState {
            broker: Some(nexus_task_broker.clone()),
            ..nexus_timeout_tracking
        };
        #[cfg(feature = "test-support")]
        let pass_configs = (
            timer_config.clone(),
            workflow_timeout_config.clone(),
            activity_timeout_config.clone(),
        );
        let workflow_delivery = crate::workflow_delivery::WorkflowDelivery::new(
            repo.clone(),
            worker_deployment_registry.clone(),
            broker.clone(),
            discovery.1.clone(),
            runtime_shutdown.clone(),
            clock.clone(),
        );
        let activity_delivery = crate::activity_delivery::ActivityDelivery::new(
            activity_broker.clone(),
            discovery.1.clone(),
            runtime_shutdown.clone(),
            clock.clone(),
        );
        let heartbeat_store: Arc<dyn HeartbeatStore> = Arc::new(InMemoryHeartbeatStore::new());
        let delivery_metrics = DeliveryMetrics::new();
        let worker_compute_queue_metrics = crate::WorkerComputeQueueMetrics::default();
        broker.set_worker_compute_queue_metrics(worker_compute_queue_metrics.clone());
        activity_broker.set_worker_compute_queue_metrics(worker_compute_queue_metrics.clone());
        nexus_task_broker.set_worker_compute_queue_metrics(worker_compute_queue_metrics.clone());
        let fairness_state = FairnessState::new();
        let runtime_drain = Arc::new(RuntimeDrain::default());
        if config.controller_managed_placement {
            shard_owner
                .write()
                .expect("shard owner lock poisoned")
                .fence_writes(owner_identity.clone());
        }
        wft_timeout_tracking.set_owner(shard_owner.clone());
        workflow_timeout_tracking.set_owner(shard_owner.clone());
        activity_tracking.set_owner(shard_owner.clone());
        nexus_timeout_tracking.set_owner(shard_owner.clone());
        completion_callback_tracking.set_owner(shard_owner.clone());
        let lane_count = lane_count.max(1);
        // The publisher needs lane handles to route follow-up work (child
        // resolutions, continue-as-new starts), but the lanes don't exist yet.
        // Share a slot the publisher captures now and we backfill once the
        // lanes are spawned, breaking the construction-order cycle. Whatever a
        // lane owns holds the slot weakly: the handles in it keep every lane
        // alive. The outbound publisher below keeps it for the runtime.
        let shared_lanes = Arc::new(Mutex::new(Vec::with_capacity(lane_count)));
        // Precise in-memory timers for speculative workflow tasks share the
        // `shared_lanes` slot (backfilled below) to submit timeouts, and are
        // installed into the WFT-timeout tracking so the lane's post-commit hook
        // arms/disarms them through the handle it already holds (spec
        // speculative-wft R.2).
        wft_timeout_tracking.set_speculative(
            crate::speculative_timer::SpeculativeTimerSet::new(
                Arc::downgrade(&shared_lanes),
                lane_count,
                clock.clone(),
            )
            .with_owner(runtime_shutdown.clone()),
        );
        #[cfg(test)]
        let publication_failure = Arc::new(Mutex::new(None));
        let announced = Arc::<crate::outbound::announced::Announced>::default();
        // One set of activation slots for every lane on the node, so a busy
        // lane can use slots idle lanes leave free; see
        // `node_activation_bound` for why `N` is what it is.
        let activation_slots = Arc::new(tokio::sync::Semaphore::new(
            crate::lane::node_activation_bound(lane_count, repo.commit_concurrency_ceiling()),
        ));
        let activation_waits = Arc::new(crate::lane::ActivationWaits::default());
        let lanes: Vec<_> = (0..lane_count)
            .map(|lane_id| {
                let publisher = RuntimeDispatchPublisher::new(
                    broker.clone(),
                    activity_broker.clone(),
                    repo.clone(),
                    shared_lanes.clone(),
                    lane_count,
                    nexus_client.clone(),
                    nexus_completion_client.clone(),
                    nexus_completion_config.clone(),
                    nexus_registry.clone(),
                    nexus_task_broker.clone(),
                    nexus_timeout_tracking.clone(),
                    completion_callback_tracking.clone(),
                    activity_tracking.clone(),
                    delivery_metrics.clone(),
                )
                .owned_by_lane()
                .with_workflow_delivery(workflow_delivery.clone())
                .with_activity_delivery(activity_delivery.clone())
                .with_identity_source(identities.clone())
                .with_announced(announced.clone())
                .with_namespace_resolver(namespace_resolver.clone())
                .with_worker_deployment_registry(worker_deployment_registry.clone())
                .with_waiting_queries(buffered_queries.clone(), runtime_shutdown.clone())
                .with_clock(clock.clone());
                #[cfg(feature = "test-support")]
                let publisher = publisher.with_hint_gate(hint_gate.clone());
                #[cfg(test)]
                let publisher = {
                    let mut publisher = publisher;
                    publisher.publication_failure = publication_failure.clone();
                    publisher
                };
                crate::lane::spawn_lane_owned(
                    lane_id,
                    BasicKernel,
                    repo.clone(),
                    publisher,
                    shard_owner.clone(),
                    activity_tracking.clone(),
                    workflow_timeout_tracking.clone(),
                    wft_timeout_tracking.clone(),
                    nexus_timeout_tracking.clone(),
                    update_registry.clone(),
                    schedule_watchers.clone(),
                    close_attempt_tracking.clone(),
                    config.clone(),
                    clock.clone(),
                    activation_slots.clone(),
                    activation_waits.clone(),
                    runtime_shutdown
                        .is_manual()
                        .then(|| runtime_shutdown.clone()),
                    identities.clone(),
                )
            })
            .collect();
        *shared_lanes.lock().expect("shared_lanes lock poisoned") = lanes.clone();
        if seed_default_shard && !needs_recovery {
            // Single-node / no-controller deployments have no placement
            // controller to grant shard ownership, so seed shard 0 as locally
            // owned at the zero epoch. Controller-managed deployments pass
            // `false` and acquire ownership through durable leases instead.
            let mut owner = shard_owner.write().expect("shard_owner lock poisoned");
            let shard_id = ShardId(0);
            let _ = owner.record_acquired(shard_id, ShardEpoch::ZERO);
            owner.mark_active(shard_id);
            let acquisition = owner.acquisition(shard_id).expect("seeded acquisition");
            drop(owner);
            workflow_delivery.start_sticky_sweep(acquisition);
        }
        completion_callback_tracking.set_shutdown(runtime_shutdown.clone());
        let timer_scanner_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(timer_scanner_cancel.clone());
        let timer_scanner_handle = background.then(|| {
            runtime_shutdown.spawn(run_timer_scanner(
                repo.clone(),
                lanes.clone(),
                lane_count,
                shard_owner.clone(),
                timer_config,
                timer_scanner_cancel.clone(),
                clock.clone(),
            ))
        });
        let workflow_timeout_scanner_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(workflow_timeout_scanner_cancel.clone());
        let workflow_timeout_scanner_handle = background.then(|| {
            runtime_shutdown.spawn(run_workflow_timeout_scanner(
                repo.clone(),
                workflow_timeout_tracking.clone(),
                lanes.clone(),
                lane_count,
                shard_owner.clone(),
                workflow_timeout_config,
                workflow_timeout_scanner_cancel.clone(),
                clock.clone(),
            ))
        });
        let wft_timeout_scanner_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(wft_timeout_scanner_cancel.clone());
        let wft_timeout_scanner_handle = background.then(|| {
            runtime_shutdown.spawn(run_wft_timeout_scanner(
                wft_timeout_tracking.clone(),
                lanes.clone(),
                lane_count,
                shard_owner.clone(),
                WftTimeoutScannerConfig::default(),
                wft_timeout_scanner_cancel.clone(),
                clock.clone(),
            ))
        });
        let activity_timeout_scanner_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(activity_timeout_scanner_cancel.clone());
        let activity_timeout_scanner_handle = background.then(|| {
            runtime_shutdown.spawn(run_activity_timeout_scanner(
                ActivityRetryDeps {
                    repo: repo.clone(),
                    shard_owner: shard_owner.clone(),
                    controller_managed_placement: config.controller_managed_placement,
                    max_occ_retries: config.max_occ_retries,
                    broker: activity_broker.clone(),
                    delivery: Some(activity_delivery.clone()),
                    delivery_metrics: delivery_metrics.clone(),
                    tracking: activity_tracking.clone(),
                    worker_deployment_registry: worker_deployment_registry.clone(),
                    lanes: lanes.clone(),
                    clock: clock.clone(),
                },
                lanes.clone(),
                lane_count,
                activity_timeout_config,
                activity_timeout_scanner_cancel.clone(),
            ))
        });
        let (purger, purger_queue) = crate::purge::RunPurger::new();
        #[cfg(feature = "test-support")]
        purger.set_hint_gate(hint_gate.clone(), runtime_shutdown.clone());
        if background {
            let _purger_task = runtime_shutdown.spawn(crate::purge::run_purger(
                repo.clone(),
                purger_queue,
                runtime_shutdown.cancellation_token(),
            ));
        }
        let control_loop_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(control_loop_cancel.clone());
        let control_loop_handle = background.then(|| {
            runtime_shutdown.spawn(run_control_loop(
                delivery_metrics.clone(),
                fairness_state.clone(),
                control_loop_cancel.clone(),
            ))
        });
        let heartbeat_maintenance_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(heartbeat_maintenance_cancel.clone());
        let heartbeat_maintenance_handle = background.then(|| {
            let task = spawn_heartbeat_maintenance(
                heartbeat_store.clone(),
                heartbeat_maintenance_cancel.clone(),
                clock.clone(),
            );
            runtime_shutdown.spawn(async move {
                let _ = task.await;
            })
        });
        let nexus_timeout_scanner_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(nexus_timeout_scanner_cancel.clone());
        let nexus_timeout_scanner_handle = background.then(|| {
            runtime_shutdown.spawn(run_nexus_timeout_scanner(
                repo.clone(),
                nexus_timeout_tracking.clone(),
                lanes.clone(),
                lane_count,
                shard_owner.clone(),
                nexus_timeout_config,
                nexus_timeout_scanner_cancel.clone(),
                clock.clone(),
            ))
        });
        // The completion-callback scanner re-fires `BackingOff` callbacks. It reuses the
        // publisher's delivery path, so it gets its own publisher handle (mirrors how the
        // lanes each hold one) wired to the same lanes + tracking index.
        let completion_scanner_publisher = RuntimeDispatchPublisher::new(
            broker.clone(),
            activity_broker.clone(),
            repo.clone(),
            shared_lanes.clone(),
            lane_count,
            nexus_client.clone(),
            nexus_completion_client.clone(),
            nexus_completion_config.clone(),
            nexus_registry.clone(),
            nexus_task_broker.clone(),
            nexus_timeout_tracking.clone(),
            completion_callback_tracking.clone(),
            activity_tracking.clone(),
            delivery_metrics.clone(),
        )
        .with_workflow_delivery(workflow_delivery.clone())
        .with_activity_delivery(activity_delivery.clone())
        .with_identity_source(identities.clone())
        .with_announced(announced)
        .with_namespace_resolver(namespace_resolver.clone())
        .with_worker_deployment_registry(worker_deployment_registry.clone())
        .with_waiting_queries(buffered_queries.clone(), runtime_shutdown.clone())
        .with_clock(clock.clone());
        #[cfg(feature = "test-support")]
        let completion_scanner_publisher =
            completion_scanner_publisher.with_hint_gate(hint_gate.clone());
        #[cfg(test)]
        let completion_scanner_publisher = {
            let mut publisher = completion_scanner_publisher;
            publisher.publication_failure = publication_failure;
            publisher
        };
        if background {
            let _successor_recovery = runtime_shutdown.spawn(crate::outbound::successor::run(
                repo.clone(),
                completion_scanner_publisher.clone(),
                shard_owner.clone(),
                workflow_timeout_tracking.clone(),
                wft_timeout_tracking.clone(),
                runtime_shutdown.cancellation_token(),
                runtime_shutdown.clone(),
            ));
            let owner = shard_owner.read().expect("shard owner lock poisoned");
            let lost_answers = owner.lost_answers.clone();
            drop(owner);
            let workflow = workflow_timeout_tracking.clone();
            let workflow_task = wft_timeout_tracking.clone();
            let activity = activity_tracking.clone();
            let nexus = nexus_timeout_tracking.clone();
            let callbacks = completion_callback_tracking.clone();
            let clock = clock.clone();
            let track = move |state: &WorkflowState, held: &crate::shard::ShardAcquisition| {
                crate::recovery::track_stored_waits(
                    state,
                    held.shard_id,
                    &workflow.for_acquisition(held.clone()),
                    &workflow_task.for_acquisition(held.clone()),
                    &activity.for_acquisition(held.clone()),
                    &nexus.for_acquisition(held.clone()),
                    &callbacks.for_acquisition(held.clone()),
                    clock.now(),
                );
            };
            let repo = repo.clone();
            let read = move |run| {
                let repo = repo.clone();
                async move { repo.load_run(run).await }
            };
            let _lost_answers = runtime_shutdown.spawn(lost_answers.run(
                shard_owner.clone(),
                read,
                track,
                runtime_shutdown.cancellation_token(),
            ));
        }
        let completion_callback_scanner_cancel = CancellationToken::new();
        runtime_shutdown.register_cancellation(completion_callback_scanner_cancel.clone());
        let completion_callback_scanner_handle = background.then(|| {
            runtime_shutdown.spawn(run_completion_callback_scanner(
                repo.clone(),
                completion_callback_tracking.clone(),
                completion_scanner_publisher.clone(),
                shard_owner.clone(),
                completion_callback_scanner_config,
                completion_callback_scanner_cancel.clone(),
            ))
        });
        if background {
            let registry = &discovery.0;
            let cancel = CancellationToken::new();
            runtime_shutdown.register_cancellation(cancel.clone());
            let _retirement_handle = runtime_shutdown.spawn(
                broker
                    .clone()
                    .run_retirement(registry.clone(), runtime_shutdown.cancellation_token()),
            );
            let _activity_retirement_handle =
                runtime_shutdown.spawn(activity_broker.clone().run_retirement(
                    activity_discovery.clone(),
                    runtime_shutdown.cancellation_token(),
                ));
            let _discovery_handle = runtime_shutdown.spawn(crate::discovery::run_discovery(
                crate::discovery::WorkflowSource {
                    repo: repo.clone(),
                    registry: worker_deployment_registry.clone(),
                },
                registry.clone(),
                broker.clone(),
                crate::activity_discovery::ActivityDiscovery {
                    source: Arc::new(crate::activity_discovery::ActivitySource {
                        repo: repo.clone(),
                        registry: worker_deployment_registry.clone(),
                        owner: shard_owner.clone(),
                    }),
                    registry: activity_discovery.clone(),
                    broker: activity_broker.clone(),
                    clock: clock.clone(),
                },
                cancel,
            ));
        }
        let disposal_wake = Arc::new(tokio::sync::Notify::new());
        if background {
            let _disposal = runtime_shutdown.spawn(crate::legacy_workflow_backlog::run_disposal(
                repo.clone(),
                shard_owner.clone(),
                disposal_wake.clone(),
                runtime_shutdown.cancellation_token(),
            ));
        }
        runtime_shutdown.close_registration();
        let runtime = Self {
            identities,
            #[cfg(feature = "test-support")]
            pass_configs,
            #[cfg(feature = "test-support")]
            manual_passes_taken: std::sync::atomic::AtomicBool::new(false),
            enable_activity_eager_execution: false,
            start_limit: None,
            activation_waits,
            activity_discovery,
            repo,
            outbound_publisher: completion_scanner_publisher,
            broker,
            discovery,
            startup,
            disposal_wake,
            task_starter: RwLock::new(None),
            activity_task_starter: RwLock::new(None),
            activity_broker,
            lanes,
            config,
            timer_scanner_handle,
            timer_scanner_cancel,
            workflow_timeout_tracking,
            wft_timeout_tracking,
            activity_tracking,
            workflow_timeout_scanner_handle,
            workflow_timeout_scanner_cancel,
            wft_timeout_scanner_handle,
            wft_timeout_scanner_cancel,
            nexus_timeout_tracking,
            close_attempt_tracking,
            completion_callback_tracking,
            nexus_task_broker,
            nexus_registry,
            update_registry,
            update_waits_stopped: CancellationToken::new(),
            schedule_watchers,
            buffered_queries,
            worker_registry,
            heartbeat_store,
            delivery_metrics,
            worker_compute_queue_metrics,
            fairness_state,
            nexus_timeout_scanner_handle,
            nexus_timeout_scanner_cancel,
            completion_callback_scanner_handle,
            completion_callback_scanner_cancel,
            activity_timeout_scanner_handle,
            activity_timeout_scanner_cancel,
            control_loop_handle,
            control_loop_cancel,
            heartbeat_maintenance_handle,
            heartbeat_maintenance_cancel,
            shard_owner,
            runtime_drain,
            controller_release: watch::Sender::default(),
            owner_identity,
            node_endpoint,
            runtime_shutdown,
            worker_deployment_registry,
            workflow_delivery,
            activity_delivery,
            purger,
            clock,
        };
        if needs_recovery {
            runtime.start_seeded_recovery(startup_tx);
        }
        runtime
    }

    /// Identity source shared with this stack's edge and derived publishers.
    pub fn identities(&self) -> &Arc<dyn tokeira_types::IdentitySource> {
        &self.identities
    }

    /// The clock this runtime stamps and judges deadlines with. The edge and
    /// the engine's other stores must share it, so a deadline stamped by one
    /// is judged by the same clock in another.
    pub fn clock(&self) -> &Arc<dyn Clock> {
        &self.clock
    }

    /// Attach the placement-aware transport before network polls are accepted.
    /// Locally owned homes still start directly through their own lane.
    pub fn set_workflow_task_starter(&self, starter: Arc<dyn crate::WorkflowTaskStarter>) {
        *self
            .task_starter
            .write()
            .expect("workflow starter lock poisoned") = Some(starter);
    }

    /// Attach authenticated activity-owner transport before admitting network polls.
    pub fn set_activity_task_starter(&self, starter: Arc<dyn crate::ActivityTaskStarter>) {
        *self
            .activity_task_starter
            .write()
            .expect("activity starter lock poisoned") = Some(starter);
    }

    /// Select startup-static eager activity policy for every namespace.
    /// The conformance-only read seam may override this per completion.
    ///
    /// A runtime built without this call starts no activity eagerly. The
    /// engine always makes the call with
    /// `policy.compatibility.enable_activity_eager_execution`, which is on by
    /// default.
    pub fn with_activity_eager_execution(mut self, enabled: bool) -> Self {
        self.enable_activity_eager_execution = enabled;
        self
    }

    /// Attach the start limit before admitting traffic. The client entry points
    /// ask it for a place where a start is about to create a run; nothing else
    /// in the runtime consults it.
    pub fn with_start_limit(mut self, limit: Option<Arc<crate::admission::StartLimit>>) -> Self {
        self.start_limit = limit;
        self
    }

    /// The start limit, when start admission is `on` or `shadow`.
    pub fn start_limit(&self) -> Option<&Arc<crate::admission::StartLimit>> {
        self.start_limit.as_ref()
    }

    /// How long this node's runs wait for an activation slot, which
    /// [`admission::spawn`](crate::admission::spawn) reads. The lanes record it
    /// whatever the store and whether or not anything reads it.
    pub fn activation_waits(&self) -> &Arc<crate::lane::ActivationWaits> {
        &self.activation_waits
    }

    /// Set queue placement before admitting traffic. Edge routing uses these hashes.
    pub fn with_queue_placement(self, partition_count: u32, bundle_count: u32) -> Self {
        assert!(
            partition_count > 0 && bundle_count > 0,
            "queue placement counts must be positive"
        );
        *self
            .discovery
            .1
            .counts
            .write()
            .expect("queue placement lock poisoned") = (partition_count, bundle_count);
        self
    }

    /// Whether this node holds the execution home, in any state from acquisition
    /// until it lets go.
    ///
    /// The edge asks this before it reads a run (`online-upgrades` criterion
    /// 11.1). It is this node's own record, so it answers during a handover, when
    /// a published route can already name the next owner. It admits no write: a
    /// home that is still sweeping, or whose lease has run out, is held here and
    /// the runtime refuses the command.
    pub fn holds_execution_home(&self, home: ShardId) -> bool {
        self.shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .epoch_of(home)
            .is_some()
    }

    /// This node's acquisition of the home bundle of projection partition
    /// `partition`, `bundle_for_partition(partition, bundle_count)`, while the
    /// acquisition is active. It is the home that serves the partition's task queues,
    /// and the partition's projector runs on the node that holds it, under its token
    /// (`projection-passes` criterion 2.5).
    pub fn partition_home(&self, partition: u32) -> Option<PartitionHome> {
        self.discovery
            .1
            .partition_home(tokeira_types::QueuePartition(partition))
            .map(|home| PartitionHome {
                bundle: home.id,
                generation: home.generation,
                cancel: home.cancel,
            })
    }

    /// Which of `builds` had a worker poll one of `queues` recently, as recorded
    /// here. `None` unless this node is the active home of every queue, because
    /// only a queue's home records its polls.
    pub fn builds_polled_here(
        &self,
        namespace_id: NamespaceId,
        deployment: &DeploymentName,
        builds: &BTreeSet<tokeira_storage::BuildId>,
        queues: &BTreeSet<VersionTaskQueue>,
    ) -> Option<BTreeSet<tokeira_storage::BuildId>> {
        let registry = self.deployment_registry()?;
        queues
            .iter()
            .all(|queue| self.is_queue_home(namespace_id, &queue.name))
            .then(|| {
                let now = self.clock.now();
                registry.builds_polled_here(namespace_id, deployment, builds, queues, now)
            })
    }

    /// Whether this node is the active home of a task queue, which is the same for
    /// every type of task.
    fn is_queue_home(&self, namespace_id: NamespaceId, task_queue: &str) -> bool {
        let queue = QueueKey {
            namespace_id,
            task_queue: TaskQueueName(task_queue.to_owned()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        crate::discovery::QueueHomeProvider::local_home(self.discovery.1.as_ref(), &queue).is_some()
    }

    /// Let Nexus tasks reach workers that poll at other nodes. Call it once, before this
    /// node serves. A node that belongs to no fleet leaves it out.
    pub fn join_nexus_fleet(&self, peers: Arc<dyn crate::nexus::NexusTaskPeers>) {
        self.nexus_task_broker.join_fleet(crate::nexus::Fleet {
            homes: self.discovery.1.clone(),
            peers,
        });
    }

    /// This node's hold on the bundle of a Nexus task queue, if it has one.
    pub fn nexus_queue_hold(
        &self,
        namespace_id: NamespaceId,
        task_queue: &TaskQueueName,
    ) -> Option<crate::nexus::NexusQueueHold> {
        self.discovery.1.nexus_home(namespace_id, task_queue).1
    }

    /// Wait for seeded startup reconstruction. A failure leaves the home
    /// non-serving and returns its diagnostic; no partially repaired state serves.
    pub async fn ready(&self) -> Result<()> {
        if self.runtime_shutdown.cancellation_token().is_cancelled() {
            return Err(
                crate::RetryableWorkflowTaskStart("runtime is shutting down".into()).into(),
            );
        }
        let mut startup = self.startup.clone();
        loop {
            if let Some(result) = startup.borrow_and_update().clone() {
                return result.map_err(anyhow::Error::msg);
            }
            startup
                .changed()
                .await
                .map_err(|_| anyhow!("startup recovery stopped before completion"))?;
        }
    }

    /// Attach a durable Worker Deployment registry, enabling version-aware
    /// (v2) task routing. Without it traffic is dispatched unversioned;
    /// routing must not depend on this being present.
    ///
    /// The registry writes every form of this release. A process on a store that
    /// nodes of the release before may share uses [`Self::with_worker_deployments`].
    pub fn with_worker_deployment_repository(
        self,
        repository: Arc<dyn WorkerDeploymentRepository>,
    ) -> Self {
        self.with_worker_deployments(repository, SharedFormsHandle::new(SharedForms::Current))
    }

    /// Attach a durable Worker Deployment registry that writes only the forms
    /// that `shared_forms` allows, the handle that the process read at its start.
    pub fn with_worker_deployments(
        self,
        repository: Arc<dyn WorkerDeploymentRepository>,
        shared_forms: SharedFormsHandle,
    ) -> Self {
        *self
            .worker_deployment_registry
            .write()
            .expect("worker deployment registry lock poisoned") = Some(
            DeploymentRegistry::with_clock_and_repositories(
                repository,
                self.repo.clone(),
                self.worker_registry.clone(),
                self.clock.clone(),
            )
            .with_shared_forms(shared_forms)
            .with_shutdown(self.runtime_shutdown.clone())
            .with_identity_source(self.identities.clone()),
        );
        self
    }

    /// Share the edge-owned volatile task-queue configuration store with both
    /// delivery brokers.
    ///
    /// The store remains outside authoritative workflow state. Broker clones
    /// held by publishers observe this construction-time wiring through their
    /// shared policy handles.
    pub fn with_task_queue_config_store(self, store: Arc<dyn crate::TaskQueueConfigStore>) -> Self {
        self.broker.set_task_queue_config_store(store.clone());
        self.activity_broker
            .set_task_queue_config_store(store.clone());
        self.nexus_task_broker.set_task_queue_config_store(store);
        self
    }

    /// Share one typed startup delivery policy with workflow and activity brokers.
    ///
    /// Nexus task transport has no public `Priority` metadata in the v1.32.0
    /// surface, so it continues to consume only its live task-queue rate policy.
    pub fn with_delivery_mode_provider(
        self,
        provider: Arc<dyn crate::DeliveryModeProvider>,
    ) -> Self {
        self.broker.set_delivery_mode_provider(provider.clone());
        self.activity_broker.set_delivery_mode_provider(provider);
        self
    }

    /// Clone the scanner cancellation-and-join boundary.
    ///
    /// Embedded shutdown awaits this handle before returning control to a host
    /// that may flush telemetry. Runtime drop performs only synchronous cancel.
    pub fn shutdown_handle(&self) -> RuntimeShutdownHandle {
        self.runtime_shutdown.clone()
    }

    /// Return a clone of the workflow-task broker.
    pub fn broker(&self) -> InMemoryBroker {
        self.broker.clone()
    }

    /// Return a clone of the activity-task broker.
    pub fn activity_broker(&self) -> InMemoryActivityBroker {
        self.activity_broker.clone()
    }

    /// Return the advisory exact-version queue counter set for periodic sampling.
    pub fn worker_compute_queue_metrics(&self) -> crate::WorkerComputeQueueMetrics {
        self.worker_compute_queue_metrics.clone()
    }

    /// Build the queue-home sampler from the runtime's existing advisory delivery views.
    pub fn worker_compute_queue_sampler(
        &self,
        sample_repository: Arc<dyn crate::WorkerComputeRepository>,
        writer_id: IncarnationId,
    ) -> crate::WorkerComputeQueueSampler<R> {
        crate::WorkerComputeQueueSampler::new(
            self.repo.clone(),
            sample_repository,
            self.broker.clone(),
            self.activity_broker.clone(),
            self.nexus_task_broker.clone(),
            self.nexus_registry.clone(),
            self.worker_compute_queue_metrics.clone(),
            writer_id,
        )
        .with_deployment_registry(self.worker_deployment_registry.clone())
    }

    /// Snapshot active shard ownership for one advisory recovery scan.
    pub fn active_shards(&self) -> Vec<ShardId> {
        self.shard_owner
            .read()
            .expect("shard_owner lock poisoned")
            .active_shards()
            .collect()
    }

    /// Snapshot a directly addressed sticky workflow queue by priority band.
    ///
    /// This is a read-only matching observation. It does not make sticky work part
    /// of the normal queue's public scaling statistic.
    pub async fn sticky_task_queue_backlog_stats_by_priority(
        &self,
        queue: &QueueKey,
    ) -> crate::PriorityBacklogStats {
        let mut stats = self.broker.sticky_backlog_stats_by_priority(queue).await;
        let source = crate::discovery::WorkflowSource {
            repo: self.repo.clone(),
            registry: self.worker_deployment_registry.clone(),
        };
        // DescribeTaskQueue exposes approximate matching statistics. Bound the
        // observation to four index pages across all homes/routes; never make
        // a public diagnostic scan every run in a large backlog.
        let result: Result<()> = async {
            let mut pages_left = 4usize;
            let limit =
                std::num::NonZeroU32::new(crate::discovery::PAGE_SIZE).expect("nonzero page");
            // Sticky intent is deliberately absent from the normal queue
            // index. This rarely used diagnostic walks bounded home pages;
            // it never widens the normal discovery query to include sticky work.
            let count = self
                .shard_owner
                .read()
                .expect("shard owner lock poisoned")
                .shard_count();
            for id in 0..count {
                let mut after = None;
                loop {
                    if pages_left == 0 {
                        return Ok(());
                    }
                    pages_left -= 1;
                    let keys = self
                        .repo
                        .list_workflow_dispatch_for_home(ShardId(id), after, limit)
                        .await?;
                    for key in &keys {
                        let Some(state) = self.load_counted(*key).await? else {
                            continue;
                        };
                        if let Some(row) =
                            tokeira_storage::derive_workflow_dispatch(&state, ShardId(id))
                            && row.sticky
                            && row.namespace_id == queue.namespace_id
                            && row.queue_name == queue.task_queue
                            && let Ok((task, _)) = source.resolve(&row).await?
                            && task.queue == *queue
                        {
                            add_dispatch_stat(&mut stats, &row, self.clock.now());
                        }
                    }
                    if keys.len() < limit.get() as usize {
                        break;
                    }
                    after = keys.last().copied();
                }
            }
            Ok(())
        }
        .await;
        if let Err(error) = result {
            tracing::warn!(?error, "failed to read workflow dispatch statistics");
        }
        stats
    }

    /// Cancel outstanding polls and refuse new ones for thirty seconds, for a
    /// shutting-down worker, when the v1.32.0 feature flag is enabled.
    ///
    /// The broker wake makes parked long polls return normally with an empty
    /// response; correctness state is untouched because polls are disposable
    /// matching state (`workflow_handler.go:3072-3129 @ v1.32.0`).
    pub async fn cancel_outstanding_worker_polls(
        &self,
        namespace_id: NamespaceId,
        task_queue: TaskQueueName,
        worker: WorkerIdentity,
        task_classes: &[WorkerTaskClass],
    ) -> bool {
        if !cancel_worker_polls_on_shutdown() {
            return false;
        }
        if task_classes.contains(&WorkerTaskClass::Workflow) {
            self.broker
                .deny_worker(namespace_id, task_queue.clone(), worker.clone())
                .await;
        }
        if task_classes.contains(&WorkerTaskClass::Activity) {
            self.activity_broker
                .deny_worker(namespace_id, task_queue.clone(), worker.clone())
                .await;
        }
        if task_classes.contains(&WorkerTaskClass::Nexus) {
            self.nexus_task_broker
                .deny_worker(namespace_id, task_queue, worker)
                .await;
        }
        true
    }

    /// End every wait of a caller that this node can end for it: the open
    /// workflow, activity and Nexus polls answer empty, a poll that waits to
    /// register its queue gives up, and a caller that waits for an update's
    /// stage gets the stage reached so far. Each is the answer that the call
    /// gives at the end of its own time.
    ///
    /// For a node that stops, so there is no way back: a later poll gets no task
    /// either. It answers empty at once, so whoever still lets polls in has to
    /// refuse them first, or their workers ask again without a pause.
    ///
    /// No call is dropped. One that has taken a task goes on to start it and
    /// deliver it. A query isn't ended: it has no empty answer, and its worker
    /// may be about to answer.
    pub async fn stop_polls(&self) {
        let deployments = self
            .worker_deployment_registry
            .read()
            .expect("worker deployment registry lock poisoned")
            .clone();
        if let Some(deployments) = deployments {
            deployments.stop_polls();
        }
        self.broker.stop_polls().await;
        self.activity_broker.stop_polls().await;
        self.nexus_task_broker.stop_polls().await;
        self.update_waits_stopped.cancel();
    }

    pub fn buffered_queries(&self) -> BufferedQueryRegistry {
        self.buffered_queries.clone()
    }

    /// Return a shared reference to the run repository.
    pub fn repo(&self) -> Arc<R> {
        self.repo.clone()
    }

    pub fn delivery_metrics(&self) -> DeliveryMetrics {
        self.delivery_metrics.clone()
    }

    pub fn fairness_state(&self) -> FairnessState {
        self.fairness_state.clone()
    }

    pub fn workflow_timeout_tracking(&self) -> WorkflowTimeoutTrackingState {
        self.workflow_timeout_tracking.clone()
    }

    pub fn wft_timeout_tracking(&self) -> WftTimeoutTrackingState {
        self.wft_timeout_tracking.clone()
    }

    pub fn activity_tracking(&self) -> ActivityTrackingState {
        self.activity_tracking.clone()
    }

    pub fn nexus_timeout_tracking(&self) -> NexusTimeoutTrackingState {
        self.nexus_timeout_tracking.clone()
    }

    pub fn completion_callback_tracking(&self) -> CompletionCallbackTrackingState {
        self.completion_callback_tracking.clone()
    }

    pub fn nexus_task_broker(&self) -> NexusTaskBroker {
        self.nexus_task_broker.clone()
    }

    pub fn worker_registry(&self) -> WorkerRegistry {
        self.worker_registry.clone()
    }

    /// Return the runtime-scoped Worker Deployment registry used by transport adapters.
    ///
    /// Keeping the registry behind the runtime boundary ensures edge code never
    /// reaches directly into runtime-owned storage or cache state.
    pub fn deployment_registry(&self) -> Option<DeploymentRegistry>
    where
        R: 'static,
    {
        self.worker_deployment_registry
            .read()
            .expect("worker deployment registry lock poisoned")
            .clone()
    }

    pub fn heartbeat_store(&self) -> Arc<dyn HeartbeatStore> {
        self.heartbeat_store.clone()
    }

    pub fn update_registry(&self) -> UpdateRegistry {
        self.update_registry.clone()
    }

    /// Take the committed start's update payloads once. The lane decides
    /// redelivery from the start kind, independent of the caller's retry hint.
    pub fn pending_update_transports(
        &self,
        run_key: RunKey,
        _include_sent: bool,
    ) -> Vec<AdmittedUpdateRequest> {
        self.update_registry.drain_pending_updates(run_key, None)
    }

    pub fn resolve_update_transport(
        &self,
        run_key: RunKey,
        update_id: &str,
        resolution: UpdateTransportResolution,
    ) -> bool {
        match resolution {
            UpdateTransportResolution::Accepted => true,
            UpdateTransportResolution::Completed { result } => self.update_registry.notify(
                run_key,
                update_id,
                UpdateResolution::Completed { result },
            ),
            UpdateTransportResolution::Rejected { failure } => self.update_registry.notify(
                run_key,
                update_id,
                UpdateResolution::Rejected { failure },
            ),
        }
    }

    pub fn owner_identity(&self) -> &str {
        &self.owner_identity
    }

    pub fn node_endpoint(&self) -> &str {
        &self.node_endpoint
    }

    pub fn runtime_drain(&self) -> Arc<RuntimeDrain> {
        self.runtime_drain.clone()
    }

    /// What this node knows of its placement controllers' release, now and as it
    /// changes. A node that takes no shard because its controllers are older says
    /// so here. It stays `Unknown` on a node without a controller.
    pub fn controller_release(&self) -> watch::Receiver<ControllerRelease> {
        self.controller_release.subscribe()
    }

    /// Snapshot this node's load for a membership heartbeat: owned shards,
    /// per-lane queue pressure, outstanding workflow-task replies, and the
    /// caller-supplied connection headroom.
    pub fn heartbeat_inputs(
        &self,
        available_connections: u32,
        connection_rate_headroom: f32,
    ) -> HeartbeatInputs {
        HeartbeatInputs::from_runtime_components(
            &self.shard_owner.read().expect("shard_owner lock poisoned"),
            self.runtime_drain.state(),
            &self.lanes,
            available_connections,
            connection_rate_headroom,
            self.wft_timeout_tracking.tracked_count() as u64,
        )
    }

    /// Refuse a worker's workflow-task reply as [`NotShardOwner`] while this
    /// node doesn't hold the run's home, so the worker sends it again.
    ///
    /// This is only an early check. The epoch in a token never decides a reply:
    /// a home moves while workers hold tasks, and v1.32.0 accepts the reply from
    /// whichever node owns the shard then. The run's stored task decides whether
    /// the token still names it (service/history/api/respondworkflowtaskcompleted/api.go:202-212,
    /// service/history/api/respondworkflowtaskfailed/api.go:61-69 @ v1.32.0),
    /// and the commit is fenced by the home's lease at the epoch this node
    /// holds now, never by the token's. A newer epoch in the token shows only
    /// that this node isn't the owner ([`Self::ensure_home_answers`]).
    ///
    /// It comes before the task is judged, because only the owner answers for
    /// a task. A node whose lease was taken without its knowing can pass it.
    /// The lane then refuses only on the stored state, read after the reply
    /// arrived, where a workflow task that has ended never runs again: each
    /// retry has its own sequence.
    pub(super) async fn ensure_reply_home_held(&self, token: &WorkflowTaskToken) -> Result<()> {
        let shard_id = self.shard_id_for(token.run_key).await?;
        self.ensure_home_answers(shard_id, token.shard_epoch)
    }

    /// Route `run_key` to its owning lane.
    ///
    /// Routing is by run identity, not task queue: the workflow execution is
    /// the serialization boundary, so the same run always lands on the same
    /// lane and never executes concurrently with itself.
    pub(super) fn pick_lane(&self, run_key: RunKey) -> &LaneHandle {
        pick_lane_for_run_key(&self.lanes, self.lanes.len(), run_key)
    }

    #[cfg(test)]
    pub(super) fn lane_index(&self, run_key: RunKey) -> usize {
        crate::scanner::lane_index_for_run_key(run_key, self.lanes.len())
    }

    /// Leave all new work between workflows to the outbound driver's round.
    #[cfg(test)]
    pub(crate) fn lose_announced_work(&self) {
        self.outbound_publisher.announced.lose();
    }

    /// The new work that the outbound driver hasn't heard of since the last call.
    #[cfg(test)]
    pub(crate) fn take_lost_work(&self) -> Vec<crate::outbound::driver::Work> {
        self.outbound_publisher.announced.take_lost()
    }

    /// Cancel the background timer scanner and wait for
    /// it to stop.
    pub async fn shutdown_timer_scanner(&mut self) -> Result<()> {
        self.timer_scanner_cancel.cancel();
        if let Some(handle) = self.timer_scanner_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("timer scanner shutdown timed out"))?
                .map_err(|error| anyhow!("timer scanner join failed: {error}"))?;
        }
        Ok(())
    }

    pub async fn shutdown_workflow_timeout_scanner(&mut self) -> Result<()> {
        self.workflow_timeout_scanner_cancel.cancel();
        if let Some(handle) = self.workflow_timeout_scanner_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("workflow timeout scanner shutdown timed out"))?
                .map_err(|error| anyhow!("workflow timeout scanner join failed: {error}"))?;
        }
        Ok(())
    }

    pub async fn shutdown_wft_timeout_scanner(&mut self) -> Result<()> {
        self.wft_timeout_scanner_cancel.cancel();
        if let Some(handle) = self.wft_timeout_scanner_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("wft timeout scanner shutdown timed out"))?
                .map_err(|error| anyhow!("wft timeout scanner join failed: {error}"))?;
        }
        Ok(())
    }

    pub async fn shutdown_nexus_timeout_scanner(&mut self) -> Result<()> {
        self.nexus_timeout_scanner_cancel.cancel();
        if let Some(handle) = self.nexus_timeout_scanner_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("nexus timeout scanner shutdown timed out"))?
                .map_err(|error| anyhow!("nexus timeout scanner join failed: {error}"))?;
        }
        Ok(())
    }

    pub async fn shutdown_completion_callback_scanner(&mut self) -> Result<()> {
        self.completion_callback_scanner_cancel.cancel();
        if let Some(handle) = self.completion_callback_scanner_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("completion callback scanner shutdown timed out"))?
                .map_err(|error| anyhow!("completion callback scanner join failed: {error}"))?;
        }
        Ok(())
    }

    pub async fn shutdown_activity_timeout_scanner(&mut self) -> Result<()> {
        self.activity_timeout_scanner_cancel.cancel();
        if let Some(handle) = self.activity_timeout_scanner_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("activity timeout scanner shutdown timed out"))?
                .map_err(|error| anyhow!("activity timeout scanner join failed: {error}"))?;
        }
        Ok(())
    }

    pub async fn shutdown_control_loop(&mut self) -> Result<()> {
        self.control_loop_cancel.cancel();
        if let Some(handle) = self.control_loop_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("control loop shutdown timed out"))?
                .map_err(|error| anyhow!("control loop join failed: {error}"))?;
        }
        Ok(())
    }

    pub async fn shutdown_heartbeat_maintenance(&mut self) -> Result<()> {
        self.heartbeat_maintenance_cancel.cancel();
        if let Some(handle) = self.heartbeat_maintenance_handle.take() {
            tokio::time::timeout(tokio::time::Duration::from_secs(5), handle)
                .await
                .map_err(|_| anyhow!("heartbeat maintenance shutdown timed out"))?
                .map_err(|error| anyhow!("heartbeat maintenance join failed: {error}"))?;
        }
        Ok(())
    }

    /// Republish at most `limit` authoritative workflow tasks for an admin hint.
    /// Normal tasks remain discoverable independently; stored speculative tasks
    /// use volatile delivery because they deliberately have no dispatch row.
    pub async fn republish_queue(&self, queue: QueueKey, limit: usize) -> Result<usize> {
        let tasks = self
            .repo
            .list_dispatchable_workflow_tasks(&queue, limit)
            .await?;
        let mut published = 0;
        for task in tasks {
            let LoadedRun::Existing(state) = self.repo.load_run(task.run_key).await? else {
                continue;
            };
            let Some(pending) = state.pending_workflow_task.as_ref().filter(|pending| {
                pending.logical_seq == task.logical_seq && pending.started_event_id.is_none()
            }) else {
                continue;
            };
            // The legacy envelope has no task-type bit. Recheck the incarnation
            // before choosing a publisher; treating speculative work as retained
            // durable intent would omit it from both accounting sources.
            let source = crate::workflow_delivery::workflow_task_source(&state);
            if pending.task_type == tokeira_kernel::WorkflowTaskType::Speculative {
                self.broker
                    .publish_speculative_workflow_task(task, source, Some(&self.delivery_metrics))
                    .await;
            } else {
                self.broker
                    .publish_workflow_task_at_home(task, source, Some(&self.delivery_metrics), None)
                    .await;
            }
            published += 1;
        }
        Ok(published)
    }

    /// Wake registered activity demand without refilling a repeatedly scanned head.
    ///
    /// The legacy limit no longer controls storage reads. The shared scheduler
    /// admits bounded slices through each family's existing cursor and budgets.
    /// Returns zero because waking discovery publishes no offer synchronously.
    pub async fn republish_activity_queue(&self, queue: QueueKey, _limit: usize) -> Result<usize> {
        self.activity_discovery
            .wake_family(&queue, tokio::time::Instant::now());
        Ok(0)
    }

    /// Release an unsuccessful match and wake canonical rediscovery.
    ///
    /// Dropping the reservation returns capacity. A fresh offer comes from the
    /// current row, so retries cannot reinsert a superseded incarnation.
    pub async fn republish_activity_offer(&self, offer: ActivityTaskOffer) {
        let queue = offer.task.queue.clone();
        drop(offer);
        self.activity_discovery
            .wake_family(&queue, tokio::time::Instant::now());
    }
}

/// Whether a command originates from an external caller (client/edge) rather
/// than from internal in-flight machinery (task completions, timer fires,
/// child/nexus resolutions).
///
/// Used by drain admission: while a node is draining a shard it must stop
/// accepting *new* external work but still let in-flight commands finish so
/// runs can reach a clean handoff point. Misclassifying an in-flight command
/// as external would deadlock the drain.
fn is_externally_routed_command(command: &Command) -> bool {
    matches!(
        command,
        Command::Start(_)
            | Command::SignalWithStart(_)
            | Command::Update(_)
            | Command::AttachUpdateCallbacks { .. }
            | Command::Signal(_)
            | Command::Cancel(_)
            | Command::Terminate(_)
            | Command::Reset(_)
            | Command::PauseWorkflow(_)
            | Command::UnpauseWorkflow(_)
            | Command::UpdateActivityOptions(_)
            | Command::PauseActivity(_)
            | Command::UnpauseActivity(_)
            | Command::ResetActivity(_)
            | Command::UpdateExecutionOptions(_)
    )
}

fn mutation_metadata(state: &WorkflowState) -> MutationMetadata {
    MutationMetadata {
        transition_seq: state.transition_seq,
        last_event_id: state.last_event_id,
        execution_status: state.status,
    }
}

/// A pin whose version must be filled for each options update attempt,
/// including when the mask selects only priority. The change itself
/// determines whether to install the resolved override.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ImpliedPin {
    /// Wire behavior, including numeric values unknown to this release.
    pub behavior: i32,
    /// A merge error can be raised only after checking the filled version.
    pub merge_fault: Option<String>,
}

/// The two versioning checks before completion pagination distinguish the
/// deprecated deployment's presence from versioned options even if both
/// resolve to the same version (service/history/api/respondworkflowtaskcompleted/api.go:221-229,261-272 @ v1.32.0).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CompletionDeployment {
    /// No deployment and no versioned options.
    #[default]
    None,
    /// A nonzero behavior outside the kernel enum with no deployment.
    /// Refuse after matching the task, just like a recognised behavior.
    UnknownBehaviorWithoutDeployment,
    /// A deprecated deployment allows an explicit behavior only.
    Legacy,
    /// Versioned options also let a worker retire its legacy version stamp.
    VersionedOptions,
}

/// The same byte limit applies to names supplied by a client and workflow
/// types inherited from a previous run (common/dynamicconfig/constants.go:494-498
/// and service/history/api/command_attr_validator.go:402-410 @ v1.32.0).
/// This is part of the API contract, so it stays constant across deployments.
pub const MAX_ID_LENGTH_LIMIT: usize = 1000;

/// A namespace lookup or validation fault on a continue-as-new command.
/// The lane must still check the close against the buffered events left
/// by earlier commands before it can refuse the workflow task.
#[derive(Clone, Debug)]
pub enum ContinueAsNewError {
    /// Unaliasing failed before task queue or other attribute validation.
    Mapping(String),
    /// An oversized effective workflow type takes precedence over the queue.
    WorkflowType(String),
    /// Timeout or retry policy validation follows queue normalization and
    /// precedes search attribute values (service/history/api/command_attr_validator.go:418-453 @ v1.32.0).
    Timing(String),
    /// A search attribute value needs the effective workflow type and queue.
    Validation(String),
}

/// A completion's durable result and its optional completion-owned successor.
/// No task is returned for duplicates or rejected commits; callers must not
/// reload and substitute a newer pending task for this committed incarnation.
#[derive(Clone, Debug)]
pub struct WorkflowTaskCompletionOutcome {
    /// Authoritative persistence outcome, including the exact committed image.
    pub commit: CommitResult,
    /// Successor started by this completion, exposed only after update processing.
    pub workflow_task: Option<StartedWorkflowTask>,
    /// Activities started by this completion, in scheduling command order.
    pub activity_tasks: Vec<StartedActivityTask>,
}

/// A workflow task that has been polled and started.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct StartedWorkflowTask {
    /// Unique key for the workflow run.
    pub run_key: RunKey,
    /// User-visible run id of the run. Distinct from the internal storage
    /// `RunKey` (derived via `dsql_spread_uuid`); wire surfaces must carry
    /// this, never the key.
    pub run_id: tokeira_types::RunId,
    /// Human-readable workflow identifier.
    pub workflow_id: tokeira_types::WorkflowId,
    /// Execution's normal task queue, as carried by the poll response.
    pub task_queue: TaskQueueName,
    /// Queue recorded by a virtual Scheduled event, which may be sticky. The
    /// response's execution task queue above remains the run's normal queue.
    pub scheduled_task_queue: TaskQueueName,
    /// started_event_id of the most recently completed
    /// workflow task.
    pub previous_started_event_id: i64,
    /// The run's last persisted event id when this task started. The poll
    /// response reads history only up to here, so an event committed after the
    /// start cannot reach it; v1.32.0 reads `[firstEventID, nextEventID)` with
    /// `nextEventID` fixed when the task starts
    /// (recordworkflowtaskstarted/api.go:273-277, 420 @ v1.32.0).
    pub last_event_id_at_start: i64,
    /// Whether this task was delivered to the worker that owns sticky cache.
    pub is_sticky_match: bool,
    /// Timestamp of the scheduling event for this task.
    pub scheduled_time: OffsetDateTime,
    /// Timestamp of the start event for this task.
    pub started_time: OffsetDateTime,
    /// Run's workflow-task timeout, carried for transient-suffix synthesis
    /// (the synthesized `WorkflowTaskScheduled` needs it; nothing persisted).
    pub workflow_task_timeout: time::Duration,
    /// Identity of the polling worker (transient `WorkflowTaskStarted` synthesis).
    pub worker_identity: tokeira_types::WorkerIdentity,
    /// Target-change decision attached to this specific WFT start. Transient
    /// wire-history synthesis must not recompute it from later routing state.
    pub target_worker_deployment_version_changed: bool,
    /// Continue-as-new Advice the start transition recorded. A transient or
    /// speculative task's synthesized started event on the poll response
    /// carries exactly these values (continue-as-new-advice, Requirement 4.3).
    pub advice: tokeira_kernel::RecordedAdvice,
    /// Opaque token used to complete the task.
    pub token: WorkflowTaskToken,
    /// Exact final server-authored delivery origin.
    pub origin: WorkerTaskOrigin,
}

/// Work returned from the Temporal-compatible workflow poll path.
///
/// Temporal v1.32.0 matches direct legacy queries through the same worker poll
/// RPC as workflow tasks (`service/matching/matching_engine.go:1116 @
/// v1.32.0`). Keeping this as an explicit enum prevents query-only activations
/// from being mistaken for started workflow tasks that advanced history.
#[derive(Debug)]
pub enum WorkflowActivation {
    /// A history-advancing workflow task has been started and must be completed
    /// through `RespondWorkflowTaskCompleted`.
    WorkflowTask(StartedWorkflowTask),
    /// A read-only legacy query task must be answered through
    /// `RespondQueryTaskCompleted`.
    QueryTask(QueryTask),
}

impl WorkflowActivation {
    /// Borrow the started workflow task when this activation advanced history.
    pub fn workflow_task(&self) -> Option<&StartedWorkflowTask> {
        match self {
            Self::WorkflowTask(task) => Some(task),
            Self::QueryTask(_) => None,
        }
    }
}

/// An activity task matched by a poll but not yet durably started.
///
/// Callers may inspect namespace workflow rules before converting this offer
/// into `StartedActivityTask`; dropping it leaves the activity unstarted.
#[derive(Clone, Debug)]
pub struct ActivityTaskOffer {
    /// Volatile execution-home hint; start still validates authoritative ownership.
    /// Legacy local publications have no hint; `Some(ShardId(0))` is a real home.
    pub execution_home: Option<ShardId>,
    /// Stable identity for every owner attempt made for this poll's match.
    pub request_id: Uuid,
    /// Broker offer whose durable premise must still be checked before start.
    pub task: tokeira_storage::DispatchableActivityTask,
    /// Matching admission instant used for schedule-to-start accounting.
    pub entered_at: tokio::time::Instant,
    /// Keeps this exact offer counted while its start is unresolved. Dropping
    /// the last clone releases only this acquisition and offer token.
    pub(crate) _lease: Option<crate::activity_offers::ActivityOfferLease>,
}

/// An activity task that has been polled and started.
#[derive(Clone, Debug, PartialEq)]
pub struct StartedActivityTask {
    /// Same-request recovery has the narrower public response of Temporal's
    /// duplicate-start branch (`recordactivitytaskstarted/api.go @ v1.32.0`).
    pub replayed: bool,
    /// Workflow/activity priority merged at the authoritative start observation.
    pub priority: Option<tokeira_kernel::Priority>,
    /// Unique key for the owning workflow run.
    pub run_key: RunKey,
    /// User-visible run id of the owning run (see `StartedWorkflowTask::run_id`).
    pub run_id: tokeira_types::RunId,
    /// Identifier of the activity within the workflow.
    pub activity_id: String,
    /// Activity type name.
    pub activity_type: String,
    /// Task queue the task was dispatched on.
    pub task_queue: TaskQueueName,
    /// Opaque token used to complete or fail the task.
    pub token: ActivityTaskToken,
    /// Input payloads passed to the activity.
    pub input: Payloads,
    /// Current attempt number (starts at 1).
    pub attempt: u32,
    /// Human-readable workflow identifier.
    pub workflow_id: String,
    /// Workflow type name.
    pub workflow_type: String,
    /// Transport headers carried with the activity task.
    pub header: Option<Headers>,
    /// Retry policy attached to the activity.
    pub retry_policy: Option<RetryPolicy>,
    /// Latest durable heartbeat progress for this activity.
    pub heartbeat_details: Option<Payloads>,
    /// Original activity schedule timestamp.
    pub scheduled_time: OffsetDateTime,
    /// Schedule timestamp for the current attempt, when known.
    pub current_attempt_scheduled_time: Option<OffsetDateTime>,
    /// Server-authored start timestamp for this attempt.
    pub started_time: OffsetDateTime,
    /// Maximum time from schedule to close.
    pub schedule_to_close_timeout: Option<Duration>,
    /// Maximum time from start to close.
    pub start_to_close_timeout: Option<Duration>,
    /// Heartbeat interval; missing heartbeats trigger
    /// a timeout.
    pub heartbeat_timeout: Option<Duration>,
    /// Exact final server-authored delivery origin.
    pub origin: WorkerTaskOrigin,
}

/// Durable flags returned after recording an activity heartbeat.
///
/// The three controls are independent in Temporal's wire response; collapsing
/// them to a single cancellation boolean loses pause/reset instructions that a
/// still-running worker must observe.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ActivityHeartbeatOutcome {
    /// Whether cooperative cancellation has been requested.
    pub cancel_requested: bool,
    /// Whether the activity is paused for any subsequent retry.
    pub activity_paused: bool,
    /// Whether the current run has been explicitly reset.
    pub activity_reset: bool,
}

/// Runtime input for a workflow-scoped activity-options mutation.
///
/// The runtime resolves schedule-history snapshots and retry eligibility times
/// before constructing the deterministic kernel command.
#[derive(Clone, Debug, PartialEq)]
pub struct UpdateActivitiesOptionsRequest {
    /// Pending activities selected by id, type, or all.
    pub target: ActivityControlTarget,
    /// New task queue, if selected by the field mask.
    pub task_queue: FieldChange<TaskQueueName>,
    /// New schedule-to-close timeout, if selected.
    pub schedule_to_close_timeout: FieldChange<Option<Duration>>,
    /// New schedule-to-start timeout, if selected.
    pub schedule_to_start_timeout: FieldChange<Option<Duration>>,
    /// New start-to-close timeout, if selected.
    pub start_to_close_timeout: FieldChange<Option<Duration>>,
    /// New heartbeat timeout, if selected.
    pub heartbeat_timeout: FieldChange<Option<Duration>>,
    /// Retry-policy field-mask patch.
    pub retry_policy: ActivityRetryPolicyPatch,
    /// Per-activity Priority field-mask intent, resolved by the kernel against
    /// each activity in the atomic target set.
    pub priority: tokeira_kernel::ActivityPriorityPatch,
    /// Whether every selected activity restores its first-schedule options.
    pub restore_original_options: bool,
    /// Caller context. Its request id is not recorded, so every call is carried out.
    pub request: RequestContext,
    /// Admission time supplied to the deterministic transition.
    pub now: OffsetDateTime,
}

/// Runtime input for `UnpauseActivity` after wire translation.
#[derive(Clone, Debug, PartialEq)]
pub struct UnpauseActivitiesRequest {
    /// Pending activities selected by id, type, or all.
    pub target: ActivityControlTarget,
    /// Whether the attempt baseline resets to one.
    pub reset_attempts: bool,
    /// Whether existing heartbeat details are cleared.
    pub reset_heartbeat: bool,
    /// Maximum random delay before a scheduled activity becomes eligible.
    pub jitter: Option<Duration>,
    /// Caller context. Its request id is not recorded, so every call is carried out.
    pub request: RequestContext,
    /// Admission time supplied to the deterministic transition.
    pub now: OffsetDateTime,
}

/// Runtime input for `ResetActivity` after wire translation.
#[derive(Clone, Debug, PartialEq)]
pub struct ResetActivitiesRequest {
    /// Pending activities selected by id, type, or all.
    pub target: ActivityControlTarget,
    /// Whether heartbeat details clear when the next instance is prepared.
    pub reset_heartbeat: bool,
    /// Whether a currently paused activity remains paused.
    pub keep_paused: bool,
    /// Maximum random delay before a scheduled reset becomes eligible.
    pub jitter: Option<Duration>,
    /// Whether options are restored from the first schedule event.
    pub restore_original_options: bool,
    /// Caller context. Its request id is not recorded, so every call is carried out.
    pub request: RequestContext,
    /// Admission time supplied to the deterministic transition.
    pub now: OffsetDateTime,
}

fn add_dispatch_stat(
    stats: &mut crate::PriorityBacklogStats,
    row: &tokeira_storage::WorkflowDispatchRow,
    now: OffsetDateTime,
) {
    let age = (now - row.scheduled_at)
        .try_into()
        .unwrap_or(std::time::Duration::ZERO);
    let band = stats.entry(i32::from(row.priority_key)).or_default();
    band.count += 1;
    band.oldest_age = band.oldest_age.max(age);
}

impl<R: RunRepository + 'static> TokeiraRuntime<R> {
    /// Install bounded remote activity publication only in peer-enabled startup.
    pub fn set_activity_offer_sink(&self, sink: Arc<dyn crate::RemoteActivityOfferSink>) {
        self.activity_delivery.install_sender(sink);
    }

    /// Admit an authenticated hint without acquiring an execution lane. The run is
    /// read, afterwards, only if the queue's routing has just changed.
    pub async fn receive_activity_offer(
        &self,
        offer: crate::ActivityQueueOffer,
        destination: ShardId,
    ) -> crate::ActivityOfferOutcome {
        let task = offer.task.clone();
        let outcome = self
            .activity_delivery
            .receive(
                offer,
                destination,
                crate::workflow_offers::OfferSource::Pushed,
            )
            .await;
        if outcome == crate::ActivityOfferOutcome::Admitted {
            self.settle_late_activity(&task).await;
        }
        outcome
    }

    /// Current configured home count, used to validate internal coordinates.
    pub fn activity_offer_home_count(&self) -> u32 {
        self.shard_owner
            .read()
            .expect("shard owner lock poisoned")
            .shard_count()
    }

    /// Install bounded offer delivery after peer bootstrap validation. Exclusive
    /// modes never call this and construct no sender or remote client.
    pub fn set_workflow_offer_sink(&self, sink: Arc<dyn crate::RemoteWorkflowOfferSink>) {
        self.workflow_delivery.install_sender(sink);
    }

    /// Admit a peer hint without a lane message, start, or authoritative write.
    pub async fn admit_pushed_workflow_offer(
        &self,
        offer: &crate::WorkflowOffer,
        destination: ShardId,
    ) -> Result<crate::WorkflowOfferOutcome, crate::WorkflowOfferError> {
        let result = self
            .workflow_delivery
            .receive(
                offer,
                destination,
                crate::workflow_offers::OfferSource::Pushed,
            )
            .await;
        crate::workflow_delivery::record_received(&result);
        if result == Ok(crate::WorkflowOfferOutcome::Admitted) {
            self.settle_late_workflow_task(&offer.hint.task).await;
        }
        result
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::{
        collections::VecDeque,
        sync::{Arc, Mutex},
    };
    use tokeira_storage::{WriteFence, reported_problems::reported_problems_threshold};

    use proptest::prelude::*;
    use tokio::runtime::Runtime;
    use uuid::Uuid;

    use super::*;
    #[cfg(test)]
    use crate::shard::shard_for;
    use crate::{
        broker::InMemoryBroker,
        deployment_registry::{RegisterPolledDeployment, SetCurrent},
        drain::RuntimeDrainState,
        lane::{DispatchPublisher, KernelRejected},
        nexus::{
            EndpointTarget, NexusCompletionRuntimeConfig, NexusEndpointRegistry, NexusTaskBroker,
            NexusTimeoutScannerConfig, NexusTimeoutTrackingState, NoopNexusCompletionClient,
            NoopNexusHttpClient, evaluate_nexus_timeout,
        },
        publisher::RuntimeDispatchPublisher,
        retry::{RetryDecision, compute_retry_backoff, evaluate_activity_retry},
        scanner::{TimerScannerConfig, lane_index_for_run_key, scan_due_timers_once},
        timeout::{
            WorkflowTimeoutEntry, WorkflowTimeoutScannerConfig, WorkflowTimeoutTrackingState,
            WorkflowTimeoutViolation, evaluate_workflow_timeout, scan_workflow_timeouts_once,
        },
    };
    use tokeira_kernel::{
        CallbackSpec, CallbackState, CallbackTrigger, CompletionCallback, Link, OnConflictOptions,
        Reject, VersioningBehavior, WorkerDeploymentVersionRef, WorkflowTaskFailedCause,
        WorkflowVersioningInfo,
    };
    use tokeira_storage::{
        BacklogEntry, BuildId as StoredBuildId, CommitResult, DeploymentName,
        DeploymentTaskQueueType, DispatchableWorkflowTask, InMemoryStore, RequestRecord,
        RunRepository, TransitionAuditRecord,
    };
    use tokeira_types::{
        ExecutionRef, LogicalTaskSeq, Memo, NamespaceId, Payloads, RequestContext, RequestId,
        SearchAttributes, TaskKind, WorkflowId,
    };

    /// Minimal open-run state for exercising the reported-problems derive.
    fn reported_problem_state(
        attempts_since_last_success: u32,
        problem: Option<tokeira_kernel::WorkflowTaskProblem>,
    ) -> tokeira_kernel::WorkflowState {
        let mut state = crate::runtime::workflow_task::tests::open_state(
            "reported-problems-workflow".to_string(),
            None,
        );
        state.workflow_task_attempts_since_last_success = attempts_since_last_success;
        state.last_workflow_task_problem = problem;
        state
    }

    #[test]
    fn reported_problem_appears_at_default_threshold_and_carries_latest_cause() {
        for below in 0..REPORTED_PROBLEMS_THRESHOLD {
            let state = reported_problem_state(
                below,
                Some(tokeira_kernel::WorkflowTaskProblem::Failed(
                    WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                )),
            );
            assert!(reported_problem_from_state(&state).is_none());
        }

        let state = reported_problem_state(
            REPORTED_PROBLEMS_THRESHOLD,
            Some(tokeira_kernel::WorkflowTaskProblem::Failed(
                WorkflowTaskFailedCause::NonDeterminismError,
            )),
        );
        assert_eq!(
            reported_problem_from_state(&state),
            Some(WorkflowTaskReportedProblem {
                attempts_since_last_success: REPORTED_PROBLEMS_THRESHOLD,
                problem: tokeira_kernel::WorkflowTaskProblem::Failed(
                    WorkflowTaskFailedCause::NonDeterminismError
                ),
            })
        );
    }

    #[test]
    fn reported_problem_counter_survives_rescheduling_and_clears_on_success() {
        // The kernel carries the accumulator across task rescheduling and
        // zeroes it (plus the problem identity) on completion; the derive
        // publishes only while BOTH survive. A count with no recorded
        // non-transient problem publishes nothing — v1.32.0's SA composer
        // renders nothing when `LastWorkflowTaskFailure` is nil
        // (`mutable_state_impl.go:7002-7015 @ v1.32.0`).
        let above_threshold = REPORTED_PROBLEMS_THRESHOLD + 2;
        let state = reported_problem_state(
            above_threshold,
            Some(tokeira_kernel::WorkflowTaskProblem::TimedOutStartToClose),
        );
        assert_eq!(
            reported_problem_from_state(&state)
                .expect("problem observation")
                .attempts_since_last_success,
            above_threshold
        );

        let cleared = reported_problem_state(0, None);
        assert!(reported_problem_from_state(&cleared).is_none());

        let count_without_identity = reported_problem_state(above_threshold, None);
        assert!(reported_problem_from_state(&count_without_identity).is_none());
    }

    // Feature: conformance-config-override, Property 1: off-feature equivalence.
    // A production (non-`conformance`) build resolves the reported-problems threshold
    // to the pinned constant with no registry read — the accessor is the constant by
    // construction, so a production binary cannot be influenced by any override.
    #[cfg(not(feature = "conformance"))]
    #[test]
    fn reported_problems_threshold_is_pinned_constant_off_feature() {
        assert_eq!(reported_problems_threshold(), REPORTED_PROBLEMS_THRESHOLD);
    }

    // Feature: conformance-config-override, Property 1: off-feature equivalence
    // (feature-on, no override). Building the `conformance` feature alone changes
    // nothing: with no override set, the live-read accessor still yields the pinned
    // default. Only an actual override moves it (covered by the registry's lifecycle
    // property test).
    #[cfg(feature = "conformance")]
    #[test]
    fn reported_problems_threshold_defaults_to_constant_without_override() {
        crate::conformance::install_registry_reads();
        tokeira_conformance::overrides()
            .clear("system.numConsecutiveWorkflowTaskProblemsToTriggerSearchAttribute");
        assert_eq!(reported_problems_threshold(), REPORTED_PROBLEMS_THRESHOLD);
    }

    proptest! {
        #[test]
        fn property_deterministic_shard_routing(run in any::<u128>(), lane_count in 1usize..16usize) {
            let rt = Runtime::new().unwrap();
            let (first, second) = rt.block_on(async move {
                let repo = Arc::new(InMemoryStore::default());
                let runtime = TokeiraRuntime::new(
                    repo,
                    lane_count,
                    LaneConfig::default(),
                    TimerScannerConfig::default(),
                    WorkflowTimeoutScannerConfig::default(),
                );
                let run_key = RunKey(Uuid::from_u128(run));
                (runtime.lane_index(run_key), runtime.lane_index(run_key))
            });
            prop_assert_eq!(first, second);
            prop_assert!(first < lane_count);
        }
    }

    #[tokio::test]
    async fn reserved_start_direct_delivery_suppresses_broker_dispatch_and_tracks_timeout() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = Arc::new(TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        ));
        let request = sample_start_request(None, None);
        let queue = QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let worker = WorkerIdentity("reserved-worker".to_string());
        let poll_runtime = runtime.clone();
        let poll_queue = queue.clone();
        let poll_worker = worker.clone();
        let poller = tokio::spawn(async move {
            poll_runtime
                .poll_workflow_task(poll_queue, poll_worker, tokio::time::Duration::from_secs(5))
                .await
                .unwrap()
                .expect("reserved poller should receive the started WFT")
        });

        while !runtime.broker.queues_with_waiters().await.contains(&queue) {
            tokio::task::yield_now().await;
        }

        let run_key = request.run_key;
        let mut eager_retry = request.clone();
        let result = runtime.start_workflow(request).await.unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }));
        let started = poller.await.unwrap();
        assert_eq!(started.run_key, run_key);
        assert_eq!(started.token.started_event_id, 3);

        let leftover = runtime
            .broker
            .poll_workflow_task(
                &queue,
                &WorkerIdentity("other-worker".to_string()),
                tokio::time::Duration::ZERO,
            )
            .await
            .unwrap();
        assert_eq!(leftover, None);

        let tracked = runtime.wft_timeout_tracking.snapshot();
        assert_eq!(tracked.len(), 1);
        assert_eq!(tracked[0].run_key, run_key);
        assert_eq!(tracked[0].started_event_id, started.token.started_event_id);

        let history = repo.read_history(run_key, 0, 16).await.unwrap();
        assert!(matches!(
            history.get(1).map(|event| &event.kind),
            Some(HistoryEventKind::WorkflowTaskScheduled { .. })
        ));
        assert!(matches!(
            history.get(2).map(|event| &event.kind),
            Some(HistoryEventKind::WorkflowTaskStarted { identity, .. }) if identity == &worker
        ));
        assert!(!history[0].kind.eager_execution_accepted());

        // Feature: edge-eager-dispatch, Properties 5/6. A duplicate may flip
        // its request flag, but the original event-1 decision remains
        // authoritative and prevents a false-history/true-response mismatch.
        eager_retry.eager_execution_accepted = true;
        eager_retry.request.caller_identity = Some("late-eager-worker".to_string());
        let retried = runtime
            .start_workflow_with_policy(eager_retry)
            .await
            .unwrap();
        assert!(matches!(
            retried,
            StartWorkflowResult::Deduped {
                eager_workflow_task: None,
                ..
            }
        ));
        assert_eq!(repo.read_history(run_key, 0, 16).await.unwrap(), history);
    }

    /// A test runtime with one lane, and a poll parked at `request`'s queue on
    /// its broker, returned once the broker lists the poll's waiter.
    async fn runtime_with_parked_poll(
        request: &StartRequest,
    ) -> (
        TokeiraRuntime<InMemoryStore>,
        QueueKey,
        tokio::task::JoinHandle<Result<Option<WorkflowPollResult>>>,
    ) {
        let runtime = TokeiraRuntime::new(
            Arc::new(InMemoryStore::default()),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let queue = QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let poll = tokio::spawn({
            let (broker, queue) = (runtime.broker.clone(), queue.clone());
            async move {
                broker
                    .poll_workflow_activation(
                        &queue,
                        None,
                        &WorkerIdentity("parked-poller".to_string()),
                        tokio::time::Duration::from_secs(30),
                    )
                    .await
            }
        });
        while !runtime.broker.queues_with_waiters().await.contains(&queue) {
            tokio::task::yield_now().await;
        }
        (runtime, queue, poll)
    }

    /// The poll is still parked, unreserved, and takes the next task published
    /// on its queue.
    async fn assert_poll_left_free(
        runtime: &TokeiraRuntime<InMemoryStore>,
        queue: &QueueKey,
        poll: tokio::task::JoinHandle<Result<Option<WorkflowPollResult>>>,
    ) {
        assert!(
            runtime.broker.queues_with_waiters().await.contains(queue),
            "the start reserved no poll"
        );
        let next = DispatchableWorkflowTask {
            run_key: RunKey::new(),
            queue: queue.clone(),
            logical_seq: LogicalTaskSeq::ONE,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        runtime
            .broker
            .publish_workflow_task(next.clone(), None)
            .await;
        match poll.await.unwrap().unwrap() {
            Some(WorkflowPollResult::Queued(task, _)) => assert_eq!(task, next),
            other => panic!("expected the next task, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_delayed_start_leaves_a_parked_poll_free() {
        // Feature: reserved-poll-handoff, Property 3. A start with a start
        // delay has no first workflow task to hand over, so it reserves no poll.
        let mut request = sample_start_request(None, None);
        request.workflow_start_delay = Some(Duration::seconds(30));
        let (runtime, queue, poll) = runtime_with_parked_poll(&request).await;

        let result = runtime.start_workflow(request).await.unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }));
        assert_poll_left_free(&runtime, &queue, poll).await;
    }

    #[tokio::test]
    async fn an_eager_start_leaves_a_parked_poll_free() {
        // Feature: reserved-poll-handoff, Property 3. An eager start's first
        // workflow task goes inline to its own worker, so it reserves no poll.
        let mut request = sample_start_request(None, None);
        request.request.caller_identity = Some("eager-worker".to_string());
        request.eager_execution_accepted = true;
        let (runtime, queue, poll) = runtime_with_parked_poll(&request).await;

        let result = runtime.start_workflow_with_policy(request).await.unwrap();
        assert!(matches!(
            result,
            StartWorkflowResult::Started {
                eager_workflow_task: Some(_),
                ..
            }
        ));
        assert_poll_left_free(&runtime, &queue, poll).await;
    }

    #[tokio::test]
    async fn eager_start_with_positive_backoff_commits_without_inline_task() {
        // Feature: edge-eager-dispatch, Properties 2/5. A positive first-WFT
        // backoff is decided before the commit so a durable start cannot be
        // followed by a response-construction failure for a nonexistent WFT.
        let repo = Arc::new(InMemoryStore::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let mut request = sample_start_request(None, None);
        request.request.caller_identity = Some("eager-worker".to_string());
        request.eager_execution_accepted = true;
        request.workflow_start_delay = Some(Duration::seconds(5));

        let result = runtime
            .start_workflow_with_policy(request.clone())
            .await
            .unwrap();
        assert!(matches!(
            result,
            StartWorkflowResult::Started {
                eager_workflow_task: None,
                ..
            }
        ));

        let history = repo.read_history(request.run_key, 0, 16).await.unwrap();
        assert!(!history[0].kind.eager_execution_accepted());
        assert!(
            !history
                .iter()
                .any(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskStarted { .. }))
        );
    }

    #[tokio::test]
    async fn eager_start_retry_reconstructs_live_task_and_omits_expired() {
        // Feature: edge-eager-dispatch, Property 6: Request-ID retry reconstruction.
        // v1.32.0 returns the first eager WFT only while attempt 1 remains live;
        // reconstructing an elapsed task before its timeout commits would hand
        // the SDK an already-invalid token.
        let repo = Arc::new(InMemoryStore::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let mut request = sample_start_request(None, None);
        // Advance only the request's supplied clock below, keeping the real-time
        // scanner from expiring the fixture before reconstruction is exercised.
        let accepted_at = OffsetDateTime::now_utc() + Duration::hours(1);
        request.now = accepted_at;
        request.request.received_at = accepted_at;
        request.request.caller_identity = Some("eager-worker".to_string());
        request.workflow_task_timeout = Duration::seconds(10);
        request.eager_execution_accepted = true;

        let first = runtime
            .start_workflow_with_policy(request.clone())
            .await
            .unwrap();
        let first_task = match first {
            StartWorkflowResult::Started {
                eager_workflow_task: Some(task),
                ..
            } => task,
            other => panic!("expected fresh eager task, got {other:?}"),
        };
        assert_eq!(first_task.token.started_event_id, 3);
        assert_eq!(first_task.token.attempt, 1);
        let LoadedRun::Existing(before_state) = repo.load_run(request.run_key).await.unwrap()
        else {
            panic!("fresh eager start should exist");
        };
        let before_history = repo.read_history_to_end(request.run_key, 0).await.unwrap();

        let immediate = runtime
            .start_workflow_with_policy(request.clone())
            .await
            .unwrap();
        let retry_task = match immediate {
            StartWorkflowResult::Deduped {
                eager_workflow_task: Some(task),
                ..
            } => task,
            other => panic!("expected deduped eager task, got {other:?}"),
        };
        assert_eq!(retry_task, first_task);
        let LoadedRun::Existing(immediate_state) = repo.load_run(request.run_key).await.unwrap()
        else {
            panic!("deduped eager start should still exist");
        };
        assert_eq!(immediate_state.transition_seq, before_state.transition_seq);
        assert_eq!(
            repo.read_history_to_end(request.run_key, 0).await.unwrap(),
            before_history
        );

        request.now = accepted_at + request.workflow_task_timeout;
        let retried = runtime
            .start_workflow_with_policy(request.clone())
            .await
            .unwrap();
        assert!(matches!(
            retried,
            StartWorkflowResult::Deduped {
                eager_workflow_task: None,
                ..
            }
        ));

        let LoadedRun::Existing(after_state) = repo.load_run(request.run_key).await.unwrap() else {
            panic!("deduped eager start should still exist");
        };
        let after_history = repo.read_history_to_end(request.run_key, 0).await.unwrap();
        assert_eq!(after_state.transition_seq, before_state.transition_seq);
        assert_eq!(after_history, before_history);
    }

    #[tokio::test]
    async fn start_use_existing_applies_on_conflict_attachments() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let first = sample_start_request(None, None);
        let started = runtime
            .start_workflow_with_policy(first.clone())
            .await
            .unwrap();
        assert!(matches!(started, StartWorkflowResult::Started { .. }));

        let callback = CompletionCallback {
            spec: CallbackSpec::Nexus {
                url: "https://callback.example/run".to_string(),
                header: Default::default(),
            },
            links: Vec::new(),
            trigger: CallbackTrigger::WorkflowClosed,
            registration_time: None,
            state: CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        };
        let link = Link::BatchJob {
            job_id: "batch-1".to_string(),
        };
        let mut second = sample_start_request(None, None);
        second.namespace_id = first.namespace_id;
        second.workflow_id = first.workflow_id.clone();
        second.conflict_policy = WorkflowIdConflictPolicy::UseExisting;
        second.completion_callbacks = vec![callback.clone()];
        second.links = vec![link.clone()];
        second.on_conflict_options = Some(OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: true,
            attach_links: true,
        });
        second.request.request_id = RequestId("attach-req".to_string());

        let reused = runtime.start_workflow_with_policy(second).await.unwrap();
        assert_eq!(
            reused,
            StartWorkflowResult::UsedExisting {
                run_key: first.run_key,
                run_id: first.run_id,
                first_execution_run_id: first.first_execution_run_id.unwrap_or(first.run_id),
            }
        );

        let LoadedRun::Existing(state) = repo.load_run(first.run_key).await.unwrap() else {
            panic!("started run should still exist");
        };
        assert_eq!(state.completion_callbacks.len(), 1);
        assert_eq!(state.completion_callbacks[0].spec, callback.spec);
        assert_eq!(state.completion_callbacks[0].links, callback.links);
        assert_eq!(state.completion_callbacks[0].trigger, callback.trigger);
        assert!(state.completion_callbacks[0].registration_time.is_some());
        assert_eq!(state.completion_callbacks[0].state, callback.state);
        assert_eq!(state.completion_callbacks[0].attempt, callback.attempt);
        assert_eq!(
            state.completion_callbacks[0].last_attempt_failure,
            callback.last_attempt_failure
        );
        assert_eq!(state.links, vec![link]);
        // request_id_infos maps the start request → STARTED and the attached
        // request → OPTIONS_UPDATED (Req 5.2/5.3), surfaced on Describe.
        let started_info = state
            .request_id_infos
            .get(&first.request.request_id.0)
            .expect("start request id recorded");
        assert_eq!(
            started_info.event_type,
            tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_STARTED
        );
        let attached_info = state
            .request_id_infos
            .get("attach-req")
            .expect("attached request id recorded");
        assert_eq!(
            attached_info.event_type,
            tokeira_kernel::EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED
        );
        let history = repo.read_history(first.run_key, 0, 10).await.unwrap();
        assert!(history.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::WorkflowExecutionOptionsUpdated {
                attached_request_id: Some(id),
                ..
            } if id == "attach-req"
        )));
    }

    #[tokio::test]
    async fn start_use_existing_callback_limit_rejects_without_mutation() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let callback = CompletionCallback {
            spec: CallbackSpec::Nexus {
                url: "https://callback.example/run".to_string(),
                header: Default::default(),
            },
            links: Vec::new(),
            trigger: CallbackTrigger::WorkflowClosed,
            registration_time: None,
            state: CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            last_attempt_complete_time: None,
            next_attempt_at: None,
        };
        let mut first = sample_start_request(None, None);
        first.completion_callbacks = vec![callback.clone()];
        runtime
            .start_workflow_with_policy(first.clone())
            .await
            .unwrap();

        let LoadedRun::Existing(before_state) = repo.load_run(first.run_key).await.unwrap() else {
            panic!("started run should still exist");
        };
        let before_history = repo.read_history_to_end(first.run_key, 0).await.unwrap();

        let mut second = sample_start_request(None, None);
        second.namespace_id = first.namespace_id;
        second.workflow_id = first.workflow_id.clone();
        second.conflict_policy = WorkflowIdConflictPolicy::UseExisting;
        second.completion_callbacks = vec![callback];
        second.links = vec![Link::BatchJob {
            job_id: "must-not-attach".to_string(),
        }];
        second.on_conflict_options = Some(OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: true,
            attach_links: true,
        });
        second.request.request_id = RequestId("must-not-attach".to_string());

        let error = runtime
            .start_workflow_with_policy_and_callback_limit(second, 1)
            .await
            .unwrap_err();
        let rejected = error
            .downcast_ref::<KernelRejected>()
            .expect("callback cap remains a typed kernel rejection");
        assert_eq!(
            &rejected.0,
            &Reject::CompletionCallbackLimitExceeded {
                limit: 1,
                existing: 1,
            }
        );

        let LoadedRun::Existing(after_state) = repo.load_run(first.run_key).await.unwrap() else {
            panic!("rejected attachment must preserve the run");
        };
        let after_history = repo.read_history_to_end(first.run_key, 0).await.unwrap();
        assert_eq!(after_state, before_state);
        assert_eq!(after_history, before_history);
    }

    #[tokio::test]
    async fn start_fail_conflict_rejects_without_attaching() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let first = sample_start_request(None, None);
        let started = runtime
            .start_workflow_with_policy(first.clone())
            .await
            .unwrap();
        assert!(matches!(started, StartWorkflowResult::Started { .. }));

        // A second start for the same workflow id with Fail must resolve to the
        // existing run as Rejected (→ WorkflowExecutionAlreadyStarted at the edge),
        // not create a new run and not attach (Req 1.2, 2.x).
        let mut second = sample_start_request(None, None);
        second.namespace_id = first.namespace_id;
        second.workflow_id = first.workflow_id.clone();
        second.conflict_policy = WorkflowIdConflictPolicy::Fail;
        second.request.request_id = RequestId("fail-req".to_string());
        let rejected = runtime.start_workflow_with_policy(second).await.unwrap();
        assert_eq!(
            rejected,
            StartWorkflowResult::Rejected {
                run_key: first.run_key,
                run_id: first.run_id,
                first_execution_run_id: first.first_execution_run_id.unwrap_or(first.run_id),
                start_request_id: first.request.request_id.0.clone(),
                reason: StartRejectReason::ConflictPolicyFail,
            }
        );

        // Fail does not attach: the incumbent records only its own start request.
        let LoadedRun::Existing(state) = repo.load_run(first.run_key).await.unwrap() else {
            panic!("started run should still exist");
        };
        assert!(
            state
                .request_id_infos
                .contains_key(&first.request.request_id.0)
        );
        assert!(!state.request_id_infos.contains_key("fail-req"));
    }

    #[test]
    fn test_pick_lane_returns_run_key_routed_handle() {
        let rt = Runtime::new().unwrap();
        rt.block_on(async move {
            let repo = Arc::new(InMemoryStore::with_shard_count(8));
            let runtime = TokeiraRuntime::new_with_nexus_and_shards(
                repo,
                4,
                LaneConfig::default(),
                TimerScannerConfig::default(),
                WorkflowTimeoutScannerConfig::default(),
                ActivityTimeoutScannerConfig::default(),
                NexusTimeoutScannerConfig::default(),
                NexusEndpointRegistry::default(),
                Arc::new(NoopNexusHttpClient),
                NexusCompletionDeps::default(),
                8,
                "test-owner".to_string(),
                true,
            );
            let run_key = RunKey(Uuid::from_u128(7));
            let lane_index = lane_index_for_run_key(run_key, runtime.lanes.len());
            let lane_ptr = runtime.pick_lane(run_key) as *const LaneHandle;
            let expected_ptr = &runtime.lanes[lane_index] as *const LaneHandle;

            assert_eq!(lane_ptr, expected_ptr);
        });
    }

    #[test]
    fn same_shard_run_keys_can_route_to_different_lanes() {
        let rt = Runtime::new().unwrap();
        rt.block_on(async move {
            let shard_count = 8;
            let repo = Arc::new(InMemoryStore::with_shard_count(shard_count));
            let runtime = TokeiraRuntime::new_with_nexus_and_shards(
                repo,
                4,
                LaneConfig::default(),
                TimerScannerConfig::default(),
                WorkflowTimeoutScannerConfig::default(),
                ActivityTimeoutScannerConfig::default(),
                NexusTimeoutScannerConfig::default(),
                NexusEndpointRegistry::default(),
                Arc::new(NoopNexusHttpClient),
                NexusCompletionDeps::default(),
                shard_count,
                "test-owner".to_string(),
                true,
            );
            let first = RunKey(Uuid::from_u128(3));
            let first_shard = shard_for(first, shard_count);
            let first_lane = runtime.lane_index(first);
            let second = (4u128..100_000)
                .map(|value| RunKey(Uuid::from_u128(value)))
                .find(|candidate| {
                    shard_for(*candidate, shard_count) == first_shard
                        && runtime.lane_index(*candidate) != first_lane
                })
                .expect("same-shard run key on a different lane");

            assert_eq!(shard_for(second, shard_count), first_shard);
            assert_ne!(runtime.lane_index(first), runtime.lane_index(second));
        });
    }

    #[test]
    fn runtime_constructor_preserves_membership_identity_and_endpoint() {
        let rt = Runtime::new().unwrap();
        rt.block_on(async move {
            let repo = Arc::new(InMemoryStore::with_shard_count(4));
            let node_id = IncarnationId::new();
            let runtime = TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
                repo,
                2,
                LaneConfig::default(),
                TimerScannerConfig::default(),
                WorkflowTimeoutScannerConfig::default(),
                ActivityTimeoutScannerConfig::default(),
                NexusTimeoutScannerConfig::default(),
                NexusEndpointRegistry::default(),
                Arc::new(NoopNexusHttpClient),
                NexusCompletionDeps::default(),
                4,
                node_id.to_string(),
                "127.0.0.1:7233".to_owned(),
                true,
                None,
                tokeira_clock::system_clock(),
            );

            assert_eq!(runtime.owner_identity(), node_id.to_string());
            assert_eq!(runtime.node_endpoint(), "127.0.0.1:7233");
            assert_eq!(
                runtime.heartbeat_inputs(5, 0.5).drain_state,
                RuntimeDrainState::Active
            );
        });
    }

    #[test]
    fn drain_admission_classification_separates_external_from_inflight_commands() {
        let start = Command::Start(sample_start_request(None, None));
        let completion = Command::WorkflowTaskCompleted(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: WorkflowTaskToken {
                run_key: RunKey::new(),
                logical_seq: LogicalTaskSeq(1),
                started_event_id: 1,
                attempt: 1,
                shard_epoch: ShardEpoch::ZERO,
            },
            identity: WorkerIdentity("worker".to_owned()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: Vec::new(),
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: OffsetDateTime::now_utc(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        });

        assert!(is_externally_routed_command(&start));
        assert!(!is_externally_routed_command(&completion));
    }

    proptest! {
        #[test]
        fn property_idempotent_workflow_task_publication(run in any::<u128>(), logical_seq in 1u64..8u64) {
            let rt = Runtime::new().unwrap();
            let (first_some, second_none) = rt.block_on(async move {
                let broker = InMemoryBroker::default();
                let run_key = RunKey(Uuid::from_u128(run));
                let queue = QueueKey {
                    namespace_id: NamespaceId::new(),
                    task_queue: TaskQueueName("queue-a".to_string()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                };
                let task = DispatchableWorkflowTask {
                    run_key,
                    queue: queue.clone(),
                    logical_seq: LogicalTaskSeq(logical_seq),
                    sticky_preferred: None,
                    normal_queue: None,
                    sticky_deadline: None,
                    priority: None,
                    order: None,
                };

                broker.publish_workflow_task(task.clone(), None).await;
                broker.publish_workflow_task(task, None).await;

                let worker = WorkerIdentity("worker-a".to_string());
                let first = broker
                    .poll_workflow_task(&queue, &worker, tokio::time::Duration::from_millis(1))
                    .await
                    .unwrap();
                let second = broker
                    .poll_workflow_task(&queue, &worker, tokio::time::Duration::from_millis(1))
                    .await
                    .unwrap();

                (first.is_some(), second.is_none())
            });
            prop_assert!(first_some);
            prop_assert!(second_none);
        }
    }

    #[test]
    fn evaluate_activity_retry_respects_attempt_limit_and_non_retryable_errors() {
        let policy = RetryPolicy {
            initial_interval: Duration::seconds(1),
            backoff_coefficient: 2.0,
            maximum_interval: Some(Duration::seconds(10)),
            maximum_attempts: 3,
            non_retryable_error_types: vec!["fatal".to_string()],
        };

        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        assert_eq!(
            evaluate_activity_retry(&policy, 1, &crate::retry::ActivityFailure::Other, now, None),
            RetryDecision::Retry {
                next_attempt: 2,
                backoff: Duration::seconds(1),
            }
        );
        assert_eq!(
            evaluate_activity_retry(&policy, 3, &crate::retry::ActivityFailure::Other, now, None),
            RetryDecision::Exhausted {
                reason: crate::retry::RetryExhaustedReason::MaximumAttemptsReached,
            }
        );
        assert_eq!(
            evaluate_activity_retry(
                &policy,
                1,
                &crate::retry::ActivityFailure::Application {
                    error_type: "fatal".into(),
                    non_retryable: false,
                    next_retry_delay: None
                },
                now,
                None
            ),
            RetryDecision::Exhausted {
                reason: crate::retry::RetryExhaustedReason::NonRetryableFailure,
            }
        );
        // A worker-flagged non-retryable failure stops retries even when its
        // type is not in the policy's list (`IsRetryableFailure` checks the flag
        // before the list, common/retrypolicy/retry_policy.go:53-62 @ v1.32.0).
        assert_eq!(
            evaluate_activity_retry(
                &policy,
                1,
                &crate::retry::ActivityFailure::Server {
                    non_retryable: true
                },
                now,
                None
            ),
            RetryDecision::Exhausted {
                reason: crate::retry::RetryExhaustedReason::NonRetryableFailure,
            }
        );
        // Next attempt would begin past the schedule-to-close expiration →
        // terminal Timeout (retry.go:108-110 @ v1.32.0).
        assert_eq!(
            evaluate_activity_retry(
                &policy,
                1,
                &crate::retry::ActivityFailure::Other,
                now,
                Some(now + Duration::milliseconds(500))
            ),
            RetryDecision::Exhausted {
                reason: crate::retry::RetryExhaustedReason::Timeout,
            }
        );
    }

    #[test]
    fn compute_retry_backoff_caps_at_maximum_interval() {
        let policy = RetryPolicy {
            initial_interval: Duration::seconds(2),
            backoff_coefficient: 3.0,
            maximum_interval: Some(Duration::seconds(10)),
            maximum_attempts: 0,
            non_retryable_error_types: Vec::new(),
        };

        assert_eq!(compute_retry_backoff(&policy, 1), Duration::seconds(2));
        assert_eq!(compute_retry_backoff(&policy, 2), Duration::seconds(6));
        assert_eq!(compute_retry_backoff(&policy, 3), Duration::seconds(10));
    }

    #[tokio::test]
    async fn runtime_dispatch_publisher_wires_activity_dispatch_to_broker() {
        let workflow_broker = InMemoryBroker::default();
        let activity_broker = InMemoryActivityBroker::default();
        let repo = Arc::new(InMemoryStore::default());
        let publisher = RuntimeDispatchPublisher::new(
            workflow_broker,
            activity_broker.clone(),
            repo.clone(),
            Arc::new(Mutex::new(Vec::new())),
            1,
            Arc::new(NoopNexusHttpClient),
            Arc::new(NoopNexusCompletionClient),
            NexusCompletionRuntimeConfig::default(),
            NexusEndpointRegistry::default(),
            NexusTaskBroker::default(),
            NexusTimeoutTrackingState::default(),
            CompletionCallbackTrackingState::default(),
            ActivityTrackingState::default(),
            DeliveryMetrics::new(),
        );
        let queue = QueueKey {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName("activity-q".to_string()),
            task_kind: TaskKind::Activity,
            deployment: None,
            build_id: None,
        };
        let item = crate::discovery::tests::transition(&queue, 0);
        let run_key = item.next_state.run_key;
        repo.commit_transition(run_key, item, WriteFence::Unfenced)
            .await
            .unwrap();

        publisher
            .publish(
                run_key,
                ShardId(0),
                &[DispatchOp::EnqueueActivityTask {
                    queue: queue.clone(),
                    activity_id: "activity-1".to_string(),
                    schedule_event_id: 11,
                    attempt: 2,
                    dispatch_revision: 0,
                    stamp: 0,
                    dispatch_at: OffsetDateTime::UNIX_EPOCH,
                    schedule_to_close_timeout: None,
                    schedule_to_start_timeout: None,
                    start_to_close_timeout: None,
                    heartbeat_timeout: None,
                    priority: None,
                }],
            )
            .await
            .unwrap();

        let task = activity_broker
            .poll_activity_task(&queue, std::time::Duration::from_millis(5))
            .await
            .unwrap()
            .expect("activity dispatch should be published");
        assert_eq!(task.0.run_key, run_key);
        assert_eq!(task.0.activity_id, "activity-1");
        assert_eq!(task.0.attempt, 2);
    }

    #[tokio::test]
    async fn sticky_dispatch_moves_to_normal_queue_when_current_target_changes() {
        let repo = Arc::new(InMemoryStore::default());
        let runtime = TokeiraRuntime::new(
            repo.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
        .with_worker_deployment_repository(repo.clone());
        let registry = runtime
            .deployment_registry()
            .expect("deployment registry configured");
        let mut state = crate::runtime::workflow_task::tests::open_state(
            "sticky-current-change".to_string(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(WorkerDeploymentVersionRef {
                    deployment_name: "deployment".to_string(),
                    build_id: "v1".to_string(),
                }),
                revision_number: 1,
                ..WorkflowVersioningInfo::default()
            }),
        );
        state.worker_deployment_name = Some("deployment".to_string());
        let deadline = OffsetDateTime::now_utc() + Duration::seconds(30);
        let queue = QueueKey {
            namespace_id: state.namespace_id,
            task_queue: state.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        state.pending_workflow_task = crate::discovery::tests::transition(&queue, 0)
            .next_state
            .pending_workflow_task;
        state
            .pending_workflow_task
            .as_mut()
            .unwrap()
            .schedule_to_start_deadline = Some(deadline);
        let run_key = state.run_key;
        let namespace_id = state.namespace_id;
        let normal_task_queue = state.task_queue.clone();
        repo.commit_transition(
            run_key,
            Transition {
                expected_seq: TransitionSeq::ZERO,
                next_state: state,
                history_events: SmallVec::new(),
                event_principals: SmallVec::new(),
                request_dedupe_ops: SmallVec::new(),
                activity_ops: SmallVec::new(),
                timer_ops: SmallVec::new(),
                dispatch_ops: SmallVec::new(),
                events_numbered_at_close: 0,
                workflow_task_heartbeat_timed_out: false,
                growth_limits: None,
                current_run_seen: None,
            },
            WriteFence::Unfenced,
        )
        .await
        .expect("seed versioned workflow");

        for build_id in ["v1", "v2"] {
            registry
                .register_polled_deployment(RegisterPolledDeployment {
                    namespace_id,
                    deployment_name: DeploymentName("deployment".to_string()),
                    build_id: StoredBuildId(build_id.to_string()),
                    task_queue: normal_task_queue.0.clone(),
                    task_queue_type: DeploymentTaskQueueType::Workflow,
                    identity: format!("worker-{build_id}"),
                })
                .await
                .expect("register workflow worker deployment version");
        }
        registry
            .set_current_version(SetCurrent {
                namespace_id,
                deployment_name: DeploymentName("deployment".to_string()),
                build_id: Some(StoredBuildId("v1".to_string())),
                conflict_token: None,
                identity: "operator".to_string(),
                allow_no_pollers: false,
                ignore_missing_task_queues: true,
            })
            .await
            .expect("set initial deployment Current");

        let workflow_broker = InMemoryBroker::default();
        let publisher = RuntimeDispatchPublisher::new(
            workflow_broker.clone(),
            InMemoryActivityBroker::default(),
            repo,
            Arc::new(Mutex::new(Vec::new())),
            1,
            Arc::new(NoopNexusHttpClient),
            Arc::new(NoopNexusCompletionClient),
            NexusCompletionRuntimeConfig::default(),
            NexusEndpointRegistry::default(),
            NexusTaskBroker::default(),
            NexusTimeoutTrackingState::default(),
            CompletionCallbackTrackingState::default(),
            ActivityTrackingState::default(),
            DeliveryMetrics::new(),
        )
        .with_worker_deployment_registry(runtime.worker_deployment_registry.clone());
        let sticky_queue = QueueKey {
            namespace_id,
            task_queue: TaskQueueName("sticky-v1".to_string()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let hydrated_sticky = QueueKey {
            deployment: Some(DeploymentId("deployment".to_string())),
            build_id: Some(BuildId("v1".to_string())),
            ..sticky_queue.clone()
        };
        assert!(
            workflow_broker
                .poll_workflow_task(
                    &hydrated_sticky,
                    &WorkerIdentity("worker-v1".to_string()),
                    std::time::Duration::ZERO,
                )
                .await
                .expect("sticky liveness observation")
                .is_none()
        );
        publisher
            .publish(
                run_key,
                ShardId(0),
                &[DispatchOp::EnqueueWorkflowTask {
                    queue: sticky_queue.clone(),
                    logical_seq: LogicalTaskSeq::ONE,
                    sticky_preferred: Some(WorkerIdentity("worker-v1".to_string())),
                    normal_task_queue: Some(normal_task_queue.clone()),
                    speculative: false,
                    priority: None,
                }],
            )
            .await
            .expect("publish current sticky dispatch");
        assert!(
            workflow_broker.has_runnable_backlog(&hydrated_sticky).await,
            "an omitted queue target is hydrated from committed effective state"
        );
        assert!(
            workflow_broker
                .try_claim_workflow_task_for_worker(
                    &hydrated_sticky,
                    run_key,
                    Some(&WorkerIdentity("worker-v1".to_string())),
                )
                .await
                .is_some()
        );

        registry
            .set_current_version(SetCurrent {
                namespace_id,
                deployment_name: DeploymentName("deployment".to_string()),
                build_id: Some(StoredBuildId("v2".to_string())),
                conflict_token: None,
                identity: "operator".to_string(),
                allow_no_pollers: false,
                ignore_missing_task_queues: true,
            })
            .await
            .expect("move deployment Current");
        publisher
            .publish(
                run_key,
                ShardId(0),
                &[DispatchOp::EnqueueWorkflowTask {
                    queue: sticky_queue.clone(),
                    logical_seq: LogicalTaskSeq(2),
                    sticky_preferred: Some(WorkerIdentity("worker-v1".to_string())),
                    normal_task_queue: Some(normal_task_queue.clone()),
                    speculative: false,
                    priority: None,
                }],
            )
            .await
            .expect("publish stale sticky dispatch");

        let routed_normal = QueueKey {
            task_queue: normal_task_queue,
            deployment: Some(DeploymentId("deployment".to_string())),
            build_id: Some(BuildId("v2".to_string())),
            ..sticky_queue.clone()
        };
        assert_eq!(
            workflow_broker.backlog_stats(&hydrated_sticky).await.count,
            0
        );
        assert_eq!(workflow_broker.backlog_stats(&routed_normal).await.count, 1);
        let fallback = workflow_broker
            .try_claim_workflow_task(&routed_normal, run_key)
            .await
            .unwrap()
            .0;
        assert_eq!(
            fallback.sticky_deadline,
            Some(deadline),
            "deployment fallback lost its absolute sticky deadline"
        );
    }

    #[test]
    fn timer_scanner_config_default_values() {
        let config = TimerScannerConfig::default();
        assert_eq!(
            config.scan_interval,
            tokio::time::Duration::from_millis(200)
        );
        assert_eq!(config.max_timers_per_scan, 100);
    }

    #[test]
    fn evaluate_workflow_timeout_cases() {
        let started_at = OffsetDateTime::now_utc() - Duration::seconds(10);

        let both = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: Some(Duration::seconds(1)),
            workflow_run_timeout: Some(Duration::seconds(2)),
            workflow_start_delay: None,
            started_at,
            first_run_started_at: None,
            has_retry_policy: true,
        };
        assert_eq!(
            evaluate_workflow_timeout(&both, OffsetDateTime::now_utc()),
            Some(WorkflowTimeoutViolation::ExecutionTimeout)
        );

        let zero = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: Some(Duration::ZERO),
            workflow_run_timeout: None,
            workflow_start_delay: None,
            started_at: OffsetDateTime::now_utc(),
            first_run_started_at: None,
            has_retry_policy: false,
        };
        assert_eq!(evaluate_workflow_timeout(&zero, zero.started_at), None);

        let none = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_start_delay: None,
            started_at,
            first_run_started_at: None,
            has_retry_policy: false,
        };
        assert_eq!(
            evaluate_workflow_timeout(&none, OffsetDateTime::now_utc()),
            None
        );

        let run_only = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: None,
            workflow_run_timeout: Some(Duration::seconds(1)),
            workflow_start_delay: None,
            started_at,
            first_run_started_at: None,
            has_retry_policy: false,
        };
        assert_eq!(
            evaluate_workflow_timeout(&run_only, OffsetDateTime::now_utc()),
            Some(WorkflowTimeoutViolation::RunTimeout)
        );

        let exec_only = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: Some(Duration::seconds(1)),
            workflow_run_timeout: None,
            workflow_start_delay: None,
            started_at,
            first_run_started_at: None,
            has_retry_policy: false,
        };
        assert_eq!(
            evaluate_workflow_timeout(&exec_only, OffsetDateTime::now_utc()),
            Some(WorkflowTimeoutViolation::ExecutionTimeout)
        );

        let not_elapsed = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: Some(Duration::seconds(30)),
            workflow_run_timeout: Some(Duration::seconds(20)),
            workflow_start_delay: None,
            started_at,
            first_run_started_at: None,
            has_retry_policy: false,
        };
        assert_eq!(
            evaluate_workflow_timeout(&not_elapsed, started_at + Duration::seconds(5)),
            None
        );
    }

    #[test]
    fn workflow_timeout_scanner_config_default_values() {
        let config = WorkflowTimeoutScannerConfig::default();
        assert_eq!(config.scan_interval, tokio::time::Duration::from_secs(1));
        assert_eq!(config.max_timeouts_per_scan, 100);
    }

    #[test]
    fn nexus_timeout_scanner_config_default_values() {
        let config = NexusTimeoutScannerConfig::default();
        assert_eq!(config.scan_interval, tokio::time::Duration::from_secs(1));
        assert_eq!(config.max_timeouts_per_scan, 100);
    }

    #[tokio::test]
    async fn endpoint_registry_lookup_returns_registered_address() {
        use crate::nexus::{NexusEndpointSpec, NexusEndpointSpecTarget};
        let registry = NexusEndpointRegistry::default();
        registry
            .create(
                NexusEndpointSpec {
                    name: "payments".to_string(),
                    description: Vec::new(),
                    target: NexusEndpointSpecTarget::External {
                        url: "http://payments".to_string(),
                    },
                },
                0,
            )
            .await
            .expect("create endpoint");
        assert_eq!(
            registry
                .resolve("payments")
                .await
                .expect("lookup")
                .and_then(|config| match &config.target {
                    EndpointTarget::External { address } => Some(address.clone()),
                    EndpointTarget::Worker { .. } => None,
                })
                .as_deref(),
            Some("http://payments")
        );
        assert!(registry.resolve("missing").await.expect("lookup").is_none());
    }

    #[test]
    fn evaluate_nexus_timeout_cases() {
        use tokeira_kernel::{NexusTimeoutType, PendingNexusOperation};

        let scheduled_at = OffsetDateTime::now_utc() - Duration::seconds(10);
        let base = PendingNexusOperation {
            delivery_stopped: false,
            operation_id: "op".to_string(),
            scheduled_event_id: 11,
            endpoint: "ep".to_string(),
            service: "svc".to_string(),
            operation: "op".to_string(),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
            scheduled_at,
            started: false,
            started_at: None,
            attempt: 0,
            last_attempt_complete_time: None,
            last_attempt_failure: None,
            next_attempt_at: None,
            operation_token: String::new(),
            input: Default::default(),
            cancellation: None,
        };

        // Schedule-to-close fires once scheduled_at + timeout has passed.
        let stc = PendingNexusOperation {
            schedule_to_close_timeout: Some(Duration::seconds(1)),
            ..base.clone()
        };
        assert_eq!(
            evaluate_nexus_timeout(&stc, OffsetDateTime::now_utc()),
            Some(NexusTimeoutType::ScheduleToClose)
        );

        // An unset (None) timeout never fires; an unstarted op with no applicable
        // deadline yields None.
        assert_eq!(
            evaluate_nexus_timeout(&base, OffsetDateTime::now_utc()),
            None
        );

        // A zero timeout means "no deadline" for Nexus (v1.32.0 only emits the
        // task when the duration is non-zero), so it must not fire.
        let zero = PendingNexusOperation {
            schedule_to_close_timeout: Some(Duration::ZERO),
            ..base.clone()
        };
        assert_eq!(
            evaluate_nexus_timeout(&zero, OffsetDateTime::now_utc()),
            None
        );

        // Schedule-to-start only applies while not started.
        let sts = PendingNexusOperation {
            schedule_to_start_timeout: Some(Duration::seconds(1)),
            ..base.clone()
        };
        assert_eq!(
            evaluate_nexus_timeout(&sts, OffsetDateTime::now_utc()),
            Some(NexusTimeoutType::ScheduleToStart)
        );
        let sts_started = PendingNexusOperation {
            started: true,
            started_at: Some(OffsetDateTime::now_utc()),
            ..sts.clone()
        };
        assert_eq!(
            evaluate_nexus_timeout(&sts_started, OffsetDateTime::now_utc()),
            None
        );

        // Start-to-close is anchored at started_at and only applies once started.
        let started_at = OffsetDateTime::now_utc() - Duration::seconds(5);
        let stc2 = PendingNexusOperation {
            start_to_close_timeout: Some(Duration::seconds(1)),
            started: true,
            started_at: Some(started_at),
            ..base.clone()
        };
        assert_eq!(
            evaluate_nexus_timeout(&stc2, OffsetDateTime::now_utc()),
            Some(NexusTimeoutType::StartToClose)
        );

        // Not-yet-due deadline yields None.
        let pending = PendingNexusOperation {
            schedule_to_close_timeout: Some(Duration::seconds(30)),
            ..base.clone()
        };
        assert_eq!(
            evaluate_nexus_timeout(&pending, scheduled_at + Duration::seconds(5)),
            None
        );
    }

    #[test]
    fn workflow_timeout_tracking_state_crud() {
        let tracking = WorkflowTimeoutTrackingState::default();
        let entry = WorkflowTimeoutEntry {
            recorded_execution_expiration: None,
            run_key: RunKey::new(),
            shard_id: ShardId(0),
            workflow_execution_timeout: Some(Duration::seconds(1)),
            workflow_run_timeout: None,
            workflow_start_delay: None,
            started_at: OffsetDateTime::now_utc(),
            first_run_started_at: None,
            has_retry_policy: true,
        };
        tracking.insert(entry.clone());
        assert_eq!(tracking.snapshot(), vec![entry.clone()]);
        tracking.remove(entry.run_key);
        assert!(tracking.snapshot().is_empty());
    }

    proptest! {
        #[test]
        fn property_workflow_timeout_evaluation_correctness(
            exec_secs in proptest::option::of(0i64..20),
            run_secs in proptest::option::of(0i64..20),
            elapsed_secs in 0i64..40,
            chain_extra_secs in 0i64..40,
            use_chain_origin in any::<bool>(),
        ) {
            let now = OffsetDateTime::UNIX_EPOCH;
            let started_at = now - Duration::seconds(elapsed_secs);
            let first_run_started_at = use_chain_origin.then(|| {
                started_at - Duration::seconds(chain_extra_secs)
            });
            let entry = WorkflowTimeoutEntry {
                recorded_execution_expiration: None,
                run_key: RunKey::new(),
            shard_id: ShardId(0),
                workflow_execution_timeout: exec_secs.map(Duration::seconds),
                workflow_run_timeout: run_secs.map(Duration::seconds),
                workflow_start_delay: None,
                started_at,
                first_run_started_at,
                has_retry_policy: false,
            };

            let result = evaluate_workflow_timeout(&entry, now);
            let execution_origin =
                entry.first_run_started_at.unwrap_or(entry.started_at);
            if let Some(exec) = entry.workflow_execution_timeout
                && exec.is_positive() && now - execution_origin > exec
                {
                    prop_assert_eq!(result, Some(WorkflowTimeoutViolation::ExecutionTimeout));
                    return Ok(());
                }
            if let Some(run) = entry.workflow_run_timeout
                && run.is_positive() && now - started_at > run {
                    prop_assert_eq!(result, Some(WorkflowTimeoutViolation::RunTimeout));
                    return Ok(());
                }
            prop_assert_eq!(result, None);
        }
    }

    proptest! {
        #[test]
        fn property_pick_lane_matches_runtime_lane_index(run in any::<u128>(), lane_count in 1usize..16usize) {
            let rt = Runtime::new().unwrap();
            let picked = rt.block_on(async move {
                let repo = Arc::new(InMemoryStore::default());
                let runtime = TokeiraRuntime::new(
                    repo,
                    lane_count,
                    LaneConfig::default(),
                    TimerScannerConfig::default(),
                    WorkflowTimeoutScannerConfig::default(),
                );
                let run_key = RunKey(Uuid::from_u128(run));
                let lane_ptr = runtime.pick_lane(run_key) as *const LaneHandle as usize;
                let expected_ptr = &runtime.lanes[runtime.lane_index(run_key)] as *const LaneHandle as usize;
                (lane_ptr, expected_ptr)
            });
            prop_assert_eq!(picked.0, picked.1);
        }
    }

    proptest! {
        #[test]
        fn property_due_timers_produce_timer_due_submissions(
            runs in proptest::collection::vec(any::<u128>(), 0..20),
            timer_ids in proptest::collection::vec("[a-z0-9]{1,8}", 0..20),
            lane_count in 1usize..16usize,
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let due_timers: Vec<_> = runs
                    .into_iter()
                    .zip(timer_ids.into_iter())
                    .map(|(run, timer_id)| DueTimer {
                        run_key: RunKey(Uuid::from_u128(run)),
                        timer_id,
                        fire_at: OffsetDateTime::UNIX_EPOCH,
                    })
                    .collect();
                let repo = MockTimerRepo::from_responses(vec![TimerListResponse::Ok(due_timers.clone())]);
                let captured = Arc::new(Mutex::new(Vec::new()));
                let captured_clone = captured.clone();
                let config = TimerScannerConfig {
                    scan_interval: tokio::time::Duration::from_millis(1),
                    max_timers_per_scan: 500,
                };

                scan_due_timers_once(&repo, &config, OffsetDateTime::now_utc(), move |due, fired_at| {
                    let captured = captured_clone.clone();
                    async move {
                        captured.lock().expect("captured lock poisoned").push((
                            due.run_key,
                            due.timer_id,
                            lane_index_for_run_key(due.run_key, lane_count),
                            fired_at,
                        ));
                        Ok(())
                    }
                }).await;

                let captured = captured.lock().expect("captured lock poisoned");
                prop_assert_eq!(captured.len(), due_timers.len());
                for (index, due) in due_timers.iter().enumerate() {
                    let (run_key, timer_id, lane_index, _) = &captured[index];
                    prop_assert_eq!(*run_key, due.run_key);
                    prop_assert_eq!(timer_id, &due.timer_id);
                    prop_assert_eq!(
                        *lane_index,
                        lane_index_for_run_key(due.run_key, lane_count)
                    );
                }
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    proptest! {
        #[test]
        fn property_batch_limit_is_respected(limit in 1usize..200usize) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let repo = MockTimerRepo::from_responses(vec![TimerListResponse::Ok(Vec::new())]);
                let config = TimerScannerConfig {
                    scan_interval: tokio::time::Duration::from_millis(1),
                    max_timers_per_scan: limit,
                };
                scan_due_timers_once(&repo, &config, OffsetDateTime::now_utc(), |_due, _fired_at| async move { Ok(()) }).await;
                let recorded = repo.recorded_limits();
                prop_assert_eq!(recorded, vec![limit]);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    proptest! {
        #[test]
        fn property_consistent_fired_at_within_scan(
            runs in proptest::collection::vec(any::<u128>(), 2..10usize),
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let due_timers: Vec<_> = runs
                    .into_iter()
                    .enumerate()
                    .map(|(index, run)| DueTimer {
                        run_key: RunKey(Uuid::from_u128(run)),
                        timer_id: format!("timer-{index}"),
                        fire_at: OffsetDateTime::UNIX_EPOCH,
                    })
                    .collect();
                let repo = MockTimerRepo::from_responses(vec![TimerListResponse::Ok(due_timers)]);
                let fired_ats = Arc::new(Mutex::new(Vec::new()));
                let fired_ats_clone = fired_ats.clone();
                scan_due_timers_once(&repo, &TimerScannerConfig::default(), OffsetDateTime::now_utc(), move |_due, fired_at| {
                    let fired_ats = fired_ats_clone.clone();
                    async move {
                        fired_ats.lock().expect("fired_ats lock poisoned").push(fired_at);
                        Ok(())
                    }
                }).await;

                let fired_ats = fired_ats.lock().expect("fired_ats lock poisoned");
                prop_assert!(!fired_ats.is_empty());
                let first = fired_ats[0];
                prop_assert!(fired_ats.iter().all(|value| *value == first));
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    proptest! {
        #[test]
        fn property_per_entry_failure_resilience(
            runs in proptest::collection::vec(any::<u128>(), 1..20usize),
            fail_pattern in proptest::collection::vec(any::<bool>(), 1..20usize),
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let due_timers: Vec<_> = runs
                    .into_iter()
                    .enumerate()
                    .map(|(index, run)| DueTimer {
                        run_key: RunKey(Uuid::from_u128(run)),
                        timer_id: format!("timer-{index}"),
                        fire_at: OffsetDateTime::UNIX_EPOCH,
                    })
                    .collect();
                let repo = MockTimerRepo::from_responses(vec![TimerListResponse::Ok(due_timers.clone())]);
                let successes = Arc::new(Mutex::new(Vec::new()));
                let successes_clone = successes.clone();
                let fail_pattern_for_submit = fail_pattern.clone();
                scan_due_timers_once(&repo, &TimerScannerConfig::default(), OffsetDateTime::now_utc(), move |due, _fired_at| {
                    let successes = successes_clone.clone();
                    let should_fail = fail_pattern_for_submit
                        .get(due.timer_id.trim_start_matches("timer-").parse::<usize>().unwrap_or(0) % fail_pattern_for_submit.len())
                        .copied()
                        .unwrap_or(false);
                    async move {
                        if should_fail {
                            Err(anyhow!("lane channel closed"))
                        } else {
                            successes.lock().expect("successes lock poisoned").push(due.timer_id);
                            Ok(())
                        }
                    }
                }).await;

                let expected_successes = due_timers
                    .iter()
                    .filter(|due| {
                        !fail_pattern
                            .get(due.timer_id.trim_start_matches("timer-").parse::<usize>().unwrap_or(0) % fail_pattern.len())
                            .copied()
                            .unwrap_or(false)
                    })
                    .count();
                prop_assert_eq!(successes.lock().expect("successes lock poisoned").len(), expected_successes);
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    proptest! {
        #[test]
        fn property_storage_error_resilience(
            runs in proptest::collection::vec(any::<u128>(), 1..10usize),
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let due_timers: Vec<_> = runs
                    .into_iter()
                    .enumerate()
                    .map(|(index, run)| DueTimer {
                        run_key: RunKey(Uuid::from_u128(run)),
                        timer_id: format!("timer-{index}"),
                        fire_at: OffsetDateTime::UNIX_EPOCH,
                    })
                    .collect();
                let repo = MockTimerRepo::from_responses(vec![
                    TimerListResponse::Err("transient storage failure".to_string()),
                    TimerListResponse::Ok(due_timers.clone()),
                ]);
                let captured = Arc::new(Mutex::new(Vec::new()));
                let captured_clone = captured.clone();
                let config = TimerScannerConfig::default();

                scan_due_timers_once(&repo, &config, OffsetDateTime::now_utc(), |_due, _fired_at| async move { Ok(()) }).await;
                scan_due_timers_once(&repo, &config, OffsetDateTime::now_utc(), move |due, _fired_at| {
                    let captured = captured_clone.clone();
                    async move {
                        captured.lock().expect("captured lock poisoned").push(due.timer_id);
                        Ok(())
                    }
                }).await;

                prop_assert_eq!(captured.lock().expect("captured lock poisoned").len(), due_timers.len());
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    #[tokio::test]
    async fn timer_scan_deletes_rows_whose_run_is_gone() {
        let due = |timer_id: &str| DueTimer {
            run_key: RunKey::new(),
            timer_id: timer_id.to_string(),
            fire_at: OffsetDateTime::UNIX_EPOCH,
        };
        let (closed, missing, paused, unavailable) = (
            due("closed"),
            due("missing"),
            due("paused"),
            due("unavailable"),
        );
        let repo = MockTimerRepo::from_responses(vec![TimerListResponse::Ok(vec![
            closed.clone(),
            missing.clone(),
            paused,
            unavailable,
        ])]);

        crate::scanner::scan_due_timers_once_for_shard(
            &repo,
            tokeira_types::ShardId(0),
            &TimerScannerConfig::default(),
            OffsetDateTime::now_utc(),
            |due, _fired_at| async move {
                let reject = match due.timer_id.as_str() {
                    "closed" => tokeira_kernel::Reject::RunClosed(ExecutionStatus::Completed),
                    "missing" => tokeira_kernel::Reject::MissingRun,
                    "paused" => tokeira_kernel::Reject::WorkflowPaused,
                    _ => return Err(anyhow!("lane unavailable")),
                };
                Err(crate::lane::KernelRejected(reject).into())
            },
        )
        .await;

        assert_eq!(repo.recorded_deletes(), vec![closed, missing]);
    }

    #[tokio::test]
    async fn timer_scanner_handle_is_present_after_runtime_new() {
        let repo = Arc::new(InMemoryStore::default());
        let mut runtime = TokeiraRuntime::new(
            repo,
            2,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        assert!(runtime.timer_scanner_handle.is_some());
        runtime.shutdown_timer_scanner().await.unwrap();
    }

    #[tokio::test]
    async fn timer_scanner_shutdown_completes_promptly() {
        let repo = Arc::new(InMemoryStore::default());
        let mut runtime = TokeiraRuntime::new(
            repo,
            2,
            LaneConfig::default(),
            TimerScannerConfig {
                scan_interval: tokio::time::Duration::from_secs(60),
                max_timers_per_scan: 100,
            },
            WorkflowTimeoutScannerConfig::default(),
        );
        runtime.shutdown_timer_scanner().await.unwrap();
        assert!(runtime.timer_scanner_handle.is_none());
    }

    #[tokio::test]
    async fn workflow_timeout_scanner_handle_is_present_after_runtime_new() {
        let repo = Arc::new(InMemoryStore::default());
        let mut runtime = TokeiraRuntime::new(
            repo,
            2,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        assert!(runtime.workflow_timeout_scanner_handle.is_some());
        runtime.shutdown_workflow_timeout_scanner().await.unwrap();
    }

    #[tokio::test]
    async fn workflow_timeout_scanner_shutdown_completes_promptly() {
        let repo = Arc::new(InMemoryStore::default());
        let mut runtime = TokeiraRuntime::new(
            repo,
            2,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig {
                scan_interval: tokio::time::Duration::from_secs(60),
                max_timeouts_per_scan: 100,
            },
        );
        runtime.shutdown_workflow_timeout_scanner().await.unwrap();
        assert!(runtime.workflow_timeout_scanner_handle.is_none());
    }

    #[tokio::test]
    async fn start_workflow_with_timeout_populates_tracking_state() {
        let repo = Arc::new(InMemoryStore::default());
        let mut runtime = TokeiraRuntime::new(
            repo,
            2,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        );
        let request = sample_start_request(Some(Duration::seconds(5)), Some(Duration::seconds(3)));
        let result = runtime.start_workflow(request.clone()).await.unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }));

        let snapshot = runtime.workflow_timeout_tracking().snapshot();
        assert_eq!(snapshot.len(), 1);
        assert_eq!(snapshot[0].run_key, request.run_key);
        assert_eq!(
            snapshot[0].workflow_execution_timeout,
            request.workflow_execution_timeout
        );
        assert_eq!(
            snapshot[0].workflow_run_timeout,
            request.workflow_run_timeout
        );
        assert_eq!(snapshot[0].started_at, request.now);
        assert!(snapshot[0].has_retry_policy == request.retry_policy.is_some());

        runtime.shutdown_timer_scanner().await.unwrap();
        runtime.shutdown_workflow_timeout_scanner().await.unwrap();
    }

    proptest! {
        #[test]
        fn property_start_with_timeout_populates_tracking_state(
            execution_timeout_secs in proptest::option::of(1i64..20),
            run_timeout_secs in proptest::option::of(1i64..20),
            has_retry_policy in any::<bool>(),
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let repo = Arc::new(InMemoryStore::default());
                let mut runtime = TokeiraRuntime::new(
                    repo,
                    2,
                    LaneConfig::default(),
                    TimerScannerConfig::default(),
                    WorkflowTimeoutScannerConfig::default(),
                );
                let mut request = sample_start_request(
                    execution_timeout_secs.map(Duration::seconds),
                    run_timeout_secs.map(Duration::seconds),
                );
                if has_retry_policy {
                    request.retry_policy = Some(RetryPolicy {
                        initial_interval: Duration::seconds(1),
                        backoff_coefficient: 2.0,
                        maximum_interval: Some(Duration::seconds(10)),
                        maximum_attempts: 3,
                        non_retryable_error_types: Vec::new(),
                    });
                }
                runtime.start_workflow(request.clone()).await.unwrap();
                let snapshot = runtime.workflow_timeout_tracking().snapshot();
                if request.workflow_execution_timeout.is_some() || request.workflow_run_timeout.is_some() {
                    prop_assert_eq!(snapshot.len(), 1);
                    let entry = &snapshot[0];
                    prop_assert_eq!(entry.run_key, request.run_key);
                    prop_assert_eq!(entry.workflow_execution_timeout, request.workflow_execution_timeout);
                    prop_assert_eq!(entry.workflow_run_timeout, request.workflow_run_timeout);
                    prop_assert_eq!(entry.started_at, request.now);
                    prop_assert_eq!(entry.has_retry_policy, has_retry_policy);
                } else {
                    prop_assert!(snapshot.is_empty());
                }
                runtime.shutdown_timer_scanner().await.unwrap();
                runtime.shutdown_workflow_timeout_scanner().await.unwrap();
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    proptest! {
        #[test]
        fn property_scan_workflow_timeouts_consistent_now_and_batch_bound(
            count in 2usize..20usize,
            max_batch in 1usize..10usize,
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let tracking = WorkflowTimeoutTrackingState::default();
                for index in 0..count {
                    tracking.insert(WorkflowTimeoutEntry {
                        recorded_execution_expiration: None,
                        run_key: RunKey::new(),
            shard_id: ShardId(0),
                        workflow_execution_timeout: Some(Duration::seconds(1)),
                        workflow_run_timeout: None,
                        workflow_start_delay: None,
                        started_at: OffsetDateTime::now_utc() - Duration::seconds(10 + index as i64),
                        first_run_started_at: None,
                        has_retry_policy: index % 2 == 0,
                    });
                }
                let seen = Arc::new(Mutex::new(Vec::new()));
                let seen_clone = seen.clone();
                scan_workflow_timeouts_once(
                    &tracking,
                    None,
                    &WorkflowTimeoutScannerConfig {
                        scan_interval: tokio::time::Duration::from_secs(1),
                        max_timeouts_per_scan: max_batch,
                    },
                    OffsetDateTime::now_utc(),
                    move |entry, violation, now| {
                        let seen = seen_clone.clone();
                        async move {
                            seen.lock().expect("seen lock poisoned").push((entry.run_key, violation, now));
                            Ok(())
                        }
                    }
                ).await;
                let seen = seen.lock().expect("seen lock poisoned");
                prop_assert!(seen.len() <= max_batch);
                if !seen.is_empty() {
                    let now = seen[0].2;
                    prop_assert!(seen.iter().all(|(_, _, candidate)| *candidate == now));
                }
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    proptest! {
        #[test]
        fn property_scan_workflow_timeouts_handles_kernel_rejections_and_lane_errors(
            count in 1usize..20usize,
            rejection_mod in 1usize..5usize,
            lane_error_mod in 1usize..5usize,
        ) {
            let rt = Runtime::new().unwrap();
            rt.block_on(async move {
                let tracking = WorkflowTimeoutTrackingState::default();
                let mut entries = Vec::new();
                for _ in 0..count {
                    let entry = WorkflowTimeoutEntry {
                        recorded_execution_expiration: None,
                        run_key: RunKey::new(),
            shard_id: ShardId(0),
                        workflow_execution_timeout: Some(Duration::seconds(1)),
                        workflow_run_timeout: None,
                        workflow_start_delay: None,
                        started_at: OffsetDateTime::now_utc() - Duration::seconds(10),
                        first_run_started_at: None,
                        has_retry_policy: false,
                    };
                    tracking.insert(entry.clone());
                    entries.push(entry);
                }

                let entries_for_submit = entries.clone();
                scan_workflow_timeouts_once(
                    &tracking,
                    None,
                    &WorkflowTimeoutScannerConfig::default(),
                    OffsetDateTime::now_utc(),
                    move |entry, _violation, _now| {
                        let entries_for_submit = entries_for_submit.clone();
                        async move {
                            let idx = entries_for_submit.iter().position(|candidate| candidate.run_key == entry.run_key).unwrap_or(0);
                            if idx % rejection_mod == 0 {
                                Err(anyhow!("kernel rejected command: closed"))
                            } else if idx % lane_error_mod == 0 {
                                Err(anyhow!("lane channel closed"))
                            } else {
                                Ok(())
                            }
                        }
                    }
                ).await;

                let remaining = tracking.snapshot();
                for (idx, entry) in entries.iter().enumerate() {
                    let should_remove = idx % rejection_mod == 0 || idx % lane_error_mod != 0;
                    let present = remaining.iter().any(|candidate| candidate.run_key == entry.run_key);
                    if should_remove {
                        prop_assert!(!present);
                    } else {
                        prop_assert!(present);
                    }
                }
                Ok::<(), proptest::test_runner::TestCaseError>(())
            })?;
        }
    }

    pub(crate) fn sample_start_request(
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
    ) -> StartRequest {
        let run_id = tokeira_types::RunId::new();
        StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key: RunKey::new(),
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("workflow-timeout".to_string()),
            run_id,
            workflow_type: tokeira_types::WorkflowType("example".to_string()),
            task_queue: TaskQueueName("workflow-q".to_string()),
            deployment: None,
            build_id: None,
            versioning_override: None,
            workflow_start_delay: None,
            client_cron_schedule: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            on_conflict_options: None,
            priority: None,
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            attempt: 1,
            continued_execution_run_id: None,
            first_execution_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            original_execution_run_id: Some(run_id),
            continued_failure: None,
            last_completion_result: None,
            first_run_started_at: None,
            request: RequestContext {
                request_id: RequestId("req-timeout".to_string()),
                caller_identity: None,
                principal: None,
                received_at: OffsetDateTime::now_utc(),
            },
            now: OffsetDateTime::now_utc(),
            cron_schedule: None,
            eager_execution_accepted: false,
            reserved_poller_identity: None,
            inherited_versioning_info: None,
        }
    }

    enum TimerListResponse {
        Ok(Vec<DueTimer>),
        Err(String),
    }

    struct MockTimerRepo {
        responses: Mutex<VecDeque<TimerListResponse>>,
        limits: Mutex<Vec<usize>>,
        deletes: Mutex<Vec<DueTimer>>,
    }

    impl MockTimerRepo {
        fn from_responses(responses: Vec<TimerListResponse>) -> Self {
            Self {
                responses: Mutex::new(VecDeque::from(responses)),
                limits: Mutex::new(Vec::new()),
                deletes: Mutex::new(Vec::new()),
            }
        }

        fn recorded_limits(&self) -> Vec<usize> {
            self.limits.lock().expect("limits lock poisoned").clone()
        }

        fn recorded_deletes(&self) -> Vec<DueTimer> {
            self.deletes.lock().expect("deletes lock poisoned").clone()
        }
    }

    use async_trait::async_trait;
    use tokeira_kernel::Transition;
    use tokeira_storage::DueTimer;

    #[async_trait]
    impl RunRepository for MockTimerRepo {
        // Nothing is written here that a loop could be told of.
        fn wakes(&self) -> Arc<tokeira_storage::StoreWakes> {
            Arc::default()
        }

        async fn expand_close_batch(
            &self,
            _key: tokeira_storage::IntentKey,
            _fence: tokeira_storage::WriteFence,
        ) -> anyhow::Result<bool> {
            anyhow::bail!("test repository has no outbound store")
        }

        async fn validate_activity_start_observation(
            &self,
            _observed: &tokeira_kernel::WorkflowState,
            _activity_id: &str,
            _home: tokeira_types::ShardId,
            _fence: tokeira_storage::WriteFence,
        ) -> anyhow::Result<bool> {
            anyhow::bail!("this fixture does not implement activity start replay")
        }

        async fn resolve_execution(&self, _execution: &ExecutionRef) -> Result<Option<RunKey>> {
            panic!("unused in timer scanner tests")
        }

        async fn find_latest_run(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _workflow_id: &tokeira_types::WorkflowId,
        ) -> Result<Option<RunKey>> {
            panic!("unused in timer scanner tests")
        }

        async fn lookup_run(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
            _workflow_id: &tokeira_types::WorkflowId,
            _run_id: Option<tokeira_types::RunId>,
        ) -> Result<Option<tokeira_storage::RunLookup>> {
            panic!("unused in timer scanner tests")
        }

        async fn list_runs_for_namespace(
            &self,
            _namespace_id: tokeira_types::NamespaceId,
        ) -> Result<Vec<RunKey>> {
            panic!("unused in timer scanner tests")
        }

        async fn load_run(&self, _run_key: RunKey) -> Result<LoadedRun> {
            panic!("unused in timer scanner tests")
        }

        async fn load_run_identity(
            &self,
            _run_key: RunKey,
        ) -> Result<Option<(tokeira_types::NamespaceId, tokeira_types::WorkflowId)>> {
            panic!("unused in timer scanner tests")
        }

        async fn read_history(
            &self,
            _run_key: RunKey,
            _after_event_id: i64,
            _limit: usize,
        ) -> Result<Vec<tokeira_kernel::HistoryEvent>> {
            panic!("unused in timer scanner tests")
        }

        async fn lookup_request_dedupe(
            &self,
            _execution: &ExecutionRef,
            _request_id: &tokeira_types::RequestId,
        ) -> Result<Option<RequestRecord>> {
            panic!("unused in timer scanner tests")
        }

        async fn read_transition_audit(
            &self,
            _run_key: RunKey,
        ) -> Result<Vec<TransitionAuditRecord>> {
            panic!("unused in timer scanner tests")
        }

        // Test mock: unused in timer scanner tests. Production activity/retry
        // paths now route through commit_transition_for_bundle with the real
        // epoch from ShardOwner (see tasks 4.1/4.2).
        async fn commit_transition(
            &self,
            _run_key: RunKey,
            _transition: Transition,
            _fence: WriteFence,
        ) -> Result<CommitResult> {
            panic!("unused in timer scanner tests")
        }

        async fn commit_transition_for_bundle(
            &self,
            _run_key: RunKey,
            _execution_home_bundle: ShardId,
            _transition: Transition,
            _fence: WriteFence,
        ) -> Result<CommitResult> {
            panic!("unused in timer scanner tests")
        }

        async fn delete_run_for_bundle(
            &self,
            _run_key: RunKey,
            _execution_home_bundle: ShardId,
            _request: tokeira_storage::DeleteRunRequest,
            _fence: WriteFence,
        ) -> Result<tokeira_storage::DeleteRunResult> {
            panic!("unused in timer scanner tests")
        }

        async fn materialize_reset_successor(
            &self,
            _base_run_key: RunKey,
            _fork_event_id: i64,
            _successor_run_id: RunId,
            _expected_current: Option<RunKey>,
            _fence: WriteFence,
        ) -> Result<()> {
            panic!("unused in timer scanner tests")
        }

        async fn abandon_materialization(
            &self,
            _run_key: RunKey,
            _fence: WriteFence,
        ) -> Result<()> {
            panic!("unused in timer scanner tests")
        }

        async fn purge_run(&self, _run_key: RunKey) -> Result<()> {
            panic!("unused in timer scanner tests")
        }

        async fn list_run_bulk_writes(
            &self,
            _shard_id: ShardId,
            _after: Option<RunKey>,
            _limit: usize,
        ) -> Result<Vec<tokeira_storage::RunBulkWrite>> {
            Ok(Vec::new())
        }

        /// Read one fixed-cutoff queue-family page without claiming or mutating work.
        /// Per-row payload errors retain their position; SQL/key errors fail the page.
        async fn list_activity_dispatch_page(
            &self,
            _range: &tokeira_storage::ActivityDiscoveryRange,
            _cutoff: time::OffsetDateTime,
            _after: Option<tokeira_storage::ActivityDispatchPosition>,
            _limit: std::num::NonZeroU32,
        ) -> Result<tokeira_storage::ActivityDispatchPage> {
            anyhow::bail!("activity discovery is outside this test repository")
        }

        /// Enumerate every physical activity slot for a home, including legacy/orphan rows.
        async fn list_activity_dispatch_home_page(
            &self,
            _home: tokeira_types::ShardId,
            _after: Option<tokeira_storage::ActivityHomePosition>,
            _limit: std::num::NonZeroU32,
        ) -> Result<tokeira_storage::ActivityHomePage> {
            anyhow::bail!("activity discovery is outside this test repository")
        }

        async fn list_workflow_dispatch_page(
            &self,
            _range: &tokeira_storage::WorkflowDiscoveryRange,
            _after: Option<tokeira_storage::WorkflowDispatchPosition>,
            _limit: std::num::NonZeroU32,
        ) -> Result<tokeira_storage::WorkflowDispatchPage> {
            anyhow::bail!("workflow discovery is outside this test repository")
        }

        async fn list_workflow_dispatch_for_home(
            &self,
            _home: tokeira_types::ShardId,
            _after: Option<RunKey>,
            _limit: std::num::NonZeroU32,
        ) -> Result<Vec<RunKey>> {
            anyhow::bail!("workflow acquisition is outside this test repository")
        }

        async fn list_dispatchable_workflow_tasks(
            &self,
            _queue: &QueueKey,
            _limit: usize,
        ) -> Result<Vec<DispatchableWorkflowTask>> {
            panic!("unused in timer scanner tests")
        }

        async fn list_due_dispatchable_activity_tasks(
            &self,
            _queue: &QueueKey,
            _now: OffsetDateTime,
            _limit: usize,
        ) -> Result<Vec<DispatchableActivityTask>> {
            panic!("unused in timer scanner tests")
        }

        async fn list_all_dispatchable_activity_tasks(
            &self,
            _queue: &QueueKey,
            _limit: usize,
        ) -> Result<Vec<DispatchableActivityTask>> {
            panic!("unused in timer scanner tests")
        }

        async fn delete_activity_dispatch_if_matches(
            &self,
            _candidate: &tokeira_storage::ActivityDispatchIdentity,
        ) -> Result<bool> {
            panic!("unused in timer scanner tests")
        }

        async fn persist_to_backlog(
            &self,
            _entries: Vec<BacklogEntry>,
        ) -> std::result::Result<(), tokeira_storage::BacklogPersistError> {
            panic!("unused in timer scanner tests")
        }

        async fn drain_backlog(
            &self,
            _queue: &QueueKey,
            _limit: usize,
        ) -> Result<Vec<BacklogEntry>> {
            panic!("unused in timer scanner tests")
        }

        async fn list_due_timers(
            &self,
            _now: OffsetDateTime,
            limit: usize,
        ) -> Result<Vec<DueTimer>> {
            self.limits
                .lock()
                .expect("limits lock poisoned")
                .push(limit);
            match self
                .responses
                .lock()
                .expect("responses lock poisoned")
                .pop_front()
            {
                Some(TimerListResponse::Ok(due_timers)) => Ok(due_timers),
                Some(TimerListResponse::Err(message)) => Err(anyhow!(message)),
                None => Ok(Vec::new()),
            }
        }

        async fn list_recovery_candidates_for_shard(
            &self,
            _shard_id: ShardId,
            _cursor: Option<&tokeira_storage::RecoveryCursor>,
            _limit: usize,
        ) -> Result<tokeira_storage::RecoveryPage> {
            Ok(tokeira_storage::RecoveryPage {
                states: Vec::new(),
                next: None,
            })
        }

        async fn list_due_dispatchable_activity_tasks_for_shard(
            &self,
            _shard_id: tokeira_types::ShardId,
            _now: OffsetDateTime,
            _after: Option<&tokeira_storage::DueActivityDispatch>,
            _limit: usize,
        ) -> Result<Vec<tokeira_storage::DueActivityDispatch>> {
            panic!("unused in timer scanner tests")
        }

        async fn list_due_timers_for_shard(
            &self,
            _shard_id: tokeira_types::ShardId,
            _now: OffsetDateTime,
            _after: Option<&DueTimer>,
            limit: usize,
        ) -> Result<tokeira_storage::DueTimers> {
            let found = self.list_due_timers(_now, limit).await?;
            Ok(tokeira_storage::DueTimers { found, next: None })
        }

        async fn delete_due_timer_if_matches(
            &self,
            timer: &DueTimer,
            _reason: tokeira_storage::StaleTimer,
        ) -> Result<bool> {
            self.deletes
                .lock()
                .expect("deletes lock poisoned")
                .push(timer.clone());
            Ok(true)
        }
    }
}

#[cfg(test)]
mod sticky_recovery_tests;

#[cfg(feature = "test-support")]
#[path = "../manual.rs"]
pub mod manual;
