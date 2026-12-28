//! Durable run summaries consumed by pure transitions.
//! Positional state fields are frozen; required extensions are protected by
//! storage envelope versions and never inferred from volatile delivery state.

use std::{
    collections::{BTreeMap, BTreeSet},
    marker::PhantomData,
};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use time::{Duration, OffsetDateTime};
use tokeira_types::{
    BuildId, DeploymentId, EventPrincipal, ExecutionStatus, Headers, LogicalTaskSeq, Memo,
    NamespaceId, Payload, Payloads, QueueKey, RetryPolicy, RunId, RunKey, SearchAttributes,
    StickyAffinity, TaskQueueName, TransitionSeq, WorkerIdentity, WorkflowId, WorkflowType,
};

use crate::command::{WorkerVersionStamp, WorkflowTaskFailedCause, WorkflowTaskWorkerVersion};

/// Identity of the last non-transient workflow-task problem, the kernel
/// analog of v1.32.0's `WorkflowExecutionInfo.LastWorkflowTaskFailure` oneof.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTaskProblem {
    /// A `WorkflowTaskFailed` event was persisted with this cause.
    Failed(WorkflowTaskFailedCause),
    /// A `WorkflowTaskTimedOut(StartToClose)` event was persisted. v1.32.0
    /// only ever stores the start-to-close type — schedule-to-start timeouts
    /// never set the oneof (`workflow_task_state_machine.go:1006, 267-302 @
    /// v1.32.0`).
    TimedOutStartToClose,
}

/// Durable state for an open or closed workflow run.
///
/// This state is intentionally *summary shaped*. The authoritative event stream
/// is still history, but the runtime needs a compact, mutation-friendly view so
/// it can process commands without replaying the whole run every time.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowState {
    /// Composite storage key for this run.
    pub run_key: RunKey,
    /// Namespace that owns the execution.
    pub namespace_id: NamespaceId,
    /// User-assigned workflow identifier.
    pub workflow_id: WorkflowId,
    /// Unique identifier for this specific run.
    pub run_id: RunId,
    /// Workflow type name (maps to an SDK handler).
    pub workflow_type: WorkflowType,
    /// Task queue where workflow tasks are dispatched.
    pub task_queue: TaskQueueName,
    /// Optional deployment for versioned task routing.
    pub deployment: Option<DeploymentId>,
    /// Optional build identifier for versioned task routing.
    pub build_id: Option<BuildId>,
    /// Original assignment from the start event. Storage keeps it beside
    /// the shared positional fields because only an inherited assignment
    /// bypasses assignment rules on a retry of the first workflow task
    /// (common/worker_versioning/worker_versioning.go:286-295 @ v1.32.0).
    #[serde(skip)]
    pub inherited_build_id: Option<BuildId>,
    /// Worker Deployment v2 versioning state for this execution.
    #[serde(default)]
    pub versioning_info: Option<WorkflowVersioningInfo>,
    /// Most recent worker deployment name, including unversioned completions.
    #[serde(default)]
    pub worker_deployment_name: Option<String>,

    /// The run's `TemporalUsedWorkerDeploymentVersions` list: each worker deployment
    /// version a recorded workflow task completion reported, oldest first, without
    /// duplicates ([`WorkflowState::add_used_deployment_version`]).
    ///
    /// `None` requires repository seeding; `Some(empty)` is ready and deliberately
    /// empty. Storage persists it as extension tag 3 and copies it into each image,
    /// so compaction and routing inheritance cannot discard or copy this run's list.
    #[serde(skip)]
    pub used_worker_deployment_versions: Option<Vec<String>>,

    /// Current lifecycle status (Running, Paused, or a
    /// terminal state).
    pub status: ExecutionStatus,
    /// Optimistic-concurrency fence for committed transitions.
    /// See `docs/architecture/020-kernel.md`.
    pub transition_seq: TransitionSeq,
    /// Highest event ID assigned so far in this run.
    pub last_event_id: i64,
    /// Number of external-payload references across committed history.
    #[serde(default)]
    pub external_payload_count: i64,
    /// Sum of declared external-payload sizes across committed history.
    #[serde(default)]
    pub external_payload_size_bytes: i64,
    /// Updates that reached a completed outcome in this run, never a
    /// rejection. Together with the in-flight set it is the operand of the
    /// `TOO_MANY_UPDATES` continue-as-new reason (`registry.completedCount`,
    /// `service/history/workflow/update/registry.go:92, 220, 382 @ v1.32.0`).
    #[serde(default)]
    pub completed_update_count: u32,
    /// The WorkflowExecutionSignaled events this run has recorded, a buffered
    /// signal counted once, when it was admitted (`SignalCount`,
    /// `ApplyWorkflowExecutionSignaled`, `mutable_state_impl.go:6156-6161 @
    /// v1.32.0`). The kernel refuses a signal once it reaches
    /// [`crate::limits::MAXIMUM_SIGNALS_PER_EXECUTION`] (`signal-update-limits`).
    ///
    /// Not part of the positional layout: `#[serde(skip)]` leaves every
    /// postcard encoding of `WorkflowState` unchanged, and the storage codec
    /// persists the value in the state extension's signal count section. A
    /// state stored before the count existed reads it as zero.
    #[serde(skip)]
    pub signal_count: u64,
    /// Required outbound identities persisted outside the positional state layout.
    /// `None` identifies legacy state requiring checked preparation, never an empty
    /// set of outstanding obligations. Old writers must reject the new envelope.
    #[serde(skip)]
    pub outbound: Option<crate::OutboundState>,
    /// Identity consumed by the current started activity attempt, keyed by activity
    /// ID. Persisted in a required versioned extension, outside positional state.
    /// A legacy start without a receipt remains valid but cannot replay a new ID.
    #[serde(skip)]
    pub activity_start_receipts: BTreeMap<String, ActivityStartReceipt>,
    /// Next logical task sequence to assign when scheduling a
    /// workflow task.
    pub next_workflow_task_seq: LogicalTaskSeq,
    /// The currently pending workflow task, if any. At most
    /// one WFT is pending at a time.
    pub pending_workflow_task: Option<PendingWorkflowTask>,
    /// started_event_id of the most recently completed
    /// workflow task.
    pub previous_started_event_id: i64,
    /// Attempt number to assign to the next scheduled
    /// workflow task.
    pub workflow_task_attempt: u32,
    /// Legacy build the current workflow task's latest attempt started on,
    /// kept for that task's transient retry. A retry that starts anywhere
    /// else, on an unversioned worker too, becomes a normal task with its own
    /// Scheduled event. A completion or a first attempt's schedule clears it
    /// (`WorkflowTaskBuildId`,
    /// service/history/workflow/workflow_task_state_machine.go:113-118,664-683,1081-1085 @ v1.32.0).
    /// Stored in a state extension section, outside the frozen layout.
    #[serde(skip)]
    pub workflow_task_build: Option<BuildId>,
    /// Redirect counter of the started attempt, for a Started event written
    /// only later. Zero unless the attempt started away from the run's
    /// assignment before the first completion (`WorkflowTaskBuildIdRedirectCounter`,
    /// service/history/workflow/workflow_task_state_machine.go:220,240,1167-1168 @ v1.32.0).
    /// Stored with `workflow_task_build`.
    #[serde(skip)]
    pub workflow_task_redirect_counter: i64,
    /// Consecutive workflow-task problems (failures and start-to-close
    /// timeouts) since the last successful WFT completion. Advances under
    /// exactly the same guard as the attempt counter in v1.32.0's
    /// `failWorkflowTask` (`workflow_task_state_machine.go:1048-1065 @
    /// v1.32.0`): non-sticky failures and non-sticky start-to-close
    /// timeouts, transient or not; never for schedule-to-start timeouts or
    /// while the run's real sticky queue is set. Reset to zero on WFT
    /// completion. Drives the `TemporalReportedProblems` derive on Describe.
    #[serde(default)]
    pub workflow_task_attempts_since_last_success: u32,
    /// Identity of the last NON-TRANSIENT workflow-task problem, mirroring
    /// v1.32.0's persisted `LastWorkflowTaskFailure` oneof — written only
    /// when the corresponding failed/timed-out event is actually emitted
    /// (`workflow_task_state_machine.go:945-949, 1013-1015 @ v1.32.0`).
    /// Transient problems advance the counter without touching this, so a
    /// threshold crossed by a transient retry's timeout still reports the
    /// attempt-1 cause. Cleared on WFT completion.
    #[serde(default)]
    pub last_workflow_task_problem: Option<WorkflowTaskProblem>,
    /// Sticky execution metadata reported by a successful WFT completion.
    ///
    /// This summary has no expiry. Each pending sticky WFT owns its concrete
    /// schedule-to-start deadline; worker availability is disposable runtime
    /// state (`matching_engine.go:586-603 @ v1.32.0`).
    pub sticky: Option<StickyAffinity>,
    /// Pause metadata when the workflow is paused.
    pub pause_info: Option<PauseInfo>,
    /// True after a cooperative cancellation has been requested but before the
    /// workflow has closed or ignored it.
    #[serde(default)]
    pub cancel_requested: bool,
    /// Monotonic stamp incremented on pause/unpause to
    /// invalidate in-flight workflow task deliveries.
    pub wft_stamp: u64,

    /// Unindexed key-value metadata attached to the execution.
    pub memo: Memo,
    /// Indexed attributes for visibility queries.
    pub search_attributes: SearchAttributes,
    /// Maximum wall-clock time for the entire execution chain.
    pub workflow_execution_timeout: Option<Duration>,
    /// Maximum wall-clock time for a single run.
    pub workflow_run_timeout: Option<Duration>,
    /// Maximum time a worker may hold a workflow task.
    pub workflow_task_timeout: Duration,
    /// Retry policy governing automatic retries on failure.
    pub retry_policy: Option<RetryPolicy>,
    /// Current retry attempt number (1-based).
    pub attempt: u32,
    /// Run ID of the very first run in the execution chain, as it is stored.
    /// [`first_run`](Self::first_run) gives it for the rows without one too.
    pub first_execution_run_id: Option<RunId>,
    /// The run whose start event this run has: the run itself or, after a reset,
    /// the run that was reset first. Runs that share it are one reset family
    /// (`service/history/workflow/mutable_state_impl.go:1110-1113 @ v1.32.0`). A
    /// retry, cron or continue-as-new run that 0.9.1 started has the ID of its
    /// chain's first run here.
    pub original_execution_run_id: Option<RunId>,
    /// Run ID this run was reset INTO, if it has been reset. Set on the BASE run
    /// of a reset; surfaced as `ExecutionInfo.ResetRunId` via DescribeMutableState
    /// (`UpdateResetRunID`, mutable_state_impl.go:1098 @ v1.32.0).
    pub reset_run_id: Option<RunId>,
    /// Parent run identity if this execution is a child.
    pub parent_run_key: Option<RunKey>,
    /// Parent workflow identity if this execution is a child.
    pub parent_workflow_id: Option<WorkflowId>,
    /// Parent run ID if this execution is a child.
    pub parent_run_id: Option<RunId>,
    /// Parent namespace if this execution is a child.
    pub parent_namespace_id: Option<NamespaceId>,
    /// Parent namespace NAME if this execution is a child, retained so a
    /// retry/continue-as-new/cron successor still authors the parent namespace
    /// name on its own `WorkflowExecutionStarted` event.
    #[serde(default)]
    pub parent_namespace_name: Option<String>,
    /// Parent initiation event ID if this execution is a child.
    pub parent_initiated_event_id: i64,
    /// Canonical root workflow ID for this run, authored from the start event
    /// when present and otherwise defaulted to this run's own execution.
    #[serde(default)]
    pub root_workflow_id: Option<WorkflowId>,
    /// Canonical root run ID for this run.
    #[serde(default)]
    pub root_run_id: Option<RunId>,
    /// Last successful predecessor completion result.
    pub last_completion_result: Option<Payloads>,
    /// Open activities keyed by activity ID.
    pub activities: BTreeMap<String, ActivityState>,
    /// Open timers keyed by timer ID.
    pub timers: BTreeMap<String, TimerState>,
    /// Each initiation remains independent until its own failure or terminal event
    /// (service/history/workflow/mutable_state_impl.go:6386-6407 @ v1.32.0).
    #[serde(with = "child_pairs")]
    pub children: BTreeMap<i64, ChildWorkflowState>,
    /// Only Describe may read this projection. An empty list means the closed
    /// run had no pending children. Older closed runs can lack the copy.
    #[serde(skip)]
    pub closed_children_for_describe: Option<Vec<ChildAtClose>>,
    /// Pending external signal deliveries keyed by initiated
    /// event ID.
    pub pending_external_signals: BTreeMap<i64, PendingExternalSignal>,
    /// Pending external cancel deliveries keyed by initiated
    /// event ID.
    pub pending_external_cancels: BTreeMap<i64, PendingExternalCancel>,
    /// Pending workflow updates keyed by update ID.
    /// These are updates that have been accepted by the worker
    /// (WorkflowExecutionUpdateAccepted event written).
    pub pending_updates: BTreeMap<String, PendingUpdate>,
    /// Updates that have been admitted (submitted by the client)
    /// but not yet accepted by the worker. Tracked to reject
    /// duplicate update IDs.
    pub admitted_updates: std::collections::HashSet<String>,
    /// The admitted updates a WorkflowExecutionUpdateAdmitted event records:
    /// those a reset reapplied, or that the replay of a copied history
    /// admitted. Each reaches the worker in history rather than as a protocol
    /// message, and stays in flight across a reload, as v1.32.0 rebuilds it
    /// from mutable state without its request (`NewRegistry`,
    /// `service/history/workflow/update/registry.go:189-204 @ v1.32.0`). Always
    /// a subset of [`Self::admitted_updates`]: every transition ends by
    /// keeping only the ids still admitted.
    ///
    /// Not part of the positional layout: `#[serde(skip)]` leaves every
    /// postcard encoding of `WorkflowState` unchanged, and the storage codec
    /// persists the set in the state extension's history-admitted updates
    /// section. A state stored before the set existed reads it as empty.
    #[serde(skip)]
    pub history_admitted_updates: BTreeSet<String>,
    /// Requests in arrival order per sent update. PendingUpdate exists only
    /// after acceptance, when these have already entered history. The storage
    /// extension keeps them out of the positional state layout.
    #[serde(skip)]
    pub held_update_callbacks: BTreeMap<String, Vec<crate::WorkflowUpdateOptionsUpdate>>,
    /// The id of each update that has completed in this run: the updates whose
    /// WorkflowExecutionUpdateCompleted event, in either form, is in its
    /// history. v1.32.0's mutable state keeps every completed update's record,
    /// so its registry finds a completed update, and a message for one fails the
    /// workflow task (`ExecutionInfo.UpdateInfos`; `GetUpdateOutcome`,
    /// `mutable_state_impl.go:1535-1576`; `update/update.go:818-826 @
    /// v1.32.0`). Bounded by the total update limit, as those records are. A
    /// continue-as-new run starts with none; a reset's new run holds those of the
    /// history it copies.
    ///
    /// Not part of the positional layout: `#[serde(skip)]` leaves every
    /// postcard encoding of `WorkflowState` unchanged, and the storage codec
    /// persists the set in the state extension's completed updates section. A
    /// state stored before the set existed reads it as empty, and the stores
    /// recover it from history when such a run is open and has completed an
    /// update ([`crate::completed_update_ids`]).
    #[serde(skip)]
    pub completed_updates: BTreeSet<String>,
    /// Pending Nexus operations keyed by operation ID.
    pub pending_nexus_operations: BTreeMap<String, PendingNexusOperation>,
    /// Completion callbacks attached to this execution.
    #[serde(default)]
    pub completion_callbacks: Vec<CompletionCallback>,
    /// SDK-authored summary/details metadata captured at start.
    #[serde(default)]
    pub user_metadata: Option<UserMetadata>,
    /// Links associated with the workflow start event.
    #[serde(default)]
    pub links: Vec<Link>,
    /// Start delay requested by the client. The runtime uses this to defer
    /// initial WFT dispatch; the kernel records it so replay and snapshots keep
    /// the accepted start contract durable.
    #[serde(default)]
    pub workflow_start_delay: Option<Duration>,
    /// Priority metadata inherited by workflow tasks unless a child command
    /// overrides it.
    #[serde(default)]
    pub priority: Option<Priority>,

    /// Timestamp when the first event was recorded.
    pub started_at: OffsetDateTime,
    /// Timestamp when the very first run in the execution
    /// chain started.
    pub first_run_started_at: Option<OffsetDateTime>,
    /// Timestamp when the execution reached a terminal state.
    /// `None` while the execution is still open.
    pub closed_at: Option<OffsetDateTime>,
    /// Result payload retained for terminal completion.
    pub close_result: Option<Payloads>,
    /// Opaque failure payload retained for terminal failure.
    pub close_failure: Option<Payload>,
    /// Maps each request id that authored an event on this run to the authoring
    /// event (mirrors `persistencespb.RequestIDInfo`,
    /// `WorkflowExecutionState.request_ids`, which `AttachRequestID` writes,
    /// `service/history/workflow/mutable_state_impl.go:2584-2601 @ v1.32.0`).
    /// The start request id maps to the `WorkflowExecutionStarted` event; each
    /// request that attaches via a `UseExisting` conflict resolution maps to
    /// the `WorkflowExecutionOptionsUpdated` event it authored; and an update's
    /// request id maps to the `WorkflowExecutionUpdateAdmitted` or
    /// `WorkflowExecutionUpdateAccepted` event that carries the update's
    /// request. A repeat caller's id belongs to its options event
    /// (`service/history/workflow/mutable_state_impl.go:5640-5643,5717-5721,5912-5917 @ v1.32.0`).
    /// A start that reuses any of these ids is answered from the run instead of
    /// starting another. Surfaced through `DescribeWorkflowExecution`'s
    /// `WorkflowExtendedInfo.request_id_infos`.
    ///
    /// With `history.enableCHASMSignalBacklinks` on (off by default), the
    /// runtime also records each signal's request id here, for Describe.
    /// v1.32.0 keeps those apart from the ids a start is checked against, so
    /// an entry of the signaled event type never deduplicates a start. There is
    /// one entry per id, and one that a start is checked against wins over a
    /// signal's: a signal that reuses an attached or update id leaves that entry
    /// alone, and an attach or update that reuses a signal's id replaces the
    /// signal's. The start's own id can become a signal's entry, because the
    /// run's first event still names it.
    #[serde(default)]
    pub request_id_infos: BTreeMap<String, RequestIdInfo>,
    /// Events admitted while a workflow task was started, held here (without
    /// event ids) until the WFT closes and they are flushed into history in
    /// admission order. Mirrors the v1.32.0 buffered-event model: `bufferEvent`
    /// decides eligibility (`historybuilder/event_store.go:297 @ v1.32.0`) and
    /// the flush happens at WFT close (`failWorkflowTask`,
    /// `workflow/util.go:27 @ v1.32.0`). Phase 1 buffers
    /// `WorkflowExecutionSignaled` and `WorkflowExecutionCancelRequested`
    /// (spec: `kernel-event-buffering`). Always empty for closed runs.
    #[serde(default)]
    pub buffered_events: Vec<BufferedEvent>,
    /// First successful WFT completion observed for each worker-build pair.
    ///
    /// This durable summary is reconstructed from committed WFT-completion
    /// events. The stateless kernel receives and returns `WorkflowState`; it
    /// retains nothing between calls.
    #[serde(default)]
    pub auto_reset_points: Vec<AutoResetPoint>,
}

/// v1.32.0 default maximum number of retained auto-reset points.
pub const DEFAULT_HISTORY_MAX_AUTO_RESET_POINTS: usize = 20;

/// Replay-derived first-completion boundary for one worker-build pair.
///
/// Fields mirror `temporal.api.workflow.v1.ResetPointInfo`; newly observed
/// points have no expiry, matching `addResetPointFromCompletion`
/// (`mutable_state_impl.go:3611-3638 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoResetPoint {
    /// Deprecated worker binary checksum.
    pub binary_checksum: String,
    /// Worker build identifier.
    pub build_id: String,
    /// Run containing the first matching completion.
    pub run_id: RunId,
    /// Event ID of the first matching `WorkflowTaskCompleted`.
    pub first_workflow_task_completed_id: i64,
    /// Time of that completion.
    pub create_time: OffsetDateTime,
    /// Retention-derived expiry when known; new points use `None`.
    pub expire_time: Option<OffsetDateTime>,
    /// Whether reset is safe at the recorded boundary.
    pub resettable: bool,
}

/// A history event admitted while a workflow task was started, held durably on
/// [`WorkflowState`] without an event id until the WFT closes and it is
/// flushed into history (event ids are assigned only at flush). Buffered
/// events keep their admission timestamp: v1.32.0 buffered events are
/// fully-formed at admission except for the id
/// (`EventStore::add`, `historybuilder/event_store.go:85 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BufferedEvent {
    /// Wall-clock time the authoring command was admitted; the flushed
    /// history event carries this timestamp, not the flush time.
    pub admitted_at: OffsetDateTime,
    /// The event body to emit at flush.
    pub kind: crate::event::HistoryEventKind,
    /// Authenticated caller that admitted this event.
    ///
    /// Buffer flush may run under a different worker request, so attribution
    /// must be captured here rather than inherited at flush time
    /// (`mutable_state_impl.go:7694-7713 @ v1.32.0`).
    #[serde(default)]
    pub principal: Option<EventPrincipal>,
}

/// `EventType` wire numbers the kernel authors into [`RequestIdInfo::event_type`].
/// These mirror `temporal.api.enums.v1.EventType @ v1.32.0`. The kernel already
/// stores `EventType` i32 values in link references (see
/// [`LinkWorkflowEventReference`]), so this keeps that convention rather than
/// taking a `tokeira-proto` dependency (kernel purity, AGENTS §2).
pub const EVENT_TYPE_WORKFLOW_EXECUTION_STARTED: i32 = 1;
/// See [`EVENT_TYPE_WORKFLOW_EXECUTION_STARTED`]. `WorkflowExecutionOptionsUpdated`
/// is the event an attaching `UseExisting` request authors.
pub const EVENT_TYPE_WORKFLOW_EXECUTION_OPTIONS_UPDATED: i32 = 55;
/// See [`EVENT_TYPE_WORKFLOW_EXECUTION_STARTED`]. `WorkflowExecutionUpdateAccepted`
/// is the event an update's request id authors when the event carries the
/// update's request.
pub const EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED: i32 = 41;
/// See [`EVENT_TYPE_WORKFLOW_EXECUTION_STARTED`]. `WorkflowExecutionUpdateAdmitted`
/// is the event an update's request id authors when a reset reapplies the
/// update onto its new run.
pub const EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED: i32 = 47;
/// See [`EVENT_TYPE_WORKFLOW_EXECUTION_STARTED`]. `WorkflowExecutionSignaled` is
/// the event a signal's request id authors.
pub const EVENT_TYPE_WORKFLOW_EXECUTION_SIGNALED: i32 = 26;

/// Per-run record of the event a request id authored.
///
/// The kernel records starts and options updates. The runtime additionally
/// records signal backlinks in the fenced transition when its conformance
/// override is enabled; buffered signals receive their real id at flush
/// (`service/history/workflow/mutable_state_impl.go:6174-6186 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestIdInfo {
    /// History event id that this request id authored.
    pub event_id: i64,
    /// Type of the authoring event (a `temporal.api.enums.v1.EventType` i32),
    /// e.g. `WorkflowExecutionStarted` for the starting request or
    /// `WorkflowExecutionOptionsUpdated` for an attached request.
    pub event_type: i32,
    /// Whether the authoring signal is still buffered without a history event id.
    pub buffered: bool,
}

impl WorkflowState {
    // A response stamp can materialize a transient start or start an inline
    // task. A version-set worker must not create an assignment on either path
    // (service/history/workflow/workflow_task_state_machine.go:789-805,
    // service/history/api/respondworkflowtaskcompleted/api.go:744-757 and
    // service/history/api/respondworkflowtaskfailed/api.go:103-116 @ v1.32.0).
    pub(crate) fn response_start_stamp(
        &self,
        stamp: Option<&WorkerVersionStamp>,
    ) -> Option<WorkerVersionStamp> {
        stamp
            .filter(|s| !s.use_versioning || self.assigned_build_id().is_some())
            .cloned()
    }

    /// Queue named in workflow-task history: the current sticky queue while
    /// affinity is set, otherwise the execution's normal queue. Virtual events
    /// and their later materialization must use the same routing rule
    /// (`service/history/workflow/workflow_task_state_machine.go:779-781,979-981 @ v1.32.0`).
    pub fn current_workflow_task_queue(&self) -> &TaskQueueName {
        self.sticky
            .as_ref()
            .filter(|sticky| !sticky.sticky_queue.0.is_empty())
            .map_or(&self.task_queue, |sticky| &sticky.sticky_queue)
    }

    /// The first run of the chain that this run belongs to.
    ///
    /// 0.9.1 stored none for a child that it started, nor for a run that it made by
    /// a reset of one. The original run is the first run in both: the child began
    /// its chain, and every reset kept its ID.
    pub fn first_run(&self) -> RunId {
        self.first_execution_run_id
            .or(self.original_execution_run_id)
            .unwrap_or(self.run_id)
    }

    /// Returns `true` when the execution is still in progress
    /// (`Running` or `Paused`).
    pub fn is_open(&self) -> bool {
        self.status.is_open()
    }

    /// Whether an admitted update remains that a workflow task must carry as a
    /// protocol message: one outside [`Self::history_admitted_updates`], whose
    /// updates reach the worker in history. v1.32.0 sends a message only for an
    /// update with a request (`needToSend`, `Send`,
    /// `service/history/workflow/update/update.go:551-584 @ v1.32.0`), and once
    /// the runtime has forgotten the run's lost updates
    /// ([`crate::forget_lost_updates`]), every other admitted update has one.
    pub fn has_admitted_update_to_send(&self) -> bool {
        self.admitted_updates
            .iter()
            .any(|update_id| !self.history_admitted_updates.contains(update_id))
    }

    /// Return the execution-scoped versioning override, if one is set.
    pub fn versioning_override(&self) -> Option<&VersioningOverride> {
        self.versioning_info
            .as_ref()
            .and_then(|info| info.versioning_override.as_ref())
    }

    /// Resolve the deployment version that currently controls dispatch.
    ///
    /// A transition takes precedence over the override target. Without either,
    /// only a versioned run uses the reported deployment
    /// (service/history/workflow/util.go:180-206 @ v1.32.0).
    pub fn effective_deployment(&self) -> Option<&WorkerDeploymentVersionRef> {
        let info = self.versioning_info.as_ref()?;
        if let Some(transition) = &info.version_transition {
            return transition.deployment();
        }
        if let Some(version) = self
            .versioning_override()
            .and_then(VersioningOverride::target)
        {
            return Some(version);
        }
        (self.effective_behavior() != VersioningBehavior::Unspecified)
            .then_some(info.deployment_version.as_ref())
            .flatten()
    }

    /// Resolve the versioning behavior that currently controls dispatch.
    ///
    /// A transition is always auto-upgrade. Otherwise even a pin with
    /// unknown behavior is effectively pinned, independently of its target
    /// (service/history/workflow/util.go:216-225 and
    /// common/worker_versioning/worker_versioning.go:691-700 @ v1.32.0).
    pub fn effective_behavior(&self) -> VersioningBehavior {
        let Some(info) = self.versioning_info.as_ref() else {
            return VersioningBehavior::Unspecified;
        };
        if info.version_transition.is_some() {
            return VersioningBehavior::AutoUpgrade;
        }
        match &info.versioning_override {
            Some(
                VersioningOverride::Pinned { .. }
                | VersioningOverride::OneTime { .. }
                | VersioningOverride::PinnedUnrecognised { .. },
            ) => VersioningBehavior::Pinned,
            Some(VersioningOverride::AutoUpgrade) => VersioningBehavior::AutoUpgrade,
            None => info.behavior,
        }
    }

    /// Replace any pending target with the poller's target, including unversioned.
    /// A pin or a redundant target rejects the move before stickiness, revision
    /// or delivery can change. A pending target already counts as effective
    /// (service/history/workflow/mutable_state_impl.go:9741-9789 and
    /// service/history/workflow/util.go:180-189 @ v1.32.0).
    pub fn start_version_transition(
        &mut self,
        target: VersionTarget,
        revision_number: i64,
    ) -> Result<(), VersionTransitionError> {
        if self.effective_behavior() == VersioningBehavior::Pinned {
            return Err(VersionTransitionError::PinnedWorkflowCannotTransition);
        }
        if self.effective_deployment() == target.deployment() {
            return Err(VersionTransitionError::AlreadyEffective);
        }

        let info = self
            .versioning_info
            .get_or_insert_with(WorkflowVersioningInfo::default);
        info.version_transition = Some(target);
        info.revision_number = revision_number;
        // Clear sticky affinity because the workflow's effective deployment
        // changed. The owning command emits any required replacement dispatch:
        // state methods remain unaware of effects, while a WFT already started
        // on the old deployment is left to finish. The transition completes
        // when a task next completes on the target.
        self.sticky = None;
        if let Some(pending) = self.pending_workflow_task.as_mut()
            && pending.started_event_id.is_none()
        {
            pending.started_at = None;
            self.workflow_task_attempt = pending.attempt;
        }
        Ok(())
    }

    /// Apply one routing answer and return the SDK flag for this start.
    /// Revision zero is a real answer. A start without one supplies -1.
    pub fn apply_target_version_observation(
        &mut self,
        enabled: bool,
        target_deployment_version: Option<WorkerDeploymentVersionRef>,
        revision: i64,
    ) -> bool {
        self.apply_start_target(enabled, target_deployment_version, revision)
            .0
    }

    /// Return the started flag and the revision needed to reconstruct this
    /// decision. Compare both outcomes against the same pre-start lineage so
    /// a redundant routing answer costs no history bytes.
    pub(crate) fn apply_start_target(
        &mut self,
        enabled: bool,
        target_deployment_version: Option<WorkerDeploymentVersionRef>,
        revision: i64,
    ) -> (bool, i64) {
        let behavior = self.effective_behavior();
        if !enabled || behavior == VersioningBehavior::Unspecified {
            return (false, 0);
        }
        let pinned = behavior == VersioningBehavior::Pinned;
        let on_target = self.effective_deployment() == target_deployment_version.as_ref();
        let info = self
            .versioning_info
            .as_mut()
            .expect("versioned run has versioning info");
        if info.versioning_override.is_some() {
            info.clear_target_observations();
            return (false, 0);
        }
        if !pinned {
            return (false, 0);
        }

        let target = VersionTarget::from_deployment(target_deployment_version);
        let seen = info.last_notified_revision.max(info.declined_revision);
        // Equal revisions may re-fire a notification but can never undo a
        // decline unless the workflow is already on target. A stale match
        // must not erase either. The flag follows the surviving notification.
        // service/history/workflow/workflow_task_state_machine.go:492-541,883-887 @ v1.32.0
        let notified = info
            .last_notified_target_version
            .as_ref()
            .map(|v| (v, info.last_notified_revision));
        let declined = info
            .declined_target_version_upgrade
            .as_ref()
            .map(|v| (v, info.declined_revision));
        let previous = (notified, declined, notified.is_some());
        let decide = |r| {
            if r >= seen && on_target {
                (None, None, false)
            } else if r >= seen && (declined.is_none() || r > info.declined_revision) {
                (Some((&target, r)), None, true)
            } else {
                previous
            }
        };
        let outcome = decide(revision);
        let replay_revision = if revision == 0 || outcome == decide(0) {
            0
        } else {
            revision
        };
        let changed = outcome.2;
        if outcome != previous {
            // The only mutations are clearing both entries or replacing both
            // with the incoming notification. A stale answer allocates nothing.
            info.clear_target_observations();
            if changed {
                info.last_notified_target_version = Some(target);
                info.last_notified_revision = revision;
            }
        }
        (changed, replay_revision)
    }

    /// Apply the completion and report whether waiting activities need fresh delivery.
    ///
    /// Live application and replay both use the completed event's version.
    /// Comparing the effective version would consume a move on the old worker
    /// (service/history/workflow/workflow_task_state_machine.go:1382-1390,1438-1447 @ v1.32.0).
    pub fn apply_wft_versioning(
        &mut self,
        behavior: VersioningBehavior,
        deployment_version: Option<WorkerDeploymentVersionRef>,
        worker_deployment_name: Option<String>,
    ) -> bool {
        let previous = self.effective_deployment().cloned();
        let previous_behavior = self.effective_behavior();
        let info = self
            .versioning_info
            .get_or_insert_with(WorkflowVersioningInfo::default);
        // Matching can discard activities during a transition, even if the
        // target returns to the original build. A task already running on a
        // different build leaves the transition open and cannot release them.
        // service/history/workflow/workflow_task_state_machine.go:1341-1355,1391-1405
        // and service/history/workflow/mutable_state_impl.go:9825-9856 @ v1.32.0
        let completed_transition = info
            .version_transition
            .as_ref()
            .is_some_and(|target| target.deployment() == deployment_version.as_ref());
        if completed_transition {
            info.version_transition = None;
        }
        if matches!(&info.versioning_override, Some(VersioningOverride::OneTime { target })
            if Some(target) == deployment_version.as_ref())
        {
            info.versioning_override = None;
        }
        info.behavior = behavior;
        if behavior == VersioningBehavior::Unspecified {
            // Unversioned workers do not carry a deployment version.
            info.deployment_version = None;
        } else {
            info.deployment_version = deployment_version;
        }
        // The name survives even when UNSPECIFIED clears the deployment version
        // (service/history/workflow/workflow_task_state_machine.go:1323-1338,1356-1368 @ v1.32.0).
        self.worker_deployment_name = worker_deployment_name;
        self.compact_versioning_info();
        let effective_behavior = self.effective_behavior();
        // Retaining a pin's exact start route after auto-upgrade bypasses
        // matching when current is later unset.
        // service/history/worker_versioning_util.go:200-211 and
        // common/worker_versioning/worker_versioning.go:268-285 @ v1.32.0
        if effective_behavior == VersioningBehavior::AutoUpgrade {
            self.release_start_route();
        }
        completed_transition
            || effective_behavior != previous_behavior
            || self.effective_deployment() != previous.as_ref()
    }

    /// Add the version a recorded workflow task completion reported to the run's
    /// used-versions list, whatever the run's versioning behaviour, unless the list
    /// holds it. When that appends and `limit` is given, remove the oldest versions
    /// until the list's JSON encoding fits it or the list is empty.
    ///
    /// The live completion passes its search-attribute value limit, and replay
    /// passes none, as v1.32.0's rebuild doesn't trim
    /// (`addUsedDeploymentVersionToLoadedSearchAttribute` and
    /// `saveUsedDeploymentVersions`, `mutable_state_impl.go:3903-3926, 3960-3986`;
    /// `workflow_task_state_machine.go:247-254 @ v1.32.0`). An unseeded list is left
    /// alone: the repository refuses a commit from an unseeded run.
    pub fn add_used_deployment_version(
        &mut self,
        version: Option<&WorkerDeploymentVersionRef>,
        limit: Option<usize>,
    ) {
        let (Some(version), Some(versions)) =
            (version, self.used_worker_deployment_versions.as_mut())
        else {
            return;
        };
        let entry = format!("{}:{}", version.deployment_name, version.build_id);
        if versions.contains(&entry) {
            return;
        }
        versions.push(entry);
        if let Some(limit) = limit {
            let fits = (0..versions.len())
                .find(|&oldest| {
                    crate::payload_size::used_deployment_versions_len(&versions[oldest..]) <= limit
                })
                .unwrap_or(versions.len());
            versions.drain(..fits);
        }
    }

    /// Legacy assigned build, excluding the deployment/build routing pair.
    ///
    /// Start translation also stores deployment versions in `build_id`; those
    /// carry `deployment` and are not Temporal's AssignedBuildId. Completion
    /// version updates live in `versioning_info` and never assign this value
    /// (`workflow_task_completed_handler.go:530-543 @ v1.32.0`).
    pub fn assigned_build_id(&self) -> Option<&BuildId> {
        self.build_id
            .as_ref()
            .filter(|id| self.deployment.is_none() && !id.0.is_empty())
    }

    // An empty ID cannot select a legacy worker. Its presence in the
    // positional activity therefore records the compatible flag even before
    // the first assignment, independently of optional Describe observations
    // (service/history/workflow/mutable_state_impl.go:4262-4272 and
    // service/history/worker_versioning_util.go:227-236 @ v1.32.0).
    pub(crate) fn scheduled_activity_build_id(
        &self,
        use_workflow_build_id: bool,
    ) -> Option<BuildId> {
        if self.deployment.is_some() {
            return self.build_id.clone();
        }
        use_workflow_build_id.then(|| BuildId(String::new()))
    }

    /// The legacy build a compatible attempt resolves to without a recorded
    /// offer: the assignment, or else the latest opted-in stamp. `None` means
    /// unversioned workers, which is every run that never opts in.
    pub(crate) fn compatible_legacy_build(&self) -> Option<BuildId> {
        self.assigned_build_id().cloned().or_else(|| {
            self.versioning_info
                .as_ref()?
                .most_recent_worker_version_stamp
                .as_ref()?
                .assigned_build()
        })
    }

    /// Whether moving the run's legacy build must leave this attempt's
    /// offer where it is.
    ///
    /// Only a pending attempt of an activity scheduled without a workflow
    /// assignment qualifies. v1.32.0 routes it by the old compatible-version
    /// directive, and nothing reschedules it when the run's stamp moves, so
    /// matching keeps it in its backlog
    /// (service/history/worker_versioning_util.go:213-236 and
    /// service/history/api/respondworkflowtaskcompleted/api.go:231-243 @ v1.32.0).
    /// An attempt that follows the workflow's assignment never sees a move:
    /// once a workflow task has completed, a start on another build is
    /// refused (service/history/workflow/mutable_state_impl.go:3663-3669 @ v1.32.0).
    /// A paused run or activity has no offer in matching.
    pub(crate) fn keeps_offer_on_move(&self, activity: &ActivityState) -> bool {
        self.status == ExecutionStatus::Running
            && self.deployment.is_none()
            && self.effective_behavior() == VersioningBehavior::Unspecified
            && activity.deployment.is_none()
            && activity.build_id.as_ref().is_some_and(|id| id.0.is_empty())
            && activity.worker_versioning.assignment != Some(ActivityBuildAssignment::Workflow)
            && activity.worker_versioning.offered_build.is_none()
            && activity.started_at.is_none()
            && activity.started_event_id.is_none()
            && activity.pause_info.is_none()
    }

    /// Resolve the queue before applying matching rules.
    ///
    /// A compatible attempt uses the current assignment or, if absent, the
    /// latest opted-in stamp, unless it holds an offer recorded when the
    /// run's build moved after the attempt was offered. v1.32.0 re-resolves
    /// such a spooled task from its backlog, through redirect rules that
    /// are disabled by default, and gives each new attempt a fresh
    /// directive (service/history/worker_versioning_util.go:213-236,
    /// service/matching/task_queue_partition_manager.go:889-950,952-973 and
    /// common/dynamicconfig/constants.go:1169-1173 @ v1.32.0). An attempt
    /// that follows the workflow's assignment never holds an offer: the
    /// assignment cannot move once a workflow task has completed
    /// (service/history/workflow/mutable_state_impl.go:3663-3669 @ v1.32.0).
    ///
    /// The build in the answer is part of the stored format. Storage writes it
    /// beside the activity's own build, for the release before, and refuses a
    /// run whose stored build isn't the one that this function gives. If the
    /// answer for a state changes, every run stored with the old answer can't be
    /// read any more, also between two patches of one release that run side by
    /// side. Such a change needs a new form in storage first.
    pub fn activity_dispatch_queue(&self, activity: &ActivityState) -> QueueKey {
        let deployment = activity
            .deployment
            .clone()
            .or_else(|| self.deployment.clone());
        let build_id = if deployment.is_some() {
            activity.build_id.clone().or_else(|| self.build_id.clone())
        } else if self.effective_behavior() != VersioningBehavior::Unspecified {
            None
        } else if activity.build_id.as_ref().is_some_and(|id| id.0.is_empty()) {
            match &activity.worker_versioning.offered_build {
                Some(OfferedBuild::Unversioned) => None,
                Some(OfferedBuild::Build(build)) => Some(build.clone()),
                None => self.compatible_legacy_build(),
            }
        } else {
            activity.build_id.clone()
        };
        QueueKey {
            namespace_id: self.namespace_id,
            task_queue: activity.task_queue.clone(),
            task_kind: tokeira_types::TaskKind::Activity,
            deployment,
            build_id,
        }
    }

    // Both live start and reset consume the event. A source stamp is an
    // observation even without an assignment, and an inherited assignment
    // indexes its own build without inventing a most recent worker.
    // service/history/workflow/mutable_state_impl.go:2929-2944,3176-3202 and
    // service/history/workflow/mutable_state_rebuilder.go:156-173 @ v1.32.0.
    pub(crate) fn apply_start_build(&mut self, event: &crate::HistoryEventKind) {
        let source = event.source_version_stamp();
        if let Some(build) = event.inherited_build_id() {
            self.inherited_build_id = Some(build.clone());
            self.assign_build(build);
        } else if let Some(stamp) = source.filter(|s| s.use_versioning && !s.build_id.is_empty()) {
            self.record_build_attributes(Some(stamp), self.effective_behavior());
        }
        if let Some(source) = source {
            self.versioning_info
                .get_or_insert_default()
                .most_recent_worker_version_stamp = Some(source.clone());
        }
    }

    // A change invalidates the old worker's sticky cache. The assignment
    // and concrete build are both searchable, even before the first reply
    // (service/history/workflow/mutable_state_impl.go:3742-3751,3858-3900 @ v1.32.0).
    pub(crate) fn assign_build(&mut self, build: &BuildId) {
        if self.assigned_build_id() == Some(build) {
            return;
        }
        self.sticky = None;
        self.deployment = None;
        self.build_id = Some(build.clone());
        self.record_build_attributes(
            Some(&WorkerVersionStamp::versioned(build)),
            self.effective_behavior(),
        );
    }

    /// Record the legacy worker stamp and its visibility-index values from a
    /// successful workflow-task completion.
    ///
    /// The values are durable derived state reconstructed from the completed
    /// event. The current assignment or unversioned marker goes first.
    /// Concrete build IDs survive later assignments in observation order
    /// (`service/history/workflow/mutable_state_impl.go:3858-3900 @ v1.32.0`).
    pub fn apply_wft_worker_version(
        &mut self,
        worker_version: Option<&WorkflowTaskWorkerVersion>,
        behavior: VersioningBehavior,
    ) {
        let stamp = worker_version.and_then(|version| version.stamp.as_ref());
        self.versioning_info
            .get_or_insert_default()
            .most_recent_worker_version_stamp = stamp.cloned();
        self.record_build_attributes(stamp, behavior);
    }

    fn record_build_attributes(
        &mut self,
        stamp: Option<&WorkerVersionStamp>,
        behavior: VersioningBehavior,
    ) {
        let assigned = self.assigned_build_id().cloned();
        let info = self.versioning_info.get_or_insert_default();
        info.build_id_search_attributes
            .retain(|value| value != "unversioned" && !value.starts_with("assigned:"));
        if behavior == VersioningBehavior::Unspecified {
            if !stamp.is_some_and(|stamp| stamp.use_versioning) {
                info.build_id_search_attributes
                    .insert(0, "unversioned".to_owned());
            } else if let Some(id) = assigned {
                info.build_id_search_attributes
                    .insert(0, format!("assigned:{}", id.0));
            }
        }

        if let Some(stamp) = stamp.filter(|stamp| !stamp.build_id.is_empty()) {
            let prefix = if stamp.use_versioning {
                "versioned"
            } else {
                "unversioned"
            };
            let value = format!("{prefix}:{}", stamp.build_id);
            if !info.build_id_search_attributes.contains(&value) {
                info.build_id_search_attributes.push(value);
            }
        }
    }

    /// Return whether pending delivery needs a fresh route. Compare the
    /// effective values so an override masked by an in-flight transition
    /// leaves the transition intact (service/history/workflow/util.go:180-225
    /// and service/history/workflow/mutable_state_impl.go:5972-5974,6038-6075 @ v1.32.0).
    pub fn set_versioning_override(&mut self, override_: Option<VersioningOverride>) -> bool {
        let previous = self.effective_deployment().cloned();
        let behavior = self.effective_behavior();
        let replaced = self.versioning_override() != override_.as_ref();
        match override_ {
            Some(override_) => {
                // Only a routing target updates the name immediately
                // (service/history/workflow/mutable_state_impl.go:6027-6035 @ v1.32.0).
                if let Some(version) = override_.target() {
                    self.worker_deployment_name = Some(version.deployment_name.clone());
                }
                self.versioning_info
                    .get_or_insert_with(WorkflowVersioningInfo::default)
                    .versioning_override = Some(override_);
            }
            None => {
                if let Some(info) = self.versioning_info.as_mut() {
                    info.versioning_override = None;
                    // Clearing an override returns the workflow to the deployment
                    // last reported by a successful WFT, or to no deployment when
                    // no versioning state exists. This mirrors the same v1.32.0
                    // mutable-state transition cited above.
                    self.worker_deployment_name = info
                        .deployment_version
                        .as_ref()
                        .map(|version| version.deployment_name.clone());
                    self.compact_versioning_info();
                } else {
                    self.worker_deployment_name = None;
                }
            }
        }
        // A pin replaced by a move to the same build still loses its exact
        // start route. Otherwise that route bypasses live routing even after
        // the move clears (service/history/workflow/workflow_task_state_machine.go:1382-1390
        // and service/history/workflow/util.go:180-206 @ v1.32.0).
        //
        // An event that changes only the priority names the override again. Then nothing
        // was replaced and the pin still holds, so its start route stays.
        if replaced {
            self.release_start_route();
        }
        if self.effective_behavior() == behavior && self.effective_deployment() == previous.as_ref()
        {
            return false;
        }
        if let Some(info) = &mut self.versioning_info {
            info.version_transition = None;
        }
        self.sticky = None;
        true
    }

    fn release_start_route(&mut self) {
        // A legacy build assignment has no deployment and survives the move.
        if self.deployment.take().is_some() {
            self.build_id = None;
        }
    }

    /// Empty versioning records can survive in stored runs. Treat them like
    /// compacted records for queries, sticky queues and backlog attribution.
    pub fn has_routing_versioning_info(&self) -> bool {
        self.versioning_info
            .as_ref()
            .is_some_and(|info| !info.is_unversioned_default())
    }

    fn compact_versioning_info(&mut self) {
        // Collapse an all-default versioning_info to None so unversioned runs
        // carry no versioning state. worker_deployment_name is a standalone
        // field (v1.32.0 `executionInfo.WorkerDeploymentName`) and is NOT
        // cleared here: an unversioned worker that reported a deployment name
        // retains it even when versioning_info compacts away.
        if self
            .versioning_info
            .as_ref()
            .is_some_and(WorkflowVersioningInfo::is_unversioned_default)
        {
            self.versioning_info = None;
        }
    }
}

/// Error returned by pure per-run versioning transitions.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum VersionTransitionError {
    /// Pinned workflows cannot start deployment-version transitions.
    #[error("pinned workflow cannot start a deployment-version transition")]
    PinnedWorkflowCannotTransition,
    /// An internal caller failed to compare the poller with the effective deployment.
    #[error("start transition should receive a version different from effective version")]
    AlreadyEffective,
}

/// Authoritative record of a pending workflow task.
///
/// The kernel uses this to validate that starts, completions,
/// failures, and timeouts reference the correct task. At most
/// one `PendingWorkflowTask` exists per run at any time.
///
/// See `docs/architecture/020-kernel.md` §Pending workflow
/// task model.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingWorkflowTask {
    /// Origin of this heartbeat-only chain. Persisted in an optional state-extension
    /// section, never in the frozen positional layout. Legacy absence disables
    /// the heartbeat check until a fresh task is scheduled.
    #[serde(skip)]
    pub original_scheduled_at: Option<OffsetDateTime>,
    /// Logical task sequence assigned at schedule time.
    pub logical_seq: LogicalTaskSeq,
    /// Event ID of the `WorkflowTaskScheduled` event.
    pub scheduled_event_id: i64,
    /// Wall-clock time when the task was scheduled.
    pub scheduled_at: OffsetDateTime,
    /// Event ID of the `WorkflowTaskStarted` event, or `None`
    /// if the task has not yet been picked up by a worker.
    pub started_event_id: Option<i64>,
    /// Wall-clock time when the task was started, if it has
    /// been picked up by a worker.
    pub started_at: Option<OffsetDateTime>,
    /// Number of times this task has been started (incremented
    /// on each start, including retries after failure/timeout).
    pub attempt: u32,
    /// Schedule-to-start deadline for a STICKY dispatch (sticky raise S2);
    /// `None` for normal dispatch (normal WFTs have no schedule-to-start
    /// timer @ v1.32.0). Captured at schedule time — a sticky RESET does not
    /// disarm it (the v1.32.0 timer fires regardless; stickytq leaf 2).
    #[serde(default)]
    pub schedule_to_start_deadline: Option<OffsetDateTime>,
    /// Which task mode this pending WFT runs in. A SPECULATIVE task persists
    /// nothing at schedule/start and either drops without trace or
    /// materializes late at completion — it is attempt 1, so the transient
    /// `attempt > 1` predicate cannot classify it and an explicit bit is
    /// required (`WORKFLOW_TASK_TYPE_SPECULATIVE`,
    /// `workflow_task_state_machine.go:687-759 @ v1.32.0`; spec
    /// speculative-wft K1). `#[serde(default)]` decodes pre-existing state
    /// as Normal.
    #[serde(default)]
    pub task_type: WorkflowTaskType,
    /// Public notification decision made when this task started.
    ///
    /// This is retained until a transient/speculative task materializes so
    /// its eventual history event cannot observe a later routing decision.
    #[serde(default)]
    pub target_worker_deployment_version_changed: bool,
    /// Policy operand used by replay to reproduce notification-lineage
    /// updates without consulting mutable runtime configuration.
    #[serde(default)]
    pub target_version_changed_enabled: bool,
    /// Replay operand for a start that may materialize after a restart.
    /// Stored outside the frozen pending-task layout with the lineage.
    #[serde(skip)]
    pub target_revision_number: i64,
    /// Modern routing records the target for change notifications. An empty
    /// deployment name identifies a legacy build matched at start, which can
    /// differ from the run's assignment after a redirect. Older tasks with
    /// `None` compare against the empty build ID, just like an unversioned
    /// start (service/history/api/respondworkflowtaskcompleted/api.go:231-242 @ v1.32.0).
    #[serde(default)]
    pub target_deployment_version: Option<WorkerDeploymentVersionRef>,
    /// Continue-as-new Advice recorded when this task last started and
    /// cleared at schedule, so a transient or speculative task materializes
    /// the values decided at its start rather than a later threshold
    /// (`WorkflowExecutionInfo.workflow_task_suggest_continue_as_new{,_reasons}`,
    /// `workflow_task_history_size_bytes`,
    /// `proto/internal/temporal/server/api/persistence/v1/executions.proto:91-94 @ v1.32.0`).
    #[serde(default)]
    pub advice: RecordedAdvice,
}

impl PendingWorkflowTask {
    /// A synthesized start exposes only the versioned legacy build that
    /// took the task (service/history/workflow/workflow_task_state_machine.go:1254-1277 @ v1.32.0).
    pub fn transient_worker_version(&self) -> Option<WorkerVersionStamp> {
        let version = self.target_deployment_version.as_ref()?;
        (version.deployment_name.is_empty() && !version.build_id.is_empty()).then(|| {
            WorkerVersionStamp {
                build_id: version.build_id.clone(),
                use_versioning: true,
            }
        })
    }

    /// A retained schedule can outlive its start. A new attempt must never
    /// materialize the failed worker's build or routing decision.
    pub(crate) fn clear_start_target(&mut self) {
        self.target_worker_deployment_version_changed = false;
        self.target_version_changed_enabled = false;
        self.target_revision_number = 0;
        self.target_deployment_version = None;
    }
}

/// The continue-as-new Advice recorded on a `WorkflowTaskStarted` event: the
/// History Size the run was measured at, the flag, and the reasons behind it.
///
/// The three values travel together from the pending task to late
/// materialization, virtual-task synthesis, and rebuild; they are never
/// recomputed after the start that recorded them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedAdvice {
    /// Persisted History Size supplied with the start command; `0` for a
    /// sync-matched first task.
    pub history_size_bytes: i64,
    /// `true` iff `suggest_continue_as_new_reasons` is non-empty.
    pub suggest_continue_as_new: bool,
    /// Reasons in enum order.
    pub suggest_continue_as_new_reasons: Vec<crate::event::SuggestContinueAsNewReason>,
}

/// Task mode for a pending workflow task (spec speculative-wft K1).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkflowTaskType {
    /// Ordinary durable task: `WorkflowTaskScheduled`/`Started` persist as
    /// they happen (attempt-1) or virtually (transient attempt>1).
    #[default]
    Normal,
    /// Update-carrying task that persists NOTHING until completion decides
    /// drop (rejection-only) or late materialization
    /// (`WORKFLOW_TASK_TYPE_SPECULATIVE` @ v1.32.0).
    Speculative,
}

/// A field's position in a stored layout, kept after its data has moved elsewhere.
///
/// Kernel state is stored with postcard, which is positional, so removing a field
/// would shift every field after it. A retired field keeps the position and holds no
/// data, so no code can put the moved data back by mistake. It writes
/// `T::default()`. It reads a `T` in full, so the fields after it decode from the
/// right offset, and drops it. So a value that an earlier release wrote, with data
/// in the position, still decodes, and its next write stores the default
/// (`activity-inputs-from-history`).
///
/// Every retired field equals every other.
pub struct RetiredField<T>(PhantomData<fn() -> T>);

impl<T> Default for RetiredField<T> {
    fn default() -> Self {
        Self(PhantomData)
    }
}

impl<T> Clone for RetiredField<T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<T> Copy for RetiredField<T> {}

impl<T> PartialEq for RetiredField<T> {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl<T> Eq for RetiredField<T> {}

impl<T> std::fmt::Debug for RetiredField<T> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("RetiredField")
    }
}

impl<T: Default + Serialize> Serialize for RetiredField<T> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        T::default().serialize(serializer)
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for RetiredField<T> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        T::deserialize(deserializer).map(|_dropped| Self::default())
    }
}

/// Legacy assignment is independent of the deployment that last started the
/// activity. The workflow arm remains attached across redirects
/// (service/history/workflow/mutable_state_impl.go:4455-4472 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityBuildAssignment {
    /// The activity follows the workflow's assigned build.
    Workflow,
    /// Last versioned legacy worker to start this independent activity.
    Independent(BuildId),
}

/// Where matching still holds an attempt after the run's legacy build moved.
///
/// v1.32.0 leaves a spooled task in the backlog it was offered on and
/// re-resolves it from there: a build directive from that build's backlog,
/// a nil directive from the unversioned backlog
/// (service/history/worker_versioning_util.go:227-236 and
/// service/matching/task_queue_partition_manager.go:889-950,952-973 @ v1.32.0).
/// Unversioned is an explicit variant because an empty build is not a
/// build: it would read as the compatible flag of a positional build.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OfferedBuild {
    /// The attempt was offered to unversioned workers, before the run had
    /// any legacy build.
    Unversioned,
    /// The attempt was offered on this legacy build.
    Build(BuildId),
}

/// A pending activity's build assignment, worker history and offered build.
///
/// Storage keeps `assignment`, `deployment_seen` and `offered_build`
/// beside the run's positional state because history and routing depend on
/// them. `last_deployment` only feeds Describe and may be discarded. The
/// assignment survives retries. The offered build belongs to one attempt.
/// A run that never opts in leaves all four empty.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityVersioning {
    /// A start without a deployment retains the last named version.
    pub last_deployment: Option<WorkerDeploymentVersionRef>,
    /// Absent for deployment-only workers without a prior legacy assignment.
    pub assignment: Option<ActivityBuildAssignment>,
    /// Whether `last_deployment` was ever set. A deployment start leaves a
    /// transient start without a fallback stamp even when the deployment
    /// name and build for Describe are no longer available.
    #[serde(skip)]
    pub deployment_seen: bool,
    /// Where the current attempt was offered, recorded only when the run's
    /// legacy build moved while the attempt was in matching. `None` means
    /// the attempt resolves from the run as it stands. Only an activity
    /// scheduled without a workflow assignment records one, and a start, a
    /// retry or a fencing control edit clears it.
    #[serde(skip)]
    pub offered_build: Option<OfferedBuild>,
}

impl ActivityVersioning {
    pub(crate) fn scheduled(use_workflow_build_id: bool, assigned: bool) -> Self {
        // Without an assignment the flag requests old compatible-version
        // routing, which exposes no workflow arm in Describe
        // (service/history/workflow/mutable_state_impl.go:4262-4272 @ v1.32.0).
        Self {
            assignment: (use_workflow_build_id && assigned)
                .then_some(ActivityBuildAssignment::Workflow),
            ..Self::default()
        }
    }

    pub(crate) fn started(
        &mut self,
        deployment: Option<WorkerDeploymentVersionRef>,
        build: Option<BuildId>,
    ) {
        // A versioned deployment supplies no legacy stamp. Missing values
        // leave earlier attempts' observations intact, even on transient starts
        // (common/worker_versioning/worker_versioning.go:546-561 and
        // service/history/workflow/mutable_state_impl.go:4379-4382,4403-4406,4455-4472 @ v1.32.0).
        // The receipt now holds the accepted queue. A retry is a new attempt
        // whose directive is resolved when it becomes due
        // (service/history/timer_queue_active_task_executor.go:591-610 @ v1.32.0).
        self.offered_build = None;
        if let Some(version) = deployment {
            self.deployment_seen = true;
            self.last_deployment = Some(version);
        } else if self.assignment != Some(ActivityBuildAssignment::Workflow)
            && let Some(build) = build.filter(|id| !id.0.is_empty())
        {
            self.assignment = Some(ActivityBuildAssignment::Independent(build));
        }
    }
}

/// Durable state for a single open activity.
///
/// Carries what a re-dispatch after a pause, an unpause or a retry needs, except
/// the activity's input and header: those live only in its ActivityTaskScheduled
/// event, which a start reads. The `stamp` field is a monotonic invalidation
/// counter used to detect stale deliveries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityState {
    /// User-assigned activity identifier.
    pub activity_id: String,
    /// Activity type name (maps to an SDK handler).
    pub activity_type: String,
    /// Event ID of the `ActivityTaskScheduled` event.
    pub schedule_event_id: i64,
    /// Task queue where the activity is dispatched.
    pub task_queue: TaskQueueName,
    /// Optional deployment override for this activity.
    pub deployment: Option<DeploymentId>,
    /// Build override. Without a deployment, an explicitly empty ID means
    /// follow the workflow at dispatch and absence means independent routing.
    /// Only [`WorkflowState::activity_dispatch_queue`] resolves the empty ID.
    pub build_id: Option<BuildId>,
    /// The position of the input, which lives only in the ActivityTaskScheduled
    /// event. v1.32.0's activity info likewise holds no input or header, and keeps
    /// the id of the batch that holds the event to read them from
    /// (`proto/internal/temporal/server/api/persistence/v1/executions.proto:586-588 @ v1.32.0`).
    pub retired_input: RetiredField<Payloads>,
    /// The position of the header, which lives only in the ActivityTaskScheduled
    /// event, as the input does.
    pub retired_header: RetiredField<Option<Headers>>,
    /// Current attempt number (1-based, incremented on retry).
    pub attempt: u32,
    /// Retry policy for this activity.
    pub retry_policy: Option<RetryPolicy>,
    /// Maximum time from schedule to completion.
    pub schedule_to_close_timeout: Option<Duration>,
    /// Maximum time from schedule to worker pickup.
    pub schedule_to_start_timeout: Option<Duration>,
    /// Maximum time from worker pickup to completion.
    pub start_to_close_timeout: Option<Duration>,
    /// Maximum time between heartbeats.
    pub heartbeat_timeout: Option<Duration>,
    /// A workflow reset moves the schedule-to-close timer anchor to the fork.
    pub scheduled_at: OffsetDateTime,
    /// The outer option stays empty while the schedule still determines the
    /// retry window. A saved inner `None` prevents an edit from creating a
    /// deadline. The run extension stores both cases outside the positional layout.
    #[serde(skip)]
    pub kept_retry_expiration: Option<Option<OffsetDateTime>>,
    /// When the currently pending attempt was scheduled.
    ///
    /// Temporal returns this separately from the original schedule time on
    /// activity poll. Keeping it beside the durable activity info lets retries
    /// resume after restart without trusting the transient dispatch queue.
    #[serde(default)]
    pub current_attempt_scheduled_at: Option<OffsetDateTime>,
    /// When the activity was started by a worker, if it
    /// has started.
    pub started_at: Option<OffsetDateTime>,
    /// Event ID of the `ActivityTaskStarted` event, if the activity has
    /// started. Retry-policy activities use
    /// `TRANSIENT_ACTIVITY_STARTED_EVENT_ID` until terminal resolution
    /// materializes that event; an event buffered behind a running workflow
    /// task uses `BUFFERED_EVENT_ID`.
    pub started_event_id: Option<i64>,
    /// Failure from the previous attempt, surfaced on the next
    /// `ActivityTaskStarted` event when the activity retries.
    pub last_failure: Option<Payload>,
    /// Identity of the worker that started the current attempt
    /// (`ai.StartedIdentity` @ v1.32.0; kernel raise K3). NOT cleared on
    /// retry — `UpdateActivityInfoForRetries` copies it into
    /// `retry_last_worker_identity` and leaves it in place
    /// (`workflow/activity.go:59-90 @ v1.32.0`); the next start overwrites.
    #[serde(default)]
    pub started_identity: Option<WorkerIdentity>,
    /// Identity bookkeeping for Describe's `LastWorkerIdentity` fallback
    /// (`ai.RetryLastWorkerIdentity` @ v1.32.0; kernel raise K3): written by
    /// heartbeats carrying a non-empty identity
    /// (`recordactivitytaskheartbeat/api.go:79-81`) and by retries from the
    /// failing attempt's `started_identity`.
    #[serde(default)]
    pub retry_last_worker_identity: Option<WorkerIdentity>,
    /// Stored beside the run to preserve the shared activity layout.
    /// Only the deployment identity for Describe can be discarded.
    #[serde(skip)]
    pub worker_versioning: ActivityVersioning,
    /// Latest worker heartbeat progress for this activity.
    ///
    /// Temporal stores this on mutable activity info and returns it on the next
    /// activity task start (`mutable_state_impl.go:2101`,
    /// `recordactivitytaskstarted/api.go:288 @ v1.32.0`). Keeping it on
    /// `ActivityState` makes heartbeat progress part of the durable run state
    /// rather than volatile timeout tracking.
    #[serde(default)]
    pub heartbeat_details: Option<Payloads>,
    /// A workflow requested cancellation of this (started) activity; the
    /// worker learns via its next heartbeat response and resolves
    /// cooperatively (`ai.CancelRequested` @ v1.32.0; kernel raise K4). This
    /// durable bit is the authority — the in-memory tracking flag is only a
    /// delivery aid.
    #[serde(default)]
    pub cancel_requested: bool,
    /// Pause metadata when the activity is individually
    /// paused.
    pub pause_info: Option<ActivityPauseInfo>,
    /// Only the current pause owns this id. Storage keeps nonempty ids in
    /// the run extension so positional activity records remain readable.
    #[serde(skip)]
    pub pause_request_id: String,
    /// Fences stale deliveries across starts, retries and control changes.
    /// A nonzero stamp alone says nothing about edits to the schedule.
    pub stamp: u64,
    /// Whether an explicit activity reset applies to the currently running
    /// incarnation. Heartbeat responses project this independently from
    /// cancellation and pause until retry preparation consumes it
    /// (`ActivityReset`, `service/history/workflow/activity.go @ v1.32.0`).
    #[serde(default)]
    pub activity_reset: bool,
    /// Deferred instruction to clear heartbeat details when retry preparation
    /// creates the next incarnation. A reset must not erase progress that the
    /// still-running worker may continue to heartbeat before it completes or
    /// fails (`ResetHeartbeats`, `service/history/workflow/activity.go @
    /// v1.32.0`).
    #[serde(default)]
    pub reset_heartbeats: bool,
    /// Raw activity-level Priority override from the schedule command.
    ///
    /// Effective dispatch Priority is derived field by field against the
    /// workflow Priority. Keeping the raw value matches `ActivityInfo.Priority`
    /// and preserves restore-original behavior
    /// (`service/history/api/updateactivityoptions/api.go @ v1.32.0`).
    #[serde(default)]
    pub priority: Option<Priority>,
    /// When a worker most recently reported failure, recorded by the runtime's
    /// retry commit. Timeouts retain this value, including absence before any
    /// worker failure (`service/history/api/respondactivitytaskfailed/api.go:104`,
    /// `service/history/workflow/mutable_state_impl.go:6860-6865`,
    /// `service/history/timer_queue_active_task_executor.go:307 @ v1.32.0`).
    ///
    /// Together with `current_attempt_scheduled_at` this makes the attempt's
    /// `BackoffInterval` rule value derivable from durable state alone —
    /// `ScheduledTime - LastAttemptCompleteTime`, with the Unix epoch for an
    /// absent completion time. The first attempt never matches that predicate
    /// (`service/history/workflow/matcher/activity_evaluator.go:245-253 @ v1.32.0`).
    ///
    /// Positional-postcard note: `state_data` rows written before this field
    /// do NOT decode — postcard cannot default missing trailing data (see the
    /// documented-failure tests below). Tokeira is pre-baseline, so a fresh
    /// database is the stated requirement; `#[serde(default)]` covers the
    /// self-describing formats only.
    #[serde(default)]
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    /// When this activity's progress was last recorded
    /// (`LastHeartbeatUpdateTime` @ v1.32.0). The runtime sets it on every
    /// heartbeat and on a failure that carries heartbeat details
    /// (`UpdateActivityProgress`, mutable_state_impl.go:2101-2111); a
    /// heartbeat reset clears it together with `heartbeat_details`
    /// (activity.go:79-83, 360-364, 404-407). Retries and attempt starts keep
    /// it. The kernel only ever clears it, so it reads no clock.
    ///
    /// Not part of the positional layout: `#[serde(skip)]` leaves every
    /// postcard encoding of `ActivityState` unchanged, and the storage codec
    /// persists the value in the state extension's heartbeat section
    /// (activity-heartbeat-time Requirement 3).
    #[serde(skip)]
    pub last_heartbeat_at: Option<OffsetDateTime>,
}

/// Metadata recorded when a workflow is paused.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PauseInfo {
    /// Wall-clock time the pause was applied.
    pub pause_time: OffsetDateTime,
    /// Identity of the caller who issued the pause.
    pub identity: String,
    /// Human-readable reason for the pause.
    pub reason: String,
    /// Request ID used for idempotent re-delivery of the
    /// pause command.
    pub request_id: String,
}

/// Metadata recorded when an individual activity is paused.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityPauseInfo {
    /// Wall-clock time the pause was applied.
    pub pause_time: OffsetDateTime,
    /// Identity of the caller who issued the pause.
    pub identity: String,
    /// Human-readable reason for the pause.
    pub reason: String,
    /// Namespace workflow rule that caused the pause, or `None` for a manual request.
    #[serde(default)]
    pub rule_id: Option<String>,
}

/// Durable identity and binding of one accepted activity start request.
///
/// This records no response payload or credentials. Control stamp changes after
/// start do not erase it; resolution, retry, replacement and reset forks do.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivityStartReceipt {
    /// Queue owner's stable request identity across transport/OCC retries.
    pub request_id: tokeira_types::Uuid,
    /// Schedule identity distinguishing activity-ID reuse.
    pub schedule_event_id: i64,
    /// Attempt originally started by this request.
    pub attempt: u32,
    /// Consumed offer stamp, before start advanced the current control stamp.
    pub offered_stamp: u64,
    /// Admitted worker identity, including the legitimate empty identity.
    pub worker_identity: WorkerIdentity,
    /// Selected target after live deployment resolution.
    pub selected_queue: tokeira_types::QueueKey,
    /// Routing revision accepted with the selected target.
    pub dispatch_revision: i64,
}

impl WorkflowState {
    /// Remove receipts whose started incarnation no longer exists. Deliberately
    /// ignore the current stamp: pause/options edits cannot invalidate the
    /// identity of a still-started attempt's original request.
    pub fn retain_activity_start_receipts(&mut self) {
        self.activity_start_receipts.retain(|id, receipt| {
            self.activities.get(id).is_some_and(|activity| {
                activity.schedule_event_id == receipt.schedule_event_id
                    && activity.attempt == receipt.attempt
                    && activity.started_event_id.is_some()
                    && activity.started_at.is_some()
            })
        });
    }
}

/// Durable state for a single open timer.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TimerState {
    /// User-assigned timer identifier.
    pub timer_id: String,
    /// Event ID of the `TimerStarted` event.
    pub started_event_id: i64,
    /// Absolute wall-clock time when the timer should fire.
    pub fire_at: OffsetDateTime,
}

/// Immutable Describe fields in wire order. No delivery identity or work
/// survives in this copy (service/history/api/describeworkflow/api.go:191-224 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildAtClose {
    /// Target named at initiation, which other rows can share.
    pub workflow_id: WorkflowId,
    /// First execution from Started. An undelivered start has no run yet.
    pub run_id: Option<RunId>,
    /// Type requested by this initiation.
    pub workflow_type: WorkflowType,
    /// Positive parent event number, unique within the list.
    pub initiated_event_id: i64,
    /// Policy effective when the parent initiated the child.
    pub parent_close_policy: ParentClosePolicy,
}

mod child_pairs {
    //! Postcard maps and sequences of pairs have the same framing. Retain
    //! the old sort order without ever collecting by workflow ID on read,
    //! which would silently discard independent starts before validation.

    use serde::{
        Deserializer, Serializer,
        de::{SeqAccess, Visitor},
        ser::SerializeSeq,
    };
    use std::{collections::BTreeMap, fmt};

    use super::{ChildWorkflowState, WorkflowId};

    type Children = BTreeMap<i64, ChildWorkflowState>;

    pub(super) fn serialize<S: Serializer>(
        children: &Children,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        let mut pairs = Vec::with_capacity(children.len());
        for (&id, child) in children {
            if id <= 0 || id != child.initiated_event_id {
                return Err(serde::ser::Error::custom("invalid child initiation key"));
            }
            pairs.push((&child.child_workflow_id, child));
        }
        pairs.sort_unstable_by_key(|(workflow, child)| (*workflow, child.initiated_event_id));
        let mut seq = serializer.serialize_seq(Some(pairs.len()))?;
        for pair in pairs {
            seq.serialize_element(&pair)?;
        }
        seq.end()
    }

    struct Pairs;

    impl<'de> Visitor<'de> for Pairs {
        type Value = Children;

        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("ordered workflow ID and child pairs")
        }

        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Children, A::Error> {
            let mut children = Children::new();
            let mut previous = None;
            while let Some((key, child)) = seq.next_element::<(WorkflowId, ChildWorkflowState)>()? {
                let id = child.initiated_event_id;
                if id <= 0
                    || key != child.child_workflow_id
                    || previous
                        .as_ref()
                        .is_some_and(|(workflow, prior)| (workflow, *prior) >= (&key, id))
                    || children.insert(id, child).is_some()
                {
                    return Err(serde::de::Error::custom("invalid or unordered child pair"));
                }
                previous = Some((key, id));
            }
            Ok(children)
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Children, D::Error> {
        deserializer.deserialize_seq(Pairs)
    }
}

/// Durable state for a single open child workflow.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChildWorkflowState {
    /// Workflow ID of the child.
    pub child_workflow_id: WorkflowId,
    /// Namespace that owns the child workflow.
    pub namespace_id: NamespaceId,
    /// Human-readable namespace name, if the edge supplied one.
    pub namespace: Option<String>,
    /// Workflow type of the child, retained for terminal events.
    pub workflow_type: WorkflowType,
    /// Header the child was started with, retained so the
    /// `ChildWorkflowExecutionStarted` event on the parent carries it
    /// (child_workflow_execution_started_event @ v1.32.0).
    #[serde(default)]
    pub header: Option<Headers>,
    /// Run ID assigned to the child, once started.
    pub child_run_id: Option<RunId>,
    /// Event ID of the initiation event in the parent's
    /// history.
    pub initiated_event_id: i64,
    /// Event ID of the `ChildWorkflowExecutionStarted` event,
    /// once the child has started.
    pub started_event_id: Option<i64>,
    /// What to do with this child when the parent closes.
    pub parent_close_policy: ParentClosePolicy,
}

/// What happens to a child workflow when its parent closes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParentClosePolicy {
    /// Forcibly terminate the child.
    Terminate,
    /// Send a cooperative cancel request to the child.
    RequestCancel,
    /// Leave the child running (detach).
    Abandon,
}

/// Tracks an in-flight signal to an external workflow.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingExternalSignal {
    /// Event ID of the initiation event (used as map key).
    pub initiated_event_id: i64,
    /// Namespace ID of the signal target.
    pub target_namespace_id: NamespaceId,
    /// Human-readable namespace name of the target, if supplied.
    pub target_namespace: Option<String>,
    /// Workflow ID of the signal target.
    pub target_workflow_id: WorkflowId,
    /// Optional run ID of the signal target.
    pub target_run_id: Option<RunId>,
    /// Name of the signal being delivered.
    pub signal_name: String,
}

/// Tracks an in-flight cancel request to an external
/// workflow.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingExternalCancel {
    /// Event ID of the initiation event (used as map key).
    pub initiated_event_id: i64,
    /// Namespace ID of the cancel target.
    pub target_namespace_id: NamespaceId,
    /// Human-readable namespace name of the target, if supplied.
    pub target_namespace: Option<String>,
    /// Workflow ID of the cancel target.
    pub target_workflow_id: WorkflowId,
    /// Optional run ID of the cancel target.
    pub target_run_id: Option<RunId>,
}

/// Tracks a workflow update that has been accepted but not
/// yet completed or rejected by the worker.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingUpdate {
    /// Caller-assigned update identifier.
    pub update_id: String,
    /// Event ID of the `WorkflowExecutionUpdateAccepted`
    /// event.
    pub accepted_event_id: i64,
    /// Name of the update handler.
    pub name: String,
}

/// Durable delivery state for a pending Nexus operation's cancellation request.
///
/// This is authoritative workflow state, not an outbound queue record. The runtime
/// performs delivery and supplies attempt outcomes/deadlines; the pure kernel only
/// advances this state and emits derived dispatch effects. The shape mirrors
/// `NexusOperationCancellationInfo` and the cancellation state machine in
/// `components/nexusoperations/statemachine.go:524-681 @ v1.32.0`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusOperationCancellation {
    /// Event ID of the `NexusOperationCancelRequested` history event.
    pub requested_event_id: i64,
    /// Time delivery first became eligible. This remains absent while cancellation
    /// waits for an operation that has not started.
    pub requested_time: Option<OffsetDateTime>,
    /// Current cancellation-delivery lifecycle state.
    pub state: NexusOperationCancellationState,
    /// Completed delivery attempts. Incremented only when an attempt reports an
    /// outcome, matching v1.32.0's `recordAttempt` ordering.
    pub attempt: u32,
    /// Completion time of the most recent delivery attempt.
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    /// Failure from the most recent failed delivery attempt.
    pub last_attempt_failure: Option<Payload>,
    /// Runtime-computed deadline for retrying a retryable failure.
    pub next_attempt_at: Option<OffsetDateTime>,
}

/// Lifecycle of a Nexus cancellation request while its parent operation remains pending.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NexusOperationCancellationState {
    /// Cancellation was requested before the operation started, so no delivery is
    /// eligible yet.
    #[default]
    Unspecified,
    /// A delivery is queued or in flight.
    Scheduled,
    /// The last delivery failed retryably and awaits its runtime-supplied deadline.
    BackingOff,
    /// The handler acknowledged the cancellation request. This does not resolve the
    /// parent operation; its completion callback still owns the terminal outcome.
    Succeeded,
    /// Delivery failed non-retryably.
    Failed,
}

mod nexus_extension {
    //! A standalone JSON round trip has no state extension. Postcard stores
    //! a zero-byte unit in the frozen layout and restores the actual value
    //! from the required versioned extension.

    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S: Serializer, T: Serialize>(
        value: &T,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if serializer.is_human_readable() {
            value.serialize(serializer)
        } else {
            serializer.serialize_unit()
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>, T: Deserialize<'de> + Default>(
        deserializer: D,
    ) -> Result<T, D::Error> {
        if deserializer.is_human_readable() {
            T::deserialize(deserializer)
        } else {
            <()>::deserialize(deserializer).map(|()| T::default())
        }
    }
}

/// Tracks a Nexus operation that has been scheduled but not
/// yet reached a terminal state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingNexusOperation {
    /// Suppress the current invocation after repeated conversion errors.
    /// Start and cancellation are eligible in disjoint phases, so they
    /// share this flag. Neither stop changes Describe or the operation timers
    /// (service/history/api/describeworkflow/api.go:748-767 and
    /// components/nexusoperations/tasks.go:50-63 @ v1.32.0).
    #[serde(default, with = "nexus_extension")]
    pub delivery_stopped: bool,
    /// Operation identifier.
    pub operation_id: String,
    /// Event ID of the `NexusOperationScheduled` event.
    pub scheduled_event_id: i64,
    /// Nexus endpoint name.
    pub endpoint: String,
    /// Nexus service name.
    pub service: String,
    /// Nexus operation name.
    pub operation: String,
    /// Maximum time from schedule to completion.
    pub schedule_to_close_timeout: Option<Duration>,
    /// Bounds waiting for a start while the operation is scheduled
    /// (components/nexusoperations/statemachine.go:150-154 @ v1.32.0).
    pub schedule_to_start_timeout: Option<Duration>,
    /// Async acceptance anchors this deadline
    /// (components/nexusoperations/statemachine.go:161-169 @ v1.32.0).
    pub start_to_close_timeout: Option<Duration>,
    /// When the operation was scheduled.
    pub scheduled_at: OffsetDateTime,
    /// Whether the operation has transitioned to async-started.
    pub started: bool,
    /// When the operation transitioned to started, anchoring the
    /// start-to-close deadline. `None` until `started` flips true. This is the
    /// authority the timeout scanner reads to fire start-to-close even across a
    /// shard takeover (the derived tracking index is rebuilt from this state).
    pub started_at: Option<OffsetDateTime>,
    /// Completed starts, including the attempt that accepted an async operation.
    /// Retry failures have no history event, so only hot state knows the full count.
    #[serde(default)]
    pub attempt: u32,
    /// Completion of the latest start attempt, retained across redispatch.
    #[serde(default, with = "nexus_extension")]
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    /// Describe pairs the direct failure with its completion time even while
    /// the next start is in flight. A new failed attempt replaces it and
    /// async acceptance clears it (components/nexusoperations/statemachine.go:91-95,259-288,364-368
    /// and service/history/api/describeworkflow/api.go:759-765 @ v1.32.0).
    #[serde(default)]
    pub last_attempt_failure: Option<Payload>,
    /// When a backing-off operation is next eligible for re-dispatch. `Some` iff the
    /// op is `BACKING_OFF`; set by the retryable-failure transition from a
    /// runtime-computed backoff (the kernel stays free of backoff math/config, like
    /// the `CompletionCallback` path). The Nexus-op retry scanner re-fires only once
    /// `now >= next_attempt_at`; the schedule-to-close timeout scanner dominates.
    #[serde(default)]
    pub next_attempt_at: Option<OffsetDateTime>,
    /// The cancellation path reads this projection without history, so it
    /// needs the handler's token here once an async start is accepted
    /// (components/nexusoperations/statemachine.go:364-376 @ v1.32.0).
    #[serde(default)]
    pub operation_token: String,
    /// The StartOperation input, retained so a backing-off operation can be
    /// re-dispatched without re-reading history: the retry transition reconstructs
    /// the `ScheduleNexusOperation` dispatch op from this projection (the runtime
    /// retry scanner works off committed state, which carries no events). Populated
    /// at schedule and rebuilt from the `NexusOperationScheduled` event on replay.
    #[serde(default)]
    pub input: Payloads,
    /// Cancellation-delivery lifecycle, present after the workflow requests
    /// cancellation and retained until the parent operation resolves.
    #[serde(default)]
    pub cancellation: Option<NexusOperationCancellation>,
}

pub(crate) mod versioning_with_revisions {
    //! Start and continue-as-new events must carry the same decline across
    //! recovery. Commands and events include the revisions directly. The
    //! positional hot state and the frozen events of a stored batch share the
    //! revisionless type, and storage keeps the revisions beside them.

    use super::{VersionTarget, WorkflowVersioningInfo};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    /// Preserve absent wrappers, so that an event without versioning
    /// information doesn't come back with revisions of zero.
    pub(crate) fn serialize<S: Serializer>(
        value: &Option<WorkflowVersioningInfo>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        // Named targets can round-trip through positional history. Commands
        // and events have no workflow-state section 12 for the unversioned case.
        if value
            .as_ref()
            .is_some_and(|info| info.version_transition == Some(VersionTarget::Unversioned))
        {
            return Err(serde::ser::Error::custom(
                "an inherited move to unversioned would be lost",
            ));
        }
        value
            .as_ref()
            .map(|info| (info, info.last_notified_revision, info.declined_revision))
            .serialize(serializer)
    }

    /// Only the revised form reaches this reader. Frozen events use the
    /// positional type directly and leave both revisions at zero.
    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<WorkflowVersioningInfo>, D::Error> {
        let value = Option::<(WorkflowVersioningInfo, i64, i64)>::deserialize(deserializer)?;
        Ok(value.map(|(mut info, notified, declined)| {
            info.last_notified_revision = notified;
            info.declined_revision = declined;
            info
        }))
    }
}

/// Stored form of `WorkflowExecutionVersioningInfo` for one run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowVersioningInfo {
    /// SDK-declared behavior from the most recent completed workflow task.
    pub behavior: VersioningBehavior,
    /// Deployment version that completed the most recent workflow task.
    pub deployment_version: Option<WorkerDeploymentVersionRef>,
    /// Execution-scoped override with precedence over behavior.
    pub versioning_override: Option<VersioningOverride>,
    /// A present target can itself be unversioned. The positional snapshot
    /// holds only named targets. Storage restores the other case from section 12.
    #[serde(with = "transition_version")]
    pub version_transition: Option<VersionTarget>,
    /// Dispatch revision of the current directive. Moving to the default
    /// queue can reset it to zero (service/matching/task_queue_partition_manager.go:2139,2215,2263-2267 @ v1.32.0).
    pub revision_number: i64,
    /// Continue-as-new behavior for the first task of this run and retries.
    pub continue_as_new_initial_versioning_behavior: ContinueAsNewVersioningBehavior,
    /// Ordered values projected into the system-managed `BuildIds` search
    /// attribute. These are per-run and therefore do not leak across
    /// continue-as-new boundaries.
    #[serde(default)]
    pub build_id_search_attributes: Vec<String>,
    /// Source stamp until a workflow task completes, then that completion’s stamp.
    #[serde(default)]
    pub most_recent_worker_version_stamp: Option<WorkerVersionStamp>,
    /// Target most recently offered to a pinned execution through a WFT-start
    /// notification. Outer absence, unversioned, and concrete targets remain
    /// distinct because Continue-as-New observes all three states.
    #[serde(default)]
    pub last_notified_target_version: Option<VersionTarget>,
    /// Target the current Continue-as-New chain has already declined.
    #[serde(default)]
    pub declined_target_version_upgrade: Option<VersionTarget>,
    /// Matching revision of the last notification, independent of the
    /// dispatch fence. Storage keeps both revisions in the state extension.
    #[serde(skip)]
    pub last_notified_revision: i64,
    /// Revision inherited with the decline. Zero includes legacy declines.
    #[serde(skip)]
    pub declined_revision: i64,
}

impl WorkflowVersioningInfo {
    fn clear_target_observations(&mut self) {
        self.last_notified_target_version = None;
        self.last_notified_revision = 0;
        self.declined_target_version_upgrade = None;
        self.declined_revision = 0;
    }

    /// Whether this value carries routing-facing execution versioning data.
    ///
    /// Legacy BuildIds bookkeeping alone must not manufacture a non-empty
    /// `WorkflowExecutionInfo.versioning_info` for an unversioned run.
    pub fn has_execution_versioning_info(&self) -> bool {
        self.behavior != VersioningBehavior::Unspecified
            || self.deployment_version.is_some()
            || self.versioning_override.is_some()
            || self.version_transition.is_some()
            || self.revision_number != 0
            || self.continue_as_new_initial_versioning_behavior
                != ContinueAsNewVersioningBehavior::Unspecified
    }

    fn is_unversioned_default(&self) -> bool {
        !self.has_execution_versioning_info()
            && self.build_id_search_attributes.is_empty()
            && self.most_recent_worker_version_stamp.is_none()
            && self.last_notified_target_version.is_none()
            && self.declined_target_version_upgrade.is_none()
    }
}

/// Worker Deployment Version reference carried by per-run versioning state.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WorkerDeploymentVersionRef {
    /// Worker Deployment name.
    pub deployment_name: String,
    /// Build identifier within the deployment.
    pub build_id: String,
}

mod transition_version {
    //! Keep the frozen optional version in positional state and history.
    //! A pending move belongs to the run and never passes to a successor.
    use super::{VersionTarget, WorkerDeploymentVersionRef};
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub(super) fn serialize<S: Serializer>(
        target: &Option<VersionTarget>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        target
            .as_ref()
            .and_then(VersionTarget::deployment)
            .serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<VersionTarget>, D::Error> {
        Ok(
            Option::<WorkerDeploymentVersionRef>::deserialize(deserializer)?
                .map(VersionTarget::Deployment),
        )
    }
}

/// Version target retained by transitions and per-run notification lineage.
///
/// `Option<VersionTarget>` is intentionally two-layered: `None` means no
/// observation exists, while `Some(Unversioned)` preserves a present Temporal
/// wrapper whose deployment Version is absent.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum VersionTarget {
    /// The task queue currently routes to unversioned workers.
    Unversioned,
    /// The task queue currently routes to this concrete Deployment Version.
    Deployment(WorkerDeploymentVersionRef),
}

impl VersionTarget {
    /// The effective deployment of a present target. An unversioned target
    /// masks the previous deployment even though it has no version of its own.
    pub fn deployment(&self) -> Option<&WorkerDeploymentVersionRef> {
        match self {
            Self::Deployment(version) => Some(version),
            Self::Unversioned => None,
        }
    }

    /// Convert a runtime-resolved routing target into its durable lineage form.
    pub fn from_deployment(version: Option<WorkerDeploymentVersionRef>) -> Self {
        version.map_or(Self::Unversioned, Self::Deployment)
    }
}

/// Workflow versioning behavior stored for a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum VersioningBehavior {
    /// Unversioned legacy execution.
    #[default]
    Unspecified,
    /// Execution is pinned to its deployment version.
    Pinned,
    /// Execution automatically moves to the current target version.
    AutoUpgrade,
}

/// Continue-as-new initial versioning behavior stored for a run.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContinueAsNewVersioningBehavior {
    /// No explicit continue-as-new behavior was supplied.
    #[default]
    Unspecified,
    /// Start the new run with auto-upgrade behavior.
    AutoUpgrade,
    /// Start the new run using the ramping version.
    UseRampingVersion,
    /// Unknown proto3 numeric value retained for wire-compatible round-trip.
    ///
    /// v1.32.0 treats every non-zero value except `USE_RAMPING_VERSION` as the
    /// non-ramping AutoUpgrade successor path rather than rejecting it
    /// (`service/history/workflow/mutable_state_impl.go @ v1.32.0`).
    Unknown(i32),
}

/// Execution-scoped worker versioning override configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VersioningOverride {
    /// Pin the execution to a specific Worker Deployment Version.
    Pinned { version: WorkerDeploymentVersionRef },
    /// Force the execution into auto-upgrade behavior.
    AutoUpgrade,
    // Postcard stores variant indices in history and state. Append only.
    /// Route to this version until a task completes there.
    OneTime {
        /// Both deployment name and build ID must match.
        target: WorkerDeploymentVersionRef,
    },
    /// Preserve a nonzero, unknown pinned behavior without routing to its version.
    PinnedUnrecognised {
        /// Checked against the queue even though the override has no target.
        version: WorkerDeploymentVersionRef,
        /// Raw enum value retained for history and describe.
        behavior: i32,
    },
}

impl VersioningOverride {
    /// Explicit routing and inheritance target. Unknown pin behaviors have
    /// none (common/worker_versioning/worker_versioning.go:654-689 @ v1.32.0).
    pub fn target(&self) -> Option<&WorkerDeploymentVersionRef> {
        match self {
            Self::Pinned { version } | Self::OneTime { target: version } => Some(version),
            Self::PinnedUnrecognised { .. } | Self::AutoUpgrade => None,
        }
    }

    /// Version to check when the wire form requires membership. A pin's
    /// behavior does not affect validation (common/worker_versioning/worker_versioning.go:821-839 @ v1.32.0).
    pub fn membership_version(&self) -> Option<&WorkerDeploymentVersionRef> {
        match self {
            Self::PinnedUnrecognised { version, .. } => Some(version),
            _ => self.target(),
        }
    }
}

/// SDK-authored summary/details metadata retained with the run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserMetadata {
    /// Short UI-facing summary payload.
    #[serde(default)]
    pub summary: Option<Payload>,
    /// Longer UI-facing details payload.
    #[serde(default)]
    pub details: Option<Payload>,
}

/// Link metadata attached to a workflow start or signal event.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Link {
    /// Reference to another workflow event.
    WorkflowEvent {
        namespace: String,
        workflow_id: String,
        run_id: String,
        reference: Option<LinkWorkflowEventReference>,
    },
    /// Reference to a batch job.
    BatchJob { job_id: String },
    /// Reference to an activity.
    Activity {
        namespace: String,
        activity_id: String,
        run_id: String,
    },
    /// Reference to a standalone Nexus operation.
    NexusOperation {
        namespace: String,
        operation_id: String,
        run_id: String,
    },
}

/// Optional discriminator for workflow-event links.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinkWorkflowEventReference {
    /// Direct reference to a history event ID and type.
    Event { event_id: i64, event_type: i32 },
    /// Indirect reference through the request ID that authored an event.
    RequestId { request_id: String, event_type: i32 },
}

/// Completion callback configuration attached at workflow start.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionCallback {
    /// Callback target and request headers.
    pub spec: CallbackSpec,
    /// Links associated with the callback itself.
    #[serde(default)]
    pub links: Vec<Link>,
    /// Event that triggers callback dispatch.
    #[serde(default)]
    pub trigger: CallbackTrigger,
    /// Time the callback was registered on the workflow.
    #[serde(default)]
    pub registration_time: Option<OffsetDateTime>,
    /// Durable callback lifecycle state.
    #[serde(default)]
    pub state: CallbackState,
    /// Number of dispatch attempts already made.
    #[serde(default)]
    pub attempt: u32,
    /// Last failure payload observed while dispatching this callback.
    #[serde(default)]
    pub last_attempt_failure: Option<Payload>,
    /// When a `BackingOff` callback is next eligible for a delivery retry.
    ///
    /// Set by `CompletionCallbackAttempted` on a retryable failure (the runtime
    /// computes it from the configured backoff policy and the attempt count, so the
    /// kernel stays free of backoff math and config). `None` for any non-backing-off
    /// state. The runtime's completion-callback scanner re-fires a `BackingOff`
    /// callback only once `now >= next_attempt_at`.
    #[serde(default)]
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Wall-clock completion time of the latest delivery attempt.
    ///
    /// Every success or failure records this timestamp so
    /// `DescribeWorkflowExecution.CallbackInfo.last_attempt_complete_time`
    /// reflects the callback executor's latest observation
    /// (`components/callbacks/statemachine.go @ v1.32.0`). This trailing field
    /// preserves the prefix layout of callback state serialized before Tier 5.32.
    #[serde(default)]
    pub last_attempt_complete_time: Option<OffsetDateTime>,
}

/// Public callback target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallbackSpec {
    /// Nexus callback URL with caller-supplied headers.
    Nexus {
        url: String,
        #[serde(default)]
        header: BTreeMap<String, String>,
    },
}

/// Callback trigger condition.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallbackTrigger {
    /// Dispatch when the workflow reaches any terminal state.
    #[default]
    WorkflowClosed,
}

/// Durable callback lifecycle state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallbackState {
    /// Callback is registered and waiting for the trigger.
    #[default]
    Standby,
    /// Callback has been queued or is currently executing.
    Scheduled,
    /// Callback failed with a retryable error and is backing off.
    BackingOff,
    /// Callback failed permanently.
    Failed,
    /// Callback completed successfully.
    Succeeded,
    /// Callback is blocked by server-side admission.
    Blocked,
}

/// Workflow priority metadata.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Priority {
    /// Lower values are higher priority; zero means server default.
    pub priority_key: i32,
    /// Fairness key used by matching when queues are backed up.
    pub fairness_key: String,
    /// Relative fairness weight for `fairness_key`. A client can send one that is not a
    /// number.
    pub fairness_weight: f32,
}

/// Two weights that are not a number are equal, as in the `proto.Equal` with which
/// v1.32.0 compares options (service/history/api/updateworkflowoptions/api.go:158 @
/// v1.32.0). A derived comparison would find such a priority unequal to itself. A
/// search of the store takes a task only if its row equals the one that its run gives,
/// so it would pass over a task with that weight every time.
impl PartialEq for Priority {
    fn eq(&self, other: &Self) -> bool {
        // Named one by one, so that a new field can't be left out.
        let Self {
            priority_key,
            fairness_key,
            fairness_weight,
        } = self;
        *priority_key == other.priority_key
            && *fairness_key == other.fairness_key
            && (*fairness_weight == other.fairness_weight
                || fairness_weight.is_nan() && other.fairness_weight.is_nan())
    }
}

impl Priority {
    /// Validate the supplied fields before inheritance. Zero selects a
    /// default, and the fairness key limit counts UTF-8 bytes
    /// (common/priorities/priority_util.go:10-18,37-62 @ v1.32.0).
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.priority_key < 0 {
            return Err("priority key can't be negative");
        }
        if self.fairness_key.len() > 64 {
            return Err("fairness key length exceeds limit");
        }
        if self.fairness_weight < 0.0 {
            return Err("must be greater than zero");
        }
        Ok(())
    }
}

/// Merge a raw task override with inherited workflow Priority field by field.
///
/// Temporal treats zero/empty fields as unspecified during inheritance
/// (`common/priorities/priority_util.go @ v1.32.0`). Band clipping and
/// task-queue weight overrides are delivery policy and intentionally remain
/// outside the kernel.
#[must_use]
pub fn merge_priority(base: Option<&Priority>, override_: Option<&Priority>) -> Option<Priority> {
    if base.is_none() && override_.is_none() {
        return None;
    }
    let base = base.cloned().unwrap_or(Priority {
        priority_key: 0,
        fairness_key: String::new(),
        fairness_weight: 0.0,
    });
    let override_ = override_.cloned().unwrap_or(Priority {
        priority_key: 0,
        fairness_key: String::new(),
        fairness_weight: 0.0,
    });
    Some(Priority {
        priority_key: if override_.priority_key == 0 {
            base.priority_key
        } else {
            override_.priority_key
        },
        fairness_key: if override_.fairness_key.is_empty() {
            base.fairness_key
        } else {
            override_.fairness_key
        },
        fairness_weight: if override_.fairness_weight == 0.0 {
            base.fairness_weight
        } else {
            override_.fairness_weight
        },
    })
}

/// Options to apply when a start targets an existing running workflow.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OnConflictOptions {
    /// Attach the start request ID to the running workflow.
    pub attach_request_id: bool,
    /// Attach supplied completion callbacks to the running workflow.
    pub attach_completion_callbacks: bool,
    /// Attach supplied links to the options-updated event.
    pub attach_links: bool,
}

/// Either the run does not yet exist or it already has durable state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum LoadedRun {
    /// The run does not yet exist in durable storage. Only
    /// the `Start` command accepts this variant.
    Absent,
    /// The run exists and carries its current durable state.
    Existing(WorkflowState),
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{BTreeMap, HashSet};

    use serde::Serialize;
    use serde_json::Value;
    use tokeira_types::WorkerIdentity;

    use super::*;

    fn now() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp")
    }

    fn version(deployment_name: &str, build_id: &str) -> WorkerDeploymentVersionRef {
        WorkerDeploymentVersionRef {
            deployment_name: deployment_name.into(),
            build_id: build_id.into(),
        }
    }

    pub(crate) fn open_state() -> WorkflowState {
        WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key: RunKey::new(),
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId("workflow".into()),
            run_id: RunId::new(),
            workflow_type: WorkflowType("workflow-type".into()),
            task_queue: TaskQueueName("workflow-task-queue".into()),
            deployment: None,
            build_id: None,
            versioning_info: None,
            worker_deployment_name: None,
            status: ExecutionStatus::Running,
            transition_seq: TransitionSeq(1),
            last_event_id: 1,
            external_payload_count: 0,
            external_payload_size_bytes: 0,
            next_workflow_task_seq: LogicalTaskSeq(1),
            pending_workflow_task: None,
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
            memo: Memo(BTreeMap::new()),
            search_attributes: SearchAttributes(BTreeMap::new()),
            workflow_execution_timeout: Some(Duration::minutes(10)),
            workflow_run_timeout: Some(Duration::minutes(5)),
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            attempt: 1,
            first_execution_run_id: Some(RunId::new()),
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
            activities: BTreeMap::new(),
            timers: BTreeMap::new(),
            children: BTreeMap::new(),
            closed_children_for_describe: None,
            pending_external_signals: BTreeMap::new(),
            pending_external_cancels: BTreeMap::new(),
            pending_updates: BTreeMap::new(),
            admitted_updates: HashSet::new(),
            history_admitted_updates: BTreeSet::new(),
            held_update_callbacks: Default::default(),
            completed_updates: BTreeSet::new(),
            pending_nexus_operations: BTreeMap::new(),
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            workflow_start_delay: None,
            priority: None,
            started_at: now(),
            first_run_started_at: Some(now()),
            closed_at: None,
            close_result: None,
            close_failure: None,
            request_id_infos: std::collections::BTreeMap::new(),
            buffered_events: Vec::new(),
            auto_reset_points: Vec::new(),
        }
    }

    #[test]
    fn stale_match_cannot_clear_a_notification_and_a_fresh_match_can() {
        let mut state = open_state();
        let pin = version("d", "pin");
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(pin.clone()),
            ..Default::default()
        });
        assert!(!state.apply_target_version_observation(true, None, -1));
        assert!(state.apply_target_version_observation(true, None, 0));
        assert!(state.apply_target_version_observation(true, Some(version("d", "new")), 7));
        let notified = state.versioning_info.clone();
        assert!(state.apply_target_version_observation(true, Some(pin.clone()), 6));
        assert!(state.apply_target_version_observation(true, None, 5));
        assert_eq!(state.versioning_info, notified);
        assert!(state.apply_target_version_observation(true, None, 7));
        assert_eq!(
            state
                .versioning_info
                .as_ref()
                .unwrap()
                .last_notified_target_version,
            Some(VersionTarget::Unversioned)
        );
        assert!(!state.apply_target_version_observation(true, Some(pin), 7));
        let info = state.versioning_info.unwrap();
        assert_eq!(info.last_notified_target_version, None);
        assert_eq!(info.last_notified_revision, 0);
    }

    #[test]
    fn legacy_assignment_clears_sticky_only_on_change_and_replaces_the_search_marker() {
        let mut state = open_state();
        state.assign_build(&BuildId("old".into()));
        state.sticky = Some(StickyAffinity {
            worker_identity: WorkerIdentity("worker".into()),
            sticky_queue: TaskQueueName("sticky".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        state.assign_build(&BuildId("old".into()));
        assert!(state.sticky.is_some());
        state.assign_build(&BuildId("new".into()));
        assert!(state.sticky.is_none());
        let info = state.versioning_info.unwrap();
        assert_eq!(
            info.build_id_search_attributes,
            ["assigned:new", "versioned:old", "versioned:new"]
        );
        assert!(info.most_recent_worker_version_stamp.is_none());
    }

    #[test]
    fn inherited_build_survives_compaction_without_affecting_routing() {
        let mut state = open_state();
        state.build_id = Some(BuildId("parent".into()));
        state.inherited_build_id = state.assigned_build_id().cloned();
        assert!(state.versioning_info.is_none());
        state.versioning_info = Some(WorkflowVersioningInfo::default());
        assert!(!state.has_routing_versioning_info());
        state.compact_versioning_info();
        assert!(state.versioning_info.is_none());
        assert_eq!(state.inherited_build_id, state.build_id);
        state.versioning_info.get_or_insert_default().behavior = VersioningBehavior::AutoUpgrade;
        assert!(state.has_routing_versioning_info());
        state.inherited_build_id = None;
        assert!(state.has_routing_versioning_info());
    }

    #[test]
    fn inherited_and_activity_build_assignments_are_independent_of_deployment_routing() {
        let mut state = open_state();
        state.build_id = Some(BuildId("parent".into()));
        assert!(state.inherited_build_id.is_none());
        state.inherited_build_id = state.assigned_build_id().cloned();
        state.build_id = Some(BuildId("redirect".into()));
        assert_eq!(state.inherited_build_id, Some(BuildId("parent".into())));
        let mut linked = ActivityVersioning::scheduled(true, state.assigned_build_id().is_some());
        linked.started(None, state.build_id.clone());
        assert_eq!(linked.assignment, Some(ActivityBuildAssignment::Workflow));
        state.deployment = Some(DeploymentId("orders".into()));
        let mut separate = ActivityVersioning::scheduled(true, state.assigned_build_id().is_some());
        assert_eq!(separate.assignment, None);
        separate.started(None, Some(BuildId("independent".into())));
        separate.started(Some(version("orders", "v2")), None);
        separate.started(None, None);
        assert_eq!(
            separate.assignment,
            Some(ActivityBuildAssignment::Independent(BuildId(
                "independent".into()
            )))
        );
        assert_eq!(separate.last_deployment, Some(version("orders", "v2")));
    }

    #[test]
    fn effective_versioning_precedence_prefers_transition_then_override_then_behavior() {
        let behavior_version = version("deployment", "behavior");
        let override_version = version("deployment", "override");
        let transition_version = version("deployment", "transition");
        let mut state = open_state();
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::AutoUpgrade,
            deployment_version: Some(behavior_version.clone()),
            versioning_override: None,
            version_transition: None,
            revision_number: 7,
            continue_as_new_initial_versioning_behavior:
                ContinueAsNewVersioningBehavior::Unspecified,
            ..WorkflowVersioningInfo::default()
        });

        assert_eq!(state.effective_behavior(), VersioningBehavior::AutoUpgrade);
        assert_eq!(state.effective_deployment(), Some(&behavior_version));

        state.set_versioning_override(Some(VersioningOverride::Pinned {
            version: override_version.clone(),
        }));
        assert_eq!(state.effective_behavior(), VersioningBehavior::Pinned);
        assert_eq!(state.effective_deployment(), Some(&override_version));

        state
            .versioning_info
            .as_mut()
            .expect("versioning info")
            .version_transition = Some(VersionTarget::Deployment(transition_version.clone()));
        assert_eq!(state.effective_behavior(), VersioningBehavior::AutoUpgrade);
        assert_eq!(state.effective_deployment(), Some(&transition_version));
    }

    #[test]
    fn auto_upgrade_override_takes_precedence_over_pinned_behavior() {
        let behavior_version = version("deployment", "behavior");
        let mut state = open_state();
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(behavior_version.clone()),
            versioning_override: Some(VersioningOverride::AutoUpgrade),
            version_transition: None,
            revision_number: 3,
            continue_as_new_initial_versioning_behavior:
                ContinueAsNewVersioningBehavior::Unspecified,
            ..WorkflowVersioningInfo::default()
        });

        assert_eq!(state.effective_behavior(), VersioningBehavior::AutoUpgrade);
        assert_eq!(state.effective_deployment(), Some(&behavior_version));
    }

    #[test]
    fn versioning_override_updates_the_described_worker_deployment_name() {
        let worker_version = version("worker-deployment", "worker-build");
        let pinned_version = version("pinned-deployment", "pinned-build");
        let mut state = open_state();
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::AutoUpgrade,
            deployment_version: Some(worker_version),
            ..WorkflowVersioningInfo::default()
        });
        state.worker_deployment_name = Some("worker-deployment".to_string());

        state.set_versioning_override(Some(VersioningOverride::Pinned {
            version: pinned_version,
        }));
        assert_eq!(
            state.worker_deployment_name.as_deref(),
            Some("pinned-deployment")
        );

        state.set_versioning_override(Some(VersioningOverride::AutoUpgrade));
        assert_eq!(
            state.worker_deployment_name.as_deref(),
            Some("pinned-deployment")
        );

        state.set_versioning_override(None);
        assert_eq!(
            state.worker_deployment_name.as_deref(),
            Some("worker-deployment")
        );
    }

    #[test]
    fn pinned_workflow_rejects_start_version_transition_without_mutation() {
        let pinned_version = version("deployment", "pinned");
        let target_version = version("deployment", "target");
        let mut state = open_state();
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(pinned_version),
            versioning_override: None,
            version_transition: None,
            revision_number: 11,
            continue_as_new_initial_versioning_behavior:
                ContinueAsNewVersioningBehavior::Unspecified,
            ..WorkflowVersioningInfo::default()
        });
        let before = state.clone();

        let result = state.start_version_transition(VersionTarget::Deployment(target_version), 12);

        assert_eq!(
            result,
            Err(VersionTransitionError::PinnedWorkflowCannotTransition)
        );
        assert_eq!(state, before);
    }

    #[test]
    fn start_version_transition_clears_sticky_and_reschedules_unstarted_wft() {
        let target_version = version("deployment", "target");
        let mut state = open_state();
        state.sticky = Some(StickyAffinity {
            worker_identity: WorkerIdentity("sticky-worker".into()),
            sticky_queue: TaskQueueName("queue-sticky".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        state.pending_workflow_task = Some(PendingWorkflowTask {
            original_scheduled_at: None,
            advice: Default::default(),
            task_type: WorkflowTaskType::Normal,
            schedule_to_start_deadline: None,
            target_worker_deployment_version_changed: false,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
            logical_seq: LogicalTaskSeq(2),
            scheduled_event_id: 10,
            scheduled_at: now(),
            started_event_id: None,
            started_at: None,
            attempt: 4,
        });
        state.workflow_task_attempt = 5;

        state
            .start_version_transition(VersionTarget::Deployment(target_version.clone()), 42)
            .expect("unpinned workflow can transition");

        let info = state
            .versioning_info
            .expect("transition creates versioning info");
        assert_eq!(
            info.version_transition,
            Some(VersionTarget::Deployment(target_version))
        );
        assert_eq!(info.revision_number, 42);
        assert_eq!(state.sticky, None);
        let pending = state.pending_workflow_task.expect("pending workflow task");
        assert_eq!(pending.started_event_id, None);
        assert_eq!(pending.started_at, None);
        assert_eq!(state.workflow_task_attempt, pending.attempt);
    }

    #[test]
    fn start_version_transition_leaves_started_wft_running() {
        let target_version = version("deployment", "target");
        let mut state = open_state();
        state.pending_workflow_task = Some(PendingWorkflowTask {
            original_scheduled_at: None,
            advice: Default::default(),
            task_type: WorkflowTaskType::Normal,
            schedule_to_start_deadline: None,
            target_worker_deployment_version_changed: false,
            target_version_changed_enabled: false,
            target_revision_number: 0,
            target_deployment_version: None,
            logical_seq: LogicalTaskSeq(2),
            scheduled_event_id: 10,
            scheduled_at: now(),
            started_event_id: Some(11),
            started_at: Some(now()),
            attempt: 4,
        });
        state.workflow_task_attempt = 5;

        state
            .start_version_transition(VersionTarget::Deployment(target_version.clone()), 42)
            .expect("unpinned workflow can transition");

        let pending = state.pending_workflow_task.expect("pending workflow task");
        assert_eq!(pending.started_event_id, Some(11));
        assert_eq!(pending.started_at, Some(now()));
        assert_eq!(state.workflow_task_attempt, 5);
    }

    #[test]
    fn apply_wft_versioning_unspecified_clears_deployment_version_but_keeps_name() {
        let current_version = version("deployment", "current");
        let reported_version = version("deployment", "reported");
        let mut state = open_state();
        state.worker_deployment_name = Some("deployment".into());
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::AutoUpgrade,
            deployment_version: Some(current_version),
            versioning_override: None,
            version_transition: None,
            revision_number: 6,
            continue_as_new_initial_versioning_behavior:
                ContinueAsNewVersioningBehavior::Unspecified,
            ..WorkflowVersioningInfo::default()
        });

        state.apply_wft_versioning(
            VersioningBehavior::Unspecified,
            Some(reported_version),
            Some("deployment".into()),
        );

        let info = state
            .versioning_info
            .expect("revision keeps info non-default");
        assert_eq!(info.behavior, VersioningBehavior::Unspecified);
        assert_eq!(info.deployment_version, None);
        // v1.32.0 records the reported deployment name even for unversioned
        // (UNSPECIFIED-behavior) completions.
        assert_eq!(state.worker_deployment_name, Some("deployment".into()));
    }

    #[test]
    fn apply_wft_versioning_clears_transition_only_on_matching_completion() {
        let transition_version = version("deployment", "transition");
        let other_version = version("deployment", "other");
        let mut state = open_state();
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::AutoUpgrade,
            deployment_version: None,
            versioning_override: None,
            version_transition: Some(VersionTarget::Deployment(transition_version.clone())),
            revision_number: 9,
            continue_as_new_initial_versioning_behavior:
                ContinueAsNewVersioningBehavior::Unspecified,
            ..WorkflowVersioningInfo::default()
        });

        state.apply_wft_versioning(
            VersioningBehavior::AutoUpgrade,
            Some(other_version.clone()),
            Some("deployment".into()),
        );
        let info = state.versioning_info.as_ref().expect("versioning info");
        assert_eq!(
            info.version_transition,
            Some(VersionTarget::Deployment(transition_version.clone()))
        );
        assert_eq!(info.deployment_version, Some(other_version));
        assert_eq!(state.effective_deployment(), Some(&transition_version));

        state.apply_wft_versioning(
            VersioningBehavior::AutoUpgrade,
            Some(transition_version.clone()),
            Some("deployment".into()),
        );
        let info = state.versioning_info.expect("versioning info");
        assert_eq!(info.version_transition, None);
        assert_eq!(info.deployment_version, Some(transition_version));
        // v1.32.0 completion updates behavior/deployment and clears a matching
        // transition, but it does not assign `RevisionNumber`; that field is
        // set at transition start (`mutable_state_impl.go:9789`) or inherited
        // at start (`mutable_state_impl.go:3165`).
        assert_eq!(info.revision_number, 9);
    }

    #[test]
    fn workflow_state_deserializes_without_versioning_fields_as_unversioned() {
        let state = open_state();
        let mut value = serde_json::to_value(&state).expect("serialize state");
        let object = value.as_object_mut().expect("state serializes as object");
        object.remove("versioning_info");
        object.remove("worker_deployment_name");

        let migrated: WorkflowState = serde_json::from_value(Value::Object(object.clone()))
            .expect("missing versioning fields default");

        assert_eq!(migrated.versioning_info, None);
        assert_eq!(migrated.worker_deployment_name, None);
        assert_eq!(
            migrated.effective_behavior(),
            VersioningBehavior::Unspecified
        );
        assert_eq!(migrated.effective_deployment(), None);
    }

    #[test]
    fn legacy_buffered_event_postcard_documents_pre_baseline_decode_failure() {
        // Feature: authorization-foundation, Property 5: genuine bytes from
        // the pre-attribution trailing-field shape fail positional decoding.
        // Tokeira is pre-baseline, so this pins why a fresh database is
        // required rather than claiming a migration guarantee that postcard
        // does not provide (Requirement 7.7).
        #[derive(Serialize)]
        struct LegacyBufferedEvent {
            admitted_at: OffsetDateTime,
            kind: crate::event::HistoryEventKind,
        }

        let legacy = LegacyBufferedEvent {
            admitted_at: now(),
            kind: crate::event::HistoryEventKind::WorkflowExecutionSignaled {
                signal_name: "legacy".into(),
                input: Payloads::default(),
                header: None,
                links: Vec::new(),
                request_id: "legacy-request".into(),
                identity: None,
            },
        };
        let bytes = postcard::to_allocvec(&legacy).expect("encode old buffered-event shape");
        let error = postcard::from_bytes::<BufferedEvent>(&bytes)
            .expect_err("postcard cannot default a missing trailing sequence element");

        assert!(matches!(error, postcard::Error::DeserializeUnexpectedEnd));
    }

    #[test]
    fn legacy_activity_state_postcard_documents_pre_baseline_decode_failure() {
        // Same pre-baseline posture as the buffered-event test above, pinned
        // for `last_attempt_complete_time`: an `ActivityState` encoded
        // before the field is exactly today's encoding minus the
        // trailing one-byte `None` tag, and positional postcard rejects that
        // prefix rather than defaulting it. A fresh database is the stated
        // requirement; no migration guarantee is claimed.
        let activity = ActivityState {
            last_attempt_complete_time: None,
            cancel_requested: false,
            pause_request_id: String::new(),
            activity_reset: false,
            reset_heartbeats: false,
            started_identity: None,
            worker_versioning: Default::default(),
            retry_last_worker_identity: None,
            activity_id: "activity-1".into(),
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
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: Some(Duration::seconds(20)),
            heartbeat_timeout: None,
            scheduled_at: now(),
            kept_retry_expiration: None,
            current_attempt_scheduled_at: Some(now()),
            started_at: None,
            started_event_id: None,
            pause_info: None,
            stamp: 1,
            priority: None,
            last_heartbeat_at: None,
        };
        let encoded = postcard::to_allocvec(&activity).expect("encode activity state");
        let legacy = &encoded[..encoded.len() - 1];
        let error = postcard::from_bytes::<ActivityState>(legacy)
            .expect_err("postcard cannot default the missing trailing field");
        assert!(matches!(error, postcard::Error::DeserializeUnexpectedEnd));
    }
}
