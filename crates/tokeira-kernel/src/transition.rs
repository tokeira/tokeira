use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use time::{Duration, OffsetDateTime};
use tokeira_types::{
    EventPrincipal, Headers, Memo, NamespaceId, Payload, Payloads, QueueKey, RequestId,
    RetryPolicy, RunId, RunKey, SearchAttributes, TaskQueueName, TransitionSeq, WorkflowId,
    WorkflowType,
};

use crate::{
    command::WorkflowIdReusePolicy,
    event::HistoryEvent,
    limits::RunGrowthLimits,
    state::{ActivityState, CompletionCallback, Priority, TimerState, WorkflowState},
};

/// The full result of one authoritative transition.
///
/// A storage implementation may decompose this into multiple tables or rows,
/// but the semantic contract is that these fields describe *one fenced commit*.
/// If a backend cannot make these changes appear atomically, it is not yet a
/// faithful implementation of the architecture docs.
#[derive(Clone, Debug, PartialEq)]
pub struct Transition {
    /// Completion timed out its heartbeat chain. The runtime may expose the
    /// corresponding error only after this transition commits; even a transient
    /// timeout with no history event carries this result.
    pub workflow_task_heartbeat_timed_out: bool,
    /// The `TransitionSeq` that was current when the kernel
    /// began processing. Storage uses this as an optimistic
    /// concurrency fence.
    pub expected_seq: TransitionSeq,
    /// Full next state (not a delta). Storage can do a
    /// complete replacement.
    pub next_state: WorkflowState,
    /// History events appended by this transition.
    ///
    /// Only one is kept inline. An event is about 1.5 KiB, and a transition is
    /// moved by value from the kernel down to the store. Without optimisation
    /// each move is one more copy on the stack, and a few inline events are
    /// enough to overflow a thread's default 2 MiB.
    pub history_events: SmallVec<[HistoryEvent; 1]>,
    /// Server-computed attribution aligned one-for-one with `history_events`.
    ///
    /// This sidecar keeps the positional postcard encoding of `HistoryEvent`
    /// stable while allowing storage to persist field-303 attribution
    /// atomically with each history batch.
    pub event_principals: SmallVec<[Option<EventPrincipal>; 8]>,
    /// Request IDs to persist for idempotent deduplication.
    pub request_dedupe_ops: SmallVec<[RequestDedupeOp; 1]>,
    /// Activity state mutations (upsert or delete).
    pub activity_ops: SmallVec<[ActivityOp; 4]>,
    /// Timer state mutations (upsert or delete).
    pub timer_ops: SmallVec<[TimerOp; 4]>,
    /// Side-effect dispatch operations (task enqueue, child
    /// start, external signal, etc.).
    pub dispatch_ops: SmallVec<[DispatchOp; 4]>,
    /// How many of `history_events`, at its end, Temporal v1.32.0 numbers only
    /// when it finishes the write, after its growth checks. The history count
    /// check leaves them out (`run-growth-limits` criterion 2.2).
    pub events_numbered_at_close: u32,
    /// The limits a store checks this commit's growth against. The kernel
    /// leaves them empty and the runtime sets them before it commits; a commit
    /// without them isn't checked (`run-growth-limits`).
    pub growth_limits: Option<RunGrowthLimits>,
    /// For a new run, the workflow's current run as its caller saw it. The
    /// kernel leaves it empty and the runtime sets it before it commits. `None`
    /// is a start whose caller looked at no run, or one whose current run another
    /// guard compares in the same commit: a child's start, or a replacement that
    /// commits together with the end of the run it replaces.
    pub current_run_seen: Option<CurrentRunSeen>,
}

/// The current run that a start's caller saw when it decided that a new run may
/// start.
///
/// The request ID and the ID policies were applied to this run alone. A store
/// refuses the start when the workflow's current run is another by then, even a
/// closed one, so that the caller applies them to that run too
/// (`common/persistence/sql/execution.go:108-165 @ v1.32.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CurrentRunSeen {
    /// The workflow had no run.
    Absent,
    /// The run that was current, closed or about to be replaced.
    Run(RunKey),
}

impl Transition {
    /// Whether the kernel deliberately produced no authoritative mutation.
    ///
    /// The runtime may return the loaded state without touching storage for
    /// this exact shape. Requiring every write-set component to be empty keeps
    /// the optimization from silently dropping a derived or dedupe effect.
    pub fn is_noop(&self) -> bool {
        self.next_state.transition_seq == self.expected_seq
            && self.history_events.is_empty()
            && self.event_principals.is_empty()
            && self.request_dedupe_ops.is_empty()
            && self.activity_ops.is_empty()
            && self.timer_ops.is_empty()
            && self.dispatch_ops.is_empty()
    }
}

/// Request-dedupe is part of the authoritative write set.
///
/// Insight: the request id is intentionally carried beside history rather than
/// being treated as an edge-only concern. A durable execution platform must be
/// able to survive retries and partial failures without "maybe applied"
/// ambiguity. Persisting request identity in the same fenced commit as the
/// history batch is how we keep that story honest.
#[derive(Clone, Debug, PartialEq)]
pub struct RequestDedupeOp {
    /// The request ID to persist for idempotent deduplication.
    pub request_id: RequestId,
}

/// Mutation to the activity state table.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ActivityOp {
    /// Create or update an activity's durable state.
    Upsert(ActivityState),
    /// Remove a resolved activity from durable state.
    Delete { activity_id: String },
}

/// Mutation to the timer state table.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum TimerOp {
    /// Create or update a timer's durable state.
    Upsert(TimerState),
    /// Remove a fired or canceled timer from durable state.
    Delete { timer_id: String },
}

/// Side-effect operations that downstream layers must honour
/// after the transition is committed.
///
/// The kernel produces these but never executes them. The
/// runtime reads them from the committed transition and
/// performs the actual I/O.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum DispatchOp {
    /// Place a workflow task on the task queue for a worker
    /// to pick up.
    EnqueueWorkflowTask {
        queue: QueueKey,
        logical_seq: tokeira_types::LogicalTaskSeq,
        sticky_preferred: Option<tokeira_types::WorkerIdentity>,
        /// The run's NORMAL task queue, always carried alongside the (possibly
        /// sticky) dispatch `queue`. A speculative task dispatched sticky-first
        /// falls back to this queue immediately when no sticky poller is
        /// available, rather than waiting out the schedule-to-start timeout
        /// (`StickyWorkerUnavailable` swap, updateworkflow/api.go:237-244 @
        /// v1.32.0; spec speculative-wft R1). Equal to `queue.task_queue` for a
        /// normal dispatch.
        normal_task_queue: Option<tokeira_types::TaskQueueName>,
        /// A SPECULATIVE task bypasses the durable backlog and publishes
        /// straight to the broker (direct add-to-matching, no transfer task —
        /// updateworkflow/api.go:229-263 @ v1.32.0; spec speculative-wft R1).
        /// Delivery loss recovers via the in-memory schedule-to-start timer,
        /// never via a backlog row.
        speculative: bool,
        /// Workflow Priority metadata for runtime delivery policy.
        priority: Option<Priority>,
    },
    /// Observability side-effect: a speculative workflow task completion
    /// resolved as a COMMIT (materialized into history) or a ROLLBACK
    /// (discarded without a trace). The kernel is metric-free, so it emits the
    /// outcome as a post-commit op the runtime counts
    /// (`SpeculativeWorkflowTaskCommits`/`Rollbacks`,
    /// workflow_task_state_machine.go:687-757 @ v1.32.0; spec speculative-wft
    /// M.1). `namespace_id` lets the runtime label the counter; carries no
    /// authoritative state.
    RecordSpeculativeOutcome {
        namespace_id: NamespaceId,
        committed: bool,
    },
    /// Observability side-effect: a speculative workflow task's in-memory timer
    /// fired and applied its timeout. `start_to_close` distinguishes the
    /// start-to-close timeout (also counts `start_to_close_timeout`) from the
    /// schedule-to-start timeout; both count a timer-task request tagged
    /// `TimerActiveTaskSpeculativeWorkflowTaskTimeout`
    /// (timer_queue_active_task_executor.go:406-461 @ v1.32.0; spec
    /// speculative-wft M.1).
    RecordSpeculativeTimeout {
        namespace_id: NamespaceId,
        start_to_close: bool,
    },
    /// Place an activity task on the task queue for a worker
    /// to pick up.
    ///
    /// It carries no input or header: a start reads them from the activity's
    /// ActivityTaskScheduled event (`activity-inputs-from-history`).
    EnqueueActivityTask {
        queue: QueueKey,
        activity_id: String,
        schedule_event_id: i64,
        attempt: u32,
        /// Worker Deployment routing revision captured when the activity was enqueued.
        ///
        /// The activity-start path compares this dispatch-time revision with
        /// the workflow task target's live revision. A strict `>` comparison is
        /// what separates backlog caught up to a newer deployment from a
        /// same-revision independent activity that must not drag the workflow
        /// into a transition (`recordactivitytaskstarted/api.go:231-234 @ v1.32.0`).
        dispatch_revision: i64,
        /// Activity stamp captured when this task was enqueued.
        ///
        /// The activity-start path compares this dispatch-time stamp against the
        /// live activity stamp and drops the task on a mismatch. Every mutation
        /// that supersedes an outstanding dispatch — pause, unpause, reset,
        /// options update — bumps the stamp, so a stale offer (e.g. an earlier
        /// retry publish or an old-queue offer after a task-queue move) is
        /// fenced out (`recordactivitytaskstarted/api.go` stamp check @ v1.32.0).
        stamp: u64,
        /// Wall-clock time at which this task becomes eligible for delivery.
        ///
        /// The runtime publisher holds the broker offer until this time, so
        /// unpause/reset with a jitter window land in `[now, now+jitter)` like
        /// v1.32.0's `RegenerateActivityRetryTask(now + rand.Int63n(jitter))`
        /// (activity.go:367-369 @ v1.32.0). Immediate dispatch uses a past
        /// instant. The durable dispatch row is written immediately regardless,
        /// so recovery is unaffected.
        dispatch_at: OffsetDateTime,
        schedule_to_close_timeout: Option<Duration>,
        schedule_to_start_timeout: Option<Duration>,
        start_to_close_timeout: Option<Duration>,
        heartbeat_timeout: Option<Duration>,
        /// Effective activity Priority after field-wise workflow inheritance.
        priority: Option<Priority>,
    },
    /// Initiate a child workflow execution.
    StartChildWorkflow {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        workflow_type: WorkflowType,
        task_queue: TaskQueueName,
        input: Payloads,
        parent_run_key: RunKey,
        parent_workflow_id: WorkflowId,
        parent_run_id: RunId,
        parent_namespace_id: NamespaceId,
        parent_root_workflow_id: Option<WorkflowId>,
        parent_root_run_id: Option<RunId>,
        initiated_event_id: i64,
        // Child start configuration threaded from the StartChildWorkflow
        // command onto the child's own StartRequest, so the child run carries
        // the parent-specified header/memo/search-attributes/timeouts/retry/cron
        // (v1.32.0's `startWorkflow` copies these from the initiated
        // attributes, transfer_queue_active_task_executor.go:1674-1760).
        header: Option<Headers>,
        memo: Memo,
        search_attributes: SearchAttributes,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        retry_policy: Option<RetryPolicy>,
        cron_schedule: Option<String>,
        reuse_policy: WorkflowIdReusePolicy,
        /// Effective child Priority after field-wise parent inheritance.
        priority: Option<Priority>,
    },
    /// Forcibly terminate a child workflow (parent close
    /// policy).
    TerminateChild {
        namespace_id: NamespaceId,
        child_workflow_id: WorkflowId,
        child_run_id: RunId,
        reason: String,
    },
    /// Send a cooperative cancel to a child workflow (parent
    /// close policy).
    CancelChild {
        namespace_id: NamespaceId,
        child_workflow_id: WorkflowId,
        child_run_id: RunId,
        reason: String,
    },
    /// Deliver a signal to an external workflow.
    SignalExternalWorkflow {
        originator_run_key: RunKey,
        namespace_id: NamespaceId,
        initiated_event_id: i64,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        signal_name: String,
        input: Payloads,
        /// The command's header, delivered onto the target's
        /// `WorkflowExecutionSignaled` event (the initiated event's Header is
        /// forwarded into the target signal request,
        /// transfer_queue_active_task_executor.go:1661 @ v1.32.0).
        header: Option<tokeira_types::Headers>,
    },
    /// Request cancellation of an external workflow.
    RequestCancelExternalWorkflow {
        originator_run_key: RunKey,
        originator_namespace_id: NamespaceId,
        originator_workflow_id: WorkflowId,
        originator_run_id: RunId,
        namespace_id: NamespaceId,
        initiated_event_id: i64,
        reason: String,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
    },
    /// Schedule a Nexus operation on an external endpoint.
    ScheduleNexusOperation {
        operation_id: String,
        endpoint: String,
        service: String,
        operation: String,
        input: Payloads,
        schedule_to_close_timeout: Option<Duration>,
        schedule_to_start_timeout: Option<Duration>,
        start_to_close_timeout: Option<Duration>,
        originator_run_key: RunKey,
        scheduled_event_id: i64,
        scheduled_at: OffsetDateTime,
    },
    /// Cancel a previously scheduled Nexus operation.
    CancelNexusOperation {
        scheduled_event_id: i64,
        /// Event ID of the cancellation request, used to fence attempt outcomes.
        requested_event_id: i64,
        originator_run_key: RunKey,
        operation_id: String,
        endpoint: String,
        service: String,
    },
    /// Dispatch a completion callback after the terminal transition commits.
    ///
    /// Callback delivery is external I/O, so the kernel only records the
    /// durable scheduling decision and returns this derived effect. The runtime
    /// owns the actual delivery attempt after storage accepts the transition.
    ///
    /// `outcome` is the terminal result/failure the callback must convey, derived
    /// from the run's completion event at close time — mirroring v1.32.0's
    /// `GetNexusCompletion`, which reads the workflow completion event to build the
    /// Nexus completion (`service/history/workflow/mutable_state_impl.go @ v1.32.0`).
    /// Carrying it on the op keeps the runtime from having to re-read terminal
    /// history; the kernel only forwards payloads it already holds, so failure
    /// *synthesis* (terminated/timed-out/canceled → a Nexus failure body) stays in
    /// the runtime, not the pure kernel.
    DispatchCompletionCallback {
        callback_index: usize,
        callback: CompletionCallback,
        outcome: CallbackCompletionOutcome,
    },
}

/// The terminal outcome a completion callback conveys, derived from the run's
/// completion event (`GetNexusCompletion @ v1.32.0`). The kernel forwards only the
/// payloads it already has; the runtime maps each variant to the Nexus completion
/// wire shape (`succeeded`/`failed`/`canceled` + body), synthesizing the failure
/// for the terminated/timed-out/canceled/continued-as-new cases (a proto operation
/// that must not live in the pure kernel).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum CallbackCompletionOutcome {
    /// Workflow completed: the single result payload (v1.32.0 takes the first of the
    /// result `Payloads`, or nil), → Nexus `succeeded`.
    Success { result: Option<Payload> },
    /// Workflow failed: the already-encoded application failure payload, → `failed`.
    Failed { failure: Payload },
    /// Workflow canceled: optional cancellation details, → `canceled` (runtime
    /// synthesizes `CanceledFailureInfo` "operation canceled").
    Canceled { details: Option<Payloads> },
    /// Workflow terminated, → `failed` (runtime synthesizes `TerminatedFailureInfo`
    /// "operation terminated").
    Terminated,
    /// Workflow timed out, → `failed` (runtime synthesizes `TimeoutFailureInfo`
    /// "operation exceeded internal timeout").
    TimedOut,
    /// Workflow continued-as-new. v1.32.0 has no completion mapping for this
    /// (`GetNexusCompletion` returns an internal error); tokeira deliberately maps it
    /// to a `failed` completion so the caller is resolved rather than left to time
    /// out — a documented deviation.
    ContinuedAsNew,
}
