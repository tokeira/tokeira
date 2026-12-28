//! Inputs to deterministic transitions, including worker commands and the
//! request context that must survive a retry of the same transition.

use std::{borrow::Cow, collections::BTreeMap};

use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_types::{
    BuildId, DeploymentId, EventPrincipal, Headers, LogicalTaskSeq, Memo, NamespaceId, Payload,
    Payloads, RequestContext, RetryPolicy, RunId, RunKey, SearchAttrValue, SearchAttributes,
    TaskQueueName, WorkerIdentity, WorkflowId, WorkflowTaskToken, WorkflowType,
};

use crate::{
    event::{ActivityResolution, EventGroupMarker, HistoryEventKind},
    state::{
        ActivityState, CompletionCallback, ContinueAsNewVersioningBehavior, Link,
        OnConflictOptions, ParentClosePolicy, Priority, UserMetadata, VersionTarget,
        VersioningBehavior, VersioningOverride, WorkerDeploymentVersionRef, WorkflowVersioningInfo,
    },
};

/// Commands are authoritative things that the server has decided happened.
///
/// A command is not the same as a transport message. By the time something gets
/// here, routing, auth, idempotency lookup, and request shaping should already
/// have happened.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Command {
    /// Create a brand-new workflow execution.
    Start(StartRequest),
    /// Create a workflow and deliver a signal atomically.
    SignalWithStart(SignalWithStartRequest),
    /// Create a workflow with an update admitted atomically
    /// (Update-with-Start's fresh-start leg).
    StartAndUpdate(StartAndUpdateRequest),
    /// Deliver a synchronous update to the workflow.
    Update(UpdateRequest),
    /// Deliver an asynchronous signal to the workflow.
    Signal(SignalRequest),
    /// Request cooperative cancellation of the workflow.
    Cancel(CancelRequest),
    /// Forcibly terminate the workflow without cleanup.
    Terminate(TerminateRequest),
    /// Reset the workflow to an earlier history point.
    Reset(ResetRequest),
    /// Pause the workflow (no new tasks dispatched).
    PauseWorkflow(PauseWorkflowRequest),
    /// Resume a paused workflow.
    UnpauseWorkflow(UnpauseWorkflowRequest),
    /// Update timeout/routing options on a pending activity.
    UpdateActivityOptions(UpdateActivityOptionsRequest),
    /// Pause a specific activity.
    PauseActivity(PauseActivityRequest),
    /// Resume a paused activity.
    UnpauseActivity(UnpauseActivityRequest),
    /// Reset a pending activity back to attempt 1.
    ResetActivity(ResetActivityRequest),
    /// Update execution-level options (versioning, callbacks).
    UpdateExecutionOptions(UpdateExecutionOptionsRequest),
    /// The workflow's execution or run timeout fired.
    WorkflowExecutionTimedOut(WorkflowExecutionTimedOutRequest),
    /// A worker picked up a workflow task.
    WorkflowTaskStarted(StartWorkflowTaskRequest),
    /// Start a Worker Deployment transition decided outside the WFT-start path.
    StartDeploymentTransition(StartDeploymentTransitionRequest),
    /// A worker completed a workflow task with commands.
    WorkflowTaskCompleted(WorkflowTaskCompletedRequest),
    /// A worker completed a cron-enabled workflow task whose terminal command
    /// should author a cron continue-as-new successor.
    WorkflowTaskCompletedWithCron {
        /// Normal workflow-task completion request.
        request: WorkflowTaskCompletedRequest,
        /// Runtime-computed cron successor metadata.
        cron_continuation: CronContinuation,
    },
    /// A worker completed a workflow task whose terminal `FailWorkflow` command
    /// triggers a retry-policy continuation. The runtime evaluated the retry
    /// decision (`service/history/workflow/retry.go @ v1.31.0`) and supplies the
    /// outcome; the kernel only records it. Mutually exclusive with
    /// `WorkflowTaskCompletedWithCron` per completion — the runtime selects at
    /// most one (retry is evaluated before cron).
    WorkflowTaskCompletedWithRetry {
        /// Normal workflow-task completion request.
        request: WorkflowTaskCompletedRequest,
        /// Runtime-computed retry decision for the failing run.
        retry_continuation: RetryContinuation,
    },
    /// A workflow task failed (non-determinism, bad commands).
    WorkflowTaskFailed(WorkflowTaskFailedRequest),
    /// `RespondWorkflowTaskFailed(GRPC_MESSAGE_TOO_LARGE)`: force-close the
    /// started WFT and terminate the run instead of retrying.
    TerminateOnWorkflowTaskFailed(TerminateOnWorkflowTaskFailedRequest),
    /// A workflow task exceeded its start-to-close timeout.
    WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest),
    /// `ResetStickyTaskQueue`: clear the run's sticky affinity. The pending
    /// sticky-dispatched WFT (if any) keeps its schedule-to-start deadline —
    /// v1.31.0's reset only calls `ClearStickyTaskQueue`; the dispatched
    /// task's timer still fires (sticky raise S5).
    ResetSticky(ResetStickyRequest),
    /// An activity reached a terminal state.
    ActivityResolved(ActivityResolvedRequest),
    /// A by-ID completion can also start an activity that no worker started.
    ActivityCompletedById(ActivityCompletedByIdRequest),
    /// A child workflow start was confirmed or failed.
    ChildStartConfirmed(ChildStartConfirmedRequest),
    /// A child workflow reached a terminal state.
    ChildResolved(ChildResolvedRequest),
    /// An external signal delivery completed or failed.
    ExternalSignalResolved(ExternalSignalResolvedRequest),
    /// An external cancel delivery completed or failed.
    ExternalCancelResolved(ExternalCancelResolvedRequest),
    /// A Nexus operation reached a terminal or started state.
    NexusOperationResolved(NexusOperationResolvedRequest),
    /// A backing-off Nexus operation's next-attempt time arrived; re-dispatch it.
    NexusOperationRetry(NexusOperationRetryRequest),
    /// A Nexus cancellation delivery attempt completed.
    NexusCancellationAttempted(NexusCancellationAttemptedRequest),
    /// A backing-off Nexus cancellation's next-attempt time arrived.
    NexusCancellationRetry(NexusCancellationRetryRequest),
    /// A timer's deadline was reached.
    TimerDue(TimerDueRequest),
    /// The internal first-workflow-task delay elapsed.
    WorkflowStartDelayElapsed(WorkflowStartDelayElapsedRequest),
    /// Schedule a WFT so that a pending query can be delivered
    /// to a worker. Only schedules if no WFT is already pending.
    ScheduleQueryTask(ScheduleQueryTaskRequest),
    /// Record the outcome of a completion-callback delivery attempt, advancing the
    /// callback's durable lifecycle. Applies to a *closed* run (callbacks fire after
    /// close), unlike most commands which require an open run.
    CompletionCallbackAttempted(CompletionCallbackAttemptedRequest),
    /// The runtime verified the parent's durable confirmation of this child.
    ParentChildStartRecorded(ParentChildStartRecordedRequest),
    /// External signal outcome with the exact accepted initiation metadata.
    ExternalSignalResolvedV2 {
        /// Definitive target outcome for this pending source initiation.
        request: ExternalSignalResolvedRequest,
        /// Accepted source fields retained on the resolving event.
        metadata: ExternalResolutionMetadata,
    },
    /// External cancellation outcome with the exact accepted initiation metadata.
    ExternalCancelResolvedV2 {
        /// Definitive target outcome for this pending source initiation.
        request: ExternalCancelResolvedRequest,
        /// Accepted source fields retained on the resolving event.
        metadata: ExternalResolutionMetadata,
    },
    /// A verified final child outcome, including the full initiation/chain fence.
    ChildResolvedV2 {
        /// Observed terminal outcome and final run.
        request: ChildResolvedRequest,
        /// Lineage and terminal attributes verified from the committed child.
        metadata: ChildOutcomeMetadata,
    },
    /// A repeat update request carrying completion callbacks. Only the
    /// lane can distinguish an admitted request from one sent to a worker.
    AttachUpdateCallbacks {
        /// The caller's callbacks, held apart from the worker's request.
        options: crate::WorkflowUpdateOptionsUpdate,
        /// Sampled from the update registry on each fenced attempt.
        sent: bool,
        /// Admission time of the repeat request.
        now: OffsetDateTime,
        /// Attribution for an immediately recorded event.
        principal: Option<EventPrincipal>,
    },
    /// A completion rejected by the server aborts sent updates, even
    /// when a transient failure leaves the task running until timeout.
    /// An explicit worker failure instead preserves them for redelivery.
    WorkflowTaskCompletionFailed(WorkflowTaskFailedRequest),
    /// History exhausted conversion retries for one invocation. The
    /// operation remains pending for its independent timeout or callback.
    NexusDeliveryStopped {
        /// Source operation whose handler answered.
        operation_id: String,
        /// The exact start or cancellation that exhausted retries.
        incarnation: crate::OperationIncarnation,
        /// Runtime observation time for the fenced transition.
        now: OffsetDateTime,
    },
    /// Forget a speculative workflow task that a worker got from an owner of the
    /// run which has since gone, and record nothing.
    ///
    /// v1.32.0 keeps a speculative task only in memory, so the next owner has no
    /// task for the worker's completion and answers not found
    /// (`service/history/api/respondworkflowtaskcompleted/api.go:201-212 @
    /// v1.32.0`). The run's state here keeps the task, and a completion that the
    /// kernel can take is taken. One that it refuses must not fail the task,
    /// because that would record a task which v1.32.0 no longer knows. Only the
    /// runtime can tell which owner handed the task out, so it sends this command
    /// after such a refusal.
    ForgetLostWorkflowTask {
        /// The completion's token, which must still name the run's started task.
        token: WorkflowTaskToken,
        /// Runtime observation time for the fenced transition.
        now: OffsetDateTime,
    },
}

/// Source-event fields needed on external resolution history, hydrated by runtime
/// and fenced against the source sequence in the resolution commit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalResolutionMetadata {
    /// Completion that accepted the external command.
    pub workflow_task_completed_event_id: i64,
    /// Deprecated opaque SDK control value, preserved without interpretation.
    pub control: String,
}

/// Outcome of one completion-callback delivery attempt, recorded durably so retries
/// survive crashes and the `DescribeWorkflowExecution` callback surface is accurate.
///
/// The runtime computes `next_attempt_at` from the configured backoff policy and the
/// attempt count and passes it in, so the kernel performs no backoff math and reads
/// no config (purity). Mirrors the lifecycle the v1.31.0 callbacks component drives
/// (`components/callbacks/statemachine.go @ v1.31.0`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum CallbackAttemptOutcome {
    /// Delivery succeeded; the callback becomes terminal `Succeeded`.
    Succeeded,
    /// Delivery failed retryably; the callback backs off until `next_attempt_at`.
    RetryableFailure {
        failure: Payload,
        next_attempt_at: OffsetDateTime,
    },
    /// Delivery failed non-retryably; the callback becomes terminal `Failed`.
    NonRetryableFailure { failure: Payload },
}

/// Record a completion-callback delivery attempt against a (closed) run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompletionCallbackAttemptedRequest {
    /// Index into the run's `completion_callbacks` (the callback that was attempted).
    pub callback_index: usize,
    /// What the delivery attempt produced.
    pub outcome: CallbackAttemptOutcome,
    /// Wall-clock time of the attempt.
    pub now: OffsetDateTime,
}

/// Three-valued patch for optional fields in update commands.
///
/// Used when a caller may leave a field alone, set it to a new
/// value, or explicitly remove it.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum FieldChange<T> {
    /// The field should keep its current value.
    #[default]
    Unchanged,
    /// The field should be replaced with the given value.
    Set(T),
    /// The field should be removed (set to `None` / empty).
    Clear,
}

/// Versioning-override mutation carried into the serialized run transition.
///
/// A pin can omit its version. The runtime checks membership on each
/// attempt and supplies a concrete change to the kernel
/// (service/history/api/updateworkflowoptions/api.go:55-94 @ v1.32.0).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum VersioningOverrideChange {
    /// Keep the current override.
    #[default]
    Unchanged,
    /// Replace the current override with a concrete value.
    Set(VersioningOverride),
    /// Pin to the run's effective pinned deployment at transition time.
    SetImpliedPinned,
    /// Remove the current override.
    Clear,
    /// As [`Self::Set`], and recorded even if the run already has this override.
    ///
    /// A client can send an override in the older fields `behavior`, `deployment` and
    /// `pinned_version`. v1.32.0 compares it as it was sent with the stored one, which
    /// never has these fields, so the two always differ
    /// (service/history/api/updateworkflowoptions/api.go:158 and
    /// service/history/workflow/mutable_state_impl.go:5969-6035 @ v1.32.0).
    SetAndRecord(VersioningOverride),
    /// As [`Self::SetImpliedPinned`], and recorded as [`Self::SetAndRecord`] is.
    SetImpliedPinnedAndRecord,
}

/// One change of the options that a reset gives its new run
/// (service/history/ndc/workflow_resetter.go:1393-1406 @ v1.32.0).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PostResetOptions {
    /// The change of the versioning override.
    pub versioning_override: VersioningOverrideChange,
    /// The Priority fields to change. The new run merges them into its own.
    pub priority: FieldChange<PriorityPatch>,
}

/// Per-key patch applied to a workflow memo by a completed workflow task.
///
/// Temporal treats a JSON-null payload as deletion and otherwise merges each
/// supplied key into the existing memo (`payload.MergeMapOfPayload`,
/// `common/payload/payload.go @ v1.31.0`). Keeping the three-way change in the
/// authoritative command preserves that distinction through history and replay.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MemoPatch(pub BTreeMap<String, FieldChange<Payload>>);

/// Per-key patch applied to workflow search attributes by a completed task.
///
/// The patch is persisted on `UpsertWorkflowSearchAttributes`; replay applies
/// the same set/delete operations rather than treating an upsert as replacement
/// (`updateSearchAttributes`, `mutable_state_impl.go @ v1.31.0`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchAttributesPatch(pub BTreeMap<String, FieldChange<SearchAttrValue>>);

/// The Priority fields that an options update selects.
///
/// The transition merges them into the Priority of the run that it changes, as
/// v1.32.0 merges them into the state it holds the lease for
/// (`service/history/api/updateworkflowoptions/api.go:89, 142-161, 239-262 @ v1.32.0`).
/// A caller that merged them into a state it had read before would undo another
/// client's change to a field that this update doesn't name.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct PriorityPatch {
    /// The new priority key. `None` keeps the run's.
    pub priority_key: Option<i32>,
    /// The new fairness key. `None` keeps the run's.
    pub fairness_key: Option<String>,
    /// The new fairness weight. `None` keeps the run's.
    pub fairness_weight: Option<f32>,
}

impl PriorityPatch {
    /// The merged Priority. A run without one has zero in every field that the
    /// patch leaves out, so an empty patch still gives it an empty Priority.
    pub(crate) fn applied_to(self, current: Option<&Priority>) -> Priority {
        Priority {
            priority_key: self
                .priority_key
                .or(current.map(|current| current.priority_key))
                .unwrap_or_default(),
            fairness_key: self
                .fairness_key
                .or_else(|| current.map(|current| current.fairness_key.clone()))
                .unwrap_or_default(),
            fairness_weight: self
                .fairness_weight
                .or(current.map(|current| current.fairness_weight))
                .unwrap_or_default(),
        }
    }
}

impl From<Priority> for PriorityPatch {
    /// A patch that replaces the whole Priority.
    fn from(priority: Priority) -> Self {
        Self {
            priority_key: Some(priority.priority_key),
            fairness_key: Some(priority.fairness_key),
            fairness_weight: Some(priority.fairness_weight),
        }
    }
}

/// Reason a workflow task was rejected by the server.
///
/// The kernel records this in the `WorkflowTaskFailed` history
/// event so operators and SDKs can diagnose replay failures.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTaskFailedCause {
    /// Replay produced a different command sequence than the
    /// recorded history, indicating a code change broke
    /// determinism.
    NonDeterminismError,
    /// The `ScheduleActivity` command carried invalid or
    /// missing attributes.
    BadScheduleActivityAttributes,
    /// The `StartTimer` command carried invalid attributes.
    BadStartTimerAttributes,
    /// The `CancelTimer` command referenced a timer that is neither running
    /// nor fired-and-buffered (`AddTimerCanceledEvent` caller error,
    /// mutable_state_impl.go @ v1.31.0).
    BadCancelTimerAttributes,
    /// The `RecordMarker` command carried invalid or missing attributes
    /// (`ValidateRecordMarkerAttributes`, command_attr_validator.go:194-211
    /// @ v1.31.0).
    BadRecordMarkerAttributes,
    /// The worker returned a command the kernel does not
    /// recognise or cannot process in the current state.
    UnhandledCommand,
    /// The `RequestCancelActivity` command referenced an
    /// invalid activity.
    BadRequestCancelActivityAttributes,
    /// The worker itself reported an unhandled failure during
    /// task processing.
    WorkflowWorkerUnhandledFailure,
    /// The `SignalExternalWorkflowExecution` command carried
    /// invalid attributes.
    BadSignalWorkflowExecutionAttributes,
    /// The workflow task failed because a reset was applied.
    ResetWorkflow,
    /// The started workflow task was force-failed as the first step of a
    /// forced workflow close (terminate / workflow timeout), pinning the
    /// close batch to the resulting `WorkflowTaskFailed` event
    /// (`WORKFLOW_TASK_FAILED_CAUSE_FORCE_CLOSE_COMMAND = 17`,
    /// `failed_cause.proto`; `TerminateWorkflow`,
    /// `service/history/workflow/util.go:115 @ v1.31.0`).
    ForceCloseCommand,
    /// The worker could not ship its WFT response because it exceeded the
    /// gRPC message size limit; `RespondWorkflowTaskFailed` with this cause
    /// terminates the run instead of retrying the task
    /// (`WORKFLOW_TASK_FAILED_CAUSE_GRPC_MESSAGE_TOO_LARGE = 36`,
    /// `failed_cause.proto`;
    /// `service/history/api/respondworkflowtaskfailed/api.go:88 @ v1.31.0`).
    GrpcMessageTooLarge,
    /// The `RequestCancelExternalWorkflowExecution` command carried invalid
    /// attributes — including start-and-cancel of the same child workflow in
    /// one workflow task (`ValidateCancelExternalWorkflowExecutionAttributes`,
    /// command_attr_validator.go:250-293 @ v1.31.0;
    /// `WORKFLOW_TASK_FAILED_CAUSE_BAD_REQUEST_CANCEL_EXTERNAL_WORKFLOW_EXECUTION_ATTRIBUTES
    /// = 10`, `failed_cause.proto`).
    ///
    /// This enum is embedded in persisted `WorkflowTaskFailed` history events
    /// and postcard encodes variants by declaration index — new variants are
    /// APPENDED so every pre-existing discriminant stays stable.
    BadRequestCancelExternalWorkflowExecutionAttributes,
    /// A worker update protocol message failed validation on
    /// `RespondWorkflowTaskCompleted`: unknown update id with no resurrect
    /// payload, a wrong-state transition (double-accept,
    /// complete-before-accept), or an invalid acceptance sequencing id
    /// (`WORKFLOW_TASK_FAILED_CAUSE_BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE
    /// = 30`, `failed_cause.proto`; `handleMessage` failing the WFT with this
    /// cause, workflow_task_completed_handler.go:375-425 @ v1.31.0; spec
    /// speculative-wft K5). Appended LAST per the postcard positional
    /// discipline above.
    BadUpdateWorkflowExecutionMessage,
    /// `RespondWorkflowTaskCompleted`: a `StartChildWorkflowExecution` command
    /// with invalid attributes — e.g. targeting the reserved internal
    /// per-namespace worker task queue
    /// (`WORKFLOW_TASK_FAILED_CAUSE_BAD_START_CHILD_EXECUTION_ATTRIBUTES`,
    /// `ValidateStartChildExecutionAttributes` + `CheckInternalPerNsTaskQueue`
    /// Allowed`, command_attr_validator.go + task_queues.go @ v1.31.0;
    /// TestStartChildWorkflowWithInternalTaskQueue_Blocked). Appended LAST per
    /// the postcard positional discipline above.
    BadStartChildExecutionAttributes,
    /// `RespondWorkflowTaskCompleted`: a `ContinueAsNewWorkflowExecution`
    /// command with invalid attributes — e.g. targeting the reserved internal
    /// per-namespace worker task queue
    /// (`WORKFLOW_TASK_FAILED_CAUSE_BAD_CONTINUE_AS_NEW_ATTRIBUTES`,
    /// `ValidateContinueAsNewWorkflowExecutionAttributes` +
    /// `CheckInternalPerNsTaskQueueAllowed`, command_attr_validator.go +
    /// task_queue_validator.go @ v1.31.0;
    /// TestContinueAsNewWithInternalTaskQueue_Blocked). Appended LAST per the
    /// postcard positional discipline above.
    BadContinueAsNewAttributes,
    /// `RespondWorkflowTaskCompleted` carried an unknown or otherwise invalid
    /// search attribute. Appended to preserve postcard discriminants.
    BadSearchAttributes,
    /// The completion would exceed the configured pending-child-workflow
    /// limit. Appended to preserve every existing postcard discriminant.
    PendingChildWorkflowsLimitExceeded,
    /// The completion would exceed the configured pending-activity limit.
    /// Appended to preserve every existing postcard discriminant.
    PendingActivitiesLimitExceeded,
    /// The completion would exceed the configured pending-external-signal
    /// limit. Appended to preserve every existing postcard discriminant.
    PendingSignalsLimitExceeded,
    /// The completion would exceed the configured pending external-cancel
    /// request limit. Appended to preserve every existing postcard
    /// discriminant.
    PendingRequestCancelLimitExceeded,
    /// A `FailWorkflowExecution` command's failure is over the blob size
    /// limit (`WORKFLOW_TASK_FAILED_CAUSE_BAD_FAIL_WORKFLOW_EXECUTION_ATTRIBUTES
    /// = 8`, `failed_cause.proto`; workflow_task_completed_handler.go:760-766
    /// @ v1.31.0). Appended to preserve every existing postcard discriminant.
    BadFailWorkflowExecutionAttributes,
    /// A `ModifyWorkflowProperties` command's memo is over a limit
    /// (`WORKFLOW_TASK_FAILED_CAUSE_BAD_MODIFY_WORKFLOW_PROPERTIES_ATTRIBUTES
    /// = 25`; workflow_task_completed_handler.go:1292-1311 @ v1.31.0).
    /// Appended to preserve every existing postcard discriminant.
    BadModifyWorkflowPropertiesAttributes,
    /// A `ScheduleNexusOperation` command's input is over the blob size limit
    /// (`WORKFLOW_TASK_FAILED_CAUSE_BAD_SCHEDULE_NEXUS_OPERATION_ATTRIBUTES =
    /// 32`; components/nexusoperations/workflow/commands.go:144-150 @
    /// v1.31.0). Appended to preserve every existing postcard discriminant.
    BadScheduleNexusOperationAttributes,
    /// The completion would exceed the pending Nexus operation limit
    /// (`WORKFLOW_TASK_FAILED_CAUSE_PENDING_NEXUS_OPERATIONS_LIMIT_EXCEEDED =
    /// 33`; commands.go:173-181 @ v1.31.0). Appended to preserve every
    /// existing postcard discriminant.
    PendingNexusOperationsLimitExceeded,
    /// Worker-supplied number without a named kernel variant. Keep this after
    /// the existing postcard discriminants in both hot state and history
    /// (service/history/api/respondworkflowtaskfailed/api.go:88-113 @ v1.32.0).
    Reported(i32),
}

impl WorkflowTaskFailedCause {
    /// API shorthand for failure messages and reported problems. Known names
    /// borrow static strings. Only a number outside the API needs allocation
    /// (enums/v1/failed_cause.pb.go:205-298 in go.temporal.io/api v1.63.5).
    pub fn as_str(&self) -> Cow<'static, str> {
        Cow::Borrowed(match self {
            // v1.31.0's proto value is NON_DETERMINISTIC_ERROR; the variant
            // name predates the corpus campaign and stays.
            Self::NonDeterminismError => "NonDeterministicError",
            Self::BadScheduleActivityAttributes => "BadScheduleActivityAttributes",
            Self::BadStartTimerAttributes => "BadStartTimerAttributes",
            Self::BadCancelTimerAttributes => "BadCancelTimerAttributes",
            Self::BadRecordMarkerAttributes => "BadRecordMarkerAttributes",
            Self::UnhandledCommand => "UnhandledCommand",
            Self::BadRequestCancelActivityAttributes => "BadRequestCancelActivityAttributes",
            Self::WorkflowWorkerUnhandledFailure => "WorkflowWorkerUnhandledFailure",
            Self::BadSignalWorkflowExecutionAttributes => "BadSignalWorkflowExecutionAttributes",
            Self::BadRequestCancelExternalWorkflowExecutionAttributes => {
                "BadRequestCancelExternalWorkflowExecutionAttributes"
            }
            Self::ResetWorkflow => "ResetWorkflow",
            Self::ForceCloseCommand => "ForceCloseCommand",
            Self::GrpcMessageTooLarge => "GrpcMessageTooLarge",
            Self::BadUpdateWorkflowExecutionMessage => "BadUpdateWorkflowExecutionMessage",
            Self::BadStartChildExecutionAttributes => "BadStartChildExecutionAttributes",
            Self::BadContinueAsNewAttributes => "BadContinueAsNewAttributes",
            Self::BadSearchAttributes => "BadSearchAttributes",
            Self::PendingChildWorkflowsLimitExceeded => "PendingChildWorkflowsLimitExceeded",
            Self::PendingActivitiesLimitExceeded => "PendingActivitiesLimitExceeded",
            Self::PendingSignalsLimitExceeded => "PendingSignalsLimitExceeded",
            Self::PendingRequestCancelLimitExceeded => "PendingRequestCancelLimitExceeded",
            Self::BadFailWorkflowExecutionAttributes => "BadFailWorkflowExecutionAttributes",
            Self::BadModifyWorkflowPropertiesAttributes => "BadModifyWorkflowPropertiesAttributes",
            Self::BadScheduleNexusOperationAttributes => "BadScheduleNexusOperationAttributes",
            Self::PendingNexusOperationsLimitExceeded => "PendingNexusOperationsLimitExceeded",
            // Reported problems use the API name, or the decimal value for an unknown
            // number (service/history/workflow/mutable_state_impl.go:7008 @ v1.32.0
            // and enums/v1/failed_cause.pb.go:205-298 in go.temporal.io/api v1.63.5).
            Self::Reported(value) => match value {
                0 => "Unspecified",
                7 => "BadCompleteWorkflowExecutionAttributes",
                9 => "BadCancelWorkflowExecutionAttributes",
                12 => "StartTimerDuplicateId",
                13 => "ResetStickyTaskQueue",
                18 => "FailoverCloseCommand",
                19 => "BadSignalInputSize",
                21 => "BadBinary",
                22 => "ScheduleActivityDuplicateId",
                31 => "UnhandledUpdate",
                34 => "BadRequestCancelNexusOperationAttributes",
                35 => "FeatureDisabled",
                37 => "PayloadsTooLarge",
                38 => "ExternalStorageFailure",
                39 => "WorkflowPauseRequestedBeforeTaskStarted",
                40 => "RequestTooLarge",
                _ => return Cow::Owned(value.to_string()),
            },
        })
    }
}

/// Which timeout fired on a workflow task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTaskTimeoutType {
    /// The worker did not complete the task within the
    /// configured start-to-close deadline.
    StartToClose,
    /// A sticky-dispatched task was not started within the sticky
    /// schedule-to-start window (`AddWorkflowTaskScheduleToStartTimeoutEvent`,
    /// workflow_task_state_machine.go:270-305 @ v1.31.0; sticky raise S3).
    ScheduleToStart,
}

/// Which Nexus operation timeout fired.
///
/// The three timeouts are independent deadlines, mirroring v1.31.0's three
/// `hsm.Task`s (`components/nexusoperations/statemachine.go:144-167 @ v1.31.0`):
/// schedule-to-close is anchored at the scheduled time; schedule-to-start is
/// anchored at the scheduled time but only applies while the operation has not
/// yet started; start-to-close is anchored at the started time and only applies
/// once the operation has started. The fired type is carried verbatim into the
/// `NexusOperationTimedOut` event's `TimeoutFailureInfo` so the describe/poll
/// outcome reports the correct timeout type (`executors.go:583-608 @ v1.31.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NexusTimeoutType {
    /// Schedule-to-close deadline (scheduled time + timeout) was exceeded.
    ScheduleToClose,
    /// Schedule-to-start deadline (scheduled time + timeout) was exceeded
    /// before the operation started.
    ScheduleToStart,
    /// Start-to-close deadline (started time + timeout) was exceeded after the
    /// operation started.
    StartToClose,
}

/// Which workflow-level timeout fired.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTimeoutType {
    /// The overall execution timeout (spans all runs including
    /// continue-as-new chains) was exceeded.
    ExecutionTimeout,
    /// The single-run timeout was exceeded.
    RunTimeout,
}

/// Outcome of the retry decision when a workflow or activity
/// fails or times out.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RetryState {
    /// The entity is still eligible for retry and will be
    /// rescheduled.
    InProgress,
    /// The failure matched a non-retryable error type in the
    /// retry policy.
    NonRetryableFailure,
    /// The entity timed out and will not be retried.
    Timeout,
    /// The retry policy's maximum attempt count was reached.
    MaximumAttemptsReached,
    /// No retry policy was configured.
    RetryPolicyNotSet,
    /// An internal server error prevented retry evaluation.
    InternalServerError,
    /// A cancellation request arrived, so no further retries
    /// will be attempted.
    CancelRequested,
}

/// What triggered a continue-as-new transition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContinueAsNewInitiator {
    Workflow,
    Retry,
    CronSchedule,
}

/// Policy for handling workflow ID conflicts with running workflows.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkflowIdConflictPolicy {
    Fail,
    UseExisting,
    TerminateExisting,
}

/// Policy for handling workflow ID reuse with closed workflows.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkflowIdReusePolicy {
    /// v1.31.0's default reuse policy (`ALLOW_DUPLICATE`).
    #[default]
    AllowDuplicate,
    AllowDuplicateFailedOnly,
    RejectDuplicate,
    /// Deprecated `TERMINATE_IF_RUNNING`: terminate a currently-running
    /// same-id execution and start a new run. Migrated on the start path to a
    /// TERMINATE_EXISTING conflict policy (workflow_id_dedup.go:251-262 @
    /// v1.31.0). Appended LAST per postcard positional discipline.
    TerminateIfRunning,
}

/// Request to create a brand-new workflow execution.
///
/// By the time this reaches the kernel, the runtime has
/// already resolved the namespace, assigned a run ID, and
/// performed idempotency checks.
///
/// See `docs/architecture/010-history-as-authority.md`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StartRequest {
    /// Composite storage key for this run.
    pub run_key: RunKey,
    /// Thresholds for the Advice on a sync-matched first workflow task, which
    /// starts in the same transition with a History Size of `0`.
    pub advice_policy: ContinueAsNewAdvicePolicy,
    /// Namespace that owns the execution.
    pub namespace_id: NamespaceId,
    /// User-assigned workflow identifier.
    pub workflow_id: WorkflowId,
    /// Unique identifier for this specific run.
    pub run_id: RunId,
    /// Workflow type name (maps to an SDK handler).
    pub workflow_type: WorkflowType,
    /// Task queue where workflow tasks will be dispatched.
    pub task_queue: TaskQueueName,
    /// Arguments passed to the workflow function.
    pub input: Payloads,
    /// Headers supplied on the start request and recorded in the first event.
    pub header: Option<Headers>,
    /// Unindexed key-value metadata attached to the execution.
    pub memo: Memo,
    /// Indexed attributes for visibility queries.
    pub search_attributes: SearchAttributes,
    /// Chain limit, including continue-as-new. Zero and absence are both
    /// unlimited, but only a supplied zero appears in start history.
    pub workflow_execution_timeout: Option<Duration>,
    /// Resolved run limit. A present zero survives in history without a timer.
    pub workflow_run_timeout: Option<Duration>,
    /// Maximum time a worker may hold a workflow task before
    /// the server considers it timed out.
    pub workflow_task_timeout: Duration,
    /// Retry policy governing automatic retries on failure.
    pub retry_policy: Option<RetryPolicy>,
    /// Conflict policy to apply when a running execution already exists.
    pub conflict_policy: WorkflowIdConflictPolicy,
    /// Reuse policy to apply when a closed execution already exists.
    pub reuse_policy: WorkflowIdReusePolicy,
    /// Optional deployment for versioned task routing.
    pub deployment: Option<DeploymentId>,
    /// Optional build identifier for versioned task routing.
    pub build_id: Option<BuildId>,
    /// Versioning override applied at workflow start.
    pub versioning_override: Option<VersioningOverride>,
    /// Delay before the first workflow task may be dispatched.
    pub workflow_start_delay: Option<Duration>,
    /// Completion callbacks registered by the start request.
    pub completion_callbacks: Vec<CompletionCallback>,
    /// UI-facing metadata registered at start.
    pub user_metadata: Option<UserMetadata>,
    /// Links attached to the start event.
    pub links: Vec<Link>,
    /// Options applied when this start resolves to an existing running workflow.
    pub on_conflict_options: Option<OnConflictOptions>,
    /// Matching priority metadata for tasks derived from this workflow.
    pub priority: Option<Priority>,
    /// Why this run was created — authored onto its
    /// `WorkflowExecutionStarted.Initiator`. `None` for a fresh client start.
    #[serde(default)]
    pub initiator: Option<ContinueAsNewInitiator>,
    /// Current retry attempt number (1-based).
    pub attempt: u32,
    /// Run ID of the previous run if this is a continue-as-new
    /// or retry.
    pub continued_execution_run_id: Option<RunId>,
    /// Run ID of the very first run in the execution chain.
    pub first_execution_run_id: Option<RunId>,
    /// Parent run identity if this start creates a child workflow.
    pub parent_run_key: Option<RunKey>,
    /// Parent workflow ID if this start creates a child workflow.
    pub parent_workflow_id: Option<WorkflowId>,
    /// Parent run ID if this start creates a child workflow.
    pub parent_run_id: Option<RunId>,
    /// Parent namespace if this start creates a child workflow.
    pub parent_namespace_id: Option<NamespaceId>,
    /// Parent namespace NAME, authored onto the child's WorkflowExecutionStarted
    /// as `ParentWorkflowNamespace` (the corpus asserts the name, not the id).
    /// Resolved by the runtime child orchestrator; `None` for top-level starts.
    #[serde(default)]
    pub parent_namespace_name: Option<String>,
    /// Event ID of the parent initiation event for child starts.
    pub parent_initiated_event_id: i64,
    /// Root workflow ID authored onto the start event when the source run has
    /// a parent; absent roots canonicalize to self during apply/replay.
    pub root_workflow_id: Option<WorkflowId>,
    /// Root run ID authored with `root_workflow_id`.
    pub root_run_id: Option<RunId>,
    /// Original run, which is the new run itself: `None` records its own ID. Only a
    /// reset keeps another run's, and a reset doesn't use this command. A start that
    /// 0.9.1 stored for a run after another one names the first run of the chain.
    pub original_execution_run_id: Option<RunId>,
    /// Failure carried forward from the predecessor run.
    pub continued_failure: Option<Payload>,
    /// Completion result carried forward from the predecessor run.
    pub last_completion_result: Option<Payloads>,
    /// Wall-clock `started_at` of the very first run in the
    /// execution chain.
    pub first_run_started_at: Option<OffsetDateTime>,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
    /// Client-authored cron expression used to compute the first WFT backoff.
    ///
    /// This is distinct from `cron_schedule` below because Tokeira's schedule
    /// engine also uses the serialized `cron_schedule` marker for
    /// schedule-originated runs. Only client cron should delay the first WFT.
    pub client_cron_schedule: Option<String>,
    /// Schedule ID that triggered this start, if any. This is serialized as
    /// Temporal's legacy `cron_schedule` marker for schedule-originated runs.
    pub cron_schedule: Option<String>,
    /// Runtime-admitted eager-start decision before the kernel's safety clamp.
    ///
    /// The kernel may preserve `true` only when this same transition starts the
    /// first workflow task for an inline worker. It never promotes `false`
    /// (`service/history/api/startworkflow/api.go` and
    /// `service/history/historybuilder/event_factory.go @ v1.31.0`).
    #[serde(default)]
    pub eager_execution_accepted: bool,
    /// Worker identity reserved by the runtime for synchronous first-WFT delivery.
    pub reserved_poller_identity: Option<ReservedPollerIdentity>,
    /// Runtime-resolved versioning decision inherited from a predecessor run.
    ///
    /// Registry and task-queue membership reads happen before this request is
    /// constructed; the kernel only records and applies the concrete result.
    #[serde(default, with = "crate::state::versioning_with_revisions")]
    pub inherited_versioning_info: Option<WorkflowVersioningInfo>,
}

/// Request to create a brand-new workflow with an update already admitted —
/// the fresh-start leg of Update-with-Start (`ExecuteMultiOperation`). One
/// command = one transition = one commit: a crash can never leave a started
/// run without its update or an admitted update without its run (the
/// `Command::SignalWithStart` atomicity precedent; raised and accepted in
/// `.kiro/specs/api-conformance-multi-operation`). Admission is pure state —
/// v1.31.0 writes NO update event on this path (the corpus pins UWS histories
/// starting `1 WorkflowExecutionStarted / 2 WorkflowTaskScheduled` with no
/// admitted event), and the first workflow task is the delivery vehicle.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StartAndUpdateRequest {
    /// The start leg, applied exactly as a standalone start.
    pub start: StartRequest,
    /// Update id admitted into the new run's `admitted_updates` within the
    /// same transition.
    pub update_id: String,
}

/// Request to create a brand-new workflow and immediately deliver a signal.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SignalWithStartRequest {
    pub run_key: RunKey,
    /// Thresholds for the Advice on a sync-matched first workflow task.
    pub advice_policy: ContinueAsNewAdvicePolicy,
    pub namespace_id: NamespaceId,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub workflow_type: WorkflowType,
    pub task_queue: TaskQueueName,
    pub input: Payloads,
    pub memo: Memo,
    pub search_attributes: SearchAttributes,
    /// Preserves a supplied zero on the start branch, as on [`StartRequest`].
    pub workflow_execution_timeout: Option<Duration>,
    /// Resolved run limit with the same presence rules as [`StartRequest`].
    pub workflow_run_timeout: Option<Duration>,
    pub workflow_task_timeout: Duration,
    pub retry_policy: Option<RetryPolicy>,
    pub conflict_policy: WorkflowIdConflictPolicy,
    pub reuse_policy: WorkflowIdReusePolicy,
    pub header: Option<Headers>,
    pub deployment: Option<DeploymentId>,
    pub build_id: Option<BuildId>,
    pub versioning_override: Option<VersioningOverride>,
    pub workflow_start_delay: Option<Duration>,
    pub user_metadata: Option<UserMetadata>,
    pub links: Vec<Link>,
    pub priority: Option<Priority>,
    #[serde(default)]
    pub initiator: Option<ContinueAsNewInitiator>,
    pub cron_schedule: Option<String>,
    pub attempt: u32,
    pub continued_execution_run_id: Option<RunId>,
    pub first_execution_run_id: Option<RunId>,
    pub parent_run_key: Option<RunKey>,
    pub parent_workflow_id: Option<WorkflowId>,
    pub parent_run_id: Option<RunId>,
    pub parent_namespace_id: Option<NamespaceId>,
    #[serde(default)]
    pub parent_namespace_name: Option<String>,
    pub parent_initiated_event_id: i64,
    pub root_workflow_id: Option<WorkflowId>,
    pub root_run_id: Option<RunId>,
    pub original_execution_run_id: Option<RunId>,
    pub continued_failure: Option<Payload>,
    pub last_completion_result: Option<Payloads>,
    pub first_run_started_at: Option<OffsetDateTime>,
    pub request: RequestContext,
    pub now: OffsetDateTime,
    pub client_cron_schedule: Option<String>,
    pub signal_name: String,
    pub signal_input: Payloads,
}

/// Request to deliver a signal to a running workflow.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SignalRequest {
    /// Name of the signal (matched by the SDK handler).
    pub signal_name: String,
    /// Payload arguments for the signal handler.
    pub input: Payloads,
    /// SDK-authored metadata delivered with the signal.
    pub header: Option<Headers>,
    /// History-event links associated with this signal.
    ///
    /// Temporal stores signal links on the outer `HistoryEvent.links`, not in
    /// `WorkflowExecutionSignaledEventAttributes`
    /// (`service/history/historybuilder/event_factory.go @ v1.31.0`).
    pub links: Vec<Link>,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// The refusal of an update request that carries completion callbacks and no
/// request id, verbatim (`service/history/workflow/update/validation.go:47-54`
/// and `update.go:390-395 @ v1.32.0`).
pub const UPDATE_CALLBACKS_WITHOUT_REQUEST_ID: &str =
    "invalid *update.Request: request_id is required when completion_callbacks are set";

/// Request to deliver a workflow update (synchronous mutation).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpdateRequest {
    /// Caller-assigned identifier for this update instance.
    pub update_id: String,
    /// Name of the update handler on the workflow.
    pub update_name: String,
    /// Payload arguments for the update handler.
    pub input: Payloads,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
    /// The update limits the runtime resolved for this admission
    /// (`signal-update-limits`).
    #[serde(default)]
    pub limits: crate::limits::UpdateLimits,
    /// The request's protobuf-encoded size as a `temporal.api.update.v1.Request`,
    /// which the edge measured (criterion 2.11).
    #[serde(default)]
    pub request_bytes: u64,
    /// The request sizes of the run's admitted, unaccepted updates whose
    /// requests the owner's update registry holds, this update aside. Set by
    /// the lane from the state it loaded, immediately before the kernel
    /// applies the command; a value set by the caller is overwritten.
    #[serde(default)]
    pub in_flight_request_bytes: u64,
    /// Whether the runtime found the id admitted with no request held for it,
    /// a restart having lost the request: the kernel then admits this update
    /// as a new one, as v1.31.0 admits a retry after a reload
    /// ([`crate::forget_lost_updates`]). Without it, an admitted id is a
    /// duplicate.
    #[serde(default)]
    pub readmit: bool,
    /// The request carries completion callbacks and no request id. Callbacks
    /// are not registered, but v1.32.0 refuses such a request with the last
    /// of its request checks, after the update limits
    /// ([`UPDATE_CALLBACKS_WITHOUT_REQUEST_ID`]).
    #[serde(default)]
    pub callbacks_without_request_id: bool,
}

/// Identity of an external workflow that initiated a
/// cross-workflow operation (cancel, signal).
///
/// Recorded in history so operators can trace the origin of
/// cross-workflow interactions.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExternalWorkflowExecution {
    /// Namespace of the initiating workflow.
    pub namespace_id: NamespaceId,
    /// Workflow ID of the initiating workflow.
    pub workflow_id: WorkflowId,
    /// Run ID of the initiating workflow.
    pub run_id: RunId,
}

/// Request to cancel a running workflow.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CancelRequest {
    /// Human-readable reason for the cancellation.
    pub reason: String,
    /// If the cancel was initiated by another workflow, its
    /// identity is recorded here for history.
    pub external_initiator: Option<ExternalWorkflowExecution>,
    /// The initiator's `RequestCancelExternalWorkflowExecutionInitiated`
    /// event id, recorded on the target's `WorkflowExecutionCancelRequested`
    /// event (`ExternalInitiatedEventId: task.InitiatedEventID`,
    /// transfer_queue_active_task_executor.go:1552-1567 @ v1.31.0). Zero for
    /// direct RPC cancels.
    #[serde(default)]
    pub external_initiated_event_id: i64,
    /// Client-authored correlations recorded on the outer
    /// `WorkflowExecutionCancelRequested` history event.
    #[serde(default)]
    pub links: Vec<Link>,
    /// The caller's `first_execution_run_id`, exactly as sent. A closed run
    /// still takes the cancel as a no-op. An open run whose chain did not
    /// start with this run, compared as text with the standard form,
    /// refuses it before the already-requested no-op, and nothing is
    /// recorded. v1.32.0 never validates the ID; it compares it under the
    /// run's lock (service/history/api/requestcancelworkflow/api.go:31-81 @ v1.32.0).
    #[serde(default)]
    pub first_execution_run_id: Option<String>,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request to forcibly terminate a workflow without running
/// cancellation logic.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TerminateRequest {
    /// Human-readable reason for the termination.
    pub reason: String,
    /// Optional details payload (e.g. stack trace).
    pub details: Option<Payloads>,
    /// Identity of the caller who issued the termination.
    pub identity: String,
    /// Client-authored correlations recorded on the outer
    /// `WorkflowExecutionTerminated` history event.
    #[serde(default)]
    pub links: Vec<Link>,
    /// The caller's `first_execution_run_id`, exactly as sent. A closed run
    /// answers that it already completed. An open run whose chain did not
    /// start with this run, compared as text with the standard form,
    /// refuses the terminate, and nothing is recorded. v1.32.0 never
    /// validates the ID; it compares it under the run's lock
    /// (service/history/api/terminateworkflow/api.go:32-56 @ v1.32.0).
    #[serde(default)]
    pub first_execution_run_id: Option<String>,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request to reset a workflow to an earlier point in its
/// history, forking into a new run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResetRequest {
    /// History event ID to fork from. Events after this point
    /// are discarded in the new run.
    pub fork_event_id: i64,
    /// Pre-assigned run ID for the new (reset) run.
    pub new_run_id: RunId,
    /// Exclude signals from the post-fork event reapply (derived from
    /// `ResetReapplyType`/`ResetReapplyExcludeTypes`,
    /// service/history/api/resetworkflow/api.go:233-259 @ v1.32.0).
    #[serde(default)]
    pub reapply_exclude_signal: bool,
    /// Exclude updates from the post-fork event reapply.
    #[serde(default)]
    pub reapply_exclude_update: bool,
    /// Exclude Nexus operation events from the post-fork event reapply. Only
    /// the exclude list sets it: the deprecated `NONE` and `SIGNAL` reapply
    /// types keep Nexus events
    /// (service/history/api/resetworkflow/api.go:233-259 @ v1.32.0).
    #[serde(default)]
    pub reapply_exclude_nexus: bool,
    /// Excluding every type skips the base's tail and all later runs. If the
    /// base is current, child events and options updates flushed by termination
    /// are still eligible for reapply
    /// (service/history/ndc/workflow_resetter.go:179-203,730-734,1038-1102,1380-1391 @ v1.32.0).
    #[serde(default)]
    pub reapply_exclude_all: bool,
    /// Ordered changes of the successor's options, applied before its fresh WFT.
    #[serde(default)]
    pub post_reset_options: Vec<PostResetOptions>,
    /// The run the workflow's current pointer named when the runtime admitted
    /// the reset, open or closed, or `None` when there was no pointer.
    ///
    /// The kernel ignores it. The lane hands it to the successor's
    /// materialization, which makes the successor current only while the
    /// pointer still names this run, so a start that lands after the reset's
    /// commit on its base keeps the pointer (`bounded-bulk-writes` criterion 2.13).
    #[serde(default)]
    pub expected_current_run_key: Option<RunKey>,
    /// Human-readable reason for the reset.
    pub reason: String,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request to pause a running workflow.
///
/// While paused, no new workflow tasks are dispatched and
/// activity tasks are stamped to invalidate in-flight
/// deliveries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PauseWorkflowRequest {
    /// Identity of the caller who issued the pause.
    pub identity: String,
    /// Human-readable reason for the pause.
    pub reason: String,
    /// Attribution only. A later pause may legitimately reuse the same id.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request to resume a paused workflow.
///
/// Re-dispatches all pending activity tasks and schedules a
/// new workflow task if none is pending.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnpauseWorkflowRequest {
    /// Identity of the caller who issued the unpause.
    pub identity: String,
    /// Human-readable reason for the unpause.
    pub reason: String,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request to update timeout and routing options on a
/// pending activity without canceling it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpdateActivityOptionsRequest {
    /// Pending activities selected from one authoritative state image.
    pub target: ActivityControlTarget,
    /// New task queue, if changing.
    pub task_queue: FieldChange<TaskQueueName>,
    /// New schedule-to-close timeout, if changing.
    pub schedule_to_close_timeout: FieldChange<Option<Duration>>,
    /// New schedule-to-start timeout, if changing.
    pub schedule_to_start_timeout: FieldChange<Option<Duration>>,
    /// New start-to-close timeout, if changing.
    pub start_to_close_timeout: FieldChange<Option<Duration>>,
    /// New heartbeat timeout, if changing.
    pub heartbeat_timeout: FieldChange<Option<Duration>>,
    /// Retry-policy fields selected by the request field mask.
    pub retry_policy: ActivityRetryPolicyPatch,
    /// Original options resolved from each matching schedule event.
    ///
    /// Populated only for `restore_original`; the runtime owns the history
    /// read, while the kernel applies the supplied snapshots atomically.
    pub original_options: BTreeMap<String, ActivityOriginalOptions>,
    /// Whether this request restores the supplied original options rather than
    /// applying field changes.
    pub restore_original_options: bool,
    /// Concrete retry eligibility times computed by the runtime for scheduled
    /// matches whose timers must be regenerated.
    pub reschedule_at: BTreeMap<String, OffsetDateTime>,
    /// Caller-supplied request context for tracing. Its request ID is not recorded.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
    /// Raw activity Priority patch selected by the request field mask.
    #[serde(default)]
    pub priority: ActivityPriorityPatch,
}

/// Field-mask intent for raw per-activity Priority.
///
/// Nested fields remain unresolved until the kernel applies one atomic
/// type/all-target transition. This is required because matching activities
/// may hold different raw Priority values; collapsing the patch at the edge
/// would merge against only one stale snapshot.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum ActivityPriorityPatch {
    /// No Priority path was selected.
    #[default]
    Unchanged,
    /// Replace the complete Priority; `None` clears it.
    Replace(Option<Priority>),
    /// Merge only selected fields into each activity's current raw Priority.
    Patch {
        /// Selected priority key value.
        priority_key: Option<i32>,
        /// Selected fairness key value.
        fairness_key: Option<String>,
        /// Selected fairness weight value.
        fairness_weight: Option<f32>,
    },
}

impl ActivityPriorityPatch {
    /// Apply the transport field-mask intent to one activity's raw Priority.
    ///
    /// A nested update against an absent Priority begins from the proto's
    /// zero-valued message, matching `mergeActivityOptions`
    /// (`service/history/api/updateactivityoptions/api.go @ v1.31.0`).
    pub fn apply_to(&self, priority: &mut Option<Priority>) {
        match self {
            Self::Unchanged => {}
            Self::Replace(replacement) => priority.clone_from(replacement),
            Self::Patch {
                priority_key,
                fairness_key,
                fairness_weight,
            } => {
                let patch = PriorityPatch {
                    priority_key: *priority_key,
                    fairness_key: fairness_key.clone(),
                    fairness_weight: *fairness_weight,
                };
                *priority = Some(patch.applied_to(priority.as_ref()));
            }
        }
    }
}

/// Facts about a retry subpath that the normalized intervals cannot express.
/// A legacy update can target activities with different attempt limits, so
/// even malformed intervals must wait for the per-activity check.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActivityRetryIntervalChecks {
    /// The selected initial interval has seconds and nanos of opposite signs.
    pub initial_mixed_signs: bool,
    /// The selected maximum interval has seconds and nanos of opposite signs.
    pub maximum_mixed_signs: bool,
}

/// Field-mask patch for one activity retry policy.
///
/// Keeping nested fields explicit lets a type-targeted request merge against
/// each matching activity's current policy without the edge first collapsing
/// distinct policies into one replacement value.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ActivityRetryPolicyPatch {
    /// Present for any wire subpath, including one with no writable field.
    /// This is input to the command only. The activity stores just its policy.
    pub interval_checks: Option<ActivityRetryIntervalChecks>,
    /// Replace the complete policy when the mask selects `retry_policy`.
    pub replacement: FieldChange<Option<RetryPolicy>>,
    /// Replace only `initial_interval`.
    pub initial_interval: FieldChange<Duration>,
    /// Replace only `backoff_coefficient`.
    pub backoff_coefficient: FieldChange<f64>,
    /// Replace only `maximum_interval`.
    pub maximum_interval: FieldChange<Option<Duration>>,
    /// Replace only `maximum_attempts`.
    pub maximum_attempts: FieldChange<u32>,
    /// Replace only `non_retryable_error_types`.
    pub non_retryable_error_types: FieldChange<Vec<String>>,
}

impl ActivityRetryPolicyPatch {
    // A replacement alone bypasses history validation. A child path still
    // counts when the mask also selects its parent (common/util/proto.go:50-65,
    // service/history/api/updateactivityoptions/api.go:204-212 @ v1.32.0).
    pub(crate) fn has_subpath(&self) -> bool {
        self.interval_checks.is_some()
            || !matches!(self.initial_interval, FieldChange::Unchanged)
            || !matches!(self.backoff_coefficient, FieldChange::Unchanged)
            || !matches!(self.maximum_interval, FieldChange::Unchanged)
            || !matches!(self.maximum_attempts, FieldChange::Unchanged)
            || !matches!(self.non_retryable_error_types, FieldChange::Unchanged)
    }

    /// Apply this field-mask patch to an activity retry policy in place.
    ///
    /// Runtime backoff calculation and kernel application share the merge and
    /// duration cap. Only the kernel checks validity against the authoritative
    /// activity. A patch cannot clear the policy and edit its fields together.
    pub fn apply_to(&self, policy: &mut Option<RetryPolicy>) -> Result<(), &'static str> {
        match &self.replacement {
            FieldChange::Set(replacement) => *policy = replacement.clone(),
            FieldChange::Clear => *policy = None,
            FieldChange::Unchanged => {}
        }

        if !self.has_subpath() {
            return Ok(());
        }
        // History always constructs a base from the stored scalar fields,
        // even if no policy was supplied at schedule time. Using schedule
        // defaults here would invent a coefficient and mask a refusal
        // (service/history/api/updateactivityoptions/api.go:186-212 @ v1.32.0).
        if policy.is_none() && !matches!(self.replacement, FieldChange::Unchanged) {
            return Err("RetryPolicy is not provided");
        }
        let policy = policy.get_or_insert_with(|| RetryPolicy {
            initial_interval: Duration::ZERO,
            backoff_coefficient: 0.0,
            maximum_interval: None,
            maximum_attempts: 0,
            non_retryable_error_types: Vec::new(),
        });
        if let FieldChange::Set(value) = &self.initial_interval {
            policy.initial_interval = *value;
        }
        if let FieldChange::Set(value) = &self.backoff_coefficient {
            policy.backoff_coefficient = *value;
        }
        match &self.maximum_interval {
            FieldChange::Set(value) => policy.maximum_interval = *value,
            FieldChange::Clear => policy.maximum_interval = None,
            FieldChange::Unchanged => {}
        }
        if let FieldChange::Set(value) = &self.maximum_attempts {
            policy.maximum_attempts = *value;
        }
        if let FieldChange::Set(value) = &self.non_retryable_error_types {
            policy.non_retryable_error_types.clone_from(value);
        }
        // Backoff calculation and the stored policy must use the same cap.
        // A single attempt skips validation, including the duration cap
        // (common/retrypolicy/retry_policy.go:109-123,
        // common/primitives/timestamp/duration.go:10-12,82-85 @ v1.32.0).
        if policy.maximum_attempts != 1 {
            const LIMIT: Duration = Duration::days(100 * 365);
            policy.initial_interval = policy.initial_interval.min(LIMIT);
            policy.maximum_interval = policy.maximum_interval.map(|value| value.min(LIMIT));
        }
        Ok(())
    }
}

/// Deterministic target selector for workflow-scoped activity management.
///
/// The kernel evaluates the selector against one authoritative state image so
/// a type/all operation cannot partially commit when the matching set changes.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ActivityControlTarget {
    /// Select one exact activity identifier.
    Id(String),
    /// Select every pending activity with the exact activity type.
    Type(String),
    /// Select every pending activity in the run.
    All,
}

impl ActivityControlTarget {
    /// Whether this selector matches a single pending activity.
    ///
    /// Shared by the kernel, runtime, and edge so the same activity set is
    /// resolved at every layer — a divergent predicate would let the runtime
    /// precompute options/reschedule maps for a different set than the kernel
    /// mutates.
    pub fn matches(&self, activity: &ActivityState) -> bool {
        match self {
            Self::Id(activity_id) => activity.activity_id == *activity_id,
            Self::Type(activity_type) => activity.activity_type == *activity_type,
            Self::All => true,
        }
    }

    /// Human-readable label for activity-not-found diagnostics.
    pub fn label(&self) -> String {
        match self {
            Self::Id(activity_id) => activity_id.clone(),
            Self::Type(activity_type) => format!("type={activity_type}"),
            Self::All => "all activities".to_string(),
        }
    }
}

/// Original activity options resolved from the first schedule event.
///
/// The runtime performs the history read and supplies this deterministic value
/// only when reset requests `restore_original_options`; the kernel never reads
/// storage or fabricates historical defaults.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityOriginalOptions {
    /// Original task queue.
    pub task_queue: TaskQueueName,
    /// Original schedule-to-close timeout.
    pub schedule_to_close_timeout: Option<Duration>,
    /// Original schedule-to-start timeout.
    pub schedule_to_start_timeout: Option<Duration>,
    /// Original start-to-close timeout.
    pub start_to_close_timeout: Option<Duration>,
    /// Original heartbeat timeout.
    pub heartbeat_timeout: Option<Duration>,
    /// Original retry policy.
    pub retry_policy: Option<RetryPolicy>,
    /// Original raw Priority override from the schedule event.
    #[serde(default)]
    pub priority: Option<Priority>,
}

/// Request to pause one or more matching activities. Paused activities are not
/// dispatched until explicitly unpaused.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PauseActivityRequest {
    /// Wire id for this pause, independent of the tracing id. Legacy
    /// callers and workflow rules may supply the empty string.
    pub pause_request_id: String,
    /// Activities to pause (at least one must match the open set).
    pub target: ActivityControlTarget,
    /// Identity of the caller who issued the pause.
    pub identity: String,
    /// Human-readable reason for the pause.
    pub reason: String,
    /// Caller-supplied request context for tracing. Its request ID is not recorded.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
    /// Namespace workflow rule that caused the pause, or `None` for a manual request.
    #[serde(default)]
    pub rule_id: Option<String>,
}

/// Request to resume matching paused activities and re-dispatch scheduled ones.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnpauseActivityRequest {
    /// Activities to unpause (at least one pending activity must match).
    pub target: ActivityControlTarget,
    /// Whether to reset the attempt baseline to one.
    pub reset_attempts: bool,
    /// Whether to clear the latest heartbeat details immediately.
    pub reset_heartbeat: bool,
    /// Runtime-selected time at which scheduled matches become eligible for
    /// dispatch. Supplying the concrete time keeps jitter outside the kernel.
    pub dispatch_at: OffsetDateTime,
    /// Caller-supplied request context for tracing. Its request ID is not recorded.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request to reset matching pending activities back to attempt 1.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResetActivityRequest {
    /// Activities to reset (at least one must match the open set).
    pub target: ActivityControlTarget,
    /// Whether to clear heartbeat progress when the next instance is prepared.
    pub reset_heartbeat: bool,
    /// Whether a paused activity remains paused after reset.
    pub keep_paused: bool,
    /// Runtime-selected time at which scheduled matches become eligible for
    /// dispatch. Supplying the concrete time keeps jitter outside the kernel.
    pub dispatch_at: OffsetDateTime,
    /// Original per-activity options resolved by the runtime from schedule
    /// history. Empty means options are not being restored.
    pub original_options: BTreeMap<String, ActivityOriginalOptions>,
    /// Whether every selected activity must restore the options above.
    pub restore_original_options: bool,
    /// Caller-supplied request context for tracing. Its request ID is not recorded.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request to update execution-level options such as
/// versioning overrides and completion callbacks.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UpdateExecutionOptionsRequest {
    /// Versioning override change.
    pub versioning_override: VersioningOverrideChange,
    /// Completion callbacks change.
    pub completion_callbacks: FieldChange<Vec<CompletionCallback>>,
    /// Completion callbacks to append without replacing existing registrations.
    pub attached_completion_callbacks: Vec<CompletionCallback>,
    /// Links to append without replacing existing start/event links.
    pub attached_links: Vec<Link>,
    /// Optional request ID to attach for correlation.
    pub attached_request_id: Option<String>,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
    /// Workflow Priority patch selected by the request field mask.
    #[serde(default)]
    pub priority: FieldChange<PriorityPatch>,
    /// Maximum total callback registrations after append-only attachments.
    ///
    /// The caller resolves this configuration before entering the pure kernel.
    /// `None` preserves the generic execution-options update contract, which
    /// does not attach callbacks through conflict resolution.
    #[serde(default)]
    pub completion_callback_limit: Option<usize>,
}

/// Thresholds behind the continue-as-new Advice, resolved by the runtime and
/// handed to the kernel as operands so the pure transition reads no
/// configuration (continue-as-new-advice, Requirement 2.12).
///
/// The v1.31.0 defaults are `limit.historySize.suggestContinueAsNew` (4 MiB),
/// `limit.historyCount.suggestContinueAsNew` (4096), and
/// ceil(`history.maxTotalUpdates` × `history.maxTotalUpdates.suggestContinueAsNewThreshold`)
/// = ceil(2000 × 0.9) = 1800 (`common/dynamicconfig/constants.go:370-375, 412-417,
/// 2299-2308 @ v1.31.0`); the runtime pins them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ContinueAsNewAdvicePolicy {
    /// `HISTORY_SIZE_TOO_LARGE` when the History Size reaches this many bytes.
    pub history_size_threshold_bytes: i64,
    /// `TOO_MANY_HISTORY_EVENTS` when the next event id reaches this value.
    pub history_count_threshold: i64,
    /// `TOO_MANY_UPDATES` when in-flight plus completed updates reach this
    /// value; `0` disables the reason (`registry.go:497-500 @ v1.31.0`).
    pub total_updates_suggest_threshold: u32,
    /// Namespace notification setting for starts that bypass matching.
    /// Inline, eager and synthetic reset starts still evaluate the target
    /// flag (service/history/workflow/workflow_task_state_machine.go:883-887 @ v1.32.0).
    pub target_version_changed_enabled: bool,
}

impl ContinueAsNewAdvicePolicy {
    /// The v1.31.0 defaults: 4 MiB, 4096 events, and ceil(2000 × 0.9) = 1800
    /// updates (`common/dynamicconfig/constants.go:370-375, 412-417, 2299-2308
    /// @ v1.31.0`). The kernel also reads the notification setting when a
    /// task starts without matching. It defaults to enabled
    /// (`common/dynamicconfig/constants.go:1020-1024 @ v1.32.0`).
    pub const V1_31_0: Self = Self {
        history_size_threshold_bytes: 4 * 1024 * 1024,
        history_count_threshold: 4 * 1024,
        total_updates_suggest_threshold: 1800,
        target_version_changed_enabled: true,
    };
}

/// Request from the runtime indicating a worker has picked
/// up a workflow task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StartWorkflowTaskRequest {
    /// The polling worker can report a build without opting into routing.
    #[serde(default)]
    pub worker_version: Option<WorkerVersionStamp>,
    /// Logical task sequence that must match the pending WFT.
    pub logical_seq: tokeira_types::LogicalTaskSeq,
    /// Identity of the worker that started the task.
    pub worker_identity: WorkerIdentity,
    /// Runtime-generated idempotency key for this task start.
    pub request_id: String,
    /// Persisted History Size read with the run before this command; the
    /// kernel records it and derives the Advice from it.
    pub history_size_bytes: i64,
    /// Thresholds in force at this start.
    pub advice_policy: ContinueAsNewAdvicePolicy,
    /// If set, the worker's deployment version differs from the run's effective version.
    pub deployment_transition: Option<VersionTarget>,
    /// Routing revision attached to the deployment transition decision.
    pub deployment_transition_revision_number: Option<i64>,
    /// Queue from which the runtime delivered this task.
    ///
    /// A task starting outside the recorded sticky queue clears sticky
    /// affinity (`recordworkflowtaskstarted/api.go:115-149 @ v1.31.0`).
    pub polled_task_queue: TaskQueueName,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
    /// Whether target-change notification is enabled for this namespace.
    /// Runtime resolves the conformance policy before kernel invocation.
    #[serde(default)]
    pub target_version_changed_enabled: bool,
    /// Revision selected with the routing target, even on pinned dispatch.
    /// Starts that bypass matching pass -1.
    #[serde(default)]
    pub target_revision_number: i64,
    /// Current/Ramping routing target offered to the workflow. `None` means
    /// the resolved unversioned target.
    #[serde(default)]
    pub target_deployment_version: Option<WorkerDeploymentVersionRef>,
}

/// Request to clear a run's sticky affinity (`ResetStickyTaskQueue`
/// @ v1.31.0; sticky raise S5).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ResetStickyRequest {
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Sticky execution attributes from a workflow-task completion
/// (`StickyExecutionAttributes` @ v1.31.0; sticky raise S1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StickySpec {
    /// The completion's version came only from the deprecated deployment field.
    /// History uses that fallback, but the sticky gate sees an unversioned worker
    /// (service/history/api/respondworkflowtaskcompleted/api.go:222,357 @ v1.32.0).
    #[serde(default)]
    pub legacy_deployment: bool,
    /// The sticky task queue the completing worker polls; the next WFT is
    /// dispatched onto this queue while the affinity holds.
    pub queue: TaskQueueName,
    /// How long a sticky-dispatched WFT may sit unstarted before it times
    /// out with `WorkflowTaskTimedOut(SCHEDULE_TO_START)` and reschedules on
    /// the normal queue.
    pub schedule_to_start_timeout: Duration,
}

/// Request to apply an already-decided Worker Deployment transition.
///
/// The runtime computes whether an activity-start poller should move the
/// workflow toward a different deployment by reading live routing config. The
/// kernel only receives the resulting target and revision, then performs the
/// authoritative state mutation in one fenced transition. This keeps the
/// activity-start path aligned with Temporal's mutable-state contract without
/// letting runtime code mutate per-run correctness state directly
/// (`service/history/api/recordactivitytaskstarted/api.go:75 @ v1.31.0`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StartDeploymentTransitionRequest {
    /// The poller's target, including a move to unversioned workers.
    pub target: VersionTarget,
    /// Routing revision that justified this transition.
    ///
    /// This is the activity dispatch revision, not a freshly-loaded registry
    /// revision. Temporal uses the dispatch-time revision to distinguish a
    /// non-backlogged activity from one that is ahead of the workflow-task
    /// target (`service/history/api/recordactivitytaskstarted/api.go:188 @
    /// v1.31.0`).
    pub revision_number: i64,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Runtime-supplied cron continue-as-new successor metadata.
///
/// Cron parsing and wall-clock calendar math stay in runtime. The kernel only
/// records the already-decided successor identity and first-WFT delay in
/// history, matching Temporal's cron continuation handoff
/// (`service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1383 @ v1.31.0`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CronContinuation {
    /// Retry decision retained on a failed close even when cron continues the chain.
    /// Successful completion ignores this value; callers use `RetryPolicyNotSet`.
    /// See `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:779-809 @ v1.31.0`.
    pub failure_retry_state: RetryState,
    /// Run ID authored into the predecessor's Completed or Failed close event.
    pub new_run_id: RunId,
    /// Concrete delay before the successor's first workflow task may fire.
    pub first_workflow_task_backoff: Duration,
    /// Original workflow input to feed into the cron successor.
    pub input: Payloads,
    /// Client-authored cron expression preserved on the successor start event.
    pub cron_schedule: String,
}

/// Runtime-supplied workflow retry decision for a failing run.
///
/// The retry *evaluation* — non-retryable error-type match, maximum attempts,
/// execution-expiration cap, and backoff magnitude — is wall-clock- and
/// policy-dependent and stays in the runtime (`service/history/workflow/retry.go`
/// @ v1.31.0), mirroring how [`CronContinuation`] keeps calendar math out of the
/// kernel. The kernel only records the outcome on `WorkflowExecutionFailed`:
/// either the successor run id (retry continues) or the terminal `RetryState`.
///
/// The first-workflow-task backoff is deliberately absent. The runtime decides
/// it once, from the policy, the attempt and the delay that the failure asks
/// for, and the successor's start carries it, which commits with this close.
/// Don't compute it again from the policy and the attempt: that loses the
/// failure's `next_retry_delay` (`service/history/workflow/retry.go:55-113
/// @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RetryContinuation {
    /// The retry policy continues the chain. `new_run_id` is authored into the
    /// failed run's `new_execution_run_id` and becomes the successor run.
    Retry {
        /// Run ID minted by the runtime for the attempt-N+1 successor.
        new_run_id: RunId,
    },
    /// The chain ends. `retry_state` is the reason the run will not retry
    /// (`MaximumAttemptsReached`, `NonRetryableFailure`, `Timeout`, or
    /// `RetryPolicyNotSet`).
    Terminal {
        /// Terminal retry outcome recorded on the failed event.
        retry_state: RetryState,
    },
}

/// A parked worker or an eager caller that receives the first workflow task.
/// Successor recipes only persist the identity. A reservation belongs to a
/// live poll on the execution owner and cannot cross a durable handoff.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ReservedPollerIdentity {
    /// Identity admitted for direct delivery.
    pub identity: WorkerIdentity,
    /// Eager callers have no matching poll and supply no stamp.
    #[serde(skip)]
    pub worker_version: Option<WorkerVersionStamp>,
    /// The routing answer that chose the poll. An eager first task bypasses
    /// matching and has none.
    #[serde(skip)]
    pub target: Option<ReservedStartTarget>,
}

impl From<WorkerIdentity> for ReservedPollerIdentity {
    fn from(identity: WorkerIdentity) -> Self {
        Self {
            identity,
            worker_version: None,
            target: None,
        }
    }
}

/// What a start records for the poll that its lane reserved.
///
/// It holds the operands that [`StartWorkflowTaskRequest`] gives a published
/// task's start, taken from the one reading of the queue's routing that also
/// chose the poll. The run, its Started event and the poll therefore agree even
/// if routing changes before the commit.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReservedStartTarget {
    /// The move to the poll's version, with the revision it dispatched at.
    /// `None` when the run is already there, or is pinned.
    pub deployment_transition: Option<(crate::VersionTarget, i64)>,
    /// The version that the queue routes this workflow to.
    pub target_deployment_version: Option<crate::WorkerDeploymentVersionRef>,
    /// The routing revision of that version.
    pub target_revision_number: i64,
}

/// Deprecated structured worker-version stamp reported by an SDK.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerVersionStamp {
    /// SDK build identifier.
    pub build_id: String,
    /// Whether the worker opted into deprecated build-ID routing.
    pub use_versioning: bool,
}

impl WorkerVersionStamp {
    /// Only versioned stamps assign builds. Opted-out workers still appear
    /// in history (common/worker_versioning/worker_versioning.go:183-187,546-561 @ v1.32.0).
    pub fn assigned_build(&self) -> Option<BuildId> {
        (self.use_versioning && !self.build_id.is_empty()).then(|| BuildId(self.build_id.clone()))
    }

    /// Matching can reconstruct a versioned stamp from a bare build queue.
    /// A deployment build never supplies a legacy assignment.
    pub fn versioned(build: &BuildId) -> Self {
        Self {
            build_id: build.0.clone(),
            use_versioning: true,
        }
    }
}

/// Legacy worker-build metadata retained on a workflow-task completion.
///
/// v1.31.0 persists both fields on the completed event. Keeping the stamp
/// separate from `binary_checksum` preserves the distinction when an older SDK
/// supplies only the checksum (`history/v1/message.proto`,
/// `WorkflowTaskCompletedEventAttributes` fields 4-5).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskWorkerVersion {
    /// Deprecated binary checksum supplied by older SDKs.
    pub binary_checksum: String,
    /// Deprecated structured worker-version stamp, when supplied.
    pub stamp: Option<WorkerVersionStamp>,
}

/// Concrete limits for one workflow-task completion.
///
/// The runtime resolves policy before invoking the pure kernel. These values
/// are command input only and are never retained in workflow state.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskCompletionLimits {
    /// Maximum pending child executions, or `None` when disabled.
    pub pending_child_workflows: Option<usize>,
    /// Maximum pending activities, or `None` when disabled.
    pub pending_activities: Option<usize>,
    /// Maximum pending external signals, or `None` when disabled.
    pub pending_signals: Option<usize>,
    /// Maximum pending external cancellation requests, or `None` when disabled.
    pub pending_cancel_requests: Option<usize>,
    /// The size above which a command's payload field is over the blob size
    /// limit ([`crate::limits::effective_limit`] of `limit.blobSize.*`).
    #[serde(default = "default_blob_size_limit")]
    pub blob_size_limit: usize,
    /// The size above which a memo is over the memo size limit.
    #[serde(default = "default_memo_size_limit")]
    pub memo_size_limit: usize,
    /// `frontend.searchAttributesNumberOfKeysLimit`.
    #[serde(default = "default_search_attributes_keys_limit")]
    pub search_attributes_keys_limit: usize,
    /// `frontend.searchAttributesSizeOfValueLimit`.
    #[serde(default = "default_search_attribute_value_size_limit")]
    pub search_attribute_value_size_limit: usize,
    /// `frontend.searchAttributesTotalSizeLimit`.
    #[serde(default = "default_search_attributes_total_size_limit")]
    pub search_attributes_total_size_limit: usize,
    /// Maximum pending Nexus operations. v1.31.0 has no disabled value: a
    /// limit of 0 refuses every operation (`commands.go:173-181 @ v1.31.0`).
    #[serde(default = "default_pending_nexus_operations")]
    pub pending_nexus_operations: usize,
    /// The total update limit, checked when the worker accepts or rejects an
    /// update the run holds neither admitted nor accepted; 0 disables it
    /// (`TryResurrect`, `update/registry.go:238-249 @ v1.31.0`;
    /// `signal-update-limits` criterion 2.13).
    #[serde(default = "default_total_updates")]
    pub total_updates: usize,
}

fn default_blob_size_limit() -> usize {
    crate::limits::effective_limit(
        crate::limits::BLOB_SIZE_LIMIT_WARN,
        crate::limits::BLOB_SIZE_LIMIT_ERROR,
    )
}

fn default_memo_size_limit() -> usize {
    crate::limits::effective_limit(
        crate::limits::MEMO_SIZE_LIMIT_WARN,
        crate::limits::MEMO_SIZE_LIMIT_ERROR,
    )
}

fn default_search_attributes_keys_limit() -> usize {
    crate::limits::SEARCH_ATTRIBUTES_NUMBER_OF_KEYS_LIMIT
}

fn default_search_attribute_value_size_limit() -> usize {
    crate::limits::SEARCH_ATTRIBUTES_SIZE_OF_VALUE_LIMIT
}

fn default_search_attributes_total_size_limit() -> usize {
    crate::limits::SEARCH_ATTRIBUTES_TOTAL_SIZE_LIMIT
}

fn default_pending_nexus_operations() -> usize {
    crate::limits::PENDING_NEXUS_OPERATIONS_LIMIT
}

fn default_total_updates() -> usize {
    crate::limits::MAX_TOTAL_UPDATES
}

impl Default for WorkflowTaskCompletionLimits {
    fn default() -> Self {
        const DEFAULT_PENDING_COMMAND_LIMIT: usize = 2_000;
        Self {
            pending_child_workflows: Some(DEFAULT_PENDING_COMMAND_LIMIT),
            pending_activities: Some(DEFAULT_PENDING_COMMAND_LIMIT),
            pending_signals: Some(DEFAULT_PENDING_COMMAND_LIMIT),
            pending_cancel_requests: Some(DEFAULT_PENDING_COMMAND_LIMIT),
            blob_size_limit: default_blob_size_limit(),
            memo_size_limit: default_memo_size_limit(),
            search_attributes_keys_limit: default_search_attributes_keys_limit(),
            search_attribute_value_size_limit: default_search_attribute_value_size_limit(),
            search_attributes_total_size_limit: default_search_attributes_total_size_limit(),
            pending_nexus_operations: default_pending_nexus_operations(),
            total_updates: default_total_updates(),
        }
    }
}

/// What the edge measured on one command of a workflow-task completion, as
/// Temporal v1.31.0 measures it (`workflow-task-command-limits` criterion
/// 2.12). The kernel checks these where v1.31.0 checks them. Command input
/// only, never retained in workflow state.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandPayloadSizes {
    /// The command's limited payload field: an input, result, failure or
    /// marker details (criterion 2.1). `None` when the command has none, or
    /// for a Nexus operation to the system endpoint.
    pub payload: Option<usize>,
    /// ContinueAsNew and StartChild: the memo's encoded size.
    pub memo: Option<usize>,
    /// ContinueAsNew and StartChild: the search attributes as sent.
    pub search_attributes: Option<SearchAttributeSizes>,
    /// An upsert or ModifyWorkflowProperties: the upserted fields.
    pub upserted_fields: Option<UpsertedFieldSizes>,
    /// A protocol message: its body.
    pub protocol_message: Option<ProtocolMessageSize>,
}

/// A command's search attributes as `ValidateSize` measures them
/// (`common/searchattribute/validator.go:148-177 @ v1.31.0`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchAttributeSizes {
    /// The number of keys (`validator.go:60-75 @ v1.31.0`).
    pub keys: usize,
    /// Each value's data length, by key.
    pub value_sizes: BTreeMap<String, usize>,
    /// The map's encoded size.
    pub total: usize,
}

/// An upsert's fields, for its own blob check and the run's merged map.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UpsertedFieldSizes {
    /// Each field's key length plus its payload's data length, summed
    /// (`payloadsMapSize`, workflow_task_completed_handler.go:1318-1326 @
    /// v1.31.0).
    pub fields_size: usize,
    /// Each field the command sets, by key.
    pub set_fields: BTreeMap<String, PayloadSize>,
}

/// A payload's data length and encoded size.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PayloadSize {
    /// The data's length.
    pub data: usize,
    /// The payload's protobuf-encoded size.
    pub encoded: usize,
}

/// A protocol message's body (`workflow_task_completed_handler.go:358-365 @
/// v1.31.0`).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProtocolMessageSize {
    /// The encoded size of the body's `Any`.
    pub body: usize,
    /// The body's full message name, such as
    /// `temporal.api.update.v1.Acceptance`.
    pub type_name: String,
}

/// Completion-owned start operands. Absence means normal dispatch, even when
/// updates alone would otherwise select a speculative task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompletionWorkflowTaskStart {
    /// Authenticated resource limits, evaluated against the transition's final
    /// routing state on every OCC attempt. None denotes an unrestricted worker.
    pub scope: Option<CompletionWorkflowTaskScope>,
    /// Persisted history size read before submission and reused on OCC retries,
    /// as on the poll path; scope is evaluated separately against each run image.
    pub history_size_bytes: i64,
    /// Runtime-resolved continue-as-new thresholds for the new start.
    pub advice_policy: ContinueAsNewAdvicePolicy,
}

/// Pure, normalized projection of a scoped worker credential. Sticky queues
/// inherit their normal queue's authorization, just as a sticky poll does.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompletionWorkflowTaskScope {
    /// Namespace resolved by authentication, never inferred from a queue name.
    pub namespace_id: NamespaceId,
    /// Exact normal queues the credential may poll.
    pub normal_task_queues: Vec<TaskQueueName>,
    /// Exact deployment authorized for the credential.
    pub deployment: DeploymentId,
    /// Exact build authorized for the credential.
    pub build_id: BuildId,
}

/// Runtime-resolved eager policy and stable request IDs for one completion.
/// Reused unchanged on OCC retries; scope is checked against each run image.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct CompletionActivityStarts {
    /// Deployment policy, with any conformance override already applied.
    pub enabled: bool,
    /// Authenticated resource scope, independent of the inline workflow flag.
    pub scope: Option<CompletionWorkflowTaskScope>,
    /// Fresh request ID per eager ScheduleActivity command, keyed by activity ID.
    pub request_ids: BTreeMap<String, tokeira_types::Uuid>,
}

/// Fixed heartbeat-only workflow-task limit; only the harness may override it
/// (common/dynamicconfig/constants.go:2427-2431 @ v1.31.0).
pub const WORKFLOW_TASK_HEARTBEAT_TIMEOUT: Duration = Duration::minutes(30);

/// Completion operands resolved before submission and reused across OCC retries.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowTaskHeartbeat {
    /// Whether the original wire request had neither commands nor messages.
    pub wire_empty: bool,
    /// Runtime-resolved limit; the kernel performs no configuration or clock I/O.
    pub timeout: Duration,
}

impl Default for WorkflowTaskHeartbeat {
    fn default() -> Self {
        Self {
            wire_empty: false,
            timeout: WORKFLOW_TASK_HEARTBEAT_TIMEOUT,
        }
    }
}

/// Optional data for the event returned by a worker command. A present
/// empty metadata message is distinct from an absent one.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandAnnotations {
    /// Ordered SDK markers, including unset oneofs.
    pub event_group_markers: Vec<EventGroupMarker>,
    /// Both payloads are optional and opaque.
    pub user_metadata: Option<UserMetadata>,
    /// The edge lowercases the keys. The kernel moves the map into the
    /// scheduled event so retries always recover the caller's original values
    /// (components/nexusoperations/workflow/commands.go:162-167,231 @ v1.32.0).
    #[serde(default)]
    pub nexus_header: BTreeMap<String, String>,
    /// The ID that the endpoint of the Nexus operation had when the edge checked
    /// the command. The kernel moves it into the scheduled event, and the calls go
    /// to the endpoint with this ID, also once it has another name
    /// (components/nexusoperations/workflow/commands.go:107,224 @ v1.32.0). It is
    /// empty for the reserved endpoint, and when nobody has looked the name up.
    #[serde(default)]
    pub nexus_endpoint_id: String,
}

/// Request from a worker that has finished processing a
/// workflow task and is returning a batch of commands.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowTaskCompletedRequest {
    /// Token that proves the worker held the correct task.
    pub token: WorkflowTaskToken,
    /// SDK capability `discard_speculative_workflow_task_with_events`: widens
    /// the speculative-drop events-window from 0 to the pinned v1.31.0
    /// default of 10 interleaved events
    /// (`DiscardSpeculativeWorkflowTaskMaximumEventsCount`, constants.go:2447
    /// @ v1.31.0; spec speculative-wft Req 3.3).
    #[serde(default)]
    pub client_discards_speculative_with_events: bool,
    /// Identity of the completing worker.
    pub identity: WorkerIdentity,
    /// Raw encoded Temporal SDK metadata from the completion request.
    #[serde(default)]
    pub sdk_metadata: Option<Vec<u8>>,
    /// Raw encoded Temporal metering metadata from the completion request.
    #[serde(default)]
    pub metering_metadata: Option<Vec<u8>>,
    /// Deprecated worker build metadata reported by the SDK.
    #[serde(default)]
    pub worker_version: Option<WorkflowTaskWorkerVersion>,
    /// Versioning behavior reported by the worker that completed this task.
    #[serde(default)]
    pub versioning_behavior: VersioningBehavior,
    /// Worker Deployment Version that completed this task.
    #[serde(default)]
    pub deployment_version: Option<WorkerDeploymentVersionRef>,
    /// Worker Deployment name that completed this task.
    #[serde(default)]
    pub worker_deployment_name: Option<String>,
    /// Sticky execution TTL requested by the completing worker.
    ///
    /// Mirrors `RespondWorkflowTaskCompleted.sticky_attributes` @ v1.31.0:
    /// the sticky queue the worker polls plus the per-dispatch
    /// schedule-to-start timeout (sticky raise S1). `None` clears any
    /// existing affinity (a completion without sticky attributes calls
    /// `ClearStickyTaskQueue` @ v1.31.0).
    #[serde(default)]
    pub sticky: Option<StickySpec>,
    /// Ordered list of workflow commands produced by the
    /// worker's replay/execution.
    pub commands: Vec<WorkflowCommand>,
    /// Sparse entries keyed by the final command index after protocol resolution.
    #[serde(default)]
    pub command_annotations: BTreeMap<usize, CommandAnnotations>,
    /// What the edge measured on each command, by index. Empty means
    /// unmeasured, which checks no size (`workflow-task-command-limits`).
    #[serde(default)]
    pub command_sizes: Vec<CommandPayloadSizes>,
    /// If true, the kernel schedules a new WFT even when no
    /// commands require one.
    pub force_new_workflow_task: bool,
    /// Original wire progress and the heartbeat-only limit for this completion.
    #[serde(default)]
    pub heartbeat: WorkflowTaskHeartbeat,
    /// Eager activity operands resolved before entering the lane.
    #[serde(default)]
    pub eager_activities: CompletionActivityStarts,
    /// Request to start the successor inside this completion. Eligibility and
    /// scope are decided after commands, against the final state and queue.
    #[serde(default)]
    pub inline_workflow_task: Option<CompletionWorkflowTaskStart>,
    /// Runtime-resolved pending-command policy for this completion.
    #[serde(default)]
    pub limits: WorkflowTaskCompletionLimits,
    /// Update ids the runtime DELIVERED to the worker on this task (Sent, not
    /// yet accepted), stamped by the runtime from its update registry. After
    /// processing the worker's accept/reject commands, any of these still in
    /// `admitted_updates` is one the worker ignored — the kernel prunes it as
    /// part of the server-side RejectUnprocessed (Req 9), so the follow-up task
    /// carries only updates admitted while this task ran (K7). Updates admitted
    /// mid-task are absent from this set and survive
    /// (`rejectUnprocessedUpdates`, workflow_task_completed_handler.go:213-262
    /// @ v1.31.0; spec speculative-wft Req 9).
    #[serde(default)]
    pub delivered_update_ids: Vec<String>,
    /// Authenticated request context for worker-authored event attribution.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request from the runtime when a workflow task fails
/// (non-determinism, bad commands, or reset).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowTaskFailedRequest {
    /// The failure can materialize a speculative start with the reporting worker stamp.
    #[serde(default)]
    pub worker_version: Option<WorkerVersionStamp>,
    /// Logical task sequence of the failed task.
    pub logical_seq: LogicalTaskSeq,
    /// Event ID of the `WorkflowTaskStarted` event.
    pub started_event_id: i64,
    /// Why the task failed.
    pub failure_cause: WorkflowTaskFailedCause,
    /// Optional diagnostic payload (e.g. stack trace).
    pub failure_details: Option<Payload>,
    /// Identity of the worker that reported the failure.
    pub worker_identity: WorkerIdentity,
    /// Authenticated request context for worker-authored event attribution.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
    /// Reset-only: the post-fork events the resetter reapplies onto the
    /// successor branch, emitted BETWEEN the authored `WorkflowTaskFailed`
    /// and the freshly-scheduled workflow task (empty for a normal failure).
    /// The coordinator filters the base's tail and its continue-as-new
    /// chain. Excluding all skips that walk, but when the base is current
    /// its termination can still flush child and options events for reapply
    /// (service/history/ndc/workflow_resetter.go:179-203,730-734,1038-1102 @ v1.32.0).
    /// Empty for a [`ResetFork`](crate::ResetFork), which carries its events
    /// with their original times.
    #[serde(default)]
    pub reset_reapply: Vec<HistoryEventKind>,
    /// Persisted History Size of the run this command applies to. Used only
    /// when a reset synthesizes the started event of a fork-point task that
    /// was scheduled but not started, which derives a fresh Advice
    /// (`workflow_resetter.go:533-550 @ v1.31.0`).
    pub history_size_bytes: i64,
    /// Thresholds in force for that synthesized start.
    pub advice_policy: ContinueAsNewAdvicePolicy,
    /// A command over a size limit terminates the workflow: after the
    /// failure and the buffered events, the run is terminated with this
    /// reason, no details and the `history-service` identity, and no
    /// workflow task is scheduled (`respondworkflowtaskcompleted/api.go:
    /// 489-510 @ v1.31.0`; `workflow-task-command-limits` criterion 2.8).
    #[serde(default)]
    pub terminate_reason: Option<String>,
}

/// Request from the runtime when `RespondWorkflowTaskFailed` arrives with
/// cause `GRPC_MESSAGE_TOO_LARGE`: instead of the normal WFT retry path, the
/// run is force-close-terminated — the started WFT is failed with cause
/// `ForceCloseCommand`, buffered events flush, and the run terminates
/// (`respondworkflowtaskfailed/api.go:88` + `workflow/util.go:115 @ v1.31.0`;
/// spec: `kernel-event-buffering` Req 4.2). Carries the same WFT fencing as
/// [`WorkflowTaskFailedRequest`] so a stale task token is rejected.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TerminateOnWorkflowTaskFailedRequest {
    /// Logical task sequence of the started task being force-closed.
    pub logical_seq: LogicalTaskSeq,
    /// Event ID of the `WorkflowTaskStarted` event.
    pub started_event_id: i64,
    /// Terminate reason recorded on `WorkflowExecutionTerminated`. v1.31.0
    /// passes `request.GetCause().String()`, which renders as
    /// `"GrpcMessageTooLarge"` (`WorkflowTaskFailedCause::String`,
    /// `enums/v1/failed_cause.pb.go @ go.temporal.io/api v1.62.8`).
    pub reason: String,
    /// Identity recorded on the terminated event; v1.31.0 uses the internal
    /// history-service identity (`consts.IdentityHistoryService =
    /// "history-service"`, `service/history/consts/const.go:13 @ v1.31.0`).
    pub identity: String,
    /// Caller-supplied request context for dedupe and tracing.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request from the runtime when a workflow task exceeds its
/// start-to-close timeout.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowTaskTimedOutRequest {
    /// Logical task sequence of the timed-out task.
    pub logical_seq: LogicalTaskSeq,
    /// Event ID of the `WorkflowTaskStarted` event.
    pub started_event_id: i64,
    /// Which timeout fired.
    pub timeout_type: WorkflowTaskTimeoutType,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request from the runtime when a workflow-level timeout
/// fires (execution or run timeout).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowExecutionTimedOutRequest {
    /// Which workflow-level timeout fired.
    pub timeout_type: WorkflowTimeoutType,
    /// Retry decision outcome.
    pub retry_state: RetryState,
    /// Run id of the retry successor when the run's retry policy continues
    /// the chain past a RUN timeout (`new_execution_run_id` on the
    /// `WorkflowExecutionTimedOut` event; the SDK's follow-runs machinery
    /// keys on it). `None` on terminal timeouts.
    #[serde(default)]
    pub new_execution_run_id: Option<RunId>,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Which path recorded an activity start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ActivityStartMode {
    /// A worker accepted the task by poll or eager delivery. A retry
    /// policy defers the start until resolution
    /// (service/history/workflow/mutable_state_impl.go:4387-4419 @ v1.32.0).
    Poll,
    /// A fabricated start takes the caller's identity but no poll stamp.
    /// A retry policy still defers the event until completion can supply
    /// the last versioned build (service/history/api/respondactivitytaskcompleted/api.go:90-111
    /// and service/history/workflow/mutable_state_impl.go:4312-4338,4387-4419 @ v1.32.0).
    CompletedById,
}

/// Request from the runtime recording that an activity started, for the
/// activity-start transitions it commits itself
/// (`BasicKernel::apply_activity_started`).
#[derive(Clone, Debug, PartialEq)]
pub struct ActivityStartRequest {
    /// Runtime-supplied request identity. None retains synthetic by-ID behavior;
    /// the pure kernel never generates a random delivery identity.
    pub request_id: Option<tokeira_types::Uuid>,
    /// Activity that started.
    pub activity_id: String,
    /// Identity of the polling worker, or of the by-id caller.
    pub identity: WorkerIdentity,
    /// Authenticated caller an appended event is attributed to.
    pub principal: Option<EventPrincipal>,
    /// Worker that actually took the offer. A deployment supplies no legacy
    /// build assignment (common/worker_versioning/worker_versioning.go:546-561 @ v1.32.0).
    pub deployment: Option<WorkerDeploymentVersionRef>,
    /// A stamp with versioning disabled is still observable in immediate history.
    pub worker_version: Option<WorkerVersionStamp>,
    /// Which path recorded the start.
    pub mode: ActivityStartMode,
    /// Wall-clock time the start was recorded.
    pub now: OffsetDateTime,
}

/// Request from the runtime when an activity task reaches a
/// terminal state (completed, failed, timed out, or
/// canceled).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityResolvedRequest {
    /// A terminal response can supply the stamp for a deferred activity start.
    #[serde(default)]
    pub worker_version: Option<WorkerVersionStamp>,
    /// Activity that was resolved.
    pub activity_id: String,
    /// How the activity was resolved.
    pub resolution: ActivityResolution,
    /// Identity of the worker that resolved the activity, if
    /// applicable.
    pub worker_identity: Option<WorkerIdentity>,
    /// Authenticated request context for worker-authored event attribution.
    pub request: RequestContext,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// By-ID completion, whose fabricated start and terminal result share one commit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityCompletedByIdRequest {
    /// Pending activity selected by its workflow-local identifier.
    pub activity_id: String,
    /// Successful result returned to the workflow.
    pub result: tokeira_types::Payloads,
    /// Caller identity, also used for a fabricated start.
    pub worker_identity: Option<WorkerIdentity>,
    /// Authenticated request and deduplication identity.
    pub request: RequestContext,
    /// Clock supplied by the runtime for both events.
    pub now: OffsetDateTime,
}

/// Request from the runtime confirming whether a child
/// workflow was successfully started or failed to start.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChildStartConfirmedRequest {
    /// Workflow ID of the child.
    pub child_workflow_id: WorkflowId,
    /// Event ID of the `StartChildWorkflowExecutionInitiated`
    /// event (used for staleness checks).
    pub initiated_event_id: i64,
    /// Whether the child started or failed.
    pub result: ChildStartResult,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Verified parent history fact permitting a child's first workflow task.
/// Runtime/storage must validate this fact against the source in the same commit.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ParentChildStartRecordedRequest {
    /// Parent execution that initiated this child.
    pub parent_run_key: RunKey,
    /// Exact initiation within that parent.
    pub initiating_event: i64,
    /// First child execution, independent of subsequent chain successors.
    pub first_child_run_id: RunId,
    /// Positive, committed parent Started event; a buffered event is not proof.
    pub parent_started_event_id: i64,
    /// Observation clock; existing start-delay and timeout anchors are preserved.
    pub now: OffsetDateTime,
}

/// Outcome of a child workflow start attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ChildStartResult {
    /// The child was successfully created and assigned a run.
    Started {
        child_run_id: RunId,
        workflow_type: WorkflowType,
    },
    /// The child could not be started (e.g. already exists).
    Failed { cause: String },
    /// A copied initiation found an existing chain. Matching the parent
    /// family alone does not authorize opening the first task gate.
    Reconnected {
        /// First run of the verified chain, even when its latest run closed.
        child_run_id: RunId,
        /// True only for the original initiation with an outstanding gate.
        release: bool,
    },
}

/// Additional proof and attributes required by durable child-result delivery.
/// Kept separate from the original request's frozen serialized layout.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChildOutcomeMetadata {
    /// Initiation, first child run and actual terminal run.
    pub identity: crate::ChildOutcomeIdentity,
    /// Exact failed/timed-out terminal retry state, when applicable.
    pub retry_state: Option<crate::RetryState>,
    /// Cancellation details from the child's terminal event.
    pub cancellation_details: Option<Payloads>,
}

/// Request from the runtime when a child workflow reaches a
/// terminal state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChildResolvedRequest {
    /// Workflow ID of the child.
    pub child_workflow_id: WorkflowId,
    /// Run ID of the child run that actually resolved. Differs from the run the
    /// child STARTED on when the child continued-as-new before closing — the
    /// parent's `ChildWorkflowExecution*` event must reference the final run
    /// (`TestChildWorkflowWithContinueAsNew`). `None` falls back to the stored
    /// started run id.
    #[serde(default)]
    pub resolved_run_id: Option<RunId>,
    /// How the child was resolved.
    pub resolution: ChildResolution,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Terminal state of a child workflow execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ChildResolution {
    /// The child completed successfully.
    Completed { result: Payloads },
    /// The child failed with an application error.
    Failed { failure: Payload },
    /// The child was canceled.
    Canceled,
    /// The child was forcibly terminated.
    Terminated,
    /// The child exceeded its timeout.
    TimedOut,
}

/// Request from the runtime when an external signal delivery
/// completes or fails.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExternalSignalResolvedRequest {
    /// Event ID of the initiation event (used for lookup).
    pub initiated_event_id: i64,
    /// Whether the signal was delivered or failed.
    pub result: ExternalSignalResult,
    /// The target namespace's name as the runtime looked it up from the target
    /// namespace id, or none when it couldn't. The resolving event records it when
    /// the command named no namespace.
    pub target_namespace: Option<String>,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Outcome of an external signal delivery attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ExternalSignalResult {
    /// The signal was successfully delivered.
    Signaled,
    /// The signal delivery failed.
    Failed { cause: String },
}

/// Request from the runtime when an external cancel delivery
/// completes or fails.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExternalCancelResolvedRequest {
    /// Event ID of the initiation event (used for lookup).
    pub initiated_event_id: i64,
    /// Whether the cancel was delivered or failed.
    pub result: ExternalCancelResult,
    /// The target namespace's name as the runtime looked it up from the target
    /// namespace id, or none when it couldn't. The resolving event records it when
    /// the command named no namespace.
    pub target_namespace: Option<String>,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Outcome of an external cancel delivery attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ExternalCancelResult {
    /// The cancel request was successfully delivered.
    CancelRequested,
    /// The cancel delivery failed.
    Failed { cause: String },
}

/// Terminal state of a Nexus operation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NexusResolution {
    /// The operation transitioned to async-started.
    Started {
        /// Handler-issued token for the running async operation, surfaced to the
        /// caller as `NexusOperationExecution.OperationToken` and recorded on the
        /// `NexusOperationStarted` event (`operation_token` field 5 @ v1.31.0).
        operation_token: String,
        /// Links the handler returned on the start response.
        links: Vec<Link>,
    },
    /// The operation completed successfully.
    Completed {
        result: Payloads,
        /// Links the handler returned on the completion response.
        links: Vec<Link>,
    },
    /// The operation failed terminally (non-retryable handler error, operation
    /// error, or schedule-to-close exhausted). `failure` is the caller-facing
    /// `NexusOperationFailureInfo`-wrapped chain recorded on `NexusOperationFailed`.
    Failed { failure: Payload },
    /// A retryable invocation attempt failed; the operation stays pending and backs
    /// off. Mirrors v1.31.0's `EventAttemptFailed` (`SCHEDULED → BACKING_OFF`,
    /// `components/nexusoperations/statemachine.go:268-289`): records the attempt
    /// failure and the next-attempt time, emits **no** history event, and schedules
    /// **no** workflow task. `failure` is the handler's own failure
    /// (NexusHandlerFailureInfo + cause), surfaced on
    /// `PendingNexusOperations[].LastAttemptFailure` — NOT the terminal
    /// `NexusOperationFailureInfo` wrapper. `next_attempt_at` is the runtime-computed
    /// backoff deadline (the kernel does no backoff math).
    AttemptFailed {
        failure: Payload,
        /// The same clock sample that anchors the retry. Rechecking the
        /// worker's delivery fence can delay submission of the command
        /// (components/nexusoperations/statemachine.go:279-286 @ v1.32.0).
        completed_at: OffsetDateTime,
        next_attempt_at: OffsetDateTime,
    },
    /// The operation was canceled.
    Canceled,
    /// An asynchronous completion callback arrived. Unlike a terminal response to the
    /// original start call, this may race ahead of the async-start response. The kernel
    /// uses `operation_token` to record the missing started event before the terminal
    /// event in the same transition (`fabricateStartedEventIfMissing`,
    /// `components/nexusoperations/completion.go @ v1.31.0`).
    CompletionReceived {
        /// The authorized namespace, including for a callback issued without workflow identity.
        namespace_id: Option<NamespaceId>,
        /// Allows a reset to be located even after the original run is deleted.
        workflow_id: Option<WorkflowId>,
        /// Handler-issued token forwarded by the completion protocol's
        /// `Nexus-Operation-Token` header.
        operation_token: String,
        /// A callback can win the race with the start reply. These fields
        /// belong only on the missing start event (components/nexusoperations/completion.go:138-163 @ v1.32.0).
        start_links: Vec<Link>,
        /// The handler's start time when supplied, otherwise the transition time.
        start_time: Option<OffsetDateTime>,
        /// Terminal outcome carried by the callback.
        outcome: NexusCompletionOutcome,
    },
    /// The operation exceeded one of its timeouts.
    TimedOut {
        /// Which of the three Nexus timeouts fired.
        timeout_type: NexusTimeoutType,
    },
    /// A synchronous cancellation carries the caller-facing failure chain
    /// (components/nexusoperations/completion.go:90-109 @ v1.32.0).
    CanceledWithFailure {
        /// The operation wrapper and normalized cancellation cause.
        failure: Payload,
    },
}

/// Terminal payload carried by an asynchronous Nexus completion callback.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NexusCompletionOutcome {
    /// The operation completed successfully.
    Succeeded {
        /// Completion result payloads.
        result: Payloads,
    },
    /// The lane wraps the handler cause using the operation in the loaded run.
    Failed {
        /// The handler cause on submission, the caller-facing failure at kernel entry.
        failure: Payload,
    },
    /// The lane wraps the normalized cancellation with the accepted token.
    Canceled {
        /// The handler cause on submission, the operation failure at kernel entry.
        failure: Payload,
    },
}

/// Request from the runtime when a Nexus operation reaches a
/// terminal or started state.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusOperationResolvedRequest {
    /// Operation ID of the Nexus operation.
    pub operation_id: String,
    /// Event ID of the `NexusOperationScheduled` event (used
    /// for staleness checks).
    pub scheduled_event_id: i64,
    /// Invocation generation captured before dispatch. `None` is reserved for
    /// asynchronous completion callbacks and authoritative timeout observations,
    /// which resolve the operation rather than a particular start attempt.
    pub expected_attempt: Option<u32>,
    /// How the operation was resolved.
    pub resolution: NexusResolution,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Request from the retry scanner when a backing-off Nexus operation's
/// `next_attempt_at` has arrived. The kernel re-dispatches the operation
/// (a fresh StartOperation attempt) and clears the backoff state, so long as
/// the op is still backing off and the scheduled-event fence matches.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusOperationRetryRequest {
    /// Operation ID of the backing-off Nexus operation.
    pub operation_id: String,
    /// Event ID of the `NexusOperationScheduled` event — the fencing key (a
    /// stale re-dispatch from a superseded attempt is rejected).
    pub scheduled_event_id: i64,
    /// Wall-clock time the command was accepted.
    pub now: OffsetDateTime,
}

/// Outcome of one Nexus cancellation-delivery attempt.
///
/// The runtime owns transport, retry classification, and backoff calculation. The
/// kernel receives the already-decided outcome and records it deterministically.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NexusCancellationAttemptOutcome {
    /// The handler acknowledged the cancellation request.
    Succeeded,
    /// Delivery failed retryably and should wait until `next_attempt_at`.
    RetryableFailure {
        /// Public failure surfaced by Describe while backing off.
        failure: Payload,
        /// Completion observed before submission, also the base of the retry
        /// (components/nexusoperations/statemachine.go:629-635 @ v1.32.0).
        completed_at: OffsetDateTime,
        /// Runtime-computed next-attempt deadline.
        next_attempt_at: OffsetDateTime,
    },
    /// Delivery failed non-retryably.
    NonRetryableFailure {
        /// Public failure recorded on the cancel-request-failed event and Describe.
        failure: Payload,
    },
}

/// Record the outcome of one Nexus cancellation-delivery attempt.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusCancellationAttemptedRequest {
    /// Pending operation identifier.
    pub operation_id: String,
    /// Scheduled-event fence for the parent operation.
    pub scheduled_event_id: i64,
    /// Cancel-request event fence, preventing an old attempt from advancing a newer
    /// cancellation lifecycle.
    pub requested_event_id: i64,
    /// Completed-attempt count captured before this delivery began. Reloading it
    /// after I/O would let a late response acknowledge a newer retry.
    pub expected_attempt: u32,
    /// Runtime-classified attempt outcome.
    pub outcome: NexusCancellationAttemptOutcome,
    /// Wall-clock completion time supplied by the runtime.
    pub now: OffsetDateTime,
}

/// Request from the runtime scanner when a cancellation retry deadline has arrived.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusCancellationRetryRequest {
    /// Pending operation identifier.
    pub operation_id: String,
    /// Scheduled-event fence for the parent operation.
    pub scheduled_event_id: i64,
    /// Cancel-request event fence.
    pub requested_event_id: i64,
    /// Wall-clock acceptance time supplied by the runtime.
    pub now: OffsetDateTime,
}

/// Body of an update protocol message carried inside a
/// `WorkflowCommand::ProtocolMessage`.
///
/// Updates span two transitions (acceptance and completion),
/// so the protocol message can carry any of the three phases.
///
/// This is the KERNEL-OWNED wire-message model (spec speculative-wft owner
/// amendment F1): the edge decodes the proto `Acceptance`/`Response`/
/// `Rejection` bodies into these variants so the kernel classifies
/// completions (e.g. K3's "rejection-only" drop) with no proto dependency.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum UpdateProtocolBody {
    /// The worker accepted the update.
    Accepted {
        update_id: String,
        /// The request the accepted event records: the admitted request the
        /// owner's update registry holds or, when it holds none, the request
        /// the worker echoed in the acceptance, from which v1.32.0 rebuilds
        /// an update it no longer knows (`TryResurrect`,
        /// `service/history/workflow/update/registry.go:238-281`;
        /// `update.go:625-647 @ v1.32.0`). `None` when neither exists. The
        /// kernel records no request for an update that a
        /// WorkflowExecutionUpdateAdmitted event of the run already carries.
        accepted_request: Option<crate::event::AdmittedUpdateRequest>,
        /// Worker-provided `accepted_request_sequencing_event_id`, recorded
        /// verbatim on the `WorkflowExecutionUpdateAccepted` event
        /// (`CreateWorkflowExecutionUpdateAcceptedEvent`,
        /// event_factory.go:424-440 @ v1.31.0). Bounds-checked by the kernel
        /// per owner amendment F5 (spec speculative-wft K6); zero fails
        /// v1.31.0's `validateAcceptanceMsg` (update/validation.go:62-68).
        #[serde(default)]
        sequencing_event_id: i64,
    },
    /// The worker completed the update — a `Response` message whose outcome
    /// is either Success or Failure. A Failure outcome is a COMPLETED update
    /// whose handler failed post-acceptance, NOT a rejection
    /// (`Outcome.Failure` on `updatepb.Response`; validateResponseMsg,
    /// update/validation.go:70-78 @ v1.31.0; spec speculative-wft Req 7.2).
    Completed {
        update_id: String,
        /// Success payloads; empty when `failure` is set.
        result: Payloads,
        /// `Some` = COMPLETED stage with a Failure outcome.
        #[serde(default)]
        failure: Option<Payload>,
        /// The response's `meta.identity` as the worker sent it, which the
        /// completed event records
        /// (`service/history/historybuilder/event_factory.go:450-463 @
        /// v1.32.0`).
        identity: String,
        /// The response's `meta.update_id` as the worker sent it; `None` when
        /// the response has no `meta`. The kernel refuses a response without
        /// `meta`, with an empty id, or with an id other than `update_id`
        /// (`validateResponseMsg`,
        /// `service/history/workflow/update/validation.go:80-88 @ v1.32.0`).
        #[serde(default)]
        meta_update_id: Option<String>,
    },
    /// The worker rejected the update.
    Rejected {
        update_id: String,
        failure: Payload,
        /// Whether the rejection echoed the update's request. v1.32.0 brings an
        /// update that it doesn't know back from that request, and answers not
        /// found without one (`TryResurrect`,
        /// `service/history/workflow/update/registry.go:254-265 @ v1.32.0`). The
        /// request itself is of no use here, because a rejection records nothing.
        has_request: bool,
    },
    /// A `ProtocolMessageCommand` referenced a message id that was not present
    /// in the completion's message set. The edge cannot resolve a body, so it
    /// forwards this sentinel; the kernel rejects the completion with
    /// `BadUpdateWorkflowExecutionMessage` so it flows through the same
    /// WFT-failure seam as every other bad update message (waiter abort +
    /// InvalidArgument "…referenced absent message ID", Req 6.1;
    /// workflow_task_completed_handler.go @ v1.31.0).
    UnresolvedMessage { message_id: String },
    /// A worker's response with no `outcome`. The kernel makes the checks a
    /// [`Self::Completed`] gets, then fails the workflow task, as `1.32.0`
    /// checks the outcome last (`validateResponseMsg`,
    /// `service/history/workflow/update/validation.go:80-88 @ v1.32.0`). No
    /// stored type holds this enum; variants are still appended, so that no
    /// other variant's index in an index-based serialization can move.
    ResponseWithoutOutcome {
        update_id: String,
        /// As [`Self::Completed`]'s `meta_update_id`.
        meta_update_id: Option<String>,
    },
    /// A message whose body the edge could not read. The kernel fails the
    /// workflow task with `message` when it reaches this one, so the refusal of
    /// an earlier command answers first
    /// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:391-436
    /// @ v1.32.0).
    Unreadable {
        /// The update that the message is for. `None` when its body belongs to
        /// another protocol, which is refused before any update is looked up.
        update_id: Option<String>,
        message: String,
    },
    /// A message of a type that no worker sends, such as a request. The kernel
    /// fails the workflow task with `message` if the run knows the update, and
    /// otherwise because it doesn't: only an acceptance or a rejection brings an
    /// update back (`service/history/workflow/update/registry.go:254-266` and
    /// `service/history/workflow/update/update.go:536-546 @ v1.32.0`).
    Unsupported { update_id: String, message: String },
    /// A worker's response whose `outcome` is set but holds neither a success
    /// nor a failure. It completes the update as [`Self::Completed`] does,
    /// because v1.32.0 checks only that the outcome is set (`validateResponseMsg`,
    /// `service/history/workflow/update/validation.go:80-88 @ v1.32.0`).
    CompletedWithEmptyOutcome {
        update_id: String,
        /// As [`Self::Completed`]'s `identity`.
        identity: String,
        /// As [`Self::Completed`]'s `meta_update_id`.
        meta_update_id: Option<String>,
    },
    /// An acceptance with no `accepted_request_message_id`. The kernel makes the
    /// checks that an [`Self::Accepted`] gets, then fails the workflow task,
    /// because v1.32.0 checks that ID last (`validateAcceptanceMsg`,
    /// `service/history/workflow/update/validation.go:73-79 @ v1.32.0`). The
    /// accepted event names the message by the update's ID, so the kernel has no
    /// other use for the worker's.
    AcceptedWithoutMessageId {
        update_id: String,
        /// Whether the owner's update registry holds the request, or the
        /// acceptance echoed it.
        has_request: bool,
        /// As [`Self::Accepted`]'s `sequencing_event_id`.
        sequencing_event_id: i64,
    },
}

/// Request from the timer scanner when a timer's deadline
/// has passed.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TimerDueRequest {
    /// Timer that fired.
    pub timer_id: String,
    /// Wall-clock time the timer was observed as due.
    pub fired_at: OffsetDateTime,
}

/// Request from the timer scanner when a delayed workflow start is ready
/// to publish its first workflow task.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowStartDelayElapsedRequest {
    /// Wall-clock time the delayed start was observed as due.
    pub fired_at: OffsetDateTime,
}

/// Request from the runtime to schedule a WFT so a pending
/// query can be piggybacked on the worker's next poll.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ScheduleQueryTaskRequest {
    pub now: OffsetDateTime,
}

/// Commands produced by workflow code when a workflow task completes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowCommand {
    /// Schedule an activity task for execution on a worker.
    ScheduleActivity {
        activity_id: String,
        activity_type: String,
        task_queue: TaskQueueName,
        input: Payloads,
        header: Option<Headers>,
        request_eager_execution: bool,
        /// Route an eager activity to the workflow's assigned build when versioned.
        #[serde(default)]
        use_workflow_build_id: bool,
        retry_policy: Option<RetryPolicy>,
        deployment: Option<DeploymentId>,
        build_id: Option<BuildId>,
        schedule_to_close_timeout: Option<Duration>,
        schedule_to_start_timeout: Option<Duration>,
        start_to_close_timeout: Option<Duration>,
        heartbeat_timeout: Option<Duration>,
        /// Raw activity-level Priority override.
        #[serde(default)]
        priority: Option<Priority>,
    },
    /// Start a durable timer that fires at the given time.
    StartTimer {
        timer_id: String,
        fire_at: OffsetDateTime,
    },
    /// Replace the workflow's memo (unindexed metadata).
    UpsertMemo(Memo),
    /// Replace the workflow's indexed search attributes.
    UpsertSearchAttributes(SearchAttributes),
    /// Record an opaque marker in history. Used by SDKs for
    /// side-effect replay, version gates, and local
    /// activities.
    RecordMarker {
        marker_name: String,
        details: std::collections::BTreeMap<String, Payloads>,
        failure: Option<Payload>,
        header: Option<std::collections::BTreeMap<String, Payload>>,
    },
    /// Complete the workflow with a successful result. Closes
    /// the run.
    CompleteWorkflow { result: Payloads },
    /// Fail the workflow with an application error. Closes
    /// the run.
    FailWorkflow { failure: Payload },
    /// Close the current run and start a new one with fresh
    /// parameters (continue-as-new pattern).
    ContinueAsNew {
        /// The requested compatibility policy survives even when no build qualifies.
        #[serde(default)]
        inherit_build_id: bool,
        new_run_id: RunId,
        workflow_type: WorkflowType,
        task_queue: TaskQueueName,
        input: Payloads,
        memo: Memo,
        search_attributes: SearchAttributes,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        retry_policy: Option<RetryPolicy>,
        #[serde(default)]
        header: Option<Headers>,
        /// Wire-supplied initial placement behavior for this successor only.
        #[serde(default)]
        initial_versioning_behavior: ContinueAsNewVersioningBehavior,
        /// Concrete successor decision prepared by runtime before completion.
        /// The kernel commits it with the predecessor close event.
        #[serde(default, with = "crate::state::versioning_with_revisions")]
        successor_versioning_info: Option<WorkflowVersioningInfo>,
    },
    /// Cancel the workflow (cooperative cancellation
    /// completed). Closes the run.
    CancelWorkflow {
        /// Worker-supplied cancellation details, carried verbatim onto the
        /// `WorkflowExecutionCanceled` event (`Details: command.Details`,
        /// event_factory.go:592-604 @ v1.31.0).
        details: Option<Payloads>,
    },
    /// Request cancellation of a pending activity. The
    /// activity remains open until resolved.
    RequestCancelActivity {
        /// The `ActivityTaskScheduled` event id — the proto command's ONLY
        /// key (`RequestCancelActivityTaskCommandAttributes`,
        /// temporal/api/command/v1/message.proto:71-74 @ v1.31.0; kernel
        /// raise K4).
        scheduled_event_id: i64,
    },
    /// Cancel a pending timer before it fires.
    CancelTimer { timer_id: String },
    /// Initiate a child workflow execution.
    StartChildWorkflow {
        /// The requested compatibility policy survives even when no build qualifies.
        #[serde(default)]
        inherit_build_id: bool,
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        workflow_type: WorkflowType,
        task_queue: TaskQueueName,
        input: Payloads,
        header: Option<Headers>,
        memo: Memo,
        search_attributes: SearchAttributes,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        retry_policy: Option<RetryPolicy>,
        cron_schedule: Option<String>,
        parent_close_policy: ParentClosePolicy,
        /// Reuse policy for the child workflow id. The deprecated
        /// `TERMINATE_IF_RUNNING` migrates to a TERMINATE_EXISTING conflict on
        /// the child start (workflow_id_dedup.go:251-262 @ v1.31.0).
        #[serde(default)]
        reuse_policy: WorkflowIdReusePolicy,
        /// Raw child-level Priority override.
        #[serde(default)]
        priority: Option<Priority>,
        /// Keep a shape error with its child so namespace, search attribute
        /// and other child validation can take precedence. Only a valid
        /// override reaches history and suppresses parent version inheritance.
        #[serde(default)]
        versioning_override: Option<Result<VersioningOverride, String>>,
    },
    /// Send a signal to an external workflow.
    SignalExternalWorkflowExecution {
        /// The destination must belong to the exact sending workflow and run.
        #[serde(default)]
        child_workflow_only: bool,
        target_namespace_id: NamespaceId,
        target_namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        signal_name: String,
        input: Payloads,
        header: Option<Headers>,
        control: String,
    },
    /// Request cancellation of an external workflow.
    RequestCancelExternalWorkflowExecution {
        /// Copied to the initiating event and the cancellation cause on the target.
        #[serde(default)]
        reason: String,
        /// The destination must belong to the exact sending workflow and run.
        #[serde(default)]
        child_workflow_only: bool,
        target_namespace_id: NamespaceId,
        target_namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        control: String,
    },
    /// Schedule a Nexus operation.
    ScheduleNexusOperation {
        operation_id: String,
        endpoint: String,
        service: String,
        operation: String,
        input: Payloads,
        schedule_to_close_timeout: Option<Duration>,
        /// Caller's tolerance for the handler to start (or synchronously
        /// complete) the operation; only meaningful while not yet started.
        /// Wire field 7, added in v1.31.0
        /// (`command/v1/message.proto` → `ScheduleNexusOperationCommandAttributes`).
        schedule_to_start_timeout: Option<Duration>,
        /// Caller's tolerance for an async operation to complete after it has
        /// started. Wire field 8, added in v1.31.0.
        start_to_close_timeout: Option<Duration>,
    },
    /// Cancel a pending Nexus operation.
    CancelNexusOperation { scheduled_event_id: i64 },
    /// Complete a pending workflow update with a result.
    UpdateCompleted { update_id: String, result: Payloads },
    /// Reject a pending workflow update.
    UpdateRejected { update_id: String, failure: Payload },
    /// Carry an update protocol message (accept, complete,
    /// or reject) identified by a message ID.
    ProtocolMessage {
        message_id: String,
        body: UpdateProtocolBody,
    },
    /// Explicitly request a new workflow task even when no
    /// other command requires one.
    RequestNewWorkflowTask,
    /// Merge a per-key memo patch and record `WorkflowPropertiesModified`.
    ///
    /// A variant of its own beside [`Self::UpsertMemo`], which replaces the
    /// whole memo. Commands live in memory only, between the edge that
    /// decodes a completion and the kernel that applies it: they are never
    /// stored or sent, so no encoding of them has to stay readable.
    UpsertMemoPatch(MemoPatch),
    /// Merge a per-key search-attribute patch and record
    /// `UpsertWorkflowSearchAttributes`.
    ///
    /// A variant of its own beside the replacing form, as
    /// [`Self::UpsertMemoPatch`] is.
    UpsertSearchAttributesPatch(SearchAttributesPatch),
    /// Fail the workflow task through the normal invalid-command seam after
    /// edge validation finds an invalid search attribute.
    ///
    /// Validation depends on the namespace registry and therefore remains at
    /// the compatibility edge; this sentinel lets the pure kernel author the
    /// durable v1.31.0 failure event atomically with WFT rescheduling.
    InvalidSearchAttributes { message: String },
    /// Preserve wire validation errors that the typed command cannot represent
    /// (durations, text refusals and child override shape) until the kernel can
    /// atomically fail and reschedule the task. Continue-as-new context is resolved
    /// against the authoritative run, because omitted names inherit its values.
    /// An activity schedule carries its task queue too, because `1.32.0` checks
    /// the queue before the retry policy and the timeouts, and only the run
    /// knows whether its own queue exempts a reserved one. Both names are the
    /// wire text; the kernel escapes the queue where `1.32.0` prints it as
    /// protobuf text.
    InvalidDuration {
        cause: WorkflowTaskFailedCause,
        message: String,
        workflow_type: String,
        task_queue: String,
    },
    /// Carry a validated continue-as-new backoff with the `ContinueAsNew`
    /// command it wraps, which it leaves unchanged. Only wraps `ContinueAsNew`.
    ///
    /// The close event records this requested delay verbatim; successor
    /// dispatch separately enforces the minimum interval between runs
    /// (`historybuilder/event_factory.go:491`,
    /// `workflow/mutable_state_impl.go:2786 @ v1.32.0`).
    ContinueAsNewWithBackoff {
        command: Box<WorkflowCommand>,
        backoff: Duration,
    },
    /// Anchor a validated timeout at the transition clock so history records
    /// the exact capped duration.
    StartTimerWithTimeout { timer_id: String, timeout: Duration },
    /// Preserve command order and the task fence without consulting the registry in the kernel.
    InvalidNexusOperation { refusal: NexusCommandRefusal },
    /// The edge could not bind this command's target namespace. History looks
    /// the target up before checking the command's attributes and stops the
    /// whole completion on a miss, so earlier commands still decide first
    /// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:168-185,985-993,1161-1170,1274-1282 @ v1.32.0).
    UnresolvedTargetNamespace { refusal: TargetNamespaceRefusal },
    /// A command whose declared type names attributes it does not carry.
    /// History dispatches on the declared type and reads that type's
    /// attributes, so a missing or mismatched set fails the task with that
    /// type's cause when the command is reached. For example, a declared
    /// `StartTimer` carrying `CompleteWorkflowExecution` attributes gives
    /// `BAD_START_TIMER_ATTRIBUTES` with `StartTimerCommandAttributes is not
    /// set on StartTimerCommand.` A close type checks for buffered events
    /// first, as its handler does
    /// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:289-345,801-803,1047-1049,
    /// service/history/api/command_attr_validator.go:56-470 @ v1.32.0).
    MissingAttributes {
        cause: WorkflowTaskFailedCause,
        message: String,
    },
    /// A refusal the edge finds on receipt that v1.32.0 makes only after it
    /// has loaded the run and matched the task: an invalid command sequence,
    /// or a NUL in a request field Tokeira stores as text. The edge sends it
    /// as the completion's only command. The kernel refuses it right after the
    /// task match and the pause check, before anything is recorded, so a
    /// missing run, a stale token or a closed run answers first and nothing
    /// is committed
    /// (service/history/api/respondworkflowtaskcompleted/api.go:132-243,
    /// workflow_task_completed_handler.go:168-175 @ v1.32.0).
    ///
    /// A heartbeat reply whose heartbeat has expired is timed out instead,
    /// and that path stores only the sticky queue and the identity bound to
    /// it (api.go:304-365 @ v1.32.0). `on_timeout` is the refusal for that
    /// text alone. The kernel raises it only if the timeout records the
    /// request's sticky affinity; otherwise the timeout answers.
    ///
    /// It also stands in for a protocol message that names no protocol. There it
    /// can follow other commands, and it is raised when it is reached
    /// (workflow_task_completed_handler.go:395-398 @ v1.32.0).
    RefusedOnReceipt {
        message: String,
        on_timeout: Option<String>,
    },
}

/// The registry's answer for a command target the edge could not bind. The
/// lookup is a read before the commit; this outcome carries it into the pure
/// transition, which refuses only when it reaches the command.
///
/// A deleted namespace is not a refusal. v1.32.0's registry keeps deleted
/// entries, so history binds the target and records the command, and its
/// transfer task proceeds as for any namespace; only one the registry no
/// longer holds gives `NAMESPACE_NOT_FOUND`
/// (common/namespace/nsregistry/registry.go:558-570,
/// service/history/transfer_queue_active_task_executor.go:692-709,2001-2032 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TargetNamespaceRefusal {
    /// No namespace has this name. A name no store can hold is never looked
    /// up and is equally absent.
    NotFound(String),
}

impl std::fmt::Display for TargetNamespaceRefusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            // common/namespace/nsregistry/registry.go:768 @ v1.32.0.
            Self::NotFound(name) => write!(f, "Namespace {name} is not found."),
        }
    }
}

/// The command position decides whether a Nexus refusal can take effect
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:173-185 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NexusCommandRefusal {
    /// Endpoint, system input and duration checks precede ordinary payload limits.
    Attributes(String),
    /// An ordinary header fault yields to an oversized input.
    Header(String),
    /// Return the RPC error without committing the tentative task completion.
    Disabled(String),
}

impl WorkflowCommand {
    /// The semantic command, including through a continue-as-new timing envelope.
    pub fn semantic_command(&self) -> &Self {
        match self {
            Self::ContinueAsNewWithBackoff { command, .. } => command.semantic_command(),
            other => other,
        }
    }

    /// Mutable semantic command for runtime preparation of successor placement.
    pub fn semantic_command_mut(&mut self) -> &mut Self {
        match self {
            Self::ContinueAsNewWithBackoff { command, .. } => command.semantic_command_mut(),
            other => other,
        }
    }
}
