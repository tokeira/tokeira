//! Authoritative events and their payloads. Storage versions the positional
//! envelope separately so existing histories keep their event IDs and layout.

use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_types::{
    ExecutionStatus, Headers, LogicalTaskSeq, Memo, NamespaceId, Payload, Payloads, RetryPolicy,
    RunId, SearchAttributes, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
};

use crate::{
    command::{
        ContinueAsNewInitiator, ExternalWorkflowExecution, FieldChange, MemoPatch,
        NexusTimeoutType, RetryState, SearchAttributesPatch, WorkflowTaskFailedCause,
        WorkflowTaskTimeoutType, WorkflowTaskWorkerVersion, WorkflowTimeoutType,
    },
    state::{
        CompletionCallback, ContinueAsNewVersioningBehavior, Link, ParentClosePolicy, Priority,
        UserMetadata, VersioningBehavior, VersioningOverride, WorkerDeploymentVersionRef,
        WorkflowVersioningInfo,
    },
};

/// Opaque SDK annotations from temporal/api/sdk/v1/event_group_marker.proto.
/// The server copies even empty markers and repeated IDs in wire order
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:382-387 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EventGroupMarker {
    /// A marker with no selected oneof arm still occupies a list position.
    Unset,
    /// A reference may omit the payload even on its first appearance.
    Label {
        /// Opaque SDK identifier.
        id: String,
        /// Optional label, including its original encoding and metadata.
        label: Option<Payload>,
    },
    /// SDK association with the event that triggered a handler.
    InboundEvent {
        /// The reference is retained without resolving it against this run.
        inbound_event_id: i64,
    },
    /// A handler can run before its acceptance has an event ID.
    InboundUpdate {
        /// Update ID supplied by the SDK.
        inbound_update_id: String,
    },
}

/// Authoritative history event.
///
/// The exact storage encoding may change, but the semantic shape matters. Event
/// IDs are client-observable and should remain stable within a run.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistoryEvent {
    /// Monotonically increasing event ID within this run.
    /// Contiguous and never reused.
    pub event_id: i64,
    /// Wall-clock time the event was recorded.
    pub happened_at: OffsetDateTime,
    /// Semantic content of the event.
    pub kind: HistoryEventKind,
    /// Only the event that records a worker command carries its markers.
    pub event_group_markers: Vec<EventGroupMarker>,
    /// Command metadata. Start metadata belongs to the started event kind.
    pub user_metadata: Option<UserMetadata>,
}

/// Count external-payload references and declared bytes in one history event.
///
/// v1.32.0 visits every payload in an event while explicitly skipping search
/// attributes (`CalculateExternalPayloadSize`,
/// `service/history/workflow/external_payload_size.go @ v1.32.0`). Walking the
/// serde tree keeps this fold complete as payload-bearing event variants grow:
/// domain [`tokeira_types::Payload`] is the only type that emits an
/// `external_payloads` array, while typed search attributes never do.
pub fn external_payload_stats_for_event(event: &HistoryEvent) -> (i64, i64) {
    fn walk(value: &serde_json::Value, count: &mut i64, size: &mut i64) {
        match value {
            serde_json::Value::Object(map) => {
                if let Some(serde_json::Value::Array(details)) = map.get("external_payloads") {
                    for detail in details {
                        if let Some(bytes) =
                            detail.get("size_bytes").and_then(|value| value.as_i64())
                        {
                            *count += 1;
                            *size += bytes;
                        }
                    }
                }
                for entry in map.values() {
                    walk(entry, count, size);
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    walk(item, count, size);
                }
            }
            _ => {}
        }
    }

    let mut count = 0;
    let mut size = 0;
    if let Ok(value) = serde_json::to_value(event) {
        walk(&value, &mut count, &mut size);
    }
    (count, size)
}

/// Discriminant for the semantic content of a history event.
///
/// Each variant corresponds to one observable fact in the
/// workflow's history. The variant set is intentionally
/// aligned with the Temporal history event taxonomy so that
/// SDK replay can consume Tokeira histories without
/// translation.
///
/// See `docs/architecture/020-kernel.md` for the full command
/// taxonomy and which commands produce which events.
/// Why the server suggests continuing as new
/// (`temporal.api.enums.v1.SuggestContinueAsNewReason`,
/// `proto/upstream/temporal/api/enums/v1/workflow.proto:208-226`).
///
/// The variants are declared in enum-value order (1, 2, 3) so a reasons list
/// built by pushing them in declaration order matches v1.32.0's ordering; value
/// 4 is reserved upstream and never emitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SuggestContinueAsNewReason {
    /// The persisted history size reached `limit.historySize.suggestContinueAsNew`.
    HistorySizeTooLarge,
    /// The next event id reached `limit.historyCount.suggestContinueAsNew`.
    TooManyHistoryEvents,
    /// In-flight plus completed updates reached the update threshold.
    TooManyUpdates,
}

impl SuggestContinueAsNewReason {
    /// Stable bounded label for the per-reason suggestion metric.
    pub const fn metric_label(self) -> &'static str {
        match self {
            Self::HistorySizeTooLarge => "history_size_too_large",
            Self::TooManyHistoryEvents => "too_many_history_events",
            Self::TooManyUpdates => "too_many_updates",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum HistoryEventKind {
    /// Decode-only start predating eager execution and recorded expiration.
    WorkflowExecutionStarted {
        workflow_type: WorkflowType,
        task_queue: TaskQueueName,
        input: Payloads,
        header: Option<Headers>,
        memo: Memo,
        search_attributes: SearchAttributes,
        request_id: String,
        identity: String,
        continued_execution_run_id: Option<RunId>,
        first_execution_run_id: Option<RunId>,
        retry_policy: Option<RetryPolicy>,
        /// Why this run was created: `None` for a fresh client start
        /// (serializes to `CONTINUE_AS_NEW_INITIATOR_UNSPECIFIED`), else the
        /// continue-as-new / retry / cron initiator carried from the successor's
        /// close event onto its `WorkflowExecutionStarted.Initiator`.
        #[serde(default)]
        initiator: Option<ContinueAsNewInitiator>,
        attempt: u32,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        parent_workflow_id: Option<WorkflowId>,
        parent_run_id: Option<RunId>,
        parent_namespace_id: Option<NamespaceId>,
        /// Parent namespace NAME (`namespace-<uuid>`), carried alongside
        /// `parent_namespace_id` because Tokeira derives the id by hashing the
        /// name (one-way) — SDKs/UI consume `parent_workflow_namespace` (the
        /// name) while the server matches on `parent_workflow_namespace_id`.
        #[serde(default)]
        parent_namespace_name: Option<String>,
        parent_initiated_event_id: i64,
        #[serde(default)]
        root_workflow_id: Option<WorkflowId>,
        #[serde(default)]
        root_run_id: Option<RunId>,
        original_execution_run_id: Option<RunId>,
        continued_failure: Option<Payload>,
        last_completion_result: Option<Payloads>,
        cron_schedule: Option<String>,
        #[serde(default)]
        workflow_start_delay: Option<Duration>,
        #[serde(default)]
        completion_callbacks: Vec<CompletionCallback>,
        #[serde(default)]
        user_metadata: Option<UserMetadata>,
        #[serde(default)]
        links: Vec<Link>,
        #[serde(default)]
        priority: Option<Priority>,
        #[serde(default, with = "crate::state::versioning_with_revisions")]
        versioning_info: Option<WorkflowVersioningInfo>,
        #[serde(default)]
        worker_deployment_name: Option<String>,
    },
    /// An external signal was delivered to the workflow.
    WorkflowExecutionSignaled {
        signal_name: String,
        input: Payloads,
        header: Option<Headers>,
        #[serde(default)]
        links: Vec<Link>,
        request_id: String,
        identity: Option<String>,
    },
    /// A cancellation was requested (cooperative — the
    /// workflow code decides whether to honour it).
    WorkflowExecutionCancelRequested {
        reason: String,
        external_workflow_execution: Option<ExternalWorkflowExecution>,
        external_initiated_event_id: i64,
        identity: String,
        request_id: String,
        /// Correlations supplied by the cancel requester. Temporal stores
        /// these on the outer history event rather than its attributes.
        #[serde(default)]
        links: Vec<Link>,
    },
    /// The workflow was paused by an operator or API call.
    WorkflowExecutionPaused {
        identity: String,
        reason: String,
        request_id: String,
    },
    /// The workflow was resumed after a pause.
    WorkflowExecutionUnpaused {
        identity: String,
        reason: String,
        request_id: String,
    },
    /// The workflow was forcibly terminated without running
    /// cancellation logic.
    WorkflowExecutionTerminated {
        reason: String,
        details: Option<Payloads>,
        identity: String,
        /// Correlations supplied by the terminating client. Temporal stores
        /// these on the outer history event rather than its attributes.
        #[serde(default)]
        links: Vec<Link>,
    },
    /// The workflow exceeded its execution or run timeout.
    WorkflowExecutionTimedOut {
        timeout_type: WorkflowTimeoutType,
        retry_state: RetryState,
        new_execution_run_id: Option<RunId>,
    },
    /// A workflow task was placed on the task queue. The
    /// kernel maintains at most one pending WFT per run.
    WorkflowTaskScheduled {
        logical_seq: LogicalTaskSeq,
        task_queue: TaskQueueName,
        workflow_task_timeout: Duration,
        attempt: u32,
    },
    /// A worker picked up the workflow task and began
    /// processing it.
    WorkflowTaskStarted {
        logical_seq: LogicalTaskSeq,
        scheduled_event_id: i64,
        attempt: u32,
        identity: WorkerIdentity,
        request_id: String,
        /// Persisted History Size supplied with the start
        /// (`WorkflowTaskStartedEventAttributes.history_size_bytes = 5`).
        history_size_bytes: i64,
        /// `true` iff `suggest_continue_as_new_reasons` is non-empty (field 4).
        suggest_continue_as_new: bool,
        /// Reasons in enum order (field 8; `workflow.proto:208-226`).
        suggest_continue_as_new_reasons: Vec<SuggestContinueAsNewReason>,
        /// SDK flag at start, including a notification still outstanding.
        #[serde(default)]
        target_worker_deployment_version_changed: bool,
        /// Private policy operand retained solely for deterministic replay.
        #[serde(default)]
        target_version_changed_enabled: bool,
        /// Matching revision needed to replay the recorded observation.
        #[serde(default)]
        target_revision_number: i64,
        /// Private routing-target operand retained solely for deterministic
        /// replay. `None` represents the unversioned target.
        #[serde(default)]
        target_deployment_version: Option<WorkerDeploymentVersionRef>,
        /// Poll or materialization stamp, independent of the deployment target.
        #[serde(default)]
        worker_version: Option<crate::WorkerVersionStamp>,
        /// Legacy redirect count, independent of the deployment revision.
        #[serde(default)]
        build_id_redirect_counter: i64,
    },
    /// The worker successfully completed the workflow task
    /// and returned a batch of workflow commands.
    WorkflowTaskCompleted {
        logical_seq: LogicalTaskSeq,
        scheduled_event_id: i64,
        started_event_id: i64,
        identity: WorkerIdentity,
        sdk_metadata: Option<Vec<u8>>,
        #[serde(default)]
        metering_metadata: Option<Vec<u8>>,
        worker_version: Option<WorkflowTaskWorkerVersion>,
        #[serde(default)]
        versioning_behavior: VersioningBehavior,
        #[serde(default)]
        deployment_version: Option<WorkerDeploymentVersionRef>,
        #[serde(default)]
        worker_deployment_name: Option<String>,
    },
    /// The workflow task failed (e.g. non-determinism error,
    /// bad command attributes, or a reset).
    WorkflowTaskFailed {
        logical_seq: LogicalTaskSeq,
        scheduled_event_id: i64,
        started_event_id: i64,
        failure_cause: WorkflowTaskFailedCause,
        failure_details: Option<Payload>,
        identity: WorkerIdentity,
        base_run_id: Option<RunId>,
        new_run_id: Option<RunId>,
        fork_event_version: Option<i64>,
        fork_event_id: Option<i64>,
    },
    /// The workflow task exceeded its start-to-close timeout
    /// without the worker responding.
    WorkflowTaskTimedOut {
        logical_seq: LogicalTaskSeq,
        scheduled_event_id: i64,
        started_event_id: i64,
        timeout_type: WorkflowTaskTimeoutType,
    },
    /// An activity task was scheduled by a workflow command.
    ActivityTaskScheduled {
        workflow_task_completed_event_id: i64,
        activity_id: String,
        activity_type: String,
        task_queue: TaskQueueName,
        input: Payloads,
        header: Option<Headers>,
        retry_policy: Option<RetryPolicy>,
        schedule_to_close_timeout: Option<Duration>,
        schedule_to_start_timeout: Option<Duration>,
        start_to_close_timeout: Option<Duration>,
        heartbeat_timeout: Option<Duration>,
        /// The original command flag survives even when the workflow has no assignment.
        #[serde(default)]
        use_workflow_build_id: bool,
        /// Raw activity-level Priority override.
        #[serde(default)]
        priority: Option<Priority>,
    },
    /// A worker picked up the activity task and began
    /// processing it.
    ActivityTaskStarted {
        activity_id: String,
        scheduled_event_id: i64,
        attempt: u32,
        identity: WorkerIdentity,
        request_id: String,
        last_failure: Option<Payload>,
    },
    /// The activity completed successfully with a result.
    ActivityTaskCompleted {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        identity: Option<WorkerIdentity>,
        result: Payloads,
    },
    /// The activity failed with an application-level error.
    ActivityTaskFailed {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        identity: Option<WorkerIdentity>,
        retry_state: RetryState,
        failure: Payload,
    },
    /// The activity exceeded one of its configured timeouts.
    ActivityTaskTimedOut {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        timeout_type: String,
        retry_state: RetryState,
        /// The caller-built timeout failure (message, converted type,
        /// `last_heartbeat_details`) carried onto the event verbatim
        /// (`AddActivityTaskTimedOutEvent(..., timeoutFailure, ...)`,
        /// timer_queue_active_task_executor.go:286-367 @ v1.32.0). `None` for
        /// events written before kernel raise K2; the edge serializer then
        /// synthesizes its legacy placeholder.
        #[serde(default)]
        failure: Option<Payload>,
    },
    /// The activity was canceled (cooperative cancellation).
    ActivityTaskCanceled {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        identity: Option<WorkerIdentity>,
        details: Option<Payloads>,
    },
    /// A timer was started by a workflow command.
    TimerStarted {
        workflow_task_completed_event_id: i64,
        timer_id: String,
        fire_at: OffsetDateTime,
    },
    /// A side-effect marker was recorded in history. Markers
    /// are opaque to the kernel; SDKs use them for
    /// side-effect replay, version gates, and local
    /// activities.
    MarkerRecorded {
        workflow_task_completed_event_id: i64,
        marker_name: String,
        details: std::collections::BTreeMap<String, Payloads>,
        failure: Option<Payload>,
        header: Option<std::collections::BTreeMap<String, Payload>>,
    },
    /// A timer was canceled before it fired.
    TimerCanceled {
        workflow_task_completed_event_id: i64,
        timer_id: String,
        started_event_id: i64,
    },
    /// A timer's deadline was reached and it fired.
    TimerFired {
        timer_id: String,
        started_event_id: i64,
    },
    /// A cancel was requested for a pending activity.
    ActivityTaskCancelRequested {
        workflow_task_completed_event_id: i64,
        activity_id: String,
        scheduled_event_id: i64,
    },
    /// A child workflow start was requested by the parent.
    StartChildWorkflowExecutionInitiated {
        workflow_task_completed_event_id: i64,
        child_workflow_id: WorkflowId,
        workflow_type: WorkflowType,
        task_queue: TaskQueueName,
        input: Payloads,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        header: Option<Headers>,
        memo: Memo,
        search_attributes: SearchAttributes,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        retry_policy: Option<RetryPolicy>,
        cron_schedule: Option<String>,
        parent_close_policy: ParentClosePolicy,
        /// Raw child-level Priority override.
        #[serde(default)]
        priority: Option<Priority>,
    },
    /// The child workflow was successfully started and
    /// assigned a run ID.
    ChildWorkflowExecutionStarted {
        child_workflow_id: WorkflowId,
        child_run_id: RunId,
        workflow_type: WorkflowType,
        initiated_event_id: i64,
        #[serde(default)]
        namespace_id: Option<NamespaceId>,
        #[serde(default)]
        namespace: Option<String>,
        #[serde(default)]
        header: Option<Headers>,
    },
    /// The child workflow could not be started (e.g. already
    /// exists).
    StartChildWorkflowExecutionFailed {
        child_workflow_id: WorkflowId,
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        workflow_type: WorkflowType,
        cause: String,
    },
    /// The child workflow completed successfully.
    ChildWorkflowExecutionCompleted {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        child_run_id: Option<RunId>,
        workflow_type: WorkflowType,
        result: Payloads,
        initiated_event_id: i64,
        started_event_id: i64,
    },
    /// The child workflow failed with an application error.
    ChildWorkflowExecutionFailed {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        child_run_id: Option<RunId>,
        workflow_type: WorkflowType,
        retry_state: RetryState,
        failure: Payload,
        initiated_event_id: i64,
        started_event_id: i64,
    },
    /// The child workflow was canceled.
    ChildWorkflowExecutionCanceled {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        child_run_id: Option<RunId>,
        workflow_type: WorkflowType,
        details: Option<Payloads>,
        initiated_event_id: i64,
        started_event_id: i64,
    },
    /// The child workflow was forcibly terminated.
    ChildWorkflowExecutionTerminated {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        workflow_type: WorkflowType,
        initiated_event_id: i64,
        started_event_id: i64,
    },
    /// The child workflow exceeded its timeout.
    ChildWorkflowExecutionTimedOut {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        workflow_type: WorkflowType,
        retry_state: RetryState,
        initiated_event_id: i64,
        started_event_id: i64,
    },
    /// A signal to an external workflow was initiated.
    SignalExternalWorkflowExecutionInitiated {
        workflow_task_completed_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        signal_name: String,
        input: Payloads,
        header: Option<Headers>,
        control: String,
    },
    /// The external signal was successfully delivered.
    ExternalWorkflowExecutionSignaled {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
    },
    /// The external signal delivery failed.
    SignalExternalWorkflowExecutionFailed {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
    },
    /// A cancel request to an external workflow was initiated.
    RequestCancelExternalWorkflowExecutionInitiated {
        workflow_task_completed_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        control: String,
    },
    /// The external cancel request was successfully delivered.
    ExternalWorkflowExecutionCancelRequested {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
    },
    /// The external cancel request delivery failed.
    RequestCancelExternalWorkflowExecutionFailed {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
    },
    /// A Nexus operation was scheduled.
    NexusOperationScheduled {
        workflow_task_completed_event_id: i64,
        operation_id: String,
        endpoint: String,
        /// The endpoint's ID, or its name once more if nobody had looked it up, as
        /// in each event that 0.9.1 wrote. Empty for the reserved endpoint.
        endpoint_id: String,
        service: String,
        operation: String,
        input: Payloads,
        nexus_header: std::collections::BTreeMap<String, String>,
        schedule_to_close_timeout: Option<Duration>,
        /// Wire fields 10/11 on `NexusOperationScheduledEventAttributes`
        /// (v1.32.0). Recorded in history so replay can rebuild the pending
        /// operation's timeout deadlines without re-reading the command.
        schedule_to_start_timeout: Option<Duration>,
        start_to_close_timeout: Option<Duration>,
    },
    /// The Nexus operation transitioned to started (async).
    NexusOperationStarted {
        operation_id: String,
        scheduled_event_id: i64,
        /// Handler-issued token identifying the running async operation
        /// (`NexusOperationStartedEventAttributes.operation_token` field 5 @
        /// v1.32.0). This is the token the caller reads as
        /// `NexusOperationExecution.OperationToken` and that a later cancel sends
        /// back to the handler — distinct from `operation_id`, which is tokeira's
        /// own per-operation request id.
        operation_token: String,
        /// Links the handler returned on the start response, recorded on the
        /// event (`saveResult` sets `e.Links = links` @ v1.32.0).
        links: Vec<Link>,
    },
    /// The Nexus operation completed successfully.
    NexusOperationCompleted {
        operation_id: String,
        scheduled_event_id: i64,
        result: Payloads,
        /// Links the handler returned on the completion response.
        links: Vec<Link>,
    },
    /// The Nexus operation failed.
    NexusOperationFailed {
        operation_id: String,
        scheduled_event_id: i64,
        failure: Payload,
    },
    /// A cancellation recorded without a handler failure. Buffered events
    /// embed this kind directly in positional run state. Appending even an
    /// optional field here would consume the next field of an older buffer.
    NexusOperationCanceled {
        operation_id: String,
        scheduled_event_id: i64,
        /// The edge needs the original identity to supply the SDK's
        /// Nexus operation wrapper when there is no recorded failure.
        endpoint: String,
        service: String,
        operation: String,
        /// Empty unless the operation started. A completion that arrives
        /// before the start response can supply the token
        /// (components/nexusoperations/completion.go:126-163 and
        /// components/nexusoperations/executors.go:944-960 @ v1.32.0).
        operation_token: String,
    },
    /// The Nexus operation exceeded its timeout.
    NexusOperationTimedOut {
        operation_id: String,
        scheduled_event_id: i64,
        /// Endpoint/service/operation identity, carried so the edge can build
        /// the outer `NexusOperationExecutionFailureInfo` whose cause is the
        /// timeout failure (`createNexusOperationFailure` @ v1.32.0).
        endpoint: String,
        service: String,
        operation: String,
        /// Async operation token if the operation had started; empty otherwise,
        /// matching v1.32.0's `op.OperationToken` (empty until started).
        operation_token: String,
        /// Which timeout fired, surfaced in the cause's `TimeoutFailureInfo`
        /// (`executors.go:646-671 @ v1.32.0`).
        timeout_type: NexusTimeoutType,
    },
    /// A cancel was requested for a pending Nexus operation.
    NexusOperationCancelRequested {
        /// Event ID of the corresponding `NexusOperationScheduled` event.
        scheduled_event_id: i64,
        /// Event ID of the workflow-task completion that carried the command.
        workflow_task_completed_event_id: i64,
    },
    /// A Nexus cancellation request was acknowledged by its handler.
    NexusOperationCancelRequestCompleted {
        /// Event ID of the `NexusOperationCancelRequested` event.
        requested_event_id: i64,
        /// Event ID of the corresponding `NexusOperationScheduled` event.
        scheduled_event_id: i64,
    },
    /// A Nexus cancellation request failed non-retryably.
    NexusOperationCancelRequestFailed {
        /// Event ID of the `NexusOperationCancelRequested` event.
        requested_event_id: i64,
        /// Event ID of the corresponding `NexusOperationScheduled` event.
        scheduled_event_id: i64,
        /// Terminal call failure returned by the handler/runtime.
        failure: Payload,
    },
    /// A workflow update was accepted, recorded with its id, name and
    /// arguments only. Decode-only: every acceptance is written as
    /// [`Self::WorkflowExecutionUpdateAcceptedV2`], which carries the request
    /// as admitted.
    WorkflowExecutionUpdateAccepted {
        update_id: String,
        update_name: String,
        input: Payloads,
        accepted_request_sequencing_event_id: i64,
    },
    /// A workflow update completed with a result.
    WorkflowExecutionUpdateCompleted {
        update_id: String,
        result: Payloads,
        accepted_event_id: i64,
    },
    /// A workflow update was rejected by the worker.
    WorkflowExecutionUpdateRejected {
        update_id: String,
        failure: Payload,
        rejected_request_message_id: String,
        rejected_request_sequencing_event_id: i64,
    },
    /// Execution-level options (versioning, callbacks) were
    /// updated by an operator or API call.
    ///
    /// An options update names both the override and the priority that the run has after it,
    /// also the one it didn't change. A start that attaches to the run leaves both
    /// `Unchanged` (service/history/api/updateworkflowoptions/api.go:163-167 and
    /// service/history/api/startworkflow/api.go:731-741 @ v1.32.0). Events that Tokeira
    /// 0.9.1 wrote name only what changed.
    WorkflowExecutionOptionsUpdated {
        /// Client/operator identity that requested the options mutation.
        #[serde(default)]
        identity: String,
        /// The run's override after the event, or `Clear` if it has none.
        versioning_override: FieldChange<VersioningOverride>,
        completion_callbacks: FieldChange<Vec<CompletionCallback>>,
        attached_completion_callbacks: Vec<CompletionCallback>,
        attached_links: Vec<Link>,
        attached_request_id: Option<String>,
        /// The run's Priority after the event. `Unchanged` if the run has none, and `Clear`
        /// if the update removed it.
        #[serde(default)]
        priority: FieldChange<Priority>,
    },
    /// The workflow returned a successful result.
    WorkflowExecutionCompleted {
        workflow_task_completed_event_id: i64,
        result: Payloads,
        /// Run ID of the cron successor when this completed run has a cron
        /// schedule; `None` for a plain completion. Mirrors the field on
        /// `WorkflowExecutionFailed`/`TimedOut` and the proto's
        /// `new_execution_run_id` (`WorkflowExecutionCompletedEventAttributes`;
        /// cron closes with the real outcome event carrying the successor,
        /// `workflow_task_completed_handler.go:838-846 @ v1.32.0`, not
        /// ContinueAsNew).
        #[serde(default)]
        new_execution_run_id: Option<RunId>,
    },
    /// The workflow failed with an application-level error.
    WorkflowExecutionFailed {
        workflow_task_completed_event_id: i64,
        failure: Payload,
        retry_state: RetryState,
        attempt: u32,
        /// Run ID of the retry successor when the run's retry policy continues
        /// the chain; `None` on terminal failure. Mirrors the field already on
        /// `WorkflowExecutionTimedOut` and the proto's `new_execution_run_id = 4`
        /// (`temporal/api/history/v1/message.proto` → `WorkflowExecutionFailedEventAttributes`;
        /// `workflow_task_completed_handler.go:896 @ v1.32.0`). `#[serde(default)]`
        /// keeps transition-log records written before the retry chain existed
        /// readable — they deserialize to `None`.
        #[serde(default)]
        new_execution_run_id: Option<RunId>,
    },
    /// The workflow ended by spawning a new run via
    /// continue-as-new.
    WorkflowExecutionContinuedAsNew {
        /// Raw command flag, independent of the successor’s effective routing.
        #[serde(default)]
        inherit_build_id: bool,
        workflow_task_completed_event_id: i64,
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
        initiator: ContinueAsNewInitiator,
        failure: Option<Payload>,
        last_completion_result: Option<Payloads>,
        #[serde(default)]
        backoff_start_interval: Option<Duration>,
        #[serde(default)]
        cron_schedule: Option<String>,
        /// Header carried into the successor run's `WorkflowExecutionStarted`
        /// (the CaN event itself has no header field in the proto — this is
        /// retained so the runtime authors it on the successor start).
        #[serde(default)]
        header: Option<Headers>,
        /// Initial placement behavior supplied by the command that created
        /// this successor, including unknown proto3 numeric values.
        #[serde(default)]
        initial_versioning_behavior: ContinueAsNewVersioningBehavior,
        /// Runtime-resolved successor state committed with the predecessor
        /// close so crash recovery does not repeat mutable registry reads.
        #[serde(default, with = "crate::state::versioning_with_revisions")]
        successor_versioning_info: Option<WorkflowVersioningInfo>,
    },
    /// The workflow was canceled via a `CancelWorkflow`
    /// workflow command (cooperative cancellation completed).
    WorkflowExecutionCanceled {
        workflow_task_completed_event_id: i64,
        details: Option<Payloads>,
    },
    /// Failure-capable successor of [`Self::WorkflowExecutionUpdateCompleted`]
    /// (spec speculative-wft K6, Req 7.2). v1.32.0's completed event carries a
    /// success-or-failure `Outcome` plus `Meta.UpdateId` and
    /// `accepted_event_id`
    /// (`CreateWorkflowExecutionUpdateCompletedEvent`,
    /// event_factory.go:450-464 @ v1.32.0); the original variant hardwired a
    /// success `Payloads` and cannot change shape in place — this enum is
    /// postcard-persisted and variants encode by declaration index, so the
    /// new shape is APPENDED at the end and the old variant becomes
    /// decode-only (the kernel stops emitting it; old history still decodes).
    ///
    /// Decode-only itself: every completion is written as
    /// [`Self::WorkflowExecutionUpdateCompletedV3`], which adds the worker's
    /// identity.
    WorkflowExecutionUpdateCompletedV2 {
        update_id: String,
        /// Handler name from the accepted update, carried for read-model
        /// hydration (the proto attributes derive it from the accepted
        /// event's request).
        update_name: String,
        /// Event id of the corresponding `WorkflowExecutionUpdateAccepted`.
        accepted_event_id: i64,
        /// Success result, post-acceptance handler failure, or neither.
        outcome: UpdateEventOutcome,
    },
    /// Start without a recorded deadline. New unlimited executions and
    /// earlier finite executions can both use this form.
    WorkflowExecutionStartedV2 {
        /// Original assignment retained across retries and cron runs.
        inherited_build_id: Option<tokeira_types::BuildId>,
        /// Source worker observation, independent of the new run’s assignment.
        source_version_stamp: Option<crate::WorkerVersionStamp>,
        /// Workflow type selected by the start request.
        workflow_type: WorkflowType,
        /// Task queue that receives workflow tasks for this run.
        task_queue: TaskQueueName,
        /// Arguments supplied to the workflow function.
        input: Payloads,
        /// Start headers recorded for SDK replay.
        header: Option<Headers>,
        /// Unindexed workflow memo at start.
        memo: Memo,
        /// Indexed search attributes at start.
        search_attributes: SearchAttributes,
        /// Idempotency key that authored this start event.
        request_id: String,
        /// Identity of the start caller.
        identity: String,
        /// Immediately preceding run in this execution chain.
        continued_execution_run_id: Option<RunId>,
        /// First run in this execution chain.
        first_execution_run_id: Option<RunId>,
        /// Workflow retry policy inherited by this run.
        retry_policy: Option<RetryPolicy>,
        /// Why this run was created; `None` for a fresh client start.
        initiator: Option<ContinueAsNewInitiator>,
        /// One-based retry attempt for this run.
        attempt: u32,
        /// Timeout spanning the entire execution chain.
        workflow_execution_timeout: Option<Duration>,
        /// Timeout applying to this run only.
        workflow_run_timeout: Option<Duration>,
        /// Start-to-close timeout for each workflow task.
        workflow_task_timeout: Duration,
        /// Parent workflow ID for a child execution.
        parent_workflow_id: Option<WorkflowId>,
        /// Parent run ID for a child execution.
        parent_run_id: Option<RunId>,
        /// Parent namespace ID for a child execution.
        parent_namespace_id: Option<NamespaceId>,
        /// Parent namespace name carried separately from its one-way-derived ID.
        parent_namespace_name: Option<String>,
        /// Parent history event that initiated this child.
        parent_initiated_event_id: i64,
        /// Root workflow ID for a child execution lineage.
        root_workflow_id: Option<WorkflowId>,
        /// Root run ID for a child execution lineage.
        root_run_id: Option<RunId>,
        /// Original run ID used by reset and execution-lineage APIs.
        original_execution_run_id: Option<RunId>,
        /// Failure inherited from a predecessor run.
        continued_failure: Option<Payload>,
        /// Successful result inherited from a predecessor run.
        last_completion_result: Option<Payloads>,
        /// Cron expression associated with this execution chain.
        cron_schedule: Option<String>,
        /// Delay before the first workflow task becomes eligible.
        workflow_start_delay: Option<Duration>,
        /// Completion callbacks registered with the workflow.
        completion_callbacks: Vec<CompletionCallback>,
        /// UI-facing summary and details captured at start.
        user_metadata: Option<UserMetadata>,
        /// Links attached to the start event.
        links: Vec<Link>,
        /// Matching priority attached to derived tasks.
        priority: Option<Priority>,
        /// Worker-versioning state captured at start.
        #[serde(with = "crate::state::versioning_with_revisions")]
        versioning_info: Option<WorkflowVersioningInfo>,
        /// Worker Deployment name associated with the run.
        worker_deployment_name: Option<String>,
        /// Whether the first WFT was accepted and started inline with run creation.
        eager_execution_accepted: bool,
    },
    /// An update a reset reapplied onto its new run, recorded with its id, name
    /// and arguments only. Decode-only: every admitted event is written as
    /// [`Self::WorkflowExecutionUpdateAdmittedV2`], which carries the request
    /// as admitted and the event's origin.
    WorkflowExecutionUpdateAdmitted {
        update_id: String,
        update_name: String,
        input: Payloads,
    },
    /// A completed workflow task merged a per-key memo patch.
    ///
    /// Appended because history kinds use positional postcard discriminants.
    /// This maps to Temporal's `WorkflowPropertiesModified` event
    /// (`CreateWorkflowPropertiesModifiedEvent`, event_factory.go @ v1.32.0).
    WorkflowPropertiesModified {
        workflow_task_completed_event_id: i64,
        patch: MemoPatch,
    },
    /// A completed workflow task merged a per-key search-attribute patch.
    ///
    /// Appended for postcard compatibility and mapped to Temporal's
    /// `UpsertWorkflowSearchAttributes` event
    /// (`CreateUpsertWorkflowSearchAttributesEvent`, event_factory.go @
    /// v1.32.0).
    UpsertWorkflowSearchAttributes {
        workflow_task_completed_event_id: i64,
        patch: SearchAttributesPatch,
    },
    /// Child initiation with its accepted reuse policy, appended to preserve all
    /// older postcard discriminants. Both variants map to the existing upstream event.
    StartChildWorkflowExecutionInitiatedV2 {
        /// Raw command flag, independent of the successor’s effective routing.
        #[serde(default)]
        inherit_build_id: bool,
        workflow_task_completed_event_id: i64,
        child_workflow_id: WorkflowId,
        workflow_type: WorkflowType,
        task_queue: TaskQueueName,
        input: Payloads,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        header: Option<Headers>,
        memo: Memo,
        search_attributes: SearchAttributes,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        retry_policy: Option<RetryPolicy>,
        cron_schedule: Option<String>,
        parent_close_policy: ParentClosePolicy,
        /// Raw child-level Priority override.
        #[serde(default)]
        priority: Option<Priority>,
        /// Accepted reuse policy; legacy initiation events did not persist it.
        reuse_policy: crate::WorkflowIdReusePolicy,
        /// The accepted override survives retries independently of parent routing.
        #[serde(default)]
        versioning_override: Option<VersioningOverride>,
    },
    /// Resolution retaining the accepted control value and completion identity.
    ExternalWorkflowExecutionSignaledV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        metadata: crate::ExternalResolutionMetadata,
    },
    /// Resolution retaining the accepted control value and completion identity.
    SignalExternalWorkflowExecutionFailedV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
        metadata: crate::ExternalResolutionMetadata,
    },
    /// Resolution retaining the accepted control value and completion identity.
    RequestCancelExternalWorkflowExecutionFailedV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
        metadata: crate::ExternalResolutionMetadata,
    },
    /// Child terminal event retaining the actual final run identity.
    ChildWorkflowExecutionTerminatedV2 {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        child_run_id: Option<RunId>,
        workflow_type: WorkflowType,
        initiated_event_id: i64,
        started_event_id: i64,
    },

    /// Child terminal event retaining the actual final run identity.
    ChildWorkflowExecutionTimedOutV2 {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        child_run_id: Option<RunId>,
        workflow_type: WorkflowType,
        retry_state: RetryState,
        initiated_event_id: i64,
        started_event_id: i64,
    },
    /// A workflow update was accepted and awaits its completion by the
    /// worker. Maps to `EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ACCEPTED`, as
    /// [`Self::WorkflowExecutionUpdateAccepted`] does.
    ///
    /// Appended because postcard encodes a variant by its declaration index
    /// and its fields by position, so the earlier variant cannot gain a
    /// field. A release without this variant fails to decode a history batch
    /// that holds one.
    WorkflowExecutionUpdateAcceptedV2 {
        /// The update's id: the event's `protocol_instance_id`.
        update_id: String,
        /// The update handler's name, kept beside the request because the
        /// run's pending update and the completed event name the handler
        /// even when `accepted_request` is absent.
        update_name: String,
        /// Worker-provided, recorded verbatim
        /// (`service/history/historybuilder/event_factory.go:432-448 @
        /// v1.32.0`).
        accepted_request_sequencing_event_id: i64,
        /// The request as admitted. `None` when a
        /// WorkflowExecutionUpdateAdmitted event of this run already carries
        /// it: v1.32.0 then writes the accepted event without a request, and
        /// an SDK replays the update from the admitted event
        /// (`service/history/workflow/update/update.go:625-647 @ v1.32.0`).
        accepted_request: Option<AdmittedUpdateRequest>,
    },
    /// An update a reset reapplied onto its new run, where it waits for that
    /// run's worker to accept it. Maps to
    /// `EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_ADMITTED`, as
    /// [`Self::WorkflowExecutionUpdateAdmitted`] does, and is appended for the
    /// reason [`Self::WorkflowExecutionUpdateAcceptedV2`] gives.
    ///
    /// v1.32.0's reset turns each accepted update after the reset point into
    /// an admitted event that carries the accepted event's request
    /// (`service/history/ndc/workflow_resetter.go:970-1013`;
    /// `service/history/historybuilder/event_factory.go:465-474 @ v1.32.0`).
    WorkflowExecutionUpdateAdmittedV2 {
        /// The request as admitted.
        request: AdmittedUpdateRequest,
        /// Why the event was written.
        origin: UpdateAdmittedOrigin,
    },
    /// A workflow update completed. Maps to
    /// `EVENT_TYPE_WORKFLOW_EXECUTION_UPDATE_COMPLETED`, as
    /// [`Self::WorkflowExecutionUpdateCompletedV2`] does, and is appended for
    /// the reason [`Self::WorkflowExecutionUpdateAcceptedV2`] gives.
    ///
    /// The event's `meta` is the meta of the worker's response, not of the
    /// admitted request (`service/history/workflow/update/update.go:775-785`;
    /// `service/history/historybuilder/event_factory.go:450-463 @ v1.32.0`).
    WorkflowExecutionUpdateCompletedV3 {
        /// The update's own id, which the event renders as `meta.update_id`.
        /// It is also the id the worker's response named: a response without
        /// `meta`, or whose `meta.update_id` differs from the update's, is
        /// refused before this event is written
        /// (`service/history/workflow/update/validation.go:80-88 @ v1.32.0`).
        update_id: String,
        /// The response's `meta.identity`, as the worker sent it.
        identity: String,
        /// Handler name from the accepted update, carried for read-model
        /// hydration.
        update_name: String,
        /// Event id of the update's accepted event.
        accepted_event_id: i64,
        /// Success result, post-acceptance handler failure, or neither.
        outcome: UpdateEventOutcome,
    },
    /// A second caller attached callbacks to an accepted update.
    WorkflowUpdateCallbacksAttached {
        /// Field 8 of WorkflowExecutionOptionsUpdatedEventAttributes.
        workflow_update_options: Vec<WorkflowUpdateOptionsUpdate>,
    },
    /// The same public cancellation with its recorded failure. The wrapper
    /// already contains the operation identity and accepted token, which
    /// replay cannot recover from a removed pending operation
    /// (components/nexusoperations/completion.go:90-114 @ v1.32.0).
    NexusOperationCanceledWithFailure {
        /// Request id of the original start.
        operation_id: String,
        /// Identifies the matching schedule even when operation ids are reused.
        scheduled_event_id: i64,
        /// Wrapped failure from the handler, including its nested causes.
        failure: Payload,
    },
    /// A distinct tag keeps the positional layout of starts already buffered
    /// in workflow state. Both forms expose ActivityTaskStarted on the wire
    /// (service/history/historybuilder/event_factory.go:255-275 @ v1.32.0).
    ActivityTaskStartedWithVersion {
        activity_id: String,
        scheduled_event_id: i64,
        attempt: u32,
        identity: WorkerIdentity,
        request_id: String,
        last_failure: Option<Payload>,
        worker_version: crate::WorkerVersionStamp,
        build_id_redirect_counter: i64,
    },
    /// A distinct tag preserves the original layout for unrestricted requests
    /// (service/history/historybuilder/event_factory.go:706-718 @ v1.32.0).
    SignalExternalWorkflowExecutionInitiatedChildOnly {
        workflow_task_completed_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        signal_name: String,
        input: Payloads,
        header: Option<Headers>,
        control: String,
    },
    /// A distinct tag preserves the original layout for unrestricted requests
    /// (service/history/historybuilder/event_factory.go:623-635 @ v1.32.0).
    RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
        workflow_task_completed_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        control: String,
    },
    /// Postcard cannot extend either existing cancel layout. A nonempty
    /// reason needs its own tag for both values of the child restriction
    /// (service/history/historybuilder/event_factory.go:623-635 @ v1.32.0).
    RequestCancelExternalWorkflowExecutionInitiatedWithReason {
        workflow_task_completed_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        control: String,
        child_workflow_only: bool,
        reason: String,
    },
    /// Workflow start recording the absolute execution deadline. Writers
    /// use this form only when the deadline is present. History preserves
    /// that instant even if a reset refreshes the live execution window.
    /// A separate tag keeps both earlier positional layouts readable.
    WorkflowExecutionStartedV3 {
        /// Original assignment retained across retries and cron runs.
        inherited_build_id: Option<tokeira_types::BuildId>,
        /// Source worker observation, independent of the new run’s assignment.
        source_version_stamp: Option<crate::WorkerVersionStamp>,
        /// Workflow type selected by the start request.
        workflow_type: WorkflowType,
        /// Task queue that receives workflow tasks for this run.
        task_queue: TaskQueueName,
        /// Arguments supplied to the workflow function.
        input: Payloads,
        /// Start headers recorded for SDK replay.
        header: Option<Headers>,
        /// Unindexed workflow memo at start.
        memo: Memo,
        /// Indexed search attributes at start.
        search_attributes: SearchAttributes,
        /// Idempotency key that authored this start event.
        request_id: String,
        /// Identity of the start caller.
        identity: String,
        /// Immediately preceding run in this execution chain.
        continued_execution_run_id: Option<RunId>,
        /// First run in this execution chain.
        first_execution_run_id: Option<RunId>,
        /// Workflow retry policy inherited by this run.
        retry_policy: Option<RetryPolicy>,
        /// Why this run was created; `None` for a fresh client start.
        initiator: Option<ContinueAsNewInitiator>,
        /// One-based retry attempt for this run.
        attempt: u32,
        /// Timeout spanning the entire execution chain.
        workflow_execution_timeout: Option<Duration>,
        /// Timeout applying to this run only.
        workflow_run_timeout: Option<Duration>,
        /// Start-to-close timeout for each workflow task.
        workflow_task_timeout: Duration,
        /// Parent workflow ID for a child execution.
        parent_workflow_id: Option<WorkflowId>,
        /// Parent run ID for a child execution.
        parent_run_id: Option<RunId>,
        /// Parent namespace ID for a child execution.
        parent_namespace_id: Option<NamespaceId>,
        /// Parent namespace name carried separately from its one-way-derived ID.
        parent_namespace_name: Option<String>,
        /// Parent history event that initiated this child.
        parent_initiated_event_id: i64,
        /// Root workflow ID for a child execution lineage.
        root_workflow_id: Option<WorkflowId>,
        /// Root run ID for a child execution lineage.
        root_run_id: Option<RunId>,
        /// Original run ID used by reset and execution-lineage APIs.
        original_execution_run_id: Option<RunId>,
        /// Failure inherited from a predecessor run.
        continued_failure: Option<Payload>,
        /// Successful result inherited from a predecessor run.
        last_completion_result: Option<Payloads>,
        /// Cron expression associated with this execution chain.
        cron_schedule: Option<String>,
        /// Delay before the first workflow task becomes eligible.
        workflow_start_delay: Option<Duration>,
        /// Completion callbacks registered with the workflow.
        completion_callbacks: Vec<CompletionCallback>,
        /// UI-facing summary and details captured at start.
        user_metadata: Option<UserMetadata>,
        /// Links attached to the start event.
        links: Vec<Link>,
        /// Matching priority attached to derived tasks.
        priority: Option<Priority>,
        /// Worker-versioning state captured at start.
        #[serde(with = "crate::state::versioning_with_revisions")]
        versioning_info: Option<WorkflowVersioningInfo>,
        /// Worker Deployment name associated with the run.
        worker_deployment_name: Option<String>,
        /// Whether the first WFT was accepted and started inline with run creation.
        eager_execution_accepted: bool,
        /// Absolute chain deadline at start. A reset copies this timestamp
        /// unchanged even though the new run has its own live deadline
        /// (service/history/ndc/workflow_resetter.go:316-324,683-695 @ v1.32.0).
        workflow_execution_expiration_time: Option<OffsetDateTime>,
    },
}

/// One caller's contribution to an update, separate from the original request
/// the worker received (temporal/api/history/v1/message.proto:898-905).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowUpdateOptionsUpdate {
    /// The update that must be accepted before this request enters history.
    pub update_id: String,
    /// Deduplicated across the run once the attachment is recorded.
    pub attached_request_id: String,
    /// Encoded Callback messages in request order. As with the original
    /// update, arbitrary callback variants and links must survive a reload.
    pub attached_completion_callbacks: Vec<Vec<u8>>,
}

impl HistoryEventKind {
    /// Only the initiating event can authorize the destination's parent check.
    /// Legacy initiations are unrestricted even if the target is a pending child.
    #[must_use]
    pub fn child_workflow_only(&self) -> bool {
        matches!(
            self,
            Self::SignalExternalWorkflowExecutionInitiatedChildOnly { .. }
                | Self::RequestCancelExternalWorkflowExecutionInitiatedChildOnly { .. }
                | Self::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                    child_workflow_only: true,
                    ..
                }
        )
    }

    /// The sender and receiver expose the same reason. Neither of the
    /// layouts without a reason carries an implicit description of the sender.
    #[must_use]
    pub fn external_cancel_reason(&self) -> &str {
        match self {
            Self::RequestCancelExternalWorkflowExecutionInitiatedWithReason { reason, .. } => {
                reason
            }
            _ => "",
        }
    }

    /// Field 19 belongs to the recorded event. Older starts lack this
    /// information even when the execution has a positive timeout.
    pub fn recorded_execution_expiration(&self) -> Option<OffsetDateTime> {
        match self {
            Self::WorkflowExecutionStartedV3 {
                workflow_execution_expiration_time,
                ..
            } => *workflow_execution_expiration_time,
            _ => None,
        }
    }

    /// The run that a start event continues, always one of the same chain. A run's
    /// state doesn't keep it. A run made by a reset has the start event of its base.
    pub fn continued_run(&self) -> Option<RunId> {
        match self {
            Self::WorkflowExecutionStarted {
                continued_execution_run_id,
                ..
            }
            | Self::WorkflowExecutionStartedV2 {
                continued_execution_run_id,
                ..
            }
            | Self::WorkflowExecutionStartedV3 {
                continued_execution_run_id,
                ..
            } => *continued_execution_run_id,
            _ => None,
        }
    }

    /// Run duration for history and successor copies. Older child and
    /// continue-as-new starts can omit a zero that validation always supplies
    /// (service/history/api/command_attr_validator.go:443,551 @ v1.32.0).
    /// Recover that zero before a retry changes the initiator. Never infer
    /// a positive deadline here or invent presence for other start origins.
    pub fn started_run_timeout(&self) -> Option<Duration> {
        match self {
            Self::WorkflowExecutionStarted {
                workflow_execution_timeout,
                workflow_run_timeout,
                initiator,
                parent_workflow_id,
                ..
            }
            | Self::WorkflowExecutionStartedV2 {
                workflow_execution_timeout,
                workflow_run_timeout,
                initiator,
                parent_workflow_id,
                ..
            }
            | Self::WorkflowExecutionStartedV3 {
                workflow_execution_timeout,
                workflow_run_timeout,
                initiator,
                parent_workflow_id,
                ..
            } => workflow_run_timeout.or_else(|| {
                let command = parent_workflow_id.is_some()
                    || matches!(initiator, Some(ContinueAsNewInitiator::Workflow));
                (command && !workflow_execution_timeout.is_some_and(|d| d.is_positive()))
                    .then_some(Duration::ZERO)
            }),
            _ => None,
        }
    }

    /// Older starts predate both legacy inheritance fields.
    pub fn inherited_build_id(&self) -> Option<&tokeira_types::BuildId> {
        match self {
            Self::WorkflowExecutionStartedV2 {
                inherited_build_id, ..
            }
            | Self::WorkflowExecutionStartedV3 {
                inherited_build_id, ..
            } => inherited_build_id.as_ref().filter(|id| !id.0.is_empty()),
            _ => None,
        }
    }

    /// A source stamp can exist before any worker has run on this execution.
    pub fn source_version_stamp(&self) -> Option<&crate::WorkerVersionStamp> {
        match self {
            Self::WorkflowExecutionStartedV2 {
                source_version_stamp,
                ..
            }
            | Self::WorkflowExecutionStartedV3 {
                source_version_stamp,
                ..
            } => source_version_stamp.as_ref(),
            _ => None,
        }
    }

    /// Read the command decision even if a child override suppresses inheritance.
    pub fn inherit_build_id(&self) -> bool {
        matches!(
            self,
            Self::StartChildWorkflowExecutionInitiatedV2 {
                inherit_build_id: true,
                ..
            } | Self::WorkflowExecutionContinuedAsNew {
                inherit_build_id: true,
                ..
            }
        )
    }

    /// Actual terminal child run on formats that persisted this identity.
    pub fn child_terminal_run_id(&self) -> Option<RunId> {
        match self {
            Self::ChildWorkflowExecutionTerminatedV2 { child_run_id, .. }
            | Self::ChildWorkflowExecutionTimedOutV2 { child_run_id, .. } => *child_run_id,
            _ => None,
        }
    }

    /// Full resolution metadata carried only by the new envelope variants.
    pub fn external_resolution_metadata(&self) -> Option<&crate::ExternalResolutionMetadata> {
        match self {
            Self::ExternalWorkflowExecutionSignaledV2 { metadata, .. }
            | Self::SignalExternalWorkflowExecutionFailedV2 { metadata, .. }
            | Self::RequestCancelExternalWorkflowExecutionFailedV2 { metadata, .. } => {
                Some(metadata)
            }
            _ => None,
        }
    }

    /// Returns the explicit override recorded at child initiation. Legacy
    /// initiations, omitted overrides and unrelated events return `None`.
    #[must_use]
    pub fn child_versioning_override(&self) -> Option<&VersioningOverride> {
        match self {
            Self::StartChildWorkflowExecutionInitiatedV2 {
                versioning_override,
                ..
            } => versioning_override.as_ref(),
            _ => None,
        }
    }

    /// Accepted child reuse policy, or `None` when this event carries no policy.
    /// Legacy child initiations must not be recovered by guessing a default.
    #[must_use]
    pub fn child_reuse_policy(&self) -> Option<crate::WorkflowIdReusePolicy> {
        match self {
            Self::StartChildWorkflowExecutionInitiatedV2 { reuse_policy, .. } => {
                Some(*reuse_policy)
            }
            _ => None,
        }
    }

    /// Return whether this event durably records accepted eager workflow start.
    ///
    /// The legacy started-event variant predates the field and therefore maps
    /// to `false`. Non-start events also return `false`, allowing storage and
    /// wire projections to consume all persisted generations without guessing.
    pub fn eager_execution_accepted(&self) -> bool {
        matches!(
            self,
            Self::WorkflowExecutionStartedV2 {
                eager_execution_accepted: true,
                ..
            } | Self::WorkflowExecutionStartedV3 {
                eager_execution_accepted: true,
                ..
            }
        )
    }
}

/// Outcome recorded on [`HistoryEventKind::WorkflowExecutionUpdateCompletedV2`]
/// and [`HistoryEventKind::WorkflowExecutionUpdateCompletedV3`]
/// — the kernel model of `temporal.api.update.v1.Outcome` (`oneof value
/// {Payloads success; Failure failure}`; spec speculative-wft K6). A `Failure`
/// is a COMPLETED update whose handler failed after acceptance, not a
/// rejection (rejections persist nothing).
///
/// Postcard stores the variant by its index, so new variants come last. A
/// released node reads only the first two: an event that holds `Empty` is
/// written in a history layout that such a node refuses by its version.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum UpdateEventOutcome {
    /// The update handler returned a result.
    Success(Payloads),
    /// The update handler failed post-acceptance
    /// (`Outcome.Failure` @ v1.32.0).
    Failure(Payload),
    /// The worker's response set an outcome that holds neither. v1.32.0 checks
    /// only that a response has an outcome, so this one completes the update,
    /// is recorded as it was sent, and is what every caller reads
    /// (`service/history/workflow/update/validation.go:80-88`;
    /// `service/history/workflow/update/update.go:775-816`;
    /// `service/history/workflow/mutable_state_impl.go:1535-1580 @ v1.32.0`).
    /// It is not a success without payloads, which is a different value on the
    /// wire.
    Empty,
}

/// A workflow update's request as it was admitted: the kernel's record of
/// `temporal.api.update.v1.Request`.
///
/// v1.32.0 keeps the admitted request whole, sends it to the worker as the
/// update's message, and writes it to the update's accepted event, or to the
/// admitted event a reset writes
/// (`service/history/workflow/update/update.go:320-352, 563-591, 625-647 @
/// v1.32.0`). One value serves all three here: the owner's update registry
/// holds it, the worker's message is built from it, and
/// [`HistoryEventKind::WorkflowExecutionUpdateAcceptedV2`] and
/// [`HistoryEventKind::WorkflowExecutionUpdateAdmittedV2`] store it. A
/// request the worker received and a request an SDK rebuilds from history
/// are therefore the same request.
///
/// The frontend passes an update's callbacks and links through unchecked,
/// where it checks a start's
/// (`service/frontend/workflow_handler.go:5428-5479 @ v1.32.0`). They are
/// therefore kept as the protobuf encoding of each message, which holds any
/// callback or link a caller can send. The kernel never reads inside them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AdmittedUpdateRequest {
    /// `meta.update_id`.
    pub update_id: String,
    /// `meta.identity`: the caller that issued the update; empty when it
    /// sent none.
    pub identity: String,
    /// `input.name`: the update handler to invoke.
    pub update_name: String,
    /// `input.header`; `None` when the caller sent none.
    pub header: Option<Headers>,
    /// `input.args`; `None` when the caller sent none. An absent `args` and
    /// an empty one are different requests on the wire, and a Go SDK caller
    /// sends none for an update without arguments, so the two stay apart.
    pub input: Option<Payloads>,
    /// `request_id`; empty when the caller sent none.
    pub request_id: String,
    /// `completion_callbacks`: each `temporal.api.common.v1.Callback`,
    /// protobuf-encoded, in the caller's order.
    pub completion_callbacks: Vec<Vec<u8>>,
    /// `links`: each `temporal.api.common.v1.Link`, protobuf-encoded, in the
    /// caller's order.
    pub links: Vec<Vec<u8>>,
}

impl AdmittedUpdateRequest {
    /// A request that carries an id, a handler name and arguments, and
    /// nothing else.
    pub fn new(
        update_id: impl Into<String>,
        update_name: impl Into<String>,
        input: Payloads,
    ) -> Self {
        Self {
            update_id: update_id.into(),
            update_name: update_name.into(),
            input: Some(input),
            ..Self::default()
        }
    }
}

/// Why a WorkflowExecutionUpdateAdmitted event was written: the kernel model
/// of `temporal.api.enums.v1.UpdateAdmittedEventOrigin`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum UpdateAdmittedOrigin {
    /// `UPDATE_ADMITTED_EVENT_ORIGIN_UNSPECIFIED`.
    #[default]
    Unspecified,
    /// `UPDATE_ADMITTED_EVENT_ORIGIN_REAPPLY`: a reset turned an accepted
    /// update into an admitted one on the new run.
    Reapply,
}

/// How an activity task was resolved by the runtime.
///
/// The kernel uses this to emit the correct terminal activity
/// event and remove the activity from the open set.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ActivityResolution {
    /// The activity returned a successful result.
    Completed { result: Payloads },
    /// The activity failed with an application-level error.
    Failed {
        failure: Payload,
        /// Why retries stopped, computed by the caller's retry evaluation and
        /// carried onto the `ActivityTaskFailed` event
        /// (`AddActivityTaskFailedEvent(..., retryState)` via `RetryActivity`,
        /// mutable_state_impl.go:6762-6844 @ v1.32.0). Kernel raise K1
        /// (docs/readiness/conformance.md, Tier 1.3).
        #[serde(default = "default_failed_retry_state")]
        retry_state: RetryState,
    },
    /// The activity exceeded one of its configured timeouts.
    TimedOut {
        timeout_type: String,
        /// Why retries stopped, carried onto the `ActivityTaskTimedOut` event
        /// (`AddActivityTaskTimedOutEvent(..., retryState)`,
        /// timer_queue_active_task_executor.go:286-367 @ v1.32.0). Kernel
        /// raise K1 (docs/readiness/conformance.md, Tier 1.3).
        #[serde(default = "default_timed_out_retry_state")]
        retry_state: RetryState,
        /// The caller-built timeout failure carried onto the event (kernel
        /// raise K2): message per `common/util.go:95`, the ScheduleToClose
        /// "not enough time" conversion, and `last_heartbeat_details` folded
        /// from durable heartbeat state
        /// (timer_queue_active_task_executor.go:312-350 @ v1.32.0).
        #[serde(default)]
        failure: Option<Payload>,
    },
    /// The activity was canceled (cooperative cancellation).
    Canceled { details: Option<Payloads> },
}

/// Serde default preserving the pre-K1 hardcoded state for `Failed`
/// resolutions encoded before the field existed.
fn default_failed_retry_state() -> RetryState {
    RetryState::RetryPolicyNotSet
}

/// Serde default preserving the pre-K1 hardcoded state for `TimedOut`
/// resolutions encoded before the field existed.
fn default_timed_out_retry_state() -> RetryState {
    RetryState::Timeout
}

/// Summary of how and when a workflow execution closed.
///
/// Used by the projection plane to record the terminal state
/// without reading the full history.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CloseInfo {
    /// Terminal status the execution reached.
    pub status: ExecutionStatus,
    /// Wall-clock time the execution was closed.
    pub closed_at: OffsetDateTime,
}
