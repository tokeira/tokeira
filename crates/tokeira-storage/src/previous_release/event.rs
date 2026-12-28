//! The events and what they hold, from `tokeira-kernel/src/event.rs` and
//! `command.rs` at the tag.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::state::Priority;
use tokeira_types::{
    LogicalTaskSeq, NamespaceId, RetryPolicy, RunId, TaskQueueName, WorkerIdentity, WorkflowId,
    WorkflowType,
};

use super::{
    CompletionCallback, ContinueAsNewVersioningBehavior, Headers, Link, Memo, ParentClosePolicy,
    Payload, Payloads, SearchAttrValue, SearchAttributes, UserMetadata, VersioningBehavior,
    VersioningOverride, WorkerDeploymentVersionRef, WorkflowVersioningInfo,
};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExternalResolutionMetadata {
    pub workflow_task_completed_event_id: i64,
    pub control: String,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub enum FieldChange<T> {
    #[default]
    Unchanged,
    Set(T),
    Clear,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct MemoPatch(pub BTreeMap<String, FieldChange<Payload>>);

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct SearchAttributesPatch(pub BTreeMap<String, FieldChange<SearchAttrValue>>);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTaskFailedCause {
    NonDeterminismError,
    BadScheduleActivityAttributes,
    BadStartTimerAttributes,
    BadCancelTimerAttributes,
    BadRecordMarkerAttributes,
    UnhandledCommand,
    BadRequestCancelActivityAttributes,
    WorkflowWorkerUnhandledFailure,
    BadSignalWorkflowExecutionAttributes,
    ResetWorkflow,
    ForceCloseCommand,
    GrpcMessageTooLarge,
    BadRequestCancelExternalWorkflowExecutionAttributes,
    BadUpdateWorkflowExecutionMessage,
    BadStartChildExecutionAttributes,
    BadContinueAsNewAttributes,
    BadSearchAttributes,
    PendingChildWorkflowsLimitExceeded,
    PendingActivitiesLimitExceeded,
    PendingSignalsLimitExceeded,
    PendingRequestCancelLimitExceeded,
    BadFailWorkflowExecutionAttributes,
    BadModifyWorkflowPropertiesAttributes,
    BadScheduleNexusOperationAttributes,
    PendingNexusOperationsLimitExceeded,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTaskTimeoutType {
    StartToClose,
    ScheduleToStart,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NexusTimeoutType {
    ScheduleToClose,
    ScheduleToStart,
    StartToClose,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTimeoutType {
    ExecutionTimeout,
    RunTimeout,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RetryState {
    InProgress,
    NonRetryableFailure,
    Timeout,
    MaximumAttemptsReached,
    RetryPolicyNotSet,
    InternalServerError,
    CancelRequested,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContinueAsNewInitiator {
    Workflow,
    Retry,
    CronSchedule,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkflowIdReusePolicy {
    #[default]
    AllowDuplicate,
    AllowDuplicateFailedOnly,
    RejectDuplicate,
    TerminateIfRunning,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ExternalWorkflowExecution {
    pub namespace_id: NamespaceId,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkerVersionStamp {
    pub build_id: String,
    pub use_versioning: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowTaskWorkerVersion {
    pub binary_checksum: String,
    pub stamp: Option<WorkerVersionStamp>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct HistoryEvent {
    pub event_id: i64,
    pub happened_at: OffsetDateTime,
    pub kind: HistoryEventKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum SuggestContinueAsNewReason {
    HistorySizeTooLarge,
    TooManyHistoryEvents,
    TooManyUpdates,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum HistoryEventKind {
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
        #[serde(default)]
        initiator: Option<ContinueAsNewInitiator>,
        attempt: u32,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        parent_workflow_id: Option<WorkflowId>,
        parent_run_id: Option<RunId>,
        parent_namespace_id: Option<NamespaceId>,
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
        #[serde(default)]
        versioning_info: Option<WorkflowVersioningInfo>,
        #[serde(default)]
        worker_deployment_name: Option<String>,
    },
    WorkflowExecutionSignaled {
        signal_name: String,
        input: Payloads,
        header: Option<Headers>,
        #[serde(default)]
        links: Vec<Link>,
        request_id: String,
        identity: Option<String>,
    },
    WorkflowExecutionCancelRequested {
        reason: String,
        external_workflow_execution: Option<ExternalWorkflowExecution>,
        external_initiated_event_id: i64,
        identity: String,
        request_id: String,
        #[serde(default)]
        links: Vec<Link>,
    },
    WorkflowExecutionPaused {
        identity: String,
        reason: String,
        request_id: String,
    },
    WorkflowExecutionUnpaused {
        identity: String,
        reason: String,
        request_id: String,
    },
    WorkflowExecutionTerminated {
        reason: String,
        details: Option<Payloads>,
        identity: String,
        #[serde(default)]
        links: Vec<Link>,
    },
    WorkflowExecutionTimedOut {
        timeout_type: WorkflowTimeoutType,
        retry_state: RetryState,
        new_execution_run_id: Option<RunId>,
    },
    WorkflowTaskScheduled {
        logical_seq: LogicalTaskSeq,
        task_queue: TaskQueueName,
        workflow_task_timeout: Duration,
        attempt: u32,
    },
    WorkflowTaskStarted {
        logical_seq: LogicalTaskSeq,
        scheduled_event_id: i64,
        attempt: u32,
        identity: WorkerIdentity,
        request_id: String,
        history_size_bytes: i64,
        suggest_continue_as_new: bool,
        suggest_continue_as_new_reasons: Vec<SuggestContinueAsNewReason>,
        #[serde(default)]
        target_worker_deployment_version_changed: bool,
        #[serde(default)]
        target_version_changed_enabled: bool,
        #[serde(default)]
        target_deployment_version: Option<WorkerDeploymentVersionRef>,
    },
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
    WorkflowTaskTimedOut {
        logical_seq: LogicalTaskSeq,
        scheduled_event_id: i64,
        started_event_id: i64,
        timeout_type: WorkflowTaskTimeoutType,
    },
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
        #[serde(default)]
        priority: Option<Priority>,
    },
    ActivityTaskStarted {
        activity_id: String,
        scheduled_event_id: i64,
        attempt: u32,
        identity: WorkerIdentity,
        request_id: String,
        last_failure: Option<Payload>,
    },
    ActivityTaskCompleted {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        identity: Option<WorkerIdentity>,
        result: Payloads,
    },
    ActivityTaskFailed {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        identity: Option<WorkerIdentity>,
        retry_state: RetryState,
        failure: Payload,
    },
    ActivityTaskTimedOut {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        timeout_type: String,
        retry_state: RetryState,
        #[serde(default)]
        failure: Option<Payload>,
    },
    ActivityTaskCanceled {
        activity_id: String,
        scheduled_event_id: i64,
        started_event_id: i64,
        identity: Option<WorkerIdentity>,
        details: Option<Payloads>,
    },
    TimerStarted {
        workflow_task_completed_event_id: i64,
        timer_id: String,
        fire_at: OffsetDateTime,
    },
    MarkerRecorded {
        workflow_task_completed_event_id: i64,
        marker_name: String,
        details: BTreeMap<String, Payloads>,
        failure: Option<Payload>,
        header: Option<BTreeMap<String, Payload>>,
    },
    TimerCanceled {
        workflow_task_completed_event_id: i64,
        timer_id: String,
        started_event_id: i64,
    },
    TimerFired {
        timer_id: String,
        started_event_id: i64,
    },
    ActivityTaskCancelRequested {
        workflow_task_completed_event_id: i64,
        activity_id: String,
        scheduled_event_id: i64,
    },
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
        #[serde(default)]
        priority: Option<Priority>,
    },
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
    StartChildWorkflowExecutionFailed {
        child_workflow_id: WorkflowId,
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        workflow_type: WorkflowType,
        cause: String,
    },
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
    ChildWorkflowExecutionTerminated {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        workflow_type: WorkflowType,
        initiated_event_id: i64,
        started_event_id: i64,
    },
    ChildWorkflowExecutionTimedOut {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        workflow_type: WorkflowType,
        retry_state: RetryState,
        initiated_event_id: i64,
        started_event_id: i64,
    },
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
    ExternalWorkflowExecutionSignaled {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
    },
    SignalExternalWorkflowExecutionFailed {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
    },
    RequestCancelExternalWorkflowExecutionInitiated {
        workflow_task_completed_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        control: String,
    },
    ExternalWorkflowExecutionCancelRequested {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
    },
    RequestCancelExternalWorkflowExecutionFailed {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
    },
    NexusOperationScheduled {
        workflow_task_completed_event_id: i64,
        operation_id: String,
        endpoint: String,
        endpoint_id: String,
        service: String,
        operation: String,
        input: Payloads,
        nexus_header: BTreeMap<String, String>,
        schedule_to_close_timeout: Option<Duration>,
        schedule_to_start_timeout: Option<Duration>,
        start_to_close_timeout: Option<Duration>,
    },
    NexusOperationStarted {
        operation_id: String,
        scheduled_event_id: i64,
        operation_token: String,
        links: Vec<Link>,
    },
    NexusOperationCompleted {
        operation_id: String,
        scheduled_event_id: i64,
        result: Payloads,
        links: Vec<Link>,
    },
    NexusOperationFailed {
        operation_id: String,
        scheduled_event_id: i64,
        failure: Payload,
    },
    NexusOperationCanceled {
        operation_id: String,
        scheduled_event_id: i64,
        endpoint: String,
        service: String,
        operation: String,
        operation_token: String,
    },
    NexusOperationTimedOut {
        operation_id: String,
        scheduled_event_id: i64,
        endpoint: String,
        service: String,
        operation: String,
        operation_token: String,
        timeout_type: NexusTimeoutType,
    },
    NexusOperationCancelRequested {
        scheduled_event_id: i64,
        workflow_task_completed_event_id: i64,
    },
    NexusOperationCancelRequestCompleted {
        requested_event_id: i64,
        scheduled_event_id: i64,
    },
    NexusOperationCancelRequestFailed {
        requested_event_id: i64,
        scheduled_event_id: i64,
        failure: Payload,
    },
    WorkflowExecutionUpdateAccepted {
        update_id: String,
        update_name: String,
        input: Payloads,
        accepted_request_sequencing_event_id: i64,
    },
    WorkflowExecutionUpdateCompleted {
        update_id: String,
        result: Payloads,
        accepted_event_id: i64,
    },
    WorkflowExecutionUpdateRejected {
        update_id: String,
        failure: Payload,
        rejected_request_message_id: String,
        rejected_request_sequencing_event_id: i64,
    },
    WorkflowExecutionOptionsUpdated {
        #[serde(default)]
        identity: String,
        versioning_override: FieldChange<VersioningOverride>,
        completion_callbacks: FieldChange<Vec<CompletionCallback>>,
        attached_completion_callbacks: Vec<CompletionCallback>,
        attached_links: Vec<Link>,
        attached_request_id: Option<String>,
        #[serde(default)]
        priority: FieldChange<Priority>,
    },
    WorkflowExecutionCompleted {
        workflow_task_completed_event_id: i64,
        result: Payloads,
        #[serde(default)]
        new_execution_run_id: Option<RunId>,
    },
    WorkflowExecutionFailed {
        workflow_task_completed_event_id: i64,
        failure: Payload,
        retry_state: RetryState,
        attempt: u32,
        #[serde(default)]
        new_execution_run_id: Option<RunId>,
    },
    WorkflowExecutionContinuedAsNew {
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
        #[serde(default)]
        header: Option<Headers>,
        #[serde(default)]
        initial_versioning_behavior: ContinueAsNewVersioningBehavior,
        #[serde(default)]
        successor_versioning_info: Option<WorkflowVersioningInfo>,
    },
    WorkflowExecutionCanceled {
        workflow_task_completed_event_id: i64,
        details: Option<Payloads>,
    },
    WorkflowExecutionUpdateCompletedV2 {
        update_id: String,
        update_name: String,
        accepted_event_id: i64,
        outcome: UpdateEventOutcome,
    },
    WorkflowExecutionStartedV2 {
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
        initiator: Option<ContinueAsNewInitiator>,
        attempt: u32,
        workflow_execution_timeout: Option<Duration>,
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        parent_workflow_id: Option<WorkflowId>,
        parent_run_id: Option<RunId>,
        parent_namespace_id: Option<NamespaceId>,
        parent_namespace_name: Option<String>,
        parent_initiated_event_id: i64,
        root_workflow_id: Option<WorkflowId>,
        root_run_id: Option<RunId>,
        original_execution_run_id: Option<RunId>,
        continued_failure: Option<Payload>,
        last_completion_result: Option<Payloads>,
        cron_schedule: Option<String>,
        workflow_start_delay: Option<Duration>,
        completion_callbacks: Vec<CompletionCallback>,
        user_metadata: Option<UserMetadata>,
        links: Vec<Link>,
        priority: Option<Priority>,
        versioning_info: Option<WorkflowVersioningInfo>,
        worker_deployment_name: Option<String>,
        eager_execution_accepted: bool,
    },
    WorkflowExecutionUpdateAdmitted {
        update_id: String,
        update_name: String,
        input: Payloads,
    },
    WorkflowPropertiesModified {
        workflow_task_completed_event_id: i64,
        patch: MemoPatch,
    },
    UpsertWorkflowSearchAttributes {
        workflow_task_completed_event_id: i64,
        patch: SearchAttributesPatch,
    },
    StartChildWorkflowExecutionInitiatedV2 {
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
        #[serde(default)]
        priority: Option<Priority>,
        reuse_policy: WorkflowIdReusePolicy,
    },
    ExternalWorkflowExecutionSignaledV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        metadata: ExternalResolutionMetadata,
    },
    SignalExternalWorkflowExecutionFailedV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
        metadata: ExternalResolutionMetadata,
    },
    RequestCancelExternalWorkflowExecutionFailedV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
        metadata: ExternalResolutionMetadata,
    },
    ChildWorkflowExecutionTerminatedV2 {
        child_workflow_id: WorkflowId,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        child_run_id: Option<RunId>,
        workflow_type: WorkflowType,
        initiated_event_id: i64,
        started_event_id: i64,
    },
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
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum UpdateEventOutcome {
    Success(Payloads),
    Failure(Payload),
}
