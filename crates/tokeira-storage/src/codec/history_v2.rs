//! The three-field event of TKHB and TKH2, as 0.9.1 reads it. Postcard cannot
//! distinguish an appended field from the start of the next event, so a field
//! that the live event gained is skipped here and stands behind the batch
//! (`history_details`).
//!
//! Snapshot 8 embeds this layout twice, in history and the transition audit.
//! Keep both independent of changes to the live event.

#[cfg(test)]
use serde::Serializer;
use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    AdmittedUpdateRequest, CompletionCallback, ContinueAsNewInitiator,
    ContinueAsNewVersioningBehavior, ExternalWorkflowExecution, FieldChange, HistoryEvent,
    HistoryEventKind, Link, MemoPatch, NexusTimeoutType, ParentClosePolicy, Priority, RetryState,
    SearchAttributesPatch, SuggestContinueAsNewReason, UpdateAdmittedOrigin, UpdateEventOutcome,
    UserMetadata, VersioningBehavior, VersioningOverride, WorkerDeploymentVersionRef,
    WorkflowTaskFailedCause, WorkflowTaskTimeoutType, WorkflowTaskWorkerVersion,
    WorkflowTimeoutType, WorkflowVersioningInfo,
};
use tokeira_types::{
    Headers, LogicalTaskSeq, Memo, NamespaceId, Payload, Payloads, RetryPolicy, RunId,
    SearchAttributes, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
};

/// The events in this layout, with whatever is new in their kinds, as builds
/// between 0.9.1 and this release wrote them.
#[cfg(test)]
pub(super) struct Batch<'a>(pub(super) &'a [HistoryEvent]);

#[cfg(test)]
impl Serialize for Batch<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|event| EventRef::new(event, &event.kind)))
    }
}

/// Borrow the original fields so the common write path never clones payloads.
#[derive(Serialize)]
pub(super) struct EventRef<'a> {
    event_id: i64,
    happened_at: OffsetDateTime,
    #[serde(serialize_with = "Kind::serialize")]
    kind: &'a HistoryEventKind,
}

impl<'a> EventRef<'a> {
    /// The event with `kind` in the place of its own.
    pub(super) fn new(event: &HistoryEvent, kind: &'a HistoryEventKind) -> Self {
        Self {
            event_id: event.event_id,
            happened_at: event.happened_at,
            kind,
        }
    }
}

/// Snapshot 8 embeds events without a history batch header.
#[derive(Serialize, Deserialize)]
pub(crate) struct Event {
    event_id: i64,
    happened_at: OffsetDateTime,
    #[serde(with = "Kind")]
    kind: HistoryEventKind,
}

impl From<HistoryEvent> for Event {
    fn from(event: HistoryEvent) -> Self {
        debug_assert!(!super::exceeds_snapshot_v8(&event));
        Self {
            event_id: event.event_id,
            happened_at: event.happened_at,
            kind: event.kind,
        }
    }
}

impl From<Event> for HistoryEvent {
    fn from(event: Event) -> Self {
        Self {
            event_id: event.event_id,
            happened_at: event.happened_at,
            kind: event.kind,
            event_group_markers: Vec::new(),
            user_metadata: None,
        }
    }
}

/// What a batch holds.
pub(super) struct Decoded<'a> {
    pub(super) events: Vec<HistoryEvent>,
    /// The bytes of each event.
    pub(super) stored: Vec<&'a [u8]>,
    /// The bytes after the last event.
    pub(super) extension: &'a [u8],
}

pub(super) fn decode(bytes: &[u8]) -> postcard::Result<Decoded<'_>> {
    let (count, mut extension) = postcard::take_from_bytes::<usize>(bytes)?;
    // The count can be wrong, so it reserves nothing. An event takes at least
    // one byte, which ends the loop.
    let mut events = Vec::new();
    let mut stored = Vec::new();
    for _ in 0..count {
        let (event, after) = postcard::take_from_bytes::<Event>(extension)?;
        events.push(event.into());
        stored.push(&extension[..extension.len() - after.len()]);
        extension = after;
    }
    Ok(Decoded {
        events,
        stored,
        extension,
    })
}

// Remote derive checks the frozen field names against the kernel at compile
// time while taking the order of variants and fields from this definition.
// Append new kinds in lockstep. Never insert or reorder existing fields.
#[derive(Serialize, Deserialize)]
#[serde(remote = "HistoryEventKind")]
enum Kind {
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
        // 0.9.1 would take a limit of zero for one that has passed.
        #[serde(serialize_with = "super::zero_limits::serialize")]
        workflow_execution_timeout: Option<Duration>,
        #[serde(serialize_with = "super::zero_limits::serialize")]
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
        #[serde(skip)]
        target_revision_number: i64,
        #[serde(default)]
        target_deployment_version: Option<WorkerDeploymentVersionRef>,
        /// Poll or materialization stamp, independent of the deployment target.
        #[serde(skip)]
        worker_version: Option<tokeira_kernel::WorkerVersionStamp>,
        /// Legacy redirect count, independent of the deployment revision.
        #[serde(skip)]
        build_id_redirect_counter: i64,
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
        /// The original command flag survives even when the workflow has no assignment.
        #[serde(skip)]
        use_workflow_build_id: bool,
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
        details: std::collections::BTreeMap<String, Payloads>,
        failure: Option<Payload>,
        header: Option<std::collections::BTreeMap<String, Payload>>,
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
        #[serde(serialize_with = "super::zero_limits::serialize")]
        workflow_execution_timeout: Option<Duration>,
        #[serde(serialize_with = "super::zero_limits::serialize")]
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
        nexus_header: std::collections::BTreeMap<String, String>,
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
        #[serde(skip)]
        inherit_build_id: bool,
        workflow_task_completed_event_id: i64,
        new_run_id: RunId,
        workflow_type: WorkflowType,
        task_queue: TaskQueueName,
        input: Payloads,
        memo: Memo,
        search_attributes: SearchAttributes,
        #[serde(serialize_with = "super::zero_limits::serialize")]
        workflow_execution_timeout: Option<Duration>,
        #[serde(serialize_with = "super::zero_limits::serialize")]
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
        #[serde(skip)]
        inherited_build_id: Option<tokeira_types::BuildId>,
        #[serde(skip)]
        source_version_stamp: Option<tokeira_kernel::WorkerVersionStamp>,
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
        #[serde(serialize_with = "super::zero_limits::serialize")]
        workflow_execution_timeout: Option<Duration>,
        #[serde(serialize_with = "super::zero_limits::serialize")]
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
        #[serde(skip)]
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
        #[serde(serialize_with = "super::zero_limits::serialize")]
        workflow_execution_timeout: Option<Duration>,
        #[serde(serialize_with = "super::zero_limits::serialize")]
        workflow_run_timeout: Option<Duration>,
        workflow_task_timeout: Duration,
        retry_policy: Option<RetryPolicy>,
        cron_schedule: Option<String>,
        parent_close_policy: ParentClosePolicy,
        #[serde(default)]
        priority: Option<Priority>,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy,
        // TKH2 has no option tag here. Reading even a zero byte would consume
        // the next event or run past the end of the batch.
        #[serde(skip)]
        versioning_override: Option<VersioningOverride>,
    },
    ExternalWorkflowExecutionSignaledV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        metadata: tokeira_kernel::ExternalResolutionMetadata,
    },
    SignalExternalWorkflowExecutionFailedV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
        metadata: tokeira_kernel::ExternalResolutionMetadata,
    },
    RequestCancelExternalWorkflowExecutionFailedV2 {
        initiated_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        cause: String,
        metadata: tokeira_kernel::ExternalResolutionMetadata,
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
    WorkflowExecutionUpdateAcceptedV2 {
        update_id: String,
        update_name: String,
        accepted_request_sequencing_event_id: i64,
        accepted_request: Option<AdmittedUpdateRequest>,
    },
    WorkflowExecutionUpdateAdmittedV2 {
        request: AdmittedUpdateRequest,
        origin: UpdateAdmittedOrigin,
    },
    WorkflowExecutionUpdateCompletedV3 {
        update_id: String,
        identity: String,
        update_name: String,
        accepted_event_id: i64,
        outcome: UpdateEventOutcome,
    },
    WorkflowUpdateCallbacksAttached {
        workflow_update_options: Vec<tokeira_kernel::WorkflowUpdateOptionsUpdate>,
    },
    // The four kinds above are read here and never written: builds between
    // 0.9.1 and this release stored them. The ones below were never stored in
    // this layout. The writer puts an older kind in the place of either.
    #[serde(skip)]
    NexusOperationCanceledWithFailure {
        operation_id: String,
        scheduled_event_id: i64,
        failure: Payload,
    },
    #[serde(skip)]
    ActivityTaskStartedWithVersion {
        activity_id: String,
        scheduled_event_id: i64,
        attempt: u32,
        identity: WorkerIdentity,
        request_id: String,
        last_failure: Option<Payload>,
        worker_version: tokeira_kernel::WorkerVersionStamp,
        build_id_redirect_counter: i64,
    },
    #[serde(skip)]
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
    #[serde(skip)]
    RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
        workflow_task_completed_event_id: i64,
        namespace_id: NamespaceId,
        namespace: Option<String>,
        target_workflow_id: WorkflowId,
        target_run_id: Option<RunId>,
        control: String,
    },
    #[serde(skip)]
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
    // Every tag from NexusOperationCanceledWithFailure on is skipped in this
    // frozen layout. Serde numbers later variants differently on read and
    // write across that gap, so no kind after it can ever have a tag here.
    #[serde(skip)]
    WorkflowExecutionStartedV3 {
        inherited_build_id: Option<tokeira_types::BuildId>,
        source_version_stamp: Option<tokeira_kernel::WorkerVersionStamp>,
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
        workflow_execution_expiration_time: Option<OffsetDateTime>,
    },
}
