//! The run state, from `tokeira-kernel/src/state.rs` and `outbound.rs` at the
//! tag.

use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    fmt,
    marker::PhantomData,
};

use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::state::Priority;
use tokeira_types::{
    BuildId, DeploymentId, LogicalTaskSeq, NamespaceId, QueueKey, RequestId, RetryPolicy, RunId,
    RunKey, TaskQueueName, TransitionSeq, WorkerIdentity, WorkflowId, WorkflowType,
};
use uuid::Uuid;

use super::{
    EventPrincipal, ExecutionStatus, Headers, HistoryEventKind, Memo, Payload, Payloads,
    SearchAttributes, StickyAffinity, SuggestContinueAsNewReason, WorkerVersionStamp,
    WorkflowIdReusePolicy, WorkflowTaskFailedCause,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum WorkflowTaskProblem {
    Failed(WorkflowTaskFailedCause),
    TimedOutStartToClose,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct WorkflowState {
    pub run_key: RunKey,
    pub namespace_id: NamespaceId,
    pub workflow_id: WorkflowId,
    pub run_id: RunId,
    pub workflow_type: WorkflowType,
    pub task_queue: TaskQueueName,
    pub deployment: Option<DeploymentId>,
    pub build_id: Option<BuildId>,
    #[serde(default)]
    pub versioning_info: Option<WorkflowVersioningInfo>,
    #[serde(default)]
    pub worker_deployment_name: Option<String>,
    #[serde(skip)]
    pub used_worker_deployment_versions: Option<Vec<String>>,
    pub status: ExecutionStatus,
    pub transition_seq: TransitionSeq,
    pub last_event_id: i64,
    #[serde(default)]
    pub external_payload_count: i64,
    #[serde(default)]
    pub external_payload_size_bytes: i64,
    #[serde(default)]
    pub completed_update_count: u32,
    #[serde(skip)]
    pub signal_count: u64,
    #[serde(skip)]
    pub outbound: Option<OutboundState>,
    #[serde(skip)]
    pub activity_start_receipts: BTreeMap<String, ActivityStartReceipt>,
    pub next_workflow_task_seq: LogicalTaskSeq,
    pub pending_workflow_task: Option<PendingWorkflowTask>,
    pub previous_started_event_id: i64,
    pub workflow_task_attempt: u32,
    #[serde(default)]
    pub workflow_task_attempts_since_last_success: u32,
    #[serde(default)]
    pub last_workflow_task_problem: Option<WorkflowTaskProblem>,
    pub sticky: Option<StickyAffinity>,
    pub pause_info: Option<PauseInfo>,
    #[serde(default)]
    pub cancel_requested: bool,
    pub wft_stamp: u64,
    pub memo: Memo,
    pub search_attributes: SearchAttributes,
    pub workflow_execution_timeout: Option<Duration>,
    pub workflow_run_timeout: Option<Duration>,
    pub workflow_task_timeout: Duration,
    pub retry_policy: Option<RetryPolicy>,
    pub attempt: u32,
    pub first_execution_run_id: Option<RunId>,
    pub original_execution_run_id: Option<RunId>,
    pub reset_run_id: Option<RunId>,
    pub parent_run_key: Option<RunKey>,
    pub parent_workflow_id: Option<WorkflowId>,
    pub parent_run_id: Option<RunId>,
    pub parent_namespace_id: Option<NamespaceId>,
    #[serde(default)]
    pub parent_namespace_name: Option<String>,
    pub parent_initiated_event_id: i64,
    #[serde(default)]
    pub root_workflow_id: Option<WorkflowId>,
    #[serde(default)]
    pub root_run_id: Option<RunId>,
    pub last_completion_result: Option<Payloads>,
    pub activities: BTreeMap<String, ActivityState>,
    pub timers: BTreeMap<String, TimerState>,
    pub children: BTreeMap<WorkflowId, ChildWorkflowState>,
    pub pending_external_signals: BTreeMap<i64, PendingExternalSignal>,
    pub pending_external_cancels: BTreeMap<i64, PendingExternalCancel>,
    pub pending_updates: BTreeMap<String, PendingUpdate>,
    pub admitted_updates: HashSet<String>,
    #[serde(skip)]
    pub history_admitted_updates: BTreeSet<String>,
    #[serde(skip)]
    pub completed_updates: BTreeSet<String>,
    pub pending_nexus_operations: BTreeMap<String, PendingNexusOperation>,
    #[serde(default)]
    pub completion_callbacks: Vec<CompletionCallback>,
    #[serde(default)]
    pub user_metadata: Option<UserMetadata>,
    #[serde(default)]
    pub links: Vec<Link>,
    #[serde(default)]
    pub workflow_start_delay: Option<Duration>,
    #[serde(default)]
    pub priority: Option<Priority>,
    pub started_at: OffsetDateTime,
    pub first_run_started_at: Option<OffsetDateTime>,
    pub closed_at: Option<OffsetDateTime>,
    pub close_result: Option<Payloads>,
    pub close_failure: Option<Payload>,
    #[serde(default)]
    pub request_id_infos: BTreeMap<String, RequestIdInfo>,
    #[serde(default)]
    pub buffered_events: Vec<BufferedEvent>,
    #[serde(default)]
    pub auto_reset_points: Vec<AutoResetPoint>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AutoResetPoint {
    pub binary_checksum: String,
    pub build_id: String,
    pub run_id: RunId,
    pub first_workflow_task_completed_id: i64,
    pub create_time: OffsetDateTime,
    pub expire_time: Option<OffsetDateTime>,
    pub resettable: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BufferedEvent {
    pub admitted_at: OffsetDateTime,
    pub kind: HistoryEventKind,
    #[serde(default)]
    pub principal: Option<EventPrincipal>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RequestIdInfo {
    pub event_id: i64,
    pub event_type: i32,
    pub buffered: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingWorkflowTask {
    #[serde(skip)]
    pub original_scheduled_at: Option<OffsetDateTime>,
    pub logical_seq: LogicalTaskSeq,
    pub scheduled_event_id: i64,
    pub scheduled_at: OffsetDateTime,
    pub started_event_id: Option<i64>,
    pub started_at: Option<OffsetDateTime>,
    pub attempt: u32,
    #[serde(default)]
    pub schedule_to_start_deadline: Option<OffsetDateTime>,
    #[serde(default)]
    pub task_type: WorkflowTaskType,
    #[serde(default)]
    pub target_worker_deployment_version_changed: bool,
    #[serde(default)]
    pub target_version_changed_enabled: bool,
    #[serde(default)]
    pub target_deployment_version: Option<WorkerDeploymentVersionRef>,
    #[serde(default)]
    pub advice: RecordedAdvice,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecordedAdvice {
    pub history_size_bytes: i64,
    pub suggest_continue_as_new: bool,
    pub suggest_continue_as_new_reasons: Vec<SuggestContinueAsNewReason>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkflowTaskType {
    #[default]
    Normal,
    Speculative,
}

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

impl<T> fmt::Debug for RetiredField<T> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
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

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityState {
    pub activity_id: String,
    pub activity_type: String,
    pub schedule_event_id: i64,
    pub task_queue: TaskQueueName,
    pub deployment: Option<DeploymentId>,
    pub build_id: Option<BuildId>,
    pub retired_input: RetiredField<Payloads>,
    pub retired_header: RetiredField<Option<Headers>>,
    pub attempt: u32,
    pub retry_policy: Option<RetryPolicy>,
    pub schedule_to_close_timeout: Option<Duration>,
    pub schedule_to_start_timeout: Option<Duration>,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    pub scheduled_at: OffsetDateTime,
    #[serde(default)]
    pub current_attempt_scheduled_at: Option<OffsetDateTime>,
    pub started_at: Option<OffsetDateTime>,
    pub started_event_id: Option<i64>,
    pub last_failure: Option<Payload>,
    #[serde(default)]
    pub started_identity: Option<WorkerIdentity>,
    #[serde(default)]
    pub retry_last_worker_identity: Option<WorkerIdentity>,
    #[serde(default)]
    pub heartbeat_details: Option<Payloads>,
    #[serde(default)]
    pub cancel_requested: bool,
    pub pause_info: Option<ActivityPauseInfo>,
    pub stamp: u64,
    #[serde(default)]
    pub activity_reset: bool,
    #[serde(default)]
    pub reset_heartbeats: bool,
    #[serde(default)]
    pub priority: Option<Priority>,
    #[serde(default)]
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    #[serde(skip)]
    pub last_heartbeat_at: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PauseInfo {
    pub pause_time: OffsetDateTime,
    pub identity: String,
    pub reason: String,
    pub request_id: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ActivityPauseInfo {
    pub pause_time: OffsetDateTime,
    pub identity: String,
    pub reason: String,
    #[serde(default)]
    pub rule_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ActivityStartReceipt {
    pub request_id: Uuid,
    pub schedule_event_id: i64,
    pub attempt: u32,
    pub offered_stamp: u64,
    pub worker_identity: WorkerIdentity,
    pub selected_queue: QueueKey,
    pub dispatch_revision: i64,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TimerState {
    pub timer_id: String,
    pub started_event_id: i64,
    pub fire_at: OffsetDateTime,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChildWorkflowState {
    pub child_workflow_id: WorkflowId,
    pub namespace_id: NamespaceId,
    pub namespace: Option<String>,
    pub workflow_type: WorkflowType,
    #[serde(default)]
    pub header: Option<Headers>,
    pub child_run_id: Option<RunId>,
    pub initiated_event_id: i64,
    pub started_event_id: Option<i64>,
    pub parent_close_policy: ParentClosePolicy,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum ParentClosePolicy {
    Terminate,
    RequestCancel,
    Abandon,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingExternalSignal {
    pub initiated_event_id: i64,
    pub target_namespace_id: NamespaceId,
    pub target_namespace: Option<String>,
    pub target_workflow_id: WorkflowId,
    pub target_run_id: Option<RunId>,
    pub signal_name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingExternalCancel {
    pub initiated_event_id: i64,
    pub target_namespace_id: NamespaceId,
    pub target_namespace: Option<String>,
    pub target_workflow_id: WorkflowId,
    pub target_run_id: Option<RunId>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingUpdate {
    pub update_id: String,
    pub accepted_event_id: i64,
    pub name: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NexusOperationCancellation {
    pub requested_event_id: i64,
    pub requested_time: Option<OffsetDateTime>,
    pub state: NexusOperationCancellationState,
    pub attempt: u32,
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    pub last_attempt_failure: Option<Payload>,
    pub next_attempt_at: Option<OffsetDateTime>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum NexusOperationCancellationState {
    #[default]
    Unspecified,
    Scheduled,
    BackingOff,
    Succeeded,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingNexusOperation {
    pub operation_id: String,
    pub scheduled_event_id: i64,
    pub endpoint: String,
    pub service: String,
    pub operation: String,
    pub schedule_to_close_timeout: Option<Duration>,
    pub schedule_to_start_timeout: Option<Duration>,
    pub start_to_close_timeout: Option<Duration>,
    pub scheduled_at: OffsetDateTime,
    pub started: bool,
    pub started_at: Option<OffsetDateTime>,
    #[serde(default)]
    pub attempt: u32,
    #[serde(default)]
    pub last_attempt_failure: Option<Payload>,
    #[serde(default)]
    pub next_attempt_at: Option<OffsetDateTime>,
    #[serde(default)]
    pub operation_token: String,
    #[serde(default)]
    pub input: Payloads,
    #[serde(default)]
    pub cancellation: Option<NexusOperationCancellation>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkflowVersioningInfo {
    pub behavior: VersioningBehavior,
    pub deployment_version: Option<WorkerDeploymentVersionRef>,
    pub versioning_override: Option<VersioningOverride>,
    pub version_transition: Option<WorkerDeploymentVersionRef>,
    pub revision_number: i64,
    pub continue_as_new_initial_versioning_behavior: ContinueAsNewVersioningBehavior,
    #[serde(default)]
    pub build_id_search_attributes: Vec<String>,
    #[serde(default)]
    pub most_recent_worker_version_stamp: Option<WorkerVersionStamp>,
    #[serde(default)]
    pub last_notified_target_version: Option<VersionTarget>,
    #[serde(default)]
    pub declined_target_version_upgrade: Option<VersionTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct WorkerDeploymentVersionRef {
    pub deployment_name: String,
    pub build_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum VersionTarget {
    Unversioned,
    Deployment(WorkerDeploymentVersionRef),
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum VersioningBehavior {
    #[default]
    Unspecified,
    Pinned,
    AutoUpgrade,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContinueAsNewVersioningBehavior {
    #[default]
    Unspecified,
    AutoUpgrade,
    UseRampingVersion,
    Unknown(i32),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum VersioningOverride {
    Pinned { version: WorkerDeploymentVersionRef },
    AutoUpgrade,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserMetadata {
    #[serde(default)]
    pub summary: Option<Payload>,
    #[serde(default)]
    pub details: Option<Payload>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Link {
    WorkflowEvent {
        namespace: String,
        workflow_id: String,
        run_id: String,
        reference: Option<LinkWorkflowEventReference>,
    },
    BatchJob {
        job_id: String,
    },
    Activity {
        namespace: String,
        activity_id: String,
        run_id: String,
    },
    NexusOperation {
        namespace: String,
        operation_id: String,
        run_id: String,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum LinkWorkflowEventReference {
    Event { event_id: i64, event_type: i32 },
    RequestId { request_id: String, event_type: i32 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionCallback {
    pub spec: CallbackSpec,
    #[serde(default)]
    pub links: Vec<Link>,
    #[serde(default)]
    pub trigger: CallbackTrigger,
    #[serde(default)]
    pub registration_time: Option<OffsetDateTime>,
    #[serde(default)]
    pub state: CallbackState,
    #[serde(default)]
    pub attempt: u32,
    #[serde(default)]
    pub last_attempt_failure: Option<Payload>,
    #[serde(default)]
    pub next_attempt_at: Option<OffsetDateTime>,
    #[serde(default)]
    pub last_attempt_complete_time: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallbackSpec {
    Nexus {
        url: String,
        #[serde(default)]
        header: BTreeMap<String, String>,
    },
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallbackTrigger {
    #[default]
    WorkflowClosed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CallbackState {
    #[default]
    Standby,
    Scheduled,
    BackingOff,
    Failed,
    Succeeded,
    Blocked,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ChildStartSeed {
    pub child_run_id: RunId,
    pub request_id: RequestId,
    pub prepared_at: OffsetDateTime,
    pub parent_namespace_name: Option<String>,
    pub root_workflow_id: Option<WorkflowId>,
    pub root_run_id: Option<RunId>,
    pub effective_priority: Option<Priority>,
    pub versioning_info: Option<WorkflowVersioningInfo>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildReleaseState {
    pub namespace_id: NamespaceId,
    pub workflow_id: WorkflowId,
    pub initiating_event: i64,
    pub child_run_id: RunId,
    pub parent_started_event_id: Option<i64>,
    pub parent_close_policy: ParentClosePolicy,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildStartGate {
    pub parent_run_key: RunKey,
    pub initiating_event: i64,
    pub first_child_run_id: RunId,
    pub released: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct OutboundState {
    pub version: u32,
    pub child_seeds: BTreeMap<i64, ChildStartSeed>,
    pub child_releases: BTreeMap<i64, ChildReleaseState>,
    pub child_gate: Option<ChildStartGate>,
    pub legacy_child_policies: BTreeMap<i64, WorkflowIdReusePolicy>,
    pub legacy_adopted_children: BTreeMap<i64, RunId>,
    pub reset_request_id: Option<RequestId>,
}

impl WorkflowState {
    pub fn is_open(&self) -> bool {
        self.status.is_open()
    }
}

pub const OUTBOUND_STATE_VERSION: u32 = 1;

impl Default for OutboundState {
    fn default() -> Self {
        Self {
            version: OUTBOUND_STATE_VERSION,
            child_seeds: BTreeMap::new(),
            child_releases: BTreeMap::new(),
            child_gate: None,
            legacy_child_policies: BTreeMap::new(),
            legacy_adopted_children: BTreeMap::new(),
            reset_request_id: None,
        }
    }
}

impl OutboundState {
    pub fn is_empty(&self) -> bool {
        self.child_seeds.is_empty()
            && self.child_releases.is_empty()
            && self.child_gate.is_none()
            && self.legacy_child_policies.is_empty()
            && self.legacy_adopted_children.is_empty()
            && self.reset_request_id.is_none()
    }
}
