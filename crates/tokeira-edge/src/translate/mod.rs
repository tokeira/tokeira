//! Edge-layer Data Transfer Objects and proto ↔ edge translation.
//!
//! The DTOs in this module sit between the gRPC proto types and the
//! kernel/runtime domain types. They exist so that the edge layer can
//! reason about requests and responses without depending on generated
//! proto code, and so that the kernel never sees transport concerns.
//!
//! Sub-modules handle the two translation directions:
//! - [`to_internal`] — edge DTO → kernel command / runtime call
//! - [`from_internal`] — kernel result / runtime response → proto
//! - [`history_serializer`] — kernel `HistoryEvent` → proto history event

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    time::Duration,
};

use time::OffsetDateTime;

use tokeira_kernel::{
    WorkflowCommand, WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowTaskWorkerVersion,
    event::HistoryEvent,
    state::{ParentClosePolicy, WorkflowVersioningInfo},
};
use tokeira_proto::enums::BuildIdTaskReachability;
use tokeira_types::{
    BuildId, DeploymentId, ExecutionStatus, Headers, Memo, Payload, Payloads, RetryPolicy, RunId,
    RunKey, SearchAttributes, WorkflowId,
};

pub mod batch;
pub mod from_internal;
pub mod history_serializer;
pub mod nexus;
pub mod schedule;
pub mod to_internal;
pub mod worker_heartbeat;

/// Client-supplied worker-versioning override for starts.
///
/// Pinned starts bypass assignment rules and address one deployment/build
/// tuple directly. Auto-upgrade remains rule-managed, so it is represented
/// distinctly from a concrete build ID.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersioningOverride {
    Pinned {
        deployment_series: String,
        build_id: String,
    },
    /// The deprecated deployment form checks names and bypasses membership
    /// (common/worker_versioning/worker_versioning.go:779-801,821-839 @ v1.32.0).
    /// The version is that of a pinned version beside the deployment, if there is one.
    PinnedDeployment {
        deployment_series: String,
        build_id: String,
    },
    AutoUpgrade,
    /// Routes like a pin until the target completes a workflow task.
    OneTime {
        /// Both fields identify the worker that consumes the override.
        target: tokeira_kernel::WorkerDeploymentVersionRef,
    },
    /// Stored and validated like a pin, with no explicit routing target.
    PinnedUnrecognised {
        /// Version to check against the queue.
        version: tokeira_kernel::WorkerDeploymentVersionRef,
        /// Raw nonzero behavior for round trips.
        behavior: i32,
    },
}

impl VersioningOverride {
    /// Modern pins and moves require membership. Only the deprecated
    /// deployment form of a pin bypasses it
    /// (common/worker_versioning/worker_versioning.go:821-839 @ v1.32.0).
    pub fn checks_membership(&self) -> bool {
        matches!(
            self,
            Self::Pinned { .. } | Self::OneTime { .. } | Self::PinnedUnrecognised { .. }
        )
    }
}

/// Only the selected change can mutate the run. An unselected override
/// still has to pass validation before merge
/// (service/history/api/updateworkflowoptions/api.go:66-89,202-235 @ v1.32.0).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersioningOverrideChange {
    /// No override path selected.
    Unchanged,
    /// The request supplies a concrete value.
    Set(VersioningOverride),
    /// The runtime resolves the selected pin on each transition attempt.
    SetImpliedPinned,
    /// An absent value on a selected path removes the override.
    Clear,
    /// A concrete value that came with one of the older fields. The run records it
    /// even if it has this value already, see
    /// [`tokeira_kernel::VersioningOverrideChange::SetAndRecord`].
    SetAndRecord(VersioningOverride),
    /// As [`Self::SetImpliedPinned`], with one of the older fields beside it.
    SetImpliedPinnedAndRecord,
}

/// Priority mutation selected by an execution-options field mask.
#[derive(Clone, Debug, PartialEq)]
pub enum PriorityChange {
    /// No Priority path was selected.
    Unchanged,
    /// Replace the whole Priority; `None` clears it.
    Replace(Option<Priority>),
    /// Merge only the named nested fields into the current Priority.
    Patch {
        priority_key: Option<i32>,
        fairness_key: Option<String>,
        fairness_weight: Option<f32>,
    },
}

/// Edge request for `UpdateWorkflowExecutionOptions`.
///
/// The transport mask is reduced here. The run merges nested Priority fields into
/// its own Priority, under the fence of the transition that changes it.
#[derive(Clone, Debug, PartialEq)]
pub struct UpdateWorkflowExecutionOptionsRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub versioning_override: VersioningOverrideChange,
    pub priority: PriorityChange,
    pub identity: String,
    /// The fault of the requested versioning override. v1.32.0's history
    /// service validates the override whatever the mask names, once the
    /// workflow is found running
    /// (`service/history/api/updateworkflowoptions/api.go:36-88 @ v1.32.0`).
    pub override_fault: Option<String>,
    /// The requested override when it is sound and complete, whatever the
    /// mask names: a pinned version is checked against the task queue.
    pub checked_override: Option<VersioningOverride>,
    /// Raw pin behavior requiring run-dependent validation even if the
    /// update mask does not select the override.
    pub implied_pinned: Option<i32>,
    /// The merge's own fault, reported after the override's checks
    /// (`api.go:89-92, 209-223 @ v1.32.0`).
    pub merge_fault: Option<String>,
}

/// The post-update execution options echoed back to the caller.
#[derive(Clone, Debug, PartialEq)]
pub struct UpdateWorkflowExecutionOptionsResponse {
    pub versioning_override: Option<VersioningOverride>,
    pub priority: Option<Priority>,
}

/// User-facing summary/details metadata authored when a workflow starts.
///
/// Temporal stores this as SDK metadata, but the edge keeps it proto-free so
/// history and describe rendering can use the same deterministic payload model
/// as memo/header fields.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UserMetadata {
    /// Short UI-facing summary payload.
    pub summary: Option<Payload>,
    /// Longer UI-facing details payload.
    pub details: Option<Payload>,
}

/// Link metadata attached to workflow start or signal events.
///
/// Links are wire-level references to related Temporal entities. They are
/// preserved as domain data rather than interpreted by the server because their
/// meaning belongs to SDKs, UI, and audit tooling.
#[derive(Clone, Debug, PartialEq, Eq)]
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

/// Event reference carried by a workflow-event link.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum LinkWorkflowEventReference {
    Event { event_id: i64, event_type: i32 },
    RequestId { request_id: String, event_type: i32 },
}

/// Client-authored completion callback registration.
///
/// Public starts may register Nexus callbacks. Internal callbacks are rejected
/// before this DTO is built because Temporal exposes them only for replication
/// of already-authored history, not for external client authorship.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletionCallback {
    pub url: String,
    pub header: BTreeMap<String, String>,
    pub links: Vec<Link>,
}

/// Start priority metadata used by Temporal matching fairness.
#[derive(Clone, Debug, PartialEq)]
pub struct Priority {
    pub priority_key: i32,
    pub fairness_key: String,
    pub fairness_weight: f32,
}

/// Options applied when a start resolves to an existing running workflow.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OnConflictOptions {
    pub attach_request_id: bool,
    pub attach_completion_callbacks: bool,
    pub attach_links: bool,
}

/// A start's search attributes, left by the gRPC translation for the service
/// to check once the namespace is admitted.
///
/// v1.32.0 checks a start's search attributes against the namespace's
/// registered attributes in the middle of its request checks
/// (`service/frontend/workflow_handler.go:667-676, 2355;
/// chasm/lib/workflow/validator.go:210-214 @ v1.32.0`). Translation runs before
/// admission and cannot read the registry, so it carries the attributes as
/// sent, together with the outcome of the checks v1.32.0 makes after them. The
/// service refuses a search attribute fault first and `later_refusal` second,
/// which keeps v1.32.0's order.
#[derive(Clone, Debug, PartialEq)]
pub struct SearchAttributeAdmission {
    /// The search attributes as the client sent them.
    pub sent: tokeira_proto::public::temporal::api::common::v1::SearchAttributes,
    /// Keep the status as well as the message. A valid search attribute
    /// must not turn a subsequent disabled-feature refusal into a bad request.
    pub later_refusal: Option<tokeira_proto::conversions::ProtoConversionError>,
}

/// Edge-facing request for `StartWorkflowExecution`.
///
/// This is intentionally close to the client-facing contract rather than the
/// kernel-facing contract. The translate layer is where we decide defaults for
/// request ids, timestamps, and generated run identifiers.
#[derive(Clone, Debug, PartialEq)]
pub struct StartWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub input: Payloads,
    /// The client's prior failure, encoded as a Temporal Failure for event 1.
    pub continued_failure: Option<Payload>,
    /// Preserve the distinction between omitted and present empty results.
    pub last_completion_result: Option<Payloads>,
    pub request_id: Option<String>,
    pub memo: Memo,
    pub search_attributes: SearchAttributes,
    /// The search attributes as the client sent them, when the gRPC
    /// translation leaves them for the service to check against the
    /// namespace's registered attributes and convert into
    /// `search_attributes`. `None` when the caller supplies
    /// `search_attributes` itself.
    pub search_attribute_admission: Option<SearchAttributeAdmission>,
    pub identity: Option<String>,
    pub request_eager_execution: bool,
    pub workflow_start_delay: Option<time::Duration>,
    pub completion_callbacks: Vec<CompletionCallback>,
    /// Edge-resolved maximum used if these callbacks are attached to an
    /// existing execution by `OnConflictOptions`.
    pub completion_callback_limit: usize,
    pub user_metadata: Option<UserMetadata>,
    pub links: Vec<Link>,
    pub workflow_execution_timeout: Option<time::Duration>,
    pub workflow_run_timeout: Option<time::Duration>,
    pub workflow_task_timeout: Option<time::Duration>,
    pub retry_policy: Option<RetryPolicy>,
    pub conflict_policy: WorkflowIdConflictPolicy,
    pub reuse_policy: WorkflowIdReusePolicy,
    pub header: Option<Headers>,
    pub versioning_override: Option<VersioningOverride>,
    pub on_conflict_options: Option<OnConflictOptions>,
    pub priority: Option<Priority>,
    pub cron_schedule: Option<String>,
    /// A refusal of Tokeira's own, of a field v1.32.0 does not check, as the
    /// text of an `InvalidArgument`. It is answered only where the call is
    /// about to start a run, after the ID policies and before any write.
    pub own_refusal: Option<String>,
    pub run_key: Option<RunKey>,
    pub run_id: Option<RunId>,
    pub now: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct StartWorkflowExecutionResponse {
    pub run_key: RunKey,
    pub run_id: RunId,
    /// Chain head of the resolved execution.
    pub first_execution_run_id: RunId,
    pub transition_seq: u64,
    pub last_event_id: i64,
    pub started: bool,
    /// Status of the workflow execution identified by `run_id` after the start. v1.32.0 sets
    /// this to RUNNING for a fresh start and to the incumbent run's status when attaching to an
    /// existing run (service/history/api/startworkflow/api.go @ v1.32.0).
    pub status: ExecutionStatus,
    /// Request id that authored a `WorkflowExecutionOptionsUpdated` event when this start attached
    /// to a running incumbent via `OnConflictOptions{AttachRequestId}`. `Some` selects the
    /// RequestIdRef response link (`generateRequestIdRefLink`, startworkflow/api.go:877); `None`
    /// keeps the default EventRef-to-WorkflowExecutionStarted link.
    pub attached_request_id: Option<String>,
    pub eager_workflow_task: Option<PollWorkflowTaskQueueResponse>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub signal_name: String,
    pub input: Payloads,
    pub header: Option<Headers>,
    pub links: Vec<Link>,
    pub request_id: Option<String>,
    pub identity: Option<String>,
    pub now: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalWorkflowExecutionResponse {
    pub accepted: bool,
    pub transition_seq: u64,
    pub last_event_id: i64,
    /// Resolved workflow run; absent for deployment-registry entity signals.
    pub run_id: Option<RunId>,
    /// Effective id used for signal deduplication and the response backlink.
    pub request_id: String,
}

/// The version fields of a worker's poll, as sent. Validation needs both,
/// because a worker with deployment options can also send a legacy build.
/// A describe returns both, even for a worker that isn't versioned
/// (service/matching/poller_history.go:60-71 and
/// service/matching/matching_engine.go:705-712,981-989,2748-2754 @ v1.32.0).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PollVersioning {
    pub deployment_options:
        Option<tokeira_proto::public::temporal::api::deployment::v1::WorkerDeploymentOptions>,
    pub worker_version_capabilities:
        Option<tokeira_proto::public::temporal::api::common::v1::WorkerVersionCapabilities>,
}

/// Inputs to versioning validation that the selected route cannot reconstruct.
/// Even a worker using deployment options can also send a legacy build.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WorkerVersioningMetadata {
    /// Any options, including unversioned ones, require a normal name on sticky queues.
    pub options_present: bool,
    /// Only the legacy capability or stamp can set this flag.
    pub use_versioning: bool,
    /// The legacy byte limit applies even when the worker opts out of versioning.
    pub legacy_build_id_len: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PollWorkflowTaskQueueRequest {
    pub namespace: String,
    pub task_queue: String,
    /// Whether the request carried a task queue at all. The edge refuses a poll without
    /// one after its deadline check, where v1.32.0's handler refuses it, so translation
    /// carries the absence rather than refusing the request itself.
    pub task_queue_present: bool,
    /// Declared normal queue for a sticky poll; absent for normal queues.
    pub normal_task_queue: Option<String>,
    /// Whether `task_queue` is an SDK-generated sticky queue.
    pub is_sticky: bool,
    pub worker_identity: String,
    /// Stable SDK worker-process key used by matching shutdown cancellation.
    pub worker_instance_key: String,
    /// Dedicated Worker control queue supplied by modern SDKs.
    pub worker_control_task_queue: String,
    /// True only for explicit `WorkerDeploymentOptions` in VERSIONED mode.
    ///
    /// Deprecated capabilities may still populate the compatibility routing
    /// fields below, but cannot prove scoped Worker authority.
    pub scoped_versioned: bool,
    /// Retained until the poll target has been authorized.
    pub versioning: PollVersioning,
    pub deployment: Option<DeploymentId>,
    pub build_id: Option<BuildId>,
    pub sticky_run: Option<RunKey>,
    /// Longest the poll waits for a task when the caller's deadline allows it.
    pub timeout: Duration,
    /// The caller's gRPC deadline, when it sent one. The poll answers empty a second
    /// before it, and a matched task's start never runs past it.
    pub caller_deadline: Option<tokio::time::Instant>,
    pub sticky_ttl: Duration,
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowTaskPayloadDto {
    /// Direct queries can omit history, including the event naming the workflow type.
    pub query_workflow_type: Option<String>,
    pub workflow_id: String,
    pub run_key: RunKey,
    /// User-visible run id (distinct from the internal storage `RunKey`).
    pub run_id: RunId,
    pub task_queue: String,
    pub history: Vec<HistoryEvent>,
    /// Server-computed attribution aligned with `history`.
    pub history_principals: Vec<Option<tokeira_types::EventPrincipal>>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PollWorkflowTaskQueueResponse {
    pub task_token: Vec<u8>,
    pub started_event_id: i64,
    pub previous_started_event_id: i64,
    pub attempt: u32,
    pub scheduled_time: Option<OffsetDateTime>,
    pub started_time: Option<OffsetDateTime>,
    pub payload: WorkflowTaskPayloadDto,
    /// Legacy single query delivered as a query task on the workflow-task poll path.
    ///
    /// This is distinct from `queries`: `query` is answered with
    /// `RespondQueryTaskCompleted`, while `queries` is the consistent-query map
    /// answered inside `RespondWorkflowTaskCompleted.query_results`.
    pub query: Option<WorkflowQueryDto>,
    pub queries: HashMap<String, WorkflowQueryDto>,
    pub messages: Vec<ProtocolMessageDto>,
    /// SDK poller-count hint derived from matching pressure. `None` means the
    /// server has no recommendation for this response.
    pub poller_scaling_decision: Option<i32>,
}

/// A signal or cancellation must retain its target for authorization and
/// namespace resolution even if the wire execution cannot be represented
/// (service/history/api/command_attr_validator.go:265-293,310-345 @ v1.32.0).
#[derive(Clone, Debug, PartialEq)]
pub enum ExternalCommandError {
    /// A signal needs its execution before checking namespace IDs.
    MissingExecution,
    /// The target error includes the run ID exactly as the worker supplied it.
    InvalidTarget(String),
}

/// Wire inputs whose validation depends on the destination namespace or the
/// authoritative close. The index follows any inserted protocol messages.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CommandAdmission {
    /// Keep an unrepresentable target attached to its command until lookup.
    pub external_error: Option<ExternalCommandError>,
    /// Preserve original bytes until the namespace supplies the type.
    pub search_attributes: Option<tokeira_proto::common::SearchAttributes>,
    /// Converting durations loses mixed signs. Retain the first timing
    /// fault until the name mapping check has succeeded.
    pub timing_error: Option<String>,
    /// A child priority error follows the search attribute value checks.
    pub priority_error: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondWorkflowTaskCompletedRequest {
    /// Namespace named by the wire request, needed for namespace-scoped command
    /// validation before the authoritative completion transition.
    pub namespace: String,
    pub task_token: Vec<u8>,
    pub identity: String,
    /// Decoded at the edge; downstream behaviour belongs to the `speculative-wft` spec.
    pub client_discards_speculative_with_events: bool,
    pub sdk_metadata: Option<Vec<u8>>,
    pub metering_metadata: Option<Vec<u8>>,
    pub worker_version: Option<WorkflowTaskWorkerVersion>,
    pub versioning_behavior: tokeira_kernel::state::VersioningBehavior,
    pub deployment_version: Option<tokeira_kernel::state::WorkerDeploymentVersionRef>,
    pub worker_deployment_name: Option<String>,
    /// Sticky queue + schedule-to-start timeout from
    /// `sticky_attributes` (v1.32.0; sticky raise S1). `None` clears sticky.
    pub sticky: Option<tokeira_kernel::StickySpec>,
    pub resource_id: String,
    pub worker_instance_key: String,
    pub worker_control_task_queue: String,
    pub commands: Vec<WorkflowCommand>,
    /// Only annotated commands have an entry, indexed after protocol messages are inserted.
    pub command_annotations: BTreeMap<usize, tokeira_kernel::CommandAnnotations>,
    /// Only commands with pending validation need an entry.
    pub command_admission: BTreeMap<usize, CommandAdmission>,
    /// What was measured on each command's proto, by index
    /// (`workflow-task-command-limits`).
    pub command_sizes: Vec<tokeira_kernel::CommandPayloadSizes>,
    pub return_new_workflow_task: bool,
    pub force_create_new_workflow_task: bool,
    /// Both intermediate pages and final pages with predecessors need the
    /// history-side refusal after the started task has been matched.
    pub paginated: bool,
    /// Preserve which wire field supplied the deployment for the checks
    /// preceding pagination, before both forms become a single version.
    pub completion_deployment: tokeira_runtime::CompletionDeployment,
    /// Original wire emptiness, retained even if translation drops a message.
    pub wire_completion_empty: bool,
    pub query_results: HashMap<String, QueryResultDto>,
    pub messages: Vec<ProtocolMessageDto>,
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorkflowQueryDto {
    pub query_type: String,
    pub query_args: Payloads,
}

#[derive(Clone, Debug, PartialEq)]
pub enum QueryResultDto {
    Answered {
        result: Payloads,
    },
    Failed {
        error_message: String,
        /// The worker's structured failure, forwarded into the caller's
        /// typed `QueryFailed` serviceerror.
        failure: Option<Payload>,
    },
    /// The answer was over the blob size limit, so the query fails with
    /// `InvalidArgument` (`workflow-task-command-limits` criterion 2.11).
    ResultTooLarge,
}

impl From<QueryResultDto> for tokeira_runtime::QueryResult {
    fn from(result: QueryResultDto) -> Self {
        match result {
            QueryResultDto::Answered { result } => Self::Completed { result },
            QueryResultDto::Failed {
                error_message,
                failure,
            } => Self::Failed {
                message: error_message,
                failure,
            },
            QueryResultDto::ResultTooLarge => Self::ResultTooLarge,
        }
    }
}

#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ProtocolMessageDto {
    pub id: String,
    pub protocol_instance_id: String,
    pub body: Vec<u8>,
    pub sequencing_event_id: Option<i64>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondWorkflowTaskCompletedResponse {
    pub transition_seq: u64,
    pub last_event_id: i64,
    pub execution_status: ExecutionStatus,
    pub new_run_id: Option<RunId>,
    pub was_duplicate: bool,
    pub workflow_task: Option<PollWorkflowTaskQueueResponse>,
    pub activity_tasks: Vec<PollActivityTaskQueueResponse>,
    /// Non-zero when a SPECULATIVE workflow task DROPPED: the SDK rewinds its
    /// workflow-machine cache to this event id
    /// (`ResetHistoryEventId = LastCompletedWorkflowTaskStartedEventId` iff
    /// no completed event was written, respondworkflowtaskcompleted/
    /// api.go:807 @ v1.32.0; spec speculative-wft E2).
    pub reset_history_event_id: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DescribeWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionConfigDescription {
    pub task_queue: String,
    pub workflow_execution_timeout: Option<time::Duration>,
    pub workflow_run_timeout: Option<time::Duration>,
    pub default_workflow_task_timeout: time::Duration,
    /// Start-authored summary/details returned by DescribeWorkflowExecution.
    ///
    /// v1.32.0 reads this from the authoritative start event rather than mutable
    /// execution properties (`service/history/api/describeworkflow/api.go:102-114`).
    pub user_metadata: Option<UserMetadata>,
}

/// A single run image for Describe. Public resolver implementations can
/// still supply a plain [`WorkflowExecutionDescription`]. A store resolver
/// pairs each activity with its own deadline before releasing the run.
#[derive(Debug)]
pub struct ResolvedWorkflowExecution {
    /// Workflow fields only. The pending activities live in `activities`.
    pub workflow: WorkflowExecutionDescription,
    /// The fork's own execution start, absent on all other runs.
    pub last_reset_time: Option<OffsetDateTime>,
    /// The scheduled event fixes each retry limit independently of current options.
    pub activities: Vec<(PendingActivityDescription, Option<OffsetDateTime>)>,
}

impl ResolvedWorkflowExecution {
    /// Callers of the original resolver API expect activities on the workflow.
    pub fn into_description(mut self) -> WorkflowExecutionDescription {
        self.workflow.pending_activities = self
            .activities
            .into_iter()
            .map(|(activity, _)| activity)
            .collect();
        self.workflow
    }
}

impl From<WorkflowExecutionDescription> for ResolvedWorkflowExecution {
    fn from(mut workflow: WorkflowExecutionDescription) -> Self {
        // A plain description has only the current options. Inferring a
        // deadline from those can invent an expiration after an edit.
        let activities = std::mem::take(&mut workflow.pending_activities)
            .into_iter()
            .map(|activity| (activity, None))
            .collect();
        Self {
            workflow,
            last_reset_time: None,
            activities,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowExecutionDescription {
    pub namespace: String,
    pub workflow_id: String,
    pub run_key: RunKey,
    pub run_id: RunId,
    pub workflow_type: String,
    pub task_queue: String,
    pub status: ExecutionStatus,
    pub start_time: Option<OffsetDateTime>,
    pub close_time: Option<OffsetDateTime>,
    pub execution_time: OffsetDateTime,
    pub execution_config: ExecutionConfigDescription,
    pub history_length: i64,
    /// The persisted History Size: the store's own encoded bytes of every
    /// committed history batch, maintained at commit. It is the same number
    /// the run's workflow tasks were told and the visibility `HistorySizeBytes`
    /// attribute carries (`ExecutionStats.HistorySize` @ v1.32.0).
    pub history_size_bytes: i64,
    pub state_transition_count: i64,
    pub parent_namespace_id: Option<String>,
    pub parent_workflow_id: Option<WorkflowId>,
    pub parent_run_id: Option<RunId>,
    pub root_workflow_id: Option<WorkflowId>,
    pub root_run_id: Option<RunId>,
    pub first_run_id: Option<RunId>,
    pub memo: Memo,
    pub search_attributes: SearchAttributes,
    pub pending_activities: Vec<PendingActivityDescription>,
    pub pending_children: Vec<PendingChildDescription>,
    pub pending_workflow_task: Option<PendingWorkflowTaskDescription>,
    pub callbacks: Vec<tokeira_kernel::state::CompletionCallback>,
    pub pending_nexus_operations: Vec<PendingNexusOperationDescription>,
    pub pause_info: Option<PauseInfoDescription>,
    pub execution_expiration_time: Option<OffsetDateTime>,
    pub run_expiration_time: Option<OffsetDateTime>,
    pub cancel_requested: bool,
    pub original_start_time: OffsetDateTime,
    pub versioning_info: Option<WorkflowVersioningInfo>,
    pub worker_deployment_name: Option<String>,
    /// Current raw workflow Priority returned by DescribeWorkflowExecution.
    pub priority: Option<Priority>,
    /// First successful WFT boundary observed for each worker-build pair.
    pub auto_reset_points: Vec<tokeira_kernel::state::AutoResetPoint>,
    /// Current legacy assignment, independent of a deployment's build.
    pub assigned_build_id: Option<BuildId>,
    /// The build carried into this run, even after a later assignment.
    pub inherited_build_id: Option<BuildId>,
    /// Most recent structured worker-version stamp from a completed WFT.
    pub most_recent_worker_version_stamp: Option<tokeira_kernel::WorkerVersionStamp>,
    /// Per-request → authoring-event map for `WorkflowExtendedInfo.request_id_infos`
    /// (starts → STARTED, UseExisting attaches → OPTIONS_UPDATED, and enabled
    /// signal backlinks → SIGNALED, possibly buffered).
    pub request_id_infos: std::collections::BTreeMap<String, tokeira_kernel::RequestIdInfo>,
    /// The run this run was reset into, recorded on the reset's base run
    /// whether or not the base was the current run
    /// (`WorkflowExtendedInfo.reset_run_id`,
    /// `service/history/api/describeworkflow/api.go:149 @ v1.32.0`).
    pub reset_run_id: Option<RunId>,
    /// Count of external-payload references across the run's history
    /// (`executionStats.ExternalPayloadCount` surfaced by Describe,
    /// describeworkflow/api.go:170 @ v1.32.0).
    pub external_payload_count: i64,
    /// Total declared size of those external payloads in bytes.
    pub external_payload_size_bytes: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PauseInfoDescription {
    pub identity: String,
    pub paused_time: OffsetDateTime,
    pub reason: String,
    /// Rule provenance for an automatic pause; absent means manual intervention.
    pub rule_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PendingActivityDescription {
    /// Eligibility of this attempt, distinct from the original schedule time.
    pub current_attempt_scheduled_at: Option<OffsetDateTime>,
    /// Last worker completion, absent when an attempt only timed out.
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    pub activity_id: String,
    pub activity_type: String,
    pub is_started: bool,
    /// Whether cancellation has been requested for this still-pending activity
    /// (`ActivityInfo.CancelRequested`). Temporal's `GetActivityState` reports
    /// `CANCEL_REQUESTED` ahead of started/scheduled and the pause adjustment
    /// leaves it untouched (`workflow/activity.go:29-37,159-169 @ v1.32.0`), so
    /// this takes precedence over the paused/started state.
    pub cancel_requested: bool,
    pub attempt: u32,
    pub maximum_attempts: u32,
    pub scheduled_at: OffsetDateTime,
    pub started_at: Option<OffsetDateTime>,
    pub last_failure: Option<Payload>,
    /// Latest worker heartbeat progress, surfaced only once a heartbeat has
    /// been recorded (`GetPendingActivityInfo` gates `HeartbeatDetails` on a
    /// recorded heartbeat, `service/history/workflow/activity.go:138-141 @
    /// v1.32.0`).
    pub heartbeat_details: Option<Payloads>,
    /// `LastHeartbeatTime`: when the activity's progress was last recorded
    /// (`GetPendingActivityInfo`, activity.go:138-141 @ v1.32.0).
    pub last_heartbeat_at: Option<OffsetDateTime>,
    /// `LastWorkerIdentity`: the starting worker's identity, falling back —
    /// only under a retry policy — to the retry bookkeeping identity written
    /// by heartbeats/retries (`GetPendingActivityInfo`,
    /// `workflow/activity.go:150-157 @ v1.32.0`). Empty = never reported.
    pub last_worker_identity: String,
    /// Observed deployment and legacy assignment, retained across retries.
    pub worker_versioning: tokeira_kernel::state::ActivityVersioning,
    pub paused: bool,
    pub pause_info: Option<PauseInfoDescription>,
    /// Current mutable activity options, including any management-API updates.
    pub activity_options: ActivityOptions,
}

/// One pending initiation, including its requested type before Started.
#[derive(Clone, Debug, PartialEq)]
pub struct PendingChildDescription {
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub workflow_type: String,
    pub initiated_event_id: i64,
    pub parent_close_policy: ParentClosePolicy,
}

impl PendingChildDescription {
    /// A missing closed projection requires the selected run's history.
    /// A known empty projection must bypass that read just like a nonempty one
    /// (service/history/api/describeworkflow/api.go:191-224 @ v1.32.0).
    pub fn from_state(state: &tokeira_kernel::WorkflowState) -> Option<Vec<Self>> {
        if state.is_open() {
            return Some(
                state
                    .children
                    .values()
                    .map(|child| Self {
                        workflow_id: child.child_workflow_id.0.clone(),
                        run_id: child.child_run_id.map(|id| id.0.to_string()),
                        workflow_type: child.workflow_type.0.clone(),
                        initiated_event_id: child.initiated_event_id,
                        parent_close_policy: child.parent_close_policy,
                    })
                    .collect(),
            );
        }
        Some(
            state
                .closed_children_for_describe
                .as_ref()?
                .iter()
                .map(|child| Self {
                    workflow_id: child.workflow_id.0.clone(),
                    run_id: child.run_id.map(|id| id.0.to_string()),
                    workflow_type: child.workflow_type.0.clone(),
                    initiated_event_id: child.initiated_event_id,
                    parent_close_policy: child.parent_close_policy,
                })
                .collect(),
        )
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct PendingWorkflowTaskDescription {
    /// Heartbeat-chain origin, absent for legacy state.
    pub original_scheduled_at: Option<OffsetDateTime>,
    pub is_started: bool,
    pub scheduled_at: OffsetDateTime,
    pub started_at: Option<OffsetDateTime>,
    pub attempt: u32,
}

/// Calls to the endpoint fail, so this node makes none for a while
/// (`service/history/api/describeworkflow/api.go:724-735 @ v1.32.0`).
pub const BREAKER_OPEN: &str = "The circuit breaker is open.";

/// An upgrade from 0.9.1 has brought the operation along and its endpoint not. The
/// text is the one with which v1.32.0 fails a call to a missing endpoint
/// (`components/nexusoperations/executors.go:174-191 @ v1.32.0`).
pub const ENDPOINT_MISSING: &str = "endpoint not registered";

#[derive(Clone, Debug, PartialEq)]
pub struct PendingNexusOperationDescription {
    /// Why this node holds the start back, if it does. It is sampled for Describe
    /// only.
    pub blocked: Option<&'static str>,
    pub endpoint: String,
    pub service: String,
    pub operation: String,
    pub scheduled_time: OffsetDateTime,
    pub scheduled_event_id: i64,
    pub schedule_to_close_timeout: Option<time::Duration>,
    pub schedule_to_start_timeout: Option<time::Duration>,
    pub start_to_close_timeout: Option<time::Duration>,
    pub started: bool,
    pub operation_token: Option<String>,
    /// Completed start attempts, including async acceptance.
    pub attempt: u32,
    /// Absent for an unattempted operation or an older stored record.
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    /// The latest completed start's failure survives rescheduling
    /// (components/nexusoperations/statemachine.go:259-266 @ v1.32.0).
    pub last_attempt_failure: Option<tokeira_types::Payload>,
    /// When a backing-off op is next eligible for re-dispatch
    /// (`PendingNexusOperationInfo.next_attempt_schedule_time`); drives the
    /// `BACKING_OFF` state. `None` unless backing off.
    pub next_attempt_at: Option<OffsetDateTime>,
    /// Cancellation delivery state, present after the workflow requests it.
    pub cancellation: Option<NexusOperationCancellationDescription>,
}

/// Describe projection for one pending Nexus operation's cancellation request.
#[derive(Clone, Debug, PartialEq)]
pub struct NexusOperationCancellationDescription {
    /// Why this node holds the cancellation back, if it does. It is sampled for
    /// Describe only.
    pub blocked: Option<&'static str>,
    /// Time the first cancellation delivery became eligible.
    pub requested_time: Option<OffsetDateTime>,
    /// Durable cancellation lifecycle state.
    pub state: tokeira_kernel::NexusOperationCancellationState,
    /// Completed delivery attempts.
    pub attempt: u32,
    /// Completion time of the latest attempt.
    pub last_attempt_complete_time: Option<OffsetDateTime>,
    /// Failure from the latest failed attempt.
    pub last_attempt_failure: Option<tokeira_types::Payload>,
    /// Next runtime-computed retry deadline.
    pub next_attempt_at: Option<OffsetDateTime>,
}

/// Project pending Nexus operations from authoritative run state in chronological
/// schedule order.
///
/// Temporal v1.32.0 obtains this list by iterating the HSM collection's Go map and
/// promises no order (`service/history/hsm/tree.go:657-671` and
/// `service/history/api/describeworkflow/api.go:655-698 @ v1.32.0`). Tokeira uses
/// the immutable scheduled-event ID as a stable order so repeated Describe calls
/// and corpus assertions cannot inherit `HashMap` iteration randomness.
pub fn describe_pending_nexus_operations(
    state: &tokeira_kernel::WorkflowState,
) -> Vec<PendingNexusOperationDescription> {
    let mut operations = state
        .pending_nexus_operations
        .values()
        .map(|operation| PendingNexusOperationDescription {
            blocked: None,
            endpoint: operation.endpoint.clone(),
            service: operation.service.clone(),
            operation: operation.operation.clone(),
            scheduled_time: operation.scheduled_at,
            scheduled_event_id: operation.scheduled_event_id,
            schedule_to_close_timeout: operation.schedule_to_close_timeout,
            schedule_to_start_timeout: operation.schedule_to_start_timeout,
            start_to_close_timeout: operation.start_to_close_timeout,
            started: operation.started,
            operation_token: operation.started.then(|| operation.operation_token.clone()),
            attempt: operation.attempt,
            last_attempt_complete_time: operation.last_attempt_complete_time,
            last_attempt_failure: operation.last_attempt_failure.clone(),
            next_attempt_at: operation.next_attempt_at,
            cancellation: operation.cancellation.as_ref().map(|cancellation| {
                NexusOperationCancellationDescription {
                    blocked: None,
                    requested_time: cancellation.requested_time,
                    state: cancellation.state,
                    attempt: cancellation.attempt,
                    last_attempt_complete_time: cancellation.last_attempt_complete_time,
                    last_attempt_failure: cancellation.last_attempt_failure.clone(),
                    next_attempt_at: cancellation.next_attempt_at,
                }
            }),
        })
        .collect::<Vec<_>>();
    operations.sort_by_key(|operation| operation.scheduled_event_id);
    operations
}

// Visibility types re-exported from tokeira-projection (the authoritative owner).
pub use tokeira_projection::{
    ActivityExecutionSummary, CountActivityExecutionsRequest, CountActivityExecutionsResponse,
    CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse, GroupCount,
    ListActivityExecutionsRequest, ListActivityExecutionsResponse, ListWorkflowExecutionsRequest,
    ListWorkflowExecutionsResponse, WorkflowExecutionSummary,
};

/// System feature advertisement, set explicitly by the service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemCapabilities {
    /// Cloud Run compute validation; deferred to v132-worker-deployments.
    pub server_scaled_provider_cloud_run: bool,
    pub signal_and_query_header: bool,
    pub internal_error_differentiation: bool,
    pub activity_failure_include_heartbeat: bool,
    pub supports_schedules: bool,
    pub encoded_failure_attributes: bool,
    pub build_id_based_versioning: bool,
    pub upsert_memo: bool,
    pub eager_workflow_start: bool,
    pub sdk_metadata: bool,
    pub count_group_by_execution_status: bool,
    pub nexus: bool,
    pub server_scaled_deployments: bool,
    pub worker_heartbeats: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SystemInfo {
    pub server_version: String,
    pub capabilities: SystemCapabilities,
}

/// Namespace feature advertisement, set explicitly by the service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespaceCapabilities {
    /// Worker command support; deferred to v132-gated-surfaces.
    pub worker_commands: bool,
    /// False under the stock standalone gate (chasm/lib/nexusoperation/config.go:32-36 @ v1.32.0).
    pub standalone_nexus_operation: bool,
    /// Recording update attachments does not enable callback delivery
    /// (service/history/workflow/mutable_state_impl.go:3355-3373 @ v1.32.0).
    pub workflow_update_callbacks: bool,
    /// Poller auto-enrollment; deferred to v132-batch-operations-and-workers.
    pub poller_autoscaling_auto_enroll: bool,
    /// Completion pagination; deferred to v132-gated-surfaces.
    pub workflow_task_completion_pagination: bool,
    /// Delayed standalone starts; deferred to v132-standalone-activities.
    pub standalone_activity_start_delay: bool,
    /// Standalone activity batches; deferred to v132-standalone-activities.
    pub standalone_activity_batch_operations: bool,
    /// Standalone activity operators; deferred to v132-standalone-activities.
    pub standalone_activity_operator_commands: bool,
    pub worker_heartbeats: bool,
    pub reported_problems_search_attribute: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NamespaceDescription {
    pub name: String,
    pub namespace_id: Option<String>,
    pub is_global: bool,
    pub visibility_enabled: bool,
    /// Lifecycle state, reported as stored.
    pub state: crate::namespace_cache::NamespaceState,
    pub description: String,
    pub owner_email: String,
    /// Stored caller metadata returned unchanged by Describe, List, and Update
    /// (`service/frontend/namespace_handler.go:891-896 @ v1.32.0`).
    pub data: BTreeMap<String, String>,
    pub cluster_name: String,
    pub custom_search_attribute_aliases: BTreeMap<String, String>,
    pub capabilities: NamespaceCapabilities,
    /// Workflow-execution retention period, echoed as
    /// `NamespaceConfig.workflow_execution_retention_ttl`.
    pub retention: time::Duration,
}

/// A retention period as a namespace request carried it.
///
/// The edge decides whether it is acceptable, after authorization and in
/// v1.32.0's place among the other checks
/// (`service/frontend/namespace_handler.go:1116-1132 @ v1.32.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestedRetention {
    /// Negative, or with seconds and nanoseconds of opposite signs.
    Malformed,
    /// A well-formed period, already capped at 100 years. A request that
    /// carries no period carries zero.
    Period(time::Duration),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegisterNamespaceRequest {
    pub namespace: String,
    /// Caller description to store verbatim.
    pub description: String,
    /// Caller owner email to store without validation.
    pub owner_email: String,
    /// Caller metadata to store verbatim.
    pub data: BTreeMap<String, String>,
    /// Requested workflow-execution retention period. There is no default: a
    /// request without one asks for zero, which is refused.
    pub retention: RequestedRetention,
    /// The request asks for a global namespace, which Tokeira's single cluster
    /// refuses (`service/frontend/namespace_handler.go:102-107 @ v1.32.0`).
    pub is_global_namespace: bool,
}

/// Target namespace lifecycle state for an [`UpdateNamespaceRequest`].
///
/// The edge stays proto-free: the gRPC layer maps Temporal's `NamespaceState`
/// enum onto this small set. `Unspecified` means "do not change state" (the
/// proto default), matching v1.32.0 `validateStateUpdate`
/// (`service/frontend/namespace_handler.go @ v1.32.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum NamespaceStateUpdate {
    /// No state change requested (proto default / `NAMESPACE_STATE_UNSPECIFIED`).
    #[default]
    Unspecified,
    Registered,
    Deprecated,
    Deleted,
}

/// Edge representation of `UpdateNamespaceRequest`.
///
/// Only the fields Tokeira's scoped namespace model can honour are carried: the
/// target name, an optional state transition, caller metadata updates, the
/// retention period and the promotion flag (carried to be refused). Replication,
/// the rest of the config, and security-token fields are accepted at the wire
/// layer but not modelled here — Tokeira runs a single non-global cluster.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UpdateNamespaceRequest {
    pub namespace: String,
    /// Requested new lifecycle state. `Unspecified` leaves the state unchanged.
    pub state: NamespaceStateUpdate,
    /// Non-empty descriptions replace the stored value; `None` or empty leaves it
    /// unchanged (`service/frontend/namespace_handler.go:456-459 @ v1.32.0`).
    pub description: Option<String>,
    /// Non-empty owner emails replace the stored value; `None` or empty leaves it
    /// unchanged (`service/frontend/namespace_handler.go:460-463 @ v1.32.0`).
    pub owner_email: Option<String>,
    /// Merge by key, overwriting sent values and retaining every other key. An empty
    /// map changes nothing (`service/frontend/namespace_handler.go:464-468, 977-987
    /// @ v1.32.0`).
    pub data: BTreeMap<String, String>,
    /// `config.workflow_execution_retention_ttl` when the request carries one;
    /// `None` leaves the stored retention unchanged
    /// (`service/frontend/namespace_handler.go:477-489 @ v1.32.0`).
    pub retention: Option<RequestedRetention>,
    /// The request asks to promote the namespace to a global one, which
    /// Tokeira's single cluster refuses
    /// (`service/frontend/namespace_handler.go:406, 558-571 @ v1.32.0`).
    pub promote_namespace: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListNamespacesResponse {
    pub namespaces: Vec<NamespaceDescription>,
    pub next_page_token: Option<String>,
}

// ── Activity endpoint DTOs ──

#[derive(Clone, Debug, PartialEq)]
pub struct PollActivityTaskQueueRequest {
    pub namespace: String,
    pub task_queue: String,
    /// Whether the request carried a task queue at all. The edge refuses a poll without
    /// one after its deadline check, where v1.32.0's handler refuses it, so translation
    /// carries the absence rather than refusing the request itself.
    pub task_queue_present: bool,
    /// Declared normal queue for a sticky poll; absent for normal queues.
    pub normal_task_queue: Option<String>,
    /// Whether `task_queue` is an SDK-generated sticky queue.
    pub is_sticky: bool,
    pub worker_identity: String,
    /// Stable SDK worker-process key used by matching shutdown cancellation.
    pub worker_instance_key: String,
    /// Dedicated Worker control queue supplied by modern SDKs.
    pub worker_control_task_queue: String,
    /// True only for explicit `WorkerDeploymentOptions` in VERSIONED mode.
    pub scoped_versioned: bool,
    /// Retained until the poll target has been authorized.
    pub versioning: PollVersioning,
    /// Worker Deployment selected by the poller's versioning options.
    pub deployment: Option<DeploymentId>,
    /// Build within `deployment` selected by the poller's versioning options.
    pub build_id: Option<BuildId>,
    /// Worker-advertised dispatch ceiling in tasks per second.
    pub worker_rate_limit: Option<f64>,
    /// Longest the poll waits for a task when the caller's deadline allows it.
    pub timeout: Duration,
    /// The caller's gRPC deadline, when it sent one. The poll answers empty a second
    /// before it, and a matched task's start never runs past it.
    pub caller_deadline: Option<tokio::time::Instant>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PollActivityTaskQueueResponse {
    /// Preserve the narrower same-request branch when projecting optional fields.
    pub replayed: bool,
    /// Effective workflow/activity priority from the owner observation.
    pub priority: Option<tokeira_kernel::Priority>,
    pub task_token: Vec<u8>,
    pub activity_id: String,
    /// User-visible run id of the owning run (distinct from `run_key`).
    pub run_id: RunId,
    pub activity_type: String,
    pub input: Payloads,
    pub attempt: u32,
    pub workflow_id: String,
    pub workflow_type: String,
    pub workflow_namespace: String,
    pub run_key: RunKey,
    pub header: Option<Headers>,
    pub retry_policy: Option<RetryPolicy>,
    pub heartbeat_details: Option<Payloads>,
    pub scheduled_time: Option<OffsetDateTime>,
    pub current_attempt_scheduled_time: Option<OffsetDateTime>,
    pub started_time: Option<OffsetDateTime>,
    pub schedule_to_close_timeout: Option<Duration>,
    pub start_to_close_timeout: Option<Duration>,
    pub heartbeat_timeout: Option<Duration>,
    /// SDK poller-count hint derived from matching pressure.
    pub poller_scaling_decision: Option<i32>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCompletedRequest {
    pub namespace: String,
    pub task_token: Vec<u8>,
    pub result: Payloads,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCompletedResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCompletedByIdRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub activity_id: String,
    pub result: Payloads,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCompletedByIdResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskFailedRequest {
    pub namespace: String,
    pub task_token: Vec<u8>,
    pub failure: Payload,
    /// Outer failure fields consumed by the runtime retry decision.
    pub failure_classification: tokeira_runtime::retry::ActivityFailure,
    /// Progress the worker reports with the failure; a retry records it as a
    /// heartbeat (respondactivitytaskfailed/api.go:87-95 @ v1.32.0).
    pub last_heartbeat_details: Option<Payloads>,
    pub identity: String,
    /// Whether the worker sent a failure that has no ApplicationFailureInfo.
    /// v1.32.0 refuses one once the task token is admitted
    /// (service/frontend/workflow_handler.go:1851-1853 @ v1.32.0), so the
    /// verdict travels with the request and the service raises it there. It is
    /// judged on the worker's own failure: a server failure that replaces an
    /// oversized result, heartbeat or failure is never refused.
    pub non_application_failure: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskFailedResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskFailedByIdRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub activity_id: String,
    pub failure: Payload,
    /// Outer failure fields consumed by the runtime retry decision.
    pub failure_classification: tokeira_runtime::retry::ActivityFailure,
    /// Progress the worker reports with the failure, recorded as on the call
    /// by task token (`service/frontend/workflow_handler.go:2028-2033 @ v1.32.0`).
    pub last_heartbeat_details: Option<Payloads>,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskFailedByIdResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCanceledRequest {
    pub namespace: String,
    pub task_token: Vec<u8>,
    pub details: Option<Payloads>,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCanceledResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCanceledByIdRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub activity_id: String,
    pub details: Option<Payloads>,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RespondActivityTaskCanceledByIdResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct RecordActivityTaskHeartbeatRequest {
    pub namespace: String,
    pub task_token: Vec<u8>,
    pub details: Option<Payloads>,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RecordActivityTaskHeartbeatResponse {
    pub cancel_requested: bool,
    pub activity_paused: bool,
    pub activity_reset: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RecordActivityTaskHeartbeatByIdRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub activity_id: String,
    pub details: Option<Payloads>,
    pub identity: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RecordActivityTaskHeartbeatByIdResponse {
    pub cancel_requested: bool,
    pub activity_paused: bool,
    pub activity_reset: bool,
}

// ── Advanced workflow endpoint DTOs ──

#[derive(Clone, Debug, PartialEq)]
pub struct TerminateWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub reason: String,
    pub details: Option<Payloads>,
    pub identity: String,
    /// Validated client correlations preserved on the terminated history event.
    pub links: Vec<Link>,
    /// The caller's first execution run ID, exactly as sent. When present
    /// the call acts on the current run, whatever `run_id` says, and the
    /// kernel compares it with that run's chain.
    pub first_execution_run_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct TerminateWorkflowExecutionResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct PauseWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub identity: String,
    pub reason: String,
    pub request_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PauseWorkflowExecutionResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct UnpauseWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub identity: String,
    pub reason: String,
    pub request_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnpauseWorkflowExecutionResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct RequestCancelWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub reason: String,
    pub identity: String,
    /// Validated client correlations preserved on the cancel-requested history event.
    pub links: Vec<Link>,
    /// The caller's first execution run ID, exactly as sent. When present
    /// the call acts on the current run, whatever `run_id` says, and the
    /// kernel compares it with that run's chain.
    pub first_execution_run_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RequestCancelWorkflowExecutionResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct QueryWorkflowRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub query_type: String,
    pub query_args: Payloads,
    /// Evaluated once against the resolved execution before asking a worker.
    pub reject_condition: tokeira_proto::enums::QueryRejectCondition,
    pub timeout: Duration,
}

#[derive(Clone, Debug, PartialEq)]
pub struct QueryWorkflowResponse {
    pub result: Option<Payloads>,
    pub rejected_status: Option<ExecutionStatus>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub first_execution_run_id: Option<String>,
    pub update_id: String,
    pub update_name: String,
    /// `Request.input.args` as sent; `None` when the caller sent none, which
    /// is a different request on the wire from one with an empty `args`.
    pub input: Option<Payloads>,
    /// `Request.input.header` as sent; `None` when the caller sent none. The
    /// worker receives it in the update's request and the accepted event
    /// records it
    /// (`service/history/workflow/update/update.go:320-352, 563-591, 625-647
    /// @ v1.32.0`).
    pub header: Option<Headers>,
    /// `Request.meta.identity` as sent; `None` when empty. Carried as `header`
    /// is.
    pub identity: Option<String>,
    pub wait_policy: UpdateWaitPolicyDto,
    pub timeout: Duration,
    /// The update's `temporal.api.update.v1.Request` as received, measured by
    /// its protobuf-encoded size, which is what v1.32.0's `req.Size()` returns.
    /// The runtime sums it over a run's held updates for the in-flight payload
    /// limit (`signal-update-limits` criterion 2.11).
    pub request_bytes: u64,
    /// `Request.request_id` as sent.
    pub request_id: String,
    /// `Request.completion_callbacks` as sent, each the protobuf encoding of
    /// its `temporal.api.common.v1.Callback`. The frontend passes an update's
    /// callbacks and links through unchecked
    /// (`service/frontend/workflow_handler.go:5428-5479 @ v1.32.0`), and the
    /// worker's request and the accepted event carry them as sent.
    pub completion_callbacks: Vec<Vec<u8>>,
    /// `Request.links` as sent, each the protobuf encoding of its
    /// `temporal.api.common.v1.Link`.
    pub links: Vec<Vec<u8>>,
    /// The request carries completion callbacks and an empty `request_id`.
    /// Callbacks are not registered; the runtime refuses such a request where
    /// v1.32.0 does, after the update's other checks
    /// (`service/history/workflow/update/update.go:320-334, 384-395 @ v1.32.0`).
    pub callbacks_without_request_id: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub enum UpdateWaitPolicyDto {
    Unspecified,
    Admitted,
    Accepted,
    Completed,
}

#[derive(Clone, Debug, PartialEq)]
pub enum UpdateLifecycleStageDto {
    Unspecified,
    Admitted,
    Accepted,
    Completed,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateRefDto {
    pub workflow_id: String,
    pub run_id: String,
    pub update_id: String,
}

#[derive(Clone, Debug, PartialEq)]
pub enum UpdateOutcomeDto {
    Completed {
        accepted_event_id: i64,
        result: Payloads,
    },
    Rejected {
        accepted_event_id: i64,
        failure: Payload,
    },
    /// Workflow closed after accepting but before completing the update;
    /// serialized as v1.32.0's `AcceptedUpdateCompletedWorkflowFailure`
    /// (errors_failures.go:10-35 @ v1.32.0).
    AcceptedRunClosed,
    /// The worker completed its workflow task without processing this Sent
    /// update; serialized as v1.32.0's server-authored `unprocessedUpdateFailure`
    /// (errors_failures.go:18-25 @ v1.32.0; spec speculative-wft Req 9).
    RejectedUnprocessed,
    /// The worker's response set an outcome that holds neither a success nor a
    /// failure; serialized as an `Outcome` with no value, not as an absent one
    /// (`service/history/api/updateworkflow/api.go:276-311 @ v1.32.0`).
    CompletedEmpty { accepted_event_id: i64 },
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateWorkflowExecutionResponse {
    pub update_ref: UpdateRefDto,
    pub stage: UpdateLifecycleStageDto,
    pub outcome: Option<UpdateOutcomeDto>,
}

// ── GetWorkflowExecutionHistory DTOs ──

#[derive(Clone, Debug, PartialEq)]
pub struct GetWorkflowExecutionHistoryRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub maximum_page_size: usize,
    pub wait_new_event: bool,
    pub history_event_filter_type: i32,
    pub next_page_token: Vec<u8>,
    /// The caller's gRPC deadline, captured at handler entry. A waiting history
    /// read answers empty one second before it, or immediately if less remains.
    pub caller_deadline: Option<tokio::time::Instant>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetWorkflowExecutionHistoryResponse {
    pub history: Vec<HistoryEvent>,
    /// Server-computed attribution aligned with `history`.
    pub history_principals: Vec<Option<tokeira_types::EventPrincipal>>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetWorkflowExecutionHistoryReverseRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub maximum_page_size: usize,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct GetWorkflowExecutionHistoryReverseResponse {
    pub history: Vec<HistoryEvent>,
    /// Server-computed attribution aligned with `history`.
    pub history_principals: Vec<Option<tokeira_types::EventPrincipal>>,
    pub next_page_token: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResetWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub reason: String,
    pub workflow_task_finish_event_id: i64,
    pub request_id: Option<String>,
    /// Post-fork reapply exclusions, computed from the proto's `reset_reapply_type`
    /// and `reset_reapply_exclude_types`
    /// (service/history/api/resetworkflow/api.go:233-259 @ v1.32.0).
    pub reapply_exclusions: tokeira_runtime::ResetReapplyExclusions,
    /// Ordered options updates applied to the forked run before its first new WFT.
    pub post_reset_updates: Vec<tokeira_runtime::PostResetUpdate>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResetWorkflowExecutionResponse {
    pub run_id: RunId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalWithStartWorkflowExecutionRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub input: Payloads,
    pub request_id: Option<String>,
    pub memo: Memo,
    pub search_attributes: SearchAttributes,
    /// The search attributes as the client sent them, when the gRPC
    /// translation leaves them for the service to check against the
    /// namespace's registered attributes and convert into
    /// `search_attributes`. `None` when the caller supplies
    /// `search_attributes` itself.
    pub search_attribute_admission: Option<SearchAttributeAdmission>,
    pub identity: Option<String>,
    pub workflow_execution_timeout: Option<time::Duration>,
    pub workflow_run_timeout: Option<time::Duration>,
    pub workflow_task_timeout: Option<time::Duration>,
    pub retry_policy: Option<RetryPolicy>,
    pub conflict_policy: WorkflowIdConflictPolicy,
    pub reuse_policy: WorkflowIdReusePolicy,
    pub header: Option<Headers>,
    pub workflow_start_delay: Option<time::Duration>,
    pub user_metadata: Option<UserMetadata>,
    pub links: Vec<Link>,
    pub versioning_override: Option<VersioningOverride>,
    pub priority: Option<Priority>,
    pub cron_schedule: Option<String>,
    pub signal_name: String,
    pub signal_input: Payloads,
    /// A fault of the signal's size, as the text of an `InvalidArgument`.
    /// v1.32.0 checks it after the override's pinned version, so the service
    /// answers it there.
    pub signal_refusal: Option<String>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SignalWithStartWorkflowExecutionResponse {
    pub run_id: RunId,
    /// Chain head of the resolved execution.
    pub first_execution_run_id: RunId,
    pub started: bool,
    /// Effective signal request id, including a server-generated id when omitted.
    pub request_id: String,
}

/// Edge request for `ExecuteMultiOperation` — exactly the Update-with-Start
/// `[Start, Update]` composition, the only operation list the RPC accepts at
/// v1.32.0 (proto `ExecuteMultiOperationRequest.Operation` is a two-arm oneof;
/// `workflow_handler.go:768-776 @ v1.32.0` rejects any other shape). Shape and
/// per-operation field validation happen at the gRPC boundary
/// (`multi_operation_request_to_edge`), so this DTO only exists for a
/// composition that passed every pre-mutation gate (Req 1, Property 1).
#[derive(Clone, Debug, PartialEq)]
pub struct ExecuteMultiOperationRequest {
    pub namespace: String,
    /// The start leg (`operations[0]`), already through the standalone
    /// start-request translation (standalone validation parity, Req 1.6).
    pub start: StartWorkflowExecutionRequest,
    /// The update leg (`operations[1]`), already through the standalone
    /// update-request translation; `update_id` is defaulted to a fresh UUIDv4
    /// when the client sent none, mirroring standalone update.
    pub update: UpdateWorkflowExecutionRequest,
    /// The start's first fault among the checks v1.32.0's history service
    /// makes of a start: the input and memo limits and the versioning
    /// override. It is the start's error only where the call goes to the
    /// start, a closed run's included, ahead of the update's refusals and the
    /// ID policies (`service/history/api/multioperation/api.go:183-233`;
    /// `service/history/api/startworkflow/api.go:119-160 @ v1.32.0`).
    pub start_new_run_refusal: Option<String>,
}

/// Ordered Update-with-Start success payload: the start leg's
/// `run_id`/`started`/`status` triple plus the update leg serialized exactly
/// like standalone `UpdateWorkflowExecution` (Req 3;
/// `workflow_handler.go:917-949 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq)]
pub struct ExecuteMultiOperationResponse {
    pub run_id: RunId,
    /// Chain head of the resolved execution.
    pub first_execution_run_id: RunId,
    /// Whether the start leg created a new run (false on attach/dedup/replay
    /// paths — `multioperation/api.go @ v1.32.0`).
    pub started: bool,
    /// The update had already completed when the request arrived, so the
    /// response reports the stored outcome and carries no link on either leg
    /// (`service/history/api/multioperation/api.go:193-205 @ v1.32.0`).
    pub update_already_completed: bool,
    /// Execution status reported on the start response (proto
    /// `StartWorkflowExecutionResponse.status`).
    pub status: ExecutionStatus,
    pub update: UpdateWorkflowExecutionResponse,
}

/// Success-or-per-operation-failure outcome of the edge Update-with-Start
/// orchestration. A leg failure is data here — not an `EdgeError` — because
/// the wire shape needs the failing leg's own typed error *plus* which sibling
/// aborts; the gRPC layer serializes it as the top-level status carrying the
/// `MultiOperationExecutionFailure` detail (Req 4;
/// `serviceerror.MultiOperationExecution.Status()` @ v1.32.0).
#[derive(Debug)]
pub enum ExecuteMultiOperationOutcome {
    Completed(ExecuteMultiOperationResponse),
    Failed(MultiOperationFailure),
}

/// The failing leg of an Update-with-Start, carrying the same `EdgeError` the
/// standalone RPC would surface so per-operation codes, messages, and details
/// are preserved verbatim (Req 4.2, 4.6).
#[derive(Debug)]
pub enum MultiOperationFailure {
    /// The START leg was rejected; the update leg aborts as the sibling.
    Start(crate::errors::EdgeError),
    /// The UPDATE leg failed. `started` records whether the start leg created
    /// a run (its op serializes as code OK) or aborts as the sibling
    /// (`MultiOperationError::UpdateFailed` in the runtime).
    Update {
        started: bool,
        error: crate::errors::EdgeError,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DescribeTaskQueueRequest {
    pub namespace: String,
    pub task_queue: String,
    /// The registry separates Nexus from same-named workflow and activity queues.
    pub task_queue_type: tokeira_storage::DeploymentTaskQueueType,
    /// Whether the request addresses a sticky workflow-task queue directly.
    pub sticky: bool,
    pub include_status: bool,
    /// Whether live matching backlog statistics were requested.
    pub report_stats: bool,
    /// Present even for an explicitly empty enhanced selection.
    pub enhanced: Option<EnhancedTaskQueueSelection>,
}

/// An enhanced request selects versions independently of task types.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EnhancedTaskQueueSelection {
    /// The empty ID requests the unversioned source.
    pub build_ids: BTreeSet<String>,
    /// Include the loaded queues alongside explicit selections.
    pub all_active: bool,
    /// Wire task types after applying the workflow and activity defaults.
    pub task_queue_types: BTreeSet<i32>,
    /// Pollers can be requested without scanning the backlog.
    pub report_pollers: bool,
    /// Whether to say if each version can still receive tasks. It costs
    /// visibility reads, so nothing is read unless it is set.
    pub report_task_reachability: bool,
}

/// Live matching backlog values projected by `DescribeTaskQueue`.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct TaskQueueStatsDto {
    /// Current runnable broker depth; approximate because the broker is live.
    pub approximate_backlog_count: i64,
    /// Age of the oldest runnable task, or zero when the queue is empty.
    pub approximate_backlog_age: Duration,
    /// Recent admissions per second, including already dispatched tasks.
    pub tasks_add_rate: f32,
    /// Recent handouts per second over the same observation interval.
    pub tasks_dispatch_rate: f32,
    /// Whether a rate limit recently delayed a ready match on the queue.
    pub rate_limiting_active: bool,
}

impl From<tokeira_runtime::BrokerBacklogStats> for TaskQueueStatsDto {
    fn from(stats: tokeira_runtime::BrokerBacklogStats) -> Self {
        Self {
            approximate_backlog_count: stats.count as i64,
            approximate_backlog_age: stats.oldest_age,
            tasks_add_rate: stats.add_rate,
            tasks_dispatch_rate: stats.dispatch_rate,
            rate_limiting_active: stats.rate_limiting_active,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListTaskQueuePartitionsRequest {
    pub namespace: String,
    pub task_queue: String,
}

/// One task-queue partition's metadata, mirroring `TaskQueuePartitionMetadata @
/// v1.32.0`: `key` is the partition's RPC name and `owner_host_name` the matching
/// host that owns it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskQueuePartition {
    pub key: String,
    pub owner_host_name: String,
}

/// Partition topology of a task queue, split by task type. tokeira runs a single
/// (root) partition per type, so each list holds exactly one entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListTaskQueuePartitionsResponse {
    pub activity_partitions: Vec<TaskQueuePartition>,
    pub workflow_partitions: Vec<TaskQueuePartition>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PollerInfo {
    pub identity: String,
    pub last_access_time: Option<OffsetDateTime>,
    pub rate_per_second: f64,
    pub versioning: PollVersioning,
}

#[derive(Clone, Debug, PartialEq)]
pub struct DescribeTaskQueueResponse {
    pub pollers: Vec<PollerInfo>,
    pub backlog_count_hint: Option<i64>,
    pub config: TaskQueueConfig,
    /// Worker Deployment versioning for this task queue, when any deployment
    /// version has polled it. `None` renders no `versioning_info` on the wire,
    /// matching a task queue with no deployment association.
    pub versioning_info: Option<TaskQueueVersioningInfo>,
    /// Statistics for the task kind requested through the basic response shape.
    pub stats: Option<TaskQueueStatsDto>,
    /// Real populated priority bands for the requested task kind.
    pub stats_by_priority_key: BTreeMap<i32, TaskQueueStatsDto>,
    /// Enhanced mode returns only this map, even when the selection is empty.
    pub versions_info: Option<BTreeMap<String, TaskQueueVersionInfo>>,
}

/// One version in an enhanced describe.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct TaskQueueVersionInfo {
    /// The selected task types by their wire number.
    pub types: BTreeMap<i32, TaskQueueTypeInfo>,
    /// `Unspecified` when the request didn't ask, and for every worker
    /// deployment version.
    pub task_reachability: BuildIdTaskReachability,
}

/// One physical version and task type in an enhanced describe.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskQueueTypeInfo {
    /// Only identities seen on this version when pollers were requested.
    pub pollers: Vec<PollerInfo>,
    /// Empty queues have zero-valued statistics when requested.
    pub stats: Option<TaskQueueStatsDto>,
}

/// A `(deployment_name, build_id)` reference to one Worker Deployment Version,
/// edge-side and proto-free.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkerDeploymentVersionId {
    pub deployment_name: String,
    pub build_id: String,
}

/// Edge view of `TaskQueueVersioningInfo`. Carries only the structured version
/// refs, percentage, and update time; the gRPC layer derives the deprecated
/// `current_version`/`ramping_version` strings (a nil current renders as
/// `__unversioned__`, a nil ramping as empty) per
/// `task_queue_partition_manager.go:1264 @ v1.32.0`.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskQueueVersioningInfo {
    pub current_deployment_version: Option<WorkerDeploymentVersionId>,
    pub ramping_deployment_version: Option<WorkerDeploymentVersionId>,
    /// Whether the ramp targets unversioned workers (nil ramping version at a
    /// non-zero percentage); renders the deprecated `ramping_version` string as
    /// `__unversioned__` rather than empty.
    pub ramping_to_unversioned: bool,
    pub ramping_version_percentage: f32,
    pub update_time: Option<OffsetDateTime>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct CountSchedulesRequest {
    pub namespace: String,
    pub query: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CountSchedulesResponse {
    pub count: u64,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct TaskQueueConfig {
    /// Queue-wide dispatch ceiling in tasks per second.
    pub queue_rate_limit: Option<f32>,
    /// Audit metadata for the latest queue-wide limit update, including unset.
    pub queue_rate_limit_metadata: Option<TaskQueueConfigMetadata>,
    /// Default dispatch ceiling for each fairness key.
    pub fairness_key_rate_limit_default: Option<f32>,
    /// Audit metadata for the latest per-key default update, including unset.
    pub fairness_key_rate_limit_metadata: Option<TaskQueueConfigMetadata>,
    /// Relative dispatch weights keyed by fairness key.
    pub fairness_weight_overrides: BTreeMap<String, f32>,
}

/// Audit metadata for one task-queue rate-limit update.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskQueueConfigMetadata {
    /// Caller-supplied audit reason.
    pub reason: String,
    /// Identity that issued the update.
    pub update_identity: String,
    /// Time the edge accepted the update.
    pub update_time: OffsetDateTime,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateTaskQueueConfigRequest {
    pub namespace: String,
    pub task_queue: String,
    pub config: TaskQueueConfig,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateTaskQueueConfigResponse {
    pub applied: TaskQueueConfig,
}

// ── Activity management DTOs (v1.62) ──
//
// v1.62 renamed the four activity-management RPCs from `*ById` to the
// unsuffixed form (`UpdateActivityOptions`, `PauseActivity`,
// `UnpauseActivity`, `ResetActivity`) and introduced an `activity` oneof
// selector that admits id-based, type-based, or match-all targeting. The
// Edge DTOs below mirror the v1.62 request shapes; the handler wiring in
// `workflow_service.rs` is owned by task 9.2 of `temporal-api-v1.62-sync`.

/// Target selector for the v1.62 activity-management `activity` oneof.
///
/// Each request type chooses exactly one variant. `MatchAll` is available
/// on Update and Reset; `UnpauseAll` is the Unpause-specific equivalent;
/// Pause does not admit a match-all variant.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ActivityTarget {
    /// Target the activity with this exact id.
    Id(String),
    /// Target every running activity of this type.
    Type(String),
    /// Target every running activity on the workflow execution.
    ///
    /// Only valid for Update (`match_all`), Unpause (`unpause_all`), and
    /// Reset (`match_all`). Rejected for Pause.
    MatchAll,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateActivityOptionsRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub identity: String,
    /// Activity options to apply. Partial updates are controlled by
    /// `update_mask`; absent fields are left unchanged.
    pub activity_options: Option<ActivityOptions>,
    /// A subfield check needs the target's attempt limit even when the wire
    /// interval has inconsistent signs that a normalized duration loses.
    pub retry_interval_checks: Option<tokeira_kernel::ActivityRetryIntervalChecks>,
    /// Field mask selecting which `activity_options` fields to apply.
    /// Represented as a `Vec<String>` of dotted field paths rather than the
    /// raw `google.protobuf.FieldMask`; translator normalises on ingress.
    pub update_mask: Vec<String>,
    pub target: ActivityTarget,
    /// If set, activity options are restored to the defaults captured on
    /// the first SCHEDULE event. Exclusive with every other option; the
    /// runtime wiring (task 9.2) rejects the request otherwise.
    pub restore_original: bool,
    /// v1.62 addition — overrides the activity type if the request is
    /// targeting an activity that has not yet been started. Absent
    /// resolves to the type on the SCHEDULE event.
    pub activity_type: Option<ActivityType>,
}

/// Edge DTO for `temporal.api.activity.v1.ActivityOptions`.
///
/// Optional fields preserve presence so the update mask can distinguish an
/// omitted setting from a requested change; translation validates selected
/// values before the runtime applies the patch.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ActivityOptions {
    pub task_queue: Option<String>,
    pub schedule_to_close_timeout: Option<time::Duration>,
    pub schedule_to_start_timeout: Option<time::Duration>,
    pub start_to_close_timeout: Option<time::Duration>,
    pub heartbeat_timeout: Option<time::Duration>,
    pub retry_policy: Option<RetryPolicy>,
    /// Raw per-activity Priority override.
    pub priority: Option<Priority>,
}

/// Edge DTO for `temporal.api.common.v1.ActivityType`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ActivityType {
    pub name: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UpdateActivityOptionsResponse {
    pub activity_options: Option<ActivityOptions>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PauseActivityRequest {
    /// The wire id belongs to the current pause only. Legacy calls can omit it.
    pub pause_request_id: String,
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    /// v1.62 addition — records the identity of the client issuing the
    /// pause. Carried through to the runtime pause record for audit.
    pub identity: String,
    pub target: ActivityTarget,
    pub reason: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PauseActivityResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct UnpauseActivityRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub identity: String,
    pub target: ActivityTarget,
    /// Also resets the number of attempts on resume.
    pub reset_attempts: bool,
    /// v1.62 addition — also clears heartbeat details on resume so the
    /// activity restarts with a fresh heartbeat state.
    pub reset_heartbeat: bool,
    /// Schedules the resumed activity within a random offset of this
    /// duration; absent resolves to "resume immediately".
    pub jitter: Option<time::Duration>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct UnpauseActivityResponse;

#[derive(Clone, Debug, PartialEq)]
pub struct ResetActivityRequest {
    pub namespace: String,
    pub workflow_id: String,
    pub run_id: Option<String>,
    pub identity: String,
    pub target: ActivityTarget,
    pub reset_heartbeat: bool,
    /// v1.62 addition — if the activity is paused when reset lands, keep
    /// it paused after the reset. The default (`false`) resumes on reset.
    pub keep_paused: bool,
    /// Randomises the resumed activity within this offset; applies only
    /// when `keep_paused` is false.
    pub jitter: Option<time::Duration>,
    /// If set, activity options are restored to the defaults captured on
    /// the first SCHEDULE event.
    pub restore_original_options: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct ResetActivityResponse;

/// Sum the external-payload references across a run's history events.
///
/// Mirrors `CalculateExternalPayloadSize` (`proxy.VisitPayloads` over every
/// event, `service/history/workflow/external_payload_size.go @ v1.32.0`):
/// every `Payload` anywhere in an event contributes its `external_payloads`
/// count and declared byte sizes. Rather than enumerating every
/// payload-bearing field of every event variant (which would silently go
/// stale as variants grow), the fold walks the event's serde tree: the domain
/// `Payload` is the ONLY type that serializes an `external_payloads` array
/// (and only when non-empty), so each occurrence is exactly one payload's
/// details. Search attributes are typed values — never `Payload` — so they
/// are naturally excluded, matching v1.32.0's `SkipSearchAttributes`.
pub fn external_payload_stats(events: &[tokeira_kernel::HistoryEvent]) -> (i64, i64) {
    events.iter().fold((0, 0), |(count, size), event| {
        let (event_count, event_size) = tokeira_kernel::external_payload_stats_for_event(event);
        (count + event_count, size + event_size)
    })
}

#[cfg(test)]
mod external_payload_stats_tests {
    use super::*;
    use tokeira_types::{ExternalPayloadDetail, Payload, Payloads};

    #[test]
    fn counts_external_payload_details_across_event_payloads() {
        let mut input_payload = Payload::new(Vec::new());
        input_payload.external_payloads = vec![ExternalPayloadDetail { size_bytes: 1024 }];
        let mut activity_payload = Payload::new(Vec::new());
        activity_payload.external_payloads = vec![
            ExternalPayloadDetail { size_bytes: 2048 },
            ExternalPayloadDetail { size_bytes: 8 },
        ];
        let events = vec![
            tokeira_kernel::HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 1,
                happened_at: time::OffsetDateTime::UNIX_EPOCH,
                kind: tokeira_kernel::HistoryEventKind::WorkflowExecutionSignaled {
                    signal_name: "s".into(),
                    input: Payloads(vec![input_payload]),
                    header: None,
                    links: Vec::new(),
                    identity: None,
                    request_id: "r".into(),
                },
            },
            tokeira_kernel::HistoryEvent {
                event_group_markers: Vec::new(),
                user_metadata: None,
                event_id: 2,
                happened_at: time::OffsetDateTime::UNIX_EPOCH,
                kind: tokeira_kernel::HistoryEventKind::WorkflowExecutionSignaled {
                    signal_name: "s2".into(),
                    input: Payloads(vec![activity_payload, Payload::new(b"plain".to_vec())]),
                    header: None,
                    links: Vec::new(),
                    identity: None,
                    request_id: "r2".into(),
                },
            },
        ];

        assert_eq!(external_payload_stats(&events), (3, 1024 + 2048 + 8));
    }
}
