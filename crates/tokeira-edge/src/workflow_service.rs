//! Business-logic layer between gRPC handlers and the workflow runtime.
//!
//! This module translates transport concerns into runtime calls, long-poll
//! coordination, and visibility lookups. The important boundary is what does
//! *not* belong here: authoritative workflow mutation rules still live in the
//! runtime/kernel, and durable execution state still lives in storage. The
//! edge is responsible for request shaping, polling semantics, and combining
//! read-side helpers into the APIs the Temporal surface expects.
//!
//! Query and update delivery are the most nuanced paths here. Queries use a
//! two-path dispatch (direct broker dispatch for idle runs, barrier-buffered
//! attachment for active runs) to guarantee consistency without unnecessary
//! WFT round-trips. Updates flow through the `UpdateRegistry` and are
//! surfaced to workers as `ProtocolMessage` entries on the poll response.

mod current_run;
mod system_nexus;

use current_run::{AttemptError, RunTarget};

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use http::HeaderMap;
use serde::de::DeserializeOwned;
use time::OffsetDateTime;
use tokeira_build_info::TEMPORAL_SERVER_COMPAT;
use tokeira_clock::Clock;
use tokeira_kernel::{
    ActivityRetryPolicyPatch, CancelRequest, FieldChange, HistoryEvent, HistoryEventKind,
    LoadedRun, NexusCancellationAttemptOutcome, NexusResolution, PendingNexusOperation,
    ResetRequest, SignalRequest, SignalWithStartRequest, StartRequest, TargetNamespaceRefusal,
    TerminateRequest, WorkflowCommand, WorkflowTaskCompletedRequest,
};
use tokeira_proto::{
    conversions::ProtoConversionError,
    enums::{CommandType, TaskQueueType},
    public::temporal::api::{
        command::v1::command::Attributes as WireAttributes,
        rules::v1::{WorkflowRule, WorkflowRuleSpec},
    },
};
use tokeira_runtime::{
    ActivityTokenResolutionError, AdmittedUpdateRequest, BatchActivityOptionsPatch,
    BatchResetTarget, BufferedQueryRegistry, CreateDeployment, CreateVersion, DeleteDeployment,
    DeleteVersion, DeleteWorkflowRequest, DeploymentPage, DeploymentView, DescribeVersion,
    InMemoryBroker, ListDeployments, MultiOperationError, MultiOperationResult, NexusQueueKey,
    NexusTask, NexusTaskBroker, NexusTaskCorrelation, NexusTaskToken, NexusWorkflowTaskKind,
    QueryResult, RegisterPolledDeployment, ResetWorkflowResult, SchedulePatch, ScheduleStore,
    SetCurrent, SetCurrentOutcome, SetManager, SetManagerOutcome, SetRamping, SetRampingOutcome,
    SignalWithStartResult, StartWorkflowResult, StartedActivityTask, StartedWorkflowTask,
    TaskQueueConfigEntry, TaskQueueConfigKey, TaskQueueConfigKind, TaskQueueConfigStore,
    TaskQueueConfigStoreError, TaskQueueVersioningView, UpdateActivitiesOptionsRequest,
    UpdateComputeConfig, UpdateLifecycleError, UpdateLifecycleSnapshot, UpdateMetadata,
    UpdateTransportResolution, UpdateWaitPolicy, ValidateComputeConfig, VersionMetadataView,
    VersionReactivation, VersionView, WorkerRegistry, WorkerVersionQueue, WorkflowActivation,
    WorkflowDeletion, WorkflowDeletionNotFound, WorkflowExecution,
};
use tokeira_storage::{
    AttributedHistoryEvent, BatchCursor, BatchOperationKey, BatchOperationRecord,
    BatchOperationState, BatchStop, ConflictToken, DeploymentKey, DeploymentName,
    DeploymentTaskQueueType, NewBatchOperation, RunRepository, StoredBatchRequest,
    WorkerTaskProvenance, WorkerTaskProvenanceError, WorkerTaskProvenanceStore,
    worker_task_token_digest,
};
use tokeira_types::{
    ActivityTaskToken, BuildId, DeploymentId, EventPrincipal, ExecutionRef, ExecutionStatus,
    HeartbeatStore, Payload, Payloads, RequestContext, RequestId, RunId, RunKey, TaskKind,
    TaskQueueName, WorkerIdentity, WorkerInstanceKey, WorkerTaskClass,
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::{
    batch_engine::{
        BatchHost, BatchStopOutcome, LoadedBatch, resolve_reset_target_from_history, store_error,
    },
    chasm_activity::{ActivityBridge, ActivityTaskToken as StandaloneToken, PolledActivityTask},
    errors::{EdgeError, EdgeResult, NAMESPACE_STATES_DEFAULT},
    grpc::{tracing_interceptor, translate::MAX_ID_LENGTH_LIMIT},
    history_wait::HistoryWaitRegistry,
    interceptors::{Action, EdgeContext, EdgeInterceptors, cross_namespace_commands_enabled},
    long_poll::{LongPollGate, LongPollPermit, activity_poll_cap, task_poll_cap},
    metrics as edge_metrics,
    namespace_cache::{
        MIN_NAMESPACE_RETENTION_GLOBAL, MIN_NAMESPACE_RETENTION_LOCAL, NamespaceCache,
        NamespaceState, ResolvedNamespace,
    },
    nexus_http::{NexusHttpWaiterRegistry, NexusHttpWorkerOutcome},
    operator_service::{ClusterInfo, OperatorApi, SearchAttributeDefinition},
    pending_queries::{LEGACY_QUERY_ID, PendingQueryStore},
    poller_registry::{ActivePoller, PollerRegistry},
    routing::{EdgeRouter, RouteTarget, ensure_local},
    scoped_worker_session::{
        ScopedWorkerPollSession, ScopedWorkerSessionKey, ScopedWorkerSessionRegistry,
    },
    search_attribute_admission::{standard_attribute, type_name},
    task_reachability::TaskReachability,
    translate::{
        ActivityTarget, CountActivityExecutionsResponse, CountWorkflowExecutionsRequest,
        CountWorkflowExecutionsResponse, DeleteWorkflowExecutionRequest, DescribeTaskQueueRequest,
        DescribeTaskQueueResponse, DescribeWorkflowExecutionRequest, ExecuteMultiOperationOutcome,
        ExecuteMultiOperationRequest, ExecuteMultiOperationResponse, ListActivityExecutionsRequest,
        ListActivityExecutionsResponse, ListNamespacesResponse as EdgeListNamespacesResponse,
        ListTaskQueuePartitionsRequest, ListTaskQueuePartitionsResponse,
        ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse, MultiOperationFailure,
        NamespaceCapabilities, NamespaceDescription, NamespaceStateUpdate, PauseActivityRequest,
        PauseActivityResponse, PauseWorkflowExecutionRequest, PauseWorkflowExecutionResponse,
        PollActivityTaskQueueRequest, PollActivityTaskQueueResponse, PollWorkflowTaskQueueRequest,
        PollWorkflowTaskQueueResponse, QueryWorkflowRequest, QueryWorkflowResponse,
        RecordActivityTaskHeartbeatByIdRequest, RecordActivityTaskHeartbeatByIdResponse,
        RecordActivityTaskHeartbeatRequest, RecordActivityTaskHeartbeatResponse,
        RegisterNamespaceRequest, RequestCancelWorkflowExecutionRequest,
        RequestCancelWorkflowExecutionResponse, RequestedRetention, ResetActivityRequest,
        ResetActivityResponse, ResetWorkflowExecutionRequest, ResetWorkflowExecutionResponse,
        ResolvedWorkflowExecution, RespondActivityTaskCanceledByIdRequest,
        RespondActivityTaskCanceledByIdResponse, RespondActivityTaskCanceledRequest,
        RespondActivityTaskCanceledResponse, RespondActivityTaskCompletedByIdRequest,
        RespondActivityTaskCompletedByIdResponse, RespondActivityTaskCompletedRequest,
        RespondActivityTaskCompletedResponse, RespondActivityTaskFailedByIdRequest,
        RespondActivityTaskFailedByIdResponse, RespondActivityTaskFailedRequest,
        RespondActivityTaskFailedResponse, RespondWorkflowTaskCompletedRequest,
        RespondWorkflowTaskCompletedResponse, SignalWithStartWorkflowExecutionRequest,
        SignalWithStartWorkflowExecutionResponse, SignalWorkflowExecutionRequest,
        SignalWorkflowExecutionResponse, StartWorkflowExecutionRequest,
        StartWorkflowExecutionResponse, SystemCapabilities, SystemInfo, TaskQueueConfig,
        TaskQueuePartition, TaskQueueVersionInfo, TerminateWorkflowExecutionRequest,
        TerminateWorkflowExecutionResponse, UnpauseActivityRequest, UnpauseActivityResponse,
        UnpauseWorkflowExecutionRequest, UnpauseWorkflowExecutionResponse,
        UpdateActivityOptionsRequest, UpdateActivityOptionsResponse, UpdateNamespaceRequest,
        UpdateWorkflowExecutionOptionsRequest, UpdateWorkflowExecutionOptionsResponse,
        UpdateWorkflowExecutionRequest, UpdateWorkflowExecutionResponse, VersioningOverride,
        WorkflowExecutionDescription, WorkflowQueryDto, from_internal, to_internal,
        worker_heartbeat,
    },
    workflow_rules::{WorkflowRuleError, WorkflowRuleStore},
};

#[cfg(feature = "conformance")]
const WORKFLOW_RULES_ENABLED_KEY: &str = "frontend.workflowRulesAPIsEnabled";

#[cfg(not(feature = "conformance"))]
pub(crate) fn workflow_rules_enabled() -> bool {
    false
}

pub(crate) fn workflow_rule_crud_admitted(enabled: bool) -> bool {
    enabled
}

#[cfg(feature = "conformance")]
pub(crate) fn workflow_rules_enabled() -> bool {
    // v1.32.0 reads this namespace policy at every CRUD request
    // (`service/frontend/workflow_handler.go:7259-7362 @ v1.32.0`).
    crate::conformance::overrides::reads()
        .get_bool(WORKFLOW_RULES_ENABLED_KEY)
        .unwrap_or(false)
}

#[cfg(test)]
fn activity_offer_requires_rule_evaluation(_crud_gate_at_poll_admission: bool) -> bool {
    // The frontend flag gates only Workflow Rule CRUD. Temporal history reads
    // stored namespace rules at activity-start time without consulting it, so
    // a long poll admitted under a prior flag value must still evaluate the
    // current rules when work is offered
    // (`recordactivitytaskstarted/api.go:355-392 @ v1.32.0`).
    true
}

/// Whose call an attempt at one target of a batch is.
#[derive(Clone, Debug)]
pub struct BatchDispatchContext {
    /// The namespace the batch runs in.
    pub namespace_id: tokeira_types::NamespaceId,
    /// Its name, for messages.
    pub namespace_name: String,
    /// Recorded as the caller of each change.
    pub identity: String,
    /// The principal its events carry, if they carry one.
    pub principal: Option<EventPrincipal>,
    /// Shared by every attempt at the target, so that its run applies one of them.
    pub request_id: RequestId,
}

impl BatchDispatchContext {
    /// The context of a call made at `now`.
    pub(crate) fn request(&self, now: OffsetDateTime) -> RequestContext {
        RequestContext {
            request_id: self.request_id.clone(),
            caller_identity: Some(self.identity.clone()),
            principal: self.principal.clone(),
            received_at: now,
        }
    }
}

/// One workflow's reset in a batch reset: what the batch carries for every
/// workflow, with the fork event resolved for this one.
#[derive(Debug)]
pub(crate) struct BatchResetItem<'a> {
    /// The workflow-task event the reset forks after.
    pub(crate) fork_event_id: i64,
    /// The batch's reason, recorded on the reset.
    pub(crate) reason: String,
    /// What the reset leaves out of its reapply.
    pub(crate) reapply_exclusions: tokeira_runtime::ResetReapplyExclusions,
    /// The batch's options updates for the new run, in request order.
    pub(crate) post_reset_updates: &'a [tokeira_runtime::PostResetUpdate],
}

#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowMutationOutcome {
    /// Completion-specific results from the exact committed image.
    pub completion: Option<Box<WorkflowCompletionDetails>>,
    pub transition_seq: u64,
    pub last_event_id: i64,
    pub was_duplicate: bool,
    pub execution_status: ExecutionStatus,
    pub new_run_id: Option<RunId>,
    /// The run the mutation committed to, taken from the committed image.
    /// `None` when the commit was a duplicate and returned no image.
    pub run_id: Option<RunId>,
}

/// Response data bound to the completion commit, never to a later run reload.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkflowCompletionDetails {
    /// Successor already started by the completion, if inline admission succeeded.
    pub workflow_task: Option<StartedWorkflowTask>,
    /// Activities started in the completion commit, in command order.
    pub activity_tasks: Vec<StartedActivityTask>,
    /// Last completed started ID when a speculative task was discarded.
    pub reset_history_event_id: i64,
}

/// Worker-deployment mutation response with the post-commit conflict token.
///
/// Temporal's v2 deployment RPCs are CAS-shaped: mutating calls return enough state for
/// the next caller to supply an optimistic conflict token. Keeping the token alongside
/// the operation-specific view lets gRPC translators build the exact protobuf response
/// without re-reading the registry.
#[derive(Clone, Debug, PartialEq)]
pub struct DeploymentMutationOutcome<T> {
    pub conflict_token: ConflictToken,
    pub view: T,
}

fn worker_identity_from_request(identity: String) -> Option<WorkerIdentity> {
    if identity.is_empty() {
        None
    } else {
        Some(WorkerIdentity(identity))
    }
}

fn activity_control_target(target: ActivityTarget) -> tokeira_kernel::ActivityControlTarget {
    // History selects by oneof presence, including an explicitly false value
    // (service/history/api/resetactivity/api.go:42-59, service/history/api/unpauseactivity/api.go:83-100,
    // service/history/api/updateactivityoptions/api.go:256-271 @ v1.32.0).
    match target {
        ActivityTarget::Id(id) => tokeira_kernel::ActivityControlTarget::Id(id),
        ActivityTarget::Type(kind) => tokeira_kernel::ActivityControlTarget::Type(kind),
        ActivityTarget::MatchAll => tokeira_kernel::ActivityControlTarget::All,
    }
}

/// Reject oversized identities on worker polls and task responses. Each
/// caller orders this check relative to queue, token and failure validation
/// (service/frontend/workflow_handler.go:1079-1096,1281-1283,1350-1355,1656-1658,
/// 1851-1857,2072-2074,6293-6304 @ v1.32.0).
fn check_worker_identity(identity: &str) -> EdgeResult<()> {
    crate::grpc::translate::validate_identity_length(identity)
        .map_err(|error| EdgeError::BadRequest(error.to_string()))
}

fn activity_control_request_context(
    ctx: &EdgeContext,
    identity: &str,
    now: OffsetDateTime,
) -> RequestContext {
    RequestContext {
        request_id: RequestId(ctx.request_id.as_str().to_string()),
        caller_identity: (!identity.is_empty()).then(|| identity.to_string()),
        principal: ctx.event_principal(),
        received_at: now,
    }
}

fn validate_activity_jitter(jitter: Option<time::Duration>) -> EdgeResult<()> {
    if jitter.is_some_and(time::Duration::is_negative) {
        return Err(EdgeError::BadRequest(
            "activity jitter must not be negative".to_string(),
        ));
    }
    Ok(())
}

fn build_update_activity_options_command(
    ctx: &EdgeContext,
    req: &UpdateActivityOptionsRequest,
    now: OffsetDateTime,
) -> EdgeResult<UpdateActivitiesOptionsRequest> {
    let patch = build_activity_options_patch(
        req.target.clone(),
        req.activity_options.as_ref(),
        req.retry_interval_checks,
        &req.update_mask,
        req.restore_original,
        // Direct RPC: v1.32.0's updateactivityoptions only rejects
        // restore_original combined with a non-empty parsed field mask; a
        // populated ActivityOptions body alongside restore is accepted and
        // ignored (updateactivityoptions/api.go:39-45 @ v1.32.0).
        false,
    )?;
    Ok(UpdateActivitiesOptionsRequest {
        target: patch.target,
        task_queue: patch.task_queue,
        schedule_to_close_timeout: patch.schedule_to_close_timeout,
        schedule_to_start_timeout: patch.schedule_to_start_timeout,
        start_to_close_timeout: patch.start_to_close_timeout,
        heartbeat_timeout: patch.heartbeat_timeout,
        retry_policy: patch.retry_policy,
        priority: patch.priority,
        restore_original_options: patch.restore_original_options,
        request: RequestContext {
            request_id: RequestId(ctx.request_id.as_str().to_string()),
            caller_identity: worker_identity_from_request(req.identity.clone())
                .map(|identity| identity.0),
            principal: ctx.event_principal(),
            received_at: ctx.received_at,
        },
        now,
    })
}

pub(crate) fn build_activity_options_patch(
    target: ActivityTarget,
    activity_options: Option<&crate::translate::ActivityOptions>,
    retry_interval_checks: Option<tokeira_kernel::ActivityRetryIntervalChecks>,
    update_mask: &[String],
    restore_original: bool,
    // Whether a populated ActivityOptions body alongside `restore_original` is an
    // error. StartBatchOperation validates this up front and rejects it
    // (`TestActivityBatchUpdateOptionsFailed`), while the direct per-workflow RPC
    // accepts and ignores it. The mask conflict is rejected on both paths.
    restore_forbids_options: bool,
) -> EdgeResult<BatchActivityOptionsPatch> {
    if restore_original {
        if !update_mask.is_empty() || (restore_forbids_options && activity_options.is_some()) {
            return Err(EdgeError::BadRequest(
                "Both UpdateMask and RestoreOriginal are provided".to_string(),
            ));
        }
        return Ok(BatchActivityOptionsPatch {
            target: activity_control_target(target),
            task_queue: FieldChange::Unchanged,
            schedule_to_close_timeout: FieldChange::Unchanged,
            schedule_to_start_timeout: FieldChange::Unchanged,
            start_to_close_timeout: FieldChange::Unchanged,
            heartbeat_timeout: FieldChange::Unchanged,
            retry_policy: ActivityRetryPolicyPatch::default(),
            priority: tokeira_kernel::ActivityPriorityPatch::Unchanged,
            restore_original_options: true,
        });
    }
    let options = activity_options
        .ok_or_else(|| EdgeError::BadRequest("activity_options is required".to_string()))?;
    let task_queue_selected = option_field_selected(update_mask, "task_queue");
    let schedule_to_close_selected =
        option_field_selected(update_mask, "schedule_to_close_timeout");
    let schedule_to_start_selected =
        option_field_selected(update_mask, "schedule_to_start_timeout");
    let start_to_close_selected = option_field_selected(update_mask, "start_to_close_timeout");
    let heartbeat_selected = option_field_selected(update_mask, "heartbeat_timeout");
    let whole_priority_selected = option_field_exact_selected(update_mask, "priority");
    let priority_key_selected = option_field_selected(update_mask, "priority.priority_key");
    let fairness_key_selected = option_field_selected(update_mask, "priority.fairness_key");
    let fairness_weight_selected = option_field_selected(update_mask, "priority.fairness_weight");
    let nested_priority_selected =
        priority_key_selected || fairness_key_selected || fairness_weight_selected;
    if nested_priority_selected && options.priority.is_none() {
        return Err(EdgeError::BadRequest(
            "Priority is not provided".to_string(),
        ));
    }

    let task_queue = if task_queue_selected {
        match options.task_queue.as_ref() {
            Some(task_queue) => FieldChange::Set(TaskQueueName(task_queue.clone())),
            None => {
                return Err(EdgeError::BadRequest(
                    "task_queue cannot be cleared".to_string(),
                ));
            }
        }
    } else {
        FieldChange::Unchanged
    };

    let mut retry_policy = build_activity_retry_policy_patch(update_mask, options)?;
    retry_policy.interval_checks = retry_interval_checks;
    let priority = if whole_priority_selected {
        tokeira_kernel::ActivityPriorityPatch::Replace(options.priority.as_ref().map(|priority| {
            tokeira_kernel::Priority {
                priority_key: priority.priority_key,
                fairness_key: priority.fairness_key.clone(),
                fairness_weight: priority.fairness_weight,
            }
        }))
    } else if nested_priority_selected {
        let priority = options
            .priority
            .as_ref()
            .expect("nested Priority source validated above");
        tokeira_kernel::ActivityPriorityPatch::Patch {
            priority_key: priority_key_selected.then_some(priority.priority_key),
            fairness_key: fairness_key_selected.then(|| priority.fairness_key.clone()),
            fairness_weight: fairness_weight_selected.then_some(priority.fairness_weight),
        }
    } else {
        tokeira_kernel::ActivityPriorityPatch::Unchanged
    };
    let patch = BatchActivityOptionsPatch {
        target: activity_control_target(target),
        task_queue,
        schedule_to_close_timeout: optional_duration_change(
            schedule_to_close_selected,
            options.schedule_to_close_timeout,
        ),
        schedule_to_start_timeout: optional_duration_change(
            schedule_to_start_selected,
            options.schedule_to_start_timeout,
        ),
        start_to_close_timeout: optional_duration_change(
            start_to_close_selected,
            options.start_to_close_timeout,
        ),
        heartbeat_timeout: optional_duration_change(heartbeat_selected, options.heartbeat_timeout),
        retry_policy,
        priority,
        restore_original_options: false,
    };
    if matches!(patch.task_queue, FieldChange::Unchanged)
        && matches!(patch.schedule_to_close_timeout, FieldChange::Unchanged)
        && matches!(patch.schedule_to_start_timeout, FieldChange::Unchanged)
        && matches!(patch.start_to_close_timeout, FieldChange::Unchanged)
        && matches!(patch.heartbeat_timeout, FieldChange::Unchanged)
        && matches!(
            patch.priority,
            tokeira_kernel::ActivityPriorityPatch::Unchanged
        )
        && patch.retry_policy == ActivityRetryPolicyPatch::default()
        // Merged by the shared options API, but absent from workflow
        // activity state (common/activityoptions/merge.go:124-126 and
        // service/history/api/updateactivityoptions/api.go:223-248 @ v1.32.0).
        && !option_field_exact_selected(update_mask, "start_delay")
    {
        return Err(EdgeError::BadRequest(
            "update_activity_options requires at least one changed option".to_string(),
        ));
    }
    Ok(patch)
}

fn build_activity_retry_policy_patch(
    update_mask: &[String],
    options: &crate::translate::ActivityOptions,
) -> EdgeResult<ActivityRetryPolicyPatch> {
    let replacement_selected = option_field_exact_selected(update_mask, "retry_policy");
    let nested_selected = [
        "retry_policy.initial_interval",
        "retry_policy.backoff_coefficient",
        "retry_policy.maximum_interval",
        "retry_policy.maximum_attempts",
    ]
    .into_iter()
    .any(|field| option_field_exact_selected(update_mask, field));
    let mut patch = ActivityRetryPolicyPatch::default();
    if !replacement_selected && !nested_selected {
        return Ok(patch);
    }
    let source = options
        .retry_policy
        .as_ref()
        .ok_or_else(|| EdgeError::BadRequest("RetryPolicy is not provided".into()))?;
    if replacement_selected {
        // Both paths may be present. Keep the children so history still
        // validates the result (common/activityoptions/merge.go:77-122,
        // common/util/proto.go:50-65 @ v1.32.0).
        patch.replacement = FieldChange::Set(Some(source.clone()));
    }
    if option_field_exact_selected(update_mask, "retry_policy.initial_interval") {
        patch.initial_interval = FieldChange::Set(source.initial_interval);
    }
    if option_field_exact_selected(update_mask, "retry_policy.backoff_coefficient") {
        patch.backoff_coefficient = FieldChange::Set(source.backoff_coefficient);
    }
    if option_field_exact_selected(update_mask, "retry_policy.maximum_interval") {
        patch.maximum_interval = FieldChange::Set(source.maximum_interval);
    }
    if option_field_exact_selected(update_mask, "retry_policy.maximum_attempts") {
        patch.maximum_attempts = FieldChange::Set(source.maximum_attempts);
    }
    Ok(patch)
}

fn optional_duration_change(
    selected: bool,
    value: Option<time::Duration>,
) -> FieldChange<Option<time::Duration>> {
    if selected {
        FieldChange::Set(value)
    } else {
        FieldChange::Unchanged
    }
}

/// Match the same field-mask aliases during proto validation and patch construction.
pub(crate) fn option_field_selected(update_mask: &[String], field: &str) -> bool {
    if update_mask.is_empty() {
        return false;
    }
    let camel = field
        .split('_')
        .enumerate()
        .map(|(index, segment)| {
            if index == 0 {
                segment.to_string()
            } else {
                let mut chars = segment.chars();
                chars
                    .next()
                    .map(|value| value.to_ascii_uppercase())
                    .into_iter()
                    .chain(chars)
                    .collect::<String>()
            }
        })
        .collect::<String>();
    update_mask.iter().any(|path| {
        path == field
            || path == &camel
            || path == &format!("activity_options.{field}")
            || path == &format!("activityOptions.{camel}")
            // A nested mask path selects its parent field. Temporal's canonical
            // path for the task-queue message is `taskQueue.name` (the field is a
            // `TaskQueue` message, not a scalar), which `util.ParseFieldMask`
            // camelizes segment-by-segment; a bare `taskQueue` is ignored by
            // v1.32.0's merge. Accepting the `.name` subpaths keeps the canonical
            // client mask working. Scalar timeout fields never carry a subpath.
            || path.starts_with(&format!("{field}."))
            || path.starts_with(&format!("{camel}."))
            || path.starts_with(&format!("activity_options.{field}."))
            || path.starts_with(&format!("activityOptions.{camel}."))
    })
}

/// Distinguish whole-message replacement from a nested field patch.
pub(crate) fn option_field_exact_selected(update_mask: &[String], field: &str) -> bool {
    if update_mask.is_empty() {
        return false;
    }
    let camel = field
        .split('_')
        .enumerate()
        .map(|(index, segment)| {
            if index == 0 {
                segment.to_string()
            } else {
                let mut chars = segment.chars();
                chars
                    .next()
                    .map(|value| value.to_ascii_uppercase())
                    .into_iter()
                    .chain(chars)
                    .collect::<String>()
            }
        })
        .collect::<String>();
    update_mask.iter().any(|path| {
        path == field
            || path == &camel
            || path == &format!("activity_options.{field}")
            || path == &format!("activityOptions.{camel}")
    })
}

/// A shared poll serves exactly one activity kind after its start has completed.
#[derive(Debug)]
pub(crate) enum ActivityPollResult {
    Workflow(Option<PollActivityTaskQueueResponse>),
    Standalone(PolledActivityTask),
}

#[async_trait]
pub trait WorkflowRuntimeApi: Send + Sync + 'static {
    /// Hand off a successful describe's refresh. A runtime without a
    /// scheduler has nothing to refresh.
    fn request_schedule_refresh(
        &self,
        _store: &Arc<ScheduleStore>,
        _snapshot: &tokeira_runtime::ScheduleEntry,
    ) {
    }

    /// Create a schedule with its initial patch already accepted, and
    /// return its first token. A repeat of the request that created it
    /// returns the same token. A runtime without a scheduler can store a
    /// definition but must refuse a patch it will never process.
    async fn create_schedule(
        &self,
        store: &Arc<ScheduleStore>,
        entry: tokeira_runtime::ScheduleEntry,
        patch: Option<SchedulePatch>,
        _request_id: &str,
    ) -> Result<Vec<u8>, tokeira_runtime::ScheduleError> {
        if patch.is_some() {
            return Err(tokeira_runtime::ScheduleError::InvalidArgument(
                "schedule runtime unavailable".into(),
            ));
        }
        store.create(entry).await
    }

    /// Store the change in the schedule's inbox. A request ID it accepted
    /// before succeeds and changes nothing. A runtime without a scheduler
    /// cannot acknowledge changes it will never process.
    async fn submit_schedule_change(
        &self,
        _store: &Arc<ScheduleStore>,
        _namespace_id: tokeira_types::NamespaceId,
        _schedule_id: &tokeira_runtime::ScheduleId,
        _change: tokeira_runtime::ScheduleChange,
        _request_id: &str,
    ) -> Result<(), tokeira_runtime::ScheduleError> {
        Err(tokeira_runtime::ScheduleError::InvalidArgument(
            "schedule runtime unavailable".into(),
        ))
    }

    /// Start a workflow and return mutation metadata for callers that only
    /// care about the committed transition, not conflict-policy nuance.
    async fn start_workflow(&self, req: StartRequest) -> Result<WorkflowMutationOutcome>;

    /// Start a workflow while preserving richer conflict/reuse results needed
    /// by edge APIs such as `SignalWithStartWorkflowExecution`.
    async fn start_workflow_with_policy(&self, req: StartRequest) -> Result<StartWorkflowResult>;

    /// Start with the callback limit resolved at transport admission time.
    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult>;

    /// Start with a refusal of the edge's own that applies only where the
    /// call is about to start a run: it is answered there, after the ID
    /// policies and before any write, as [`tokeira_runtime::NewRunRefused`].
    /// A runtime that cannot tell the paths apart makes it on every path.
    async fn start_workflow_refusing_new_run(
        &self,
        req: StartRequest,
        completion_callback_limit: usize,
        own_refusal: Option<String>,
    ) -> Result<StartWorkflowResult> {
        if let Some(message) = own_refusal {
            return Err(tokeira_runtime::NewRunRefused { message }.into());
        }
        self.start_workflow_with_policy_and_callback_limit(req, completion_callback_limit)
            .await
    }

    /// Start a new execution or signal an existing one according to the
    /// workflow-id conflict policy carried in the request.
    async fn signal_with_start_workflow(
        &self,
        req: SignalWithStartRequest,
    ) -> Result<SignalWithStartResult>;

    /// Only a hydrated operation can supply the delivery guard. A runtime
    /// without fenced delivery must never fall back to the public start.
    async fn signal_with_start_for_system(
        &self,
        _req: SignalWithStartRequest,
        _delivery: tokeira_runtime::SystemNexusDelivery,
    ) -> Result<SignalWithStartResult> {
        anyhow::bail!("system Nexus delivery unavailable")
    }

    /// Whether this node keeps the completion callback at `index` of a run back
    /// until an upgrade has got further. The store doesn't say so, and a runtime
    /// that keeps none back has nothing to add.
    fn callback_waits_for_upgrade(&self, _run_key: RunKey, _index: usize) -> bool {
        false
    }

    /// Whether a node of 0.9.1 may still serve beside this one. A runtime that
    /// knows of no upgrade is in none.
    fn upgrade_unfinished(&self) -> bool {
        false
    }

    async fn signal_workflow(
        &self,
        run_key: RunKey,
        req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome>;

    /// Clear a run's sticky affinity (`ResetStickyTaskQueue` @ v1.32.0;
    /// sticky raise S5).
    async fn reset_sticky_task_queue(&self, run_key: RunKey) -> Result<()> {
        let _ = run_key;
        Err(anyhow::anyhow!(
            "reset_sticky_task_queue unsupported by this runtime"
        ))
    }

    async fn poll_workflow_task(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<StartedWorkflowTask>>;

    /// Poll the worker-facing workflow queue for either a started WFT or a direct query.
    ///
    /// The default keeps older test doubles workflow-task-only. The real
    /// runtime adapter overrides this because Temporal-compatible workers
    /// receive legacy direct queries through `PollWorkflowTaskQueue`, not a
    /// separate query-poll RPC (`service/matching/matching_engine.go:1116 @
    /// v1.32.0`).
    async fn poll_workflow_activation(
        &self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        let _ = normal_queue;
        self.poll_workflow_task(queue, worker_identity, timeout)
            .await
            .map(|task| task.map(WorkflowActivation::WorkflowTask))
    }

    /// Preserve sticky queue kind independently of the optional normal-name
    /// alias (`temporal/api/taskqueue/v1/message.proto`). The runtime uses this
    /// distinction when registering periodic normal-queue discovery.
    async fn poll_workflow_activation_with_kind(
        &self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        is_sticky: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        let _ = is_sticky;
        self.poll_workflow_activation(queue, normal_queue, worker_identity, timeout)
            .await
    }

    /// Poll as [`Self::poll_workflow_activation_with_kind`] for a caller whose
    /// deadline bounds a matched task's start; `timeout` still bounds the wait.
    /// Runtimes without a separate start budget ignore the deadline.
    ///
    /// `moved` ends only the wait, when another node has taken the queue over.
    /// Implementations must never drop a matched task for it.
    // The wait can move to another owner, but the start of a matched task
    // has its own deadline. Keep both budgets explicit at the runtime boundary.
    #[allow(clippy::too_many_arguments)]
    async fn poll_workflow_activation_within<'a>(
        &'a self,
        queue: tokeira_types::QueueKey,
        normal_queue: Option<tokeira_types::QueueKey>,
        is_sticky: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        rewait: &'a (dyn Fn() -> std::time::Duration + Send + Sync),
        moved: std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    ) -> Result<Option<WorkflowActivation>> {
        let _ = (caller_deadline, rewait);
        drop(moved);
        self.poll_workflow_activation_with_kind(
            queue,
            normal_queue,
            is_sticky,
            worker_identity,
            timeout,
        )
        .await
    }

    /// The poller-scaling decision for a workflow poll on `queue` that
    /// returned a task, or `None` for no decision.
    ///
    /// The first wait starts on entry to matching. Each retry gets its own
    /// start time. Only recent identities on this physical queue affect the
    /// decision budget (service/matching/matching_engine.go:3014-3019 and
    /// service/matching/physical_task_queue_manager.go:892-910 @ v1.32.0).
    ///
    /// `normal_queue` is the queue that a sticky poll names as its normal one,
    /// whose routing the sticky queue follows.
    async fn workflow_poller_scaling_decision(
        &self,
        _queue: &tokeira_types::QueueKey,
        _normal_queue: Option<&tokeira_types::QueueKey>,
        _matched: &tokeira_runtime::PollMatch,
        _poll_started: tokio::time::Instant,
        _recent_pollers: usize,
        _sticky: bool,
    ) -> Option<i32> {
        None
    }

    /// Whether a workflow poll returned empty because worker shutdown cancelled
    /// it, rather than because its long-poll deadline elapsed.
    async fn workflow_poll_cancelled(
        &self,
        _queue: &tokeira_types::QueueKey,
        _worker: &tokeira_types::WorkerIdentity,
    ) -> bool {
        false
    }

    async fn complete_workflow_task(
        &self,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome>;

    /// Check the worker before resolving a command's external inputs. Test
    /// doubles without versioned workflows have no version checks to apply.
    async fn preflight_workflow_task_completion(
        &self,
        _req: &WorkflowTaskCompletedRequest,
        _deployment: tokeira_runtime::CompletionDeployment,
    ) -> Result<()> {
        Ok(())
    }

    /// Carry the original wire form into runtime validation. Test doubles
    /// that do not implement versioning can consume the translated task.
    async fn complete_workflow_task_with_deployment(
        &self,
        req: WorkflowTaskCompletedRequest,
        _deployment: tokeira_runtime::CompletionDeployment,
    ) -> Result<WorkflowMutationOutcome> {
        self.complete_workflow_task(req).await
    }

    /// A deferred refusal must reach the lane with the original close.
    /// Runtimes without that capability cannot safely accept this task.
    ///
    /// The runtime gives `_answers` to the callers of the queries that the task
    /// carried, once the task has ended. A runtime that takes no queries has nobody
    /// to give them to.
    async fn complete_workflow_task_with_validation(
        &self,
        req: WorkflowTaskCompletedRequest,
        deployment: tokeira_runtime::CompletionDeployment,
        successor_error: Option<tokeira_runtime::ContinueAsNewError>,
        _answers: tokeira_runtime::QueryAnswers,
    ) -> Result<WorkflowMutationOutcome> {
        if successor_error.is_some() {
            anyhow::bail!("continue-as-new validation unavailable");
        }
        self.complete_workflow_task_with_deployment(req, deployment)
            .await
    }

    /// Check the page against the started task without consuming it. A
    /// runtime without this check must never submit a partial completion.
    async fn reject_paginated_workflow_task(
        &self,
        _req: WorkflowTaskCompletedRequest,
        _namespace: &str,
        _deployment: tokeira_runtime::CompletionDeployment,
    ) -> Result<std::convert::Infallible> {
        anyhow::bail!("completion page validation unavailable")
    }

    /// `RespondWorkflowTaskFailed`: fail the workflow task identified by
    /// `token`, or — for cause `GrpcMessageTooLarge` — force-close-terminate
    /// the run (`respondworkflowtaskfailed/api.go:88 @ v1.32.0`). Defaulted so
    /// workflow-task-only test doubles need not implement it.
    async fn fail_workflow_task(
        &self,
        token: tokeira_types::WorkflowTaskToken,
        failure_cause: tokeira_kernel::WorkflowTaskFailedCause,
        failure_details: Option<tokeira_types::Payload>,
        worker_identity: tokeira_types::WorkerIdentity,
        request: tokeira_types::RequestContext,
        now: time::OffsetDateTime,
    ) -> Result<()> {
        let _ = (
            token,
            failure_cause,
            failure_details,
            worker_identity,
            request,
            now,
        );
        Err(anyhow::anyhow!(
            "fail_workflow_task is not supported by this runtime"
        ))
    }

    async fn poll_activity_task(
        &self,
        queue: tokeira_types::QueueKey,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
    ) -> Result<Option<StartedActivityTask>>;

    /// Poll as [`Self::poll_activity_task`] for a caller whose deadline bounds a
    /// matched task's start; `timeout` still bounds the wait. Runtimes without a
    /// separate start budget ignore the deadline. `queue` carries the worker's
    /// version, also for a poll that `waits_unversioned`.
    async fn poll_activity_task_within(
        &self,
        queue: tokeira_types::QueueKey,
        waits_unversioned: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        rewait: &(dyn Fn() -> std::time::Duration + Send + Sync),
    ) -> Result<Option<StartedActivityTask>> {
        let _ = (waits_unversioned, caller_deadline, rewait);
        self.poll_activity_task(queue, worker_identity, timeout)
            .await
    }

    /// As `poll_activity_task_within`, with a wake for an empty offer wait only.
    /// Implementations must never cancel an acquired offer or a start in progress.
    /// Runtimes without a separate offer wait retain their ordinary poll behavior.
    async fn poll_activity_task_until_woken<'a>(
        &'a self,
        queue: tokeira_types::QueueKey,
        waits_unversioned: bool,
        worker_identity: tokeira_types::WorkerIdentity,
        timeout: std::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        rewait: &'a (dyn Fn() -> std::time::Duration + Send + Sync),
        wake: std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>>,
    ) -> Result<Option<StartedActivityTask>> {
        drop(wake);
        self.poll_activity_task_within(
            queue,
            waits_unversioned,
            worker_identity,
            timeout,
            caller_deadline,
            rewait,
        )
        .await
    }

    /// Poll an activity offer without starting it so workflow rules can run at
    /// the v1.32.0 activity-start boundary.
    async fn poll_activity_task_offer(
        &self,
        _queue: tokeira_types::QueueKey,
        _worker_identity: tokeira_types::WorkerIdentity,
        _timeout: std::time::Duration,
    ) -> Result<Option<tokeira_runtime::ActivityTaskOffer>> {
        Err(anyhow!(
            "activity offer polling is not supported by this runtime"
        ))
    }

    /// Commit Started after edge policy accepts a previously polled offer.
    async fn start_activity_task_offer(
        &self,
        _offer: tokeira_runtime::ActivityTaskOffer,
        _worker_identity: tokeira_types::WorkerIdentity,
    ) -> Result<Option<StartedActivityTask>> {
        Err(anyhow!(
            "activity offer start is not supported by this runtime"
        ))
    }

    /// Return a previously polled offer to the broker when the edge cannot
    /// decide its fate — e.g. a transient failure while evaluating workflow
    /// rules — so the task is not stranded until a shard takeover. Defaults to a
    /// no-op for runtimes that do not support offer polling.
    async fn republish_activity_offer(&self, _offer: tokeira_runtime::ActivityTaskOffer) {}

    /// The poller-scaling decision for an activity poll on `queue` that
    /// returned a task, or `None` for no decision; the arguments are as for
    /// [`Self::workflow_poller_scaling_decision`].
    async fn activity_poller_scaling_decision(
        &self,
        _queue: &tokeira_types::QueueKey,
        _matched: &tokeira_runtime::PollMatch,
        _poll_started: tokio::time::Instant,
        _recent_pollers: usize,
    ) -> Option<i32> {
        None
    }

    /// Observe a ready activity while worker pacing holds this poll. The
    /// limiter cancels the observation when the poll is released or expires.
    async fn observe_worker_rate_limit(&self, _queue: &tokeira_types::QueueKey) {}

    /// Snapshot one physical queue's live matching backlog.
    async fn task_queue_backlog_stats(
        &self,
        _queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::BrokerBacklogStats {
        tokeira_runtime::BrokerBacklogStats::default()
    }

    /// Snapshot one physical queue's live and durable backlog by priority band.
    async fn task_queue_backlog_stats_by_priority(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::PriorityBacklogStats {
        let aggregate = self.task_queue_backlog_stats(queue).await;
        if aggregate == tokeira_runtime::BrokerBacklogStats::default() {
            std::collections::BTreeMap::new()
        } else {
            std::collections::BTreeMap::from([(3, aggregate)])
        }
    }

    /// Read each source once before rendering default or enhanced statistics.
    /// Runtimes without deployments have just the unversioned queue.
    async fn task_queue_stats_by_version(
        &self,
        queue: &tokeira_types::QueueKey,
        report_stats: bool,
    ) -> EdgeResult<tokeira_runtime::TaskQueueVersionStats> {
        let bands = if report_stats {
            self.task_queue_backlog_stats_by_priority(queue).await
        } else {
            BTreeMap::new()
        };
        Ok(BTreeMap::from([(String::new(), bands)]))
    }

    /// The same for a Nexus queue, whose work never waits as a backlog, so only
    /// its rates are set.
    async fn nexus_queue_stats_by_version(
        &self,
        _namespace_id: tokeira_types::NamespaceId,
        _task_queue: &TaskQueueName,
        _report_stats: bool,
    ) -> EdgeResult<tokeira_runtime::TaskQueueVersionStats> {
        Ok(BTreeMap::from([(String::new(), BTreeMap::new())]))
    }

    /// Snapshot a directly addressed sticky workflow queue by priority band.
    async fn sticky_task_queue_backlog_stats_by_priority(
        &self,
        queue: &tokeira_types::QueueKey,
    ) -> tokeira_runtime::PriorityBacklogStats {
        self.task_queue_backlog_stats_by_priority(queue).await
    }

    /// Move the tasks that already wait on `queue`'s task queue to the versions
    /// that its routing gives them now.
    async fn reroute_waiting_tasks(&self, _queue: &tokeira_types::QueueKey) {}

    /// Unload a stopping worker's sticky workflow queue, as v1.32.0's
    /// `ShutdownWorker` does (`ForceUnloadTaskQueuePartition`,
    /// `service/frontend/workflow_handler.go:3051-3059 @ v1.32.0`): the queue
    /// forgets its pollers, so the next tasks of the worker's runs go to their
    /// normal queue at once instead of waiting out their sticky
    /// schedule-to-start timeout.
    ///
    /// The default does nothing. The edge denies the worker on the broker in
    /// memory itself, which covers a runtime that matches through it.
    async fn unload_sticky_task_queue(
        &self,
        _namespace_id: tokeira_types::NamespaceId,
        _sticky_task_queue: tokeira_types::TaskQueueName,
    ) {
    }

    /// Apply the v1.32.0 worker-shutdown cancellation policy to outstanding
    /// matching polls. Returns whether the policy was enabled and applied.
    async fn cancel_outstanding_worker_polls(
        &self,
        _namespace_id: tokeira_types::NamespaceId,
        _task_queue: tokeira_types::TaskQueueName,
        _worker: tokeira_types::WorkerIdentity,
        _task_classes: &[tokeira_types::WorkerTaskClass],
    ) -> bool {
        false
    }

    async fn complete_activity_task(
        &self,
        token: ActivityTaskToken,
        result: Payloads,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome>;

    /// The classification preserves only the outer failure's retry fields,
    /// including its requested delay (service/history/workflow/retry.go:55-67;
    /// common/retrypolicy/retry_policy.go:27-64 @ v1.32.0). `last_heartbeat_details` is the
    /// progress reported with the failure, which a retry records as a heartbeat.
    async fn fail_activity_task(
        &self,
        token: ActivityTaskToken,
        failure: Payload,
        failure_classification: tokeira_runtime::retry::ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<()>;

    async fn cancel_activity_task(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        worker_identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (token, details, worker_identity, request);
        Err(anyhow!("cancel_activity_task is not implemented"))
    }

    async fn record_activity_heartbeat(
        &self,
        token: ActivityTaskToken,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome>;

    /// The four responses addressed by ID apply to the activity's current
    /// attempt, whatever commits while they wait
    /// (`service/history/api/activity_util.go:58-79 @ v1.32.0`). A run or
    /// activity that cannot be resolved is an
    /// [`ActivityTokenResolutionError`].
    async fn complete_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        result: Payloads,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (activity_id, result, identity, request);
        Err(ActivityTokenResolutionError::RunNotFound { run_key }.into())
    }

    /// `last_heartbeat_details` is recorded as [`Self::fail_activity_task`]
    /// records it (`service/frontend/workflow_handler.go:2028-2033 @ v1.32.0`).
    #[allow(clippy::too_many_arguments)]
    async fn fail_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        failure: Payload,
        failure_classification: tokeira_runtime::retry::ActivityFailure,
        last_heartbeat_details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<()> {
        let _ = (
            activity_id,
            failure,
            failure_classification,
            last_heartbeat_details,
            identity,
            request,
        );
        Err(ActivityTokenResolutionError::RunNotFound { run_key }.into())
    }

    async fn cancel_activity_task_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
        request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (activity_id, details, identity, request);
        Err(ActivityTokenResolutionError::RunNotFound { run_key }.into())
    }

    async fn record_activity_heartbeat_by_id(
        &self,
        run_key: RunKey,
        activity_id: &str,
        details: Option<Payloads>,
        identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        let _ = (activity_id, details, identity);
        Err(ActivityTokenResolutionError::RunNotFound { run_key }.into())
    }

    async fn update_activity_options(
        &self,
        run_key: RunKey,
        req: UpdateActivitiesOptionsRequest,
    ) -> Result<(
        WorkflowMutationOutcome,
        Option<tokeira_kernel::ActivityOriginalOptions>,
    )> {
        let _ = (run_key, req);
        Err(anyhow!("update_activity_options is not implemented"))
    }

    async fn pause_activities(
        &self,
        run_key: RunKey,
        req: tokeira_kernel::PauseActivityRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (run_key, req);
        Err(anyhow!("pause_activities is not implemented"))
    }

    async fn unpause_activities(
        &self,
        run_key: RunKey,
        req: tokeira_runtime::UnpauseActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (run_key, req);
        Err(anyhow!("unpause_activities is not implemented"))
    }

    async fn reset_activities(
        &self,
        run_key: RunKey,
        req: tokeira_runtime::ResetActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (run_key, req);
        Err(anyhow!("reset_activities is not implemented"))
    }

    async fn terminate_workflow(
        &self,
        run_key: RunKey,
        req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome>;

    /// Delete one already-resolved run through the authoritative runtime path.
    ///
    /// The default preserves isolation for test doubles that never exercise
    /// deletion; the production runtime adapter overrides it.
    async fn delete_workflow(
        &self,
        run_key: RunKey,
        request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        let _ = (run_key, request);
        Err(anyhow!("delete_workflow is not implemented"))
    }

    /// Refuse a closed predecessor before deleting it when an empty run ID
    /// selected the workflow. An exact-run deletion cannot enforce this check.
    async fn delete_current_workflow(
        &self,
        _run_key: RunKey,
        _request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        Err(anyhow!("delete_current_workflow is not implemented"))
    }

    /// Apply the selected fields. An eligible request permits the runtime
    /// to reactivate the merged target only after a durable change.
    async fn update_workflow_execution_options(
        &self,
        run_key: RunKey,
        versioning_override: tokeira_kernel::VersioningOverrideChange,
        priority: FieldChange<tokeira_kernel::PriorityPatch>,
        request: RequestContext,
        implied_pin: Option<tokeira_runtime::ImpliedPin>,
        reactivation: VersionReactivation,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (
            run_key,
            versioning_override,
            priority,
            request,
            implied_pin,
            reactivation,
        );
        Err(anyhow!(
            "update_workflow_execution_options is not implemented"
        ))
    }

    async fn cancel_workflow(
        &self,
        run_key: RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome>;

    async fn pause_workflow(
        &self,
        run_key: RunKey,
        req: tokeira_kernel::PauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (run_key, req);
        Err(anyhow!("pause_workflow is not implemented"))
    }

    async fn unpause_workflow(
        &self,
        run_key: RunKey,
        req: tokeira_kernel::UnpauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        let _ = (run_key, req);
        Err(anyhow!("unpause_workflow is not implemented"))
    }

    async fn reset_workflow(
        &self,
        execution: ExecutionRef,
        req: ResetRequest,
    ) -> Result<ResetWorkflowResult>;

    async fn query_workflow(
        &self,
        execution: ExecutionRef,
        query_type: String,
        query_args: Payloads,
        reject_condition: tokeira_proto::enums::QueryRejectCondition,
        timeout: std::time::Duration,
    ) -> Result<QueryResult>;

    /// `update` is the update's request as the caller sent it, which the
    /// worker receives whole and the update's accepted event records
    /// (`service/history/workflow/update/update.go:320-352, 563-591, 625-647
    /// @ v1.32.0`). `request_bytes` is the update's request, measured
    /// as the edge received it (`signal-update-limits` criterion 2.11).
    /// `callbacks_without_request_id` says the request carries completion
    /// callbacks and no request id, which the runtime refuses after the
    /// update's other checks.
    #[allow(clippy::too_many_arguments)]
    async fn update_workflow(
        &self,
        execution: ExecutionRef,
        update: AdmittedUpdateRequest,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        request_bytes: u64,
        callbacks_without_request_id: bool,
    ) -> Result<UpdateLifecycleSnapshot>;

    /// Execute the composed Update-with-Start (`ExecuteMultiOperation`,
    /// exactly `[Start, Update]` —
    /// `service/history/api/multioperation/api.go @ v1.32.0`). `update` is
    /// as for [`Self::update_workflow`]. Defaulted so workflow-task-only test doubles
    /// need no change; the runtime adapter overrides it.
    #[allow(clippy::too_many_arguments)]
    async fn execute_multi_operation(
        &self,
        start: StartRequest,
        update: AdmittedUpdateRequest,
        request: RequestContext,
        timeout: std::time::Duration,
        wait_policy: UpdateWaitPolicy,
        update_request_bytes: u64,
        callbacks_without_request_id: bool,
        refusals: tokeira_runtime::NewRunRefusals,
    ) -> Result<MultiOperationResult> {
        let _ = (
            start,
            update,
            request,
            timeout,
            wait_policy,
            update_request_bytes,
            callbacks_without_request_id,
            refusals,
        );
        Err(anyhow!("execute_multi_operation is not implemented"))
    }

    async fn poll_workflow_update(
        &self,
        execution: ExecutionRef,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
        timeout: std::time::Duration,
    ) -> Result<UpdateLifecycleSnapshot> {
        let _ = (execution, update_id, wait_policy, timeout);
        Err(anyhow!("poll_workflow_update is not implemented"))
    }

    async fn pending_update_transports(
        &self,
        run_key: RunKey,
        include_sent: bool,
    ) -> Result<Vec<AdmittedUpdateRequest>>;

    /// Owners with a shared registry bind the response to the committed
    /// start so a slow poll cannot drain a replacement worker's messages.
    async fn started_update_transports(
        &self,
        token: &tokeira_types::WorkflowTaskToken,
    ) -> Result<Vec<AdmittedUpdateRequest>> {
        self.pending_update_transports(token.run_key, token.attempt > 1)
            .await
    }

    async fn resolve_update_transport(
        &self,
        run_key: RunKey,
        update_id: String,
        resolution: UpdateTransportResolution,
    ) -> Result<bool>;

    /// The admitted request the owner's update registry holds for an update.
    async fn peek_update_info(
        &self,
        run_key: RunKey,
        update_id: String,
    ) -> Result<Option<AdmittedUpdateRequest>>;

    /// Pass an observed worker reply back under its original dispatch ownership.
    async fn resolve_nexus_worker_result(
        &self,
        _authority: tokeira_runtime::NexusDeliveryAuthority,
        _result: tokeira_runtime::NexusWorkerResult,
    ) -> Result<bool> {
        anyhow::bail!("runtime does not support guarded Nexus worker outcomes")
    }

    async fn resolve_nexus_operation(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        expected_attempt: Option<u32>,
        resolution: NexusResolution,
    ) -> Result<bool>;

    /// Ask the node that owns `home` for its answer to a completion that this node
    /// can't record, because the caller's shard isn't its own. `None` when no answer
    /// of the owner came back, or this node has nobody to ask.
    async fn complete_at_owner(
        &self,
        _home: tokeira_types::ShardId,
        _completion: tokeira_proto::internal::runtime::CompleteNexusOperationRequest,
    ) -> Option<crate::CallbackResponse> {
        None
    }

    /// Record a worker-owned cancellation delivery outcome without resolving the
    /// parent Nexus operation.
    async fn record_nexus_cancellation_attempt(
        &self,
        run_key: RunKey,
        operation_id: String,
        scheduled_event_id: i64,
        requested_event_id: i64,
        expected_attempt: u32,
        outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool>;
}

/// Runtime-facing Worker Deployment API consumed by the edge handlers.
///
/// The edge owns protobuf/defaulting/status translation; the runtime registry owns
/// durable deployment state and CAS validation. This trait keeps that split explicit so
/// future handlers can be tested against fakes without reaching into storage tables.
#[async_trait]
pub trait WorkerDeploymentRuntimeApi: Send + Sync + 'static {
    async fn create_worker_deployment(
        &self,
        req: CreateDeployment,
    ) -> EdgeResult<DeploymentMutationOutcome<DeploymentView>>;

    async fn describe_worker_deployment(&self, key: DeploymentKey) -> EdgeResult<DeploymentView>;

    /// Whether the namespace has a Worker Deployment with this name. It is one
    /// read that changes nothing, so a read-only call can ask, which a describe
    /// of the deployment doesn't promise. A failed read is an error that the
    /// caller can retry, never `false`.
    async fn worker_deployment_exists(&self, key: DeploymentKey) -> EdgeResult<bool>;

    async fn delete_worker_deployment(&self, req: DeleteDeployment) -> EdgeResult<()>;

    async fn list_worker_deployments(&self, req: ListDeployments) -> EdgeResult<DeploymentPage>;

    async fn create_worker_deployment_version(&self, req: CreateVersion) -> EdgeResult<()>;

    async fn describe_worker_deployment_version(
        &self,
        req: DescribeVersion,
    ) -> EdgeResult<VersionView>;

    async fn delete_worker_deployment_version(&self, req: DeleteVersion) -> EdgeResult<()>;

    async fn set_worker_deployment_current_version(
        &self,
        req: SetCurrent,
    ) -> EdgeResult<DeploymentMutationOutcome<SetCurrentOutcome>>;

    async fn set_worker_deployment_ramping_version(
        &self,
        req: SetRamping,
    ) -> EdgeResult<DeploymentMutationOutcome<SetRampingOutcome>>;

    async fn update_worker_deployment_version_compute_config(
        &self,
        req: UpdateComputeConfig,
    ) -> EdgeResult<()>;

    async fn validate_worker_deployment_version_compute_config(
        &self,
        req: ValidateComputeConfig,
    ) -> EdgeResult<()>;

    async fn update_worker_deployment_version_metadata(
        &self,
        req: UpdateMetadata,
    ) -> EdgeResult<VersionMetadataView>;

    async fn set_worker_deployment_manager(
        &self,
        req: SetManager,
    ) -> EdgeResult<DeploymentMutationOutcome<SetManagerOutcome>>;

    /// Register a versioned worker poll idempotently. Unversioned polls and
    /// known members skip the lock. A waiter uses the poll's matching deadline.
    async fn register_polled_deployment(
        &self,
        req: RegisterPolledDeployment,
        poll_deadline: tokio::time::Instant,
    ) -> EdgeResult<()>;

    /// Apply a `sync-drainage-status` signal addressed to a version entity
    /// workflow onto the registry. No-op for an absent deployment/version or a
    /// version that is currently Current/Ramping.
    async fn apply_version_drainage(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        deployment_name: DeploymentName,
        build_id: tokeira_storage::BuildId,
        status: tokeira_storage::VersionDrainageStatus,
    ) -> EdgeResult<()>;

    /// Resolve the Worker Deployment versioning view for one task queue, for
    /// `DescribeTaskQueue.versioning_info`. `None` when no version polls it.
    async fn task_queue_versioning(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: String,
        queue_type: DeploymentTaskQueueType,
    ) -> EdgeResult<Option<TaskQueueVersioningView>>;

    /// Refuse a missing workflow queue and carry the membership observation
    /// through commit so a later read cannot change this start's decision.
    async fn validate_pinned_workflow_version(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: String,
        deployment_name: String,
        build_id: String,
    ) -> EdgeResult<VersionReactivation> {
        let _ = (namespace_id, task_queue, deployment_name, build_id);
        Err(EdgeError::Unimplemented(
            "pinned version membership validation is not configured".to_string(),
        ))
    }

    /// Schedule reactivation after commit without waiting for registry I/O.
    /// Pass the decision returned for this start's version.
    fn reactivate_pinned_version(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        deployment_name: String,
        build_id: String,
        reactivation: VersionReactivation,
    ) {
        let _ = (namespace_id, deployment_name, build_id, reactivation);
    }
}

/// Whether a scheduled start whose run ID is `started` still counts as running,
/// given the workflow ID's latest run as `(status, run_id, first_run_id)`:
/// `None` when it could not be read, `Some(None)` when it was not found.
/// An unreadable workflow is assumed running and a missing one is not; a
/// found one counts while its latest run is open and in the started chain
/// (`service/frontend/workflow_handler.go:4518-4533 @ v1.32.0`).
fn schedule_run_still_running(
    latest: Option<Option<(ExecutionStatus, RunId, Option<RunId>)>>,
    started: RunId,
) -> bool {
    match latest {
        None => true,
        Some(None) => false,
        Some(Some((status, run_id, first_run_id))) => {
            status.is_open() && first_run_id.unwrap_or(run_id) == started
        }
    }
}

#[async_trait]
/// Read workflow descriptions and confirm their identity after a close.
pub trait ExecutionResolver: Send + Sync + 'static {
    /// Only for comparison with a closed description. A reserved successor
    /// counts as current even before its state can be loaded.
    async fn current_run_key(&self, namespace: &str, workflow_id: &str) -> Result<Option<RunKey>>;

    /// A named run stays pinned. With no ID return the latest published image.
    async fn describe_execution(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<RunId>,
    ) -> Result<Option<WorkflowExecutionDescription>>;

    /// Resolve the fork time and activity deadlines from the same run image
    /// as the public description. Plain descriptions carry neither value.
    async fn describe_execution_details(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<RunId>,
    ) -> Result<Option<ResolvedWorkflowExecution>> {
        Ok(self
            .describe_execution(namespace, workflow_id, run_id)
            .await?
            .map(Into::into))
    }
}

// Visibility API re-exported from tokeira-projection (the authoritative owner).
pub use tokeira_projection::{EmptyVisibilityApi, VisibilityApi};

#[derive(Debug, Default)]
pub struct InMemoryExecutionResolver {
    current: tokio::sync::RwLock<std::collections::HashMap<(String, String), RunKey>>,
    descriptions: tokio::sync::RwLock<
        std::collections::HashMap<(String, String), WorkflowExecutionDescription>,
    >,
    descriptions_by_run: tokio::sync::RwLock<
        std::collections::HashMap<(String, String, String), WorkflowExecutionDescription>,
    >,
}

impl InMemoryExecutionResolver {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn set_current_run(
        &self,
        namespace: impl Into<String>,
        workflow_id: impl Into<String>,
        run_key: RunKey,
    ) {
        self.current
            .write()
            .await
            .insert((namespace.into(), workflow_id.into()), run_key);
    }

    pub async fn set_description(&self, description: WorkflowExecutionDescription) {
        let run_id = description.run_id.0.to_string();
        self.descriptions.write().await.insert(
            (
                description.namespace.clone(),
                description.workflow_id.clone(),
            ),
            description.clone(),
        );
        self.descriptions_by_run.write().await.insert(
            (
                description.namespace.clone(),
                description.workflow_id.clone(),
                run_id,
            ),
            description,
        );
    }
}

#[async_trait]
impl ExecutionResolver for InMemoryExecutionResolver {
    async fn current_run_key(&self, namespace: &str, workflow_id: &str) -> Result<Option<RunKey>> {
        Ok(self
            .current
            .read()
            .await
            .get(&(namespace.to_string(), workflow_id.to_string()))
            .copied())
    }

    async fn describe_execution(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<RunId>,
    ) -> Result<Option<WorkflowExecutionDescription>> {
        if let Some(run_id) = run_id {
            return Ok(self
                .descriptions_by_run
                .read()
                .await
                .get(&(
                    namespace.to_string(),
                    workflow_id.to_string(),
                    run_id.0.to_string(),
                ))
                .cloned());
        }
        Ok(self
            .descriptions
            .read()
            .await
            .get(&(namespace.to_string(), workflow_id.to_string()))
            .cloned())
    }
}

/// The subset of a run's internal mutable state exposed by the AdminService's
/// `DescribeMutableState` for scoped conformance projections.
#[derive(Clone, Debug, PartialEq)]
pub struct MutableStateSummary {
    /// The run's raw execution status.
    pub status: ExecutionStatus,
    /// The run this run was reset into, if any (`ExecutionInfo.ResetRunId`).
    pub reset_run_id: Option<RunId>,
    /// The original run of the chain (`ExecutionInfo.OriginalExecutionRunId`).
    pub original_execution_run_id: Option<RunId>,
    /// Current sticky task queue, if sticky affinity is active.
    pub sticky_task_queue: Option<TaskQueueName>,
}

#[derive(Clone)]
pub struct WorkflowService {
    runtime: Arc<dyn WorkflowRuntimeApi>,
    worker_deployments: Option<Arc<dyn WorkerDeploymentRuntimeApi>>,
    resolver: Arc<dyn ExecutionResolver>,
    visibility: Arc<dyn VisibilityApi>,
    repo: Arc<dyn RunRepository>,
    operator_api: Arc<dyn OperatorApi>,
    namespaces: Arc<dyn NamespaceCache>,
    interceptors: Arc<EdgeInterceptors>,
    poller_registry: PollerRegistry,
    scoped_worker_sessions: ScopedWorkerSessionRegistry,
    pub(crate) pending_queries: PendingQueryStore,
    buffered_queries: BufferedQueryRegistry,
    broker: InMemoryBroker,
    nexus_broker: NexusTaskBroker,
    nexus_registry: tokeira_runtime::NexusEndpointRegistry,
    nexus_http_waiters: NexusHttpWaiterRegistry,
    long_polls: LongPollGate,
    router: Arc<dyn EdgeRouter>,
    history_waiters: HistoryWaitRegistry,
    worker_registry: WorkerRegistry,
    /// Worker reads and observations must use the same namespace route.
    pub(crate) inventory: crate::grpc::worker_registry::Registry,
    /// The other nodes' poll records. `None` where this node is home to every queue.
    pub(crate) poll_records: Option<Arc<crate::grpc::version_pollers::RemotePollRecords>>,
    schedule_store: Arc<ScheduleStore>,
    task_queue_config_store: Arc<dyn TaskQueueConfigStore>,
    worker_task_provenance: Arc<dyn WorkerTaskProvenanceStore>,
    batches: Arc<BatchHost>,
    workflow_rules: WorkflowRuleStore,
    task_queue_rate_limiter: TaskQueueRateLimiter,
    /// Read only by `describe_task_queue`, after the caller is authorized.
    task_reachability: Arc<TaskReachability>,
    /// Fixture-only replacement for the workflow-pause gate. Production and
    /// conformance builds have no such field: there the gate is
    /// `crate::workflow_pause::workflow_pause_enabled`.
    #[cfg(any(test, feature = "test-support"))]
    workflow_pause_gate: Option<bool>,
}

pub(crate) use tokeira_runtime::MAX_NEXUS_OPERATION_TOKEN_LENGTH;

/// One node's admission of the original wire bytes. Routing may borrow it,
/// but only local handling or forwarding can consume it. In particular, a
/// translated DTO cannot replace the token used for provenance or delivery.
pub(crate) struct WorkerReply<T> {
    action: Action,
    bytes: Vec<u8>,
    token: T,
    token_namespace_id: Option<tokeira_types::NamespaceId>,
    context: EdgeContext,
    namespace: String,
    provenance: Option<[u8; 32]>,
}

impl<T> WorkerReply<T> {
    fn require_action(&self, action: Action) -> EdgeResult<()> {
        if self.action != action {
            return Err(EdgeError::Internal(
                "Worker reply admission does not match API".into(),
            ));
        }
        Ok(())
    }
}

impl<T> WorkerReply<T> {
    /// Only the original token crosses the peer boundary. The owner must
    /// authenticate the forwarded request with its own policy.
    pub(crate) fn into_task_token(self) -> Vec<u8> {
        self.bytes
    }
}

/// The component reference selects the bridge even if its feature switch
/// rejects execution. Falling through to the JSON codec would hide that error.
pub(crate) enum ActivityReplyToken<'a> {
    Workflow(ActivityTaskToken),
    Standalone(&'a ActivityBridge, StandaloneToken),
}

impl WorkerReply<ActivityReplyToken<'_>> {
    /// The admitted namespace also covers callers that omitted the name.
    pub(crate) fn standalone(
        &self,
    ) -> EdgeResult<Option<(&ActivityBridge, &StandaloneToken, String)>> {
        match &self.token {
            ActivityReplyToken::Workflow(_) => Ok(None),
            ActivityReplyToken::Standalone(bridge, token) => Ok(Some((
                bridge,
                token,
                self.context.namespace_id()?.0.to_string(),
            ))),
        }
    }
}

// The namespace interceptor distinguishes missing bytes from unreadable ones
// independently of the codec, including the separate query token format
// (common/rpc/interceptor/namespace_validator.go:38-40,324-353 @ v1.32.0).
fn decode_worker_task_token<'a, T>(
    task_token: &'a [u8],
    decode: impl FnOnce(&'a [u8]) -> Option<T>,
) -> EdgeResult<T> {
    if task_token.is_empty() {
        return Err(EdgeError::BadRequest(
            "Task token not set on request.".to_owned(),
        ));
    }
    decode(task_token)
        .ok_or_else(|| EdgeError::BadRequest("Error deserializing task token.".to_owned()))
}

// Temporal looks up a nonempty outer ID before comparing namespaces.
// A non-UUID cannot identify any entry in Tokeira's registry. The
// component reference, if any, belongs to the activity handler
// (common/rpc/interceptor/namespace_validator.go:324-363 @ v1.32.0).
fn named_reply_namespace_id(id: &str) -> EdgeResult<tokeira_types::NamespaceId> {
    if id.is_empty() {
        return Err(EdgeError::BadRequest(
            "Namespace not set on request.".into(),
        ));
    }
    Uuid::parse_str(id)
        .map(tokeira_types::NamespaceId)
        .map_err(|_| EdgeError::NamespaceNotFound(id.to_owned()))
}

fn decode_nexus_task_token(task_token: &[u8]) -> EdgeResult<NexusTaskToken> {
    decode_worker_task_token(task_token, |bytes| NexusTaskToken::decode(bytes).ok())
}

/// Accept both legacy and namespaced tokens. Namespace authorization still
/// needs the original bytes for scoped worker provenance.
fn decode_json_task_token<T: DeserializeOwned>(
    task_token: &[u8],
) -> EdgeResult<(T, Option<tokeira_types::NamespaceId>)> {
    decode_worker_task_token(task_token, |bytes| crate::task_token::decode(bytes).ok())
}

// Queue names may contain colons. Keep the token spelling understood by
// older nodes and split only at the two UUID boundaries.
fn query_reply_queue(bytes: &[u8]) -> EdgeResult<(tokeira_types::NamespaceId, &str)> {
    let (namespace, rest) = decode_worker_task_token(bytes, |bytes| {
        let token = std::str::from_utf8(bytes)
            .ok()?
            .strip_prefix("query-task:")?;
        let (namespace, rest) = token.split_once(':').unwrap_or((token, ""));
        Some((
            tokeira_types::NamespaceId(Uuid::parse_str(namespace).ok()?),
            rest,
        ))
    })?;
    // A readable namespace alone cannot address a waiter. Keep a missing
    // field distinct from unreadable bytes and from a late answer
    // (service/frontend/workflow_handler.go:2924-2930, service/frontend/errors.go:8-9,
    // service/matching/matching_engine.go:1202-1208 @ v1.32.0).
    let (queue, id) = rest
        .rsplit_once(':')
        .filter(|(queue, id)| !queue.is_empty() && !id.is_empty())
        .ok_or_else(|| EdgeError::BadRequest("Invalid TaskToken.".into()))?;
    Uuid::parse_str(id)
        .map_err(|_| EdgeError::BadRequest("Error deserializing task token.".into()))?;
    Ok((namespace, queue))
}

fn validate_nexus_failure_details(details: &[u8]) -> EdgeResult<()> {
    if !details.is_empty() && serde_json::from_slice::<serde_json::Value>(details).is_err() {
        return Err(EdgeError::BadRequest(
            "failure details must be JSON serializable".to_string(),
        ));
    }
    Ok(())
}

#[allow(deprecated)]
fn validate_nexus_completed_response_token(
    response: &tokeira_proto::public::temporal::api::nexus::v1::Response,
) -> EdgeResult<()> {
    use tokeira_proto::public::temporal::api::nexus::v1::{response, start_operation_response};

    let Some(variant) = response.variant.as_ref() else {
        return Ok(());
    };
    let response::Variant::StartOperation(start) = variant else {
        return Ok(());
    };
    if let Some(start_operation_response::Variant::AsyncSuccess(success)) = start.variant.as_ref() {
        let operation_token = if success.operation_token.is_empty() {
            &success.operation_id
        } else {
            &success.operation_token
        };
        if operation_token.is_empty() {
            return Err(EdgeError::BadRequest(
                "missing opration token in response".to_string(),
            ));
        }
        if operation_token.len() > MAX_NEXUS_OPERATION_TOKEN_LENGTH {
            return Err(EdgeError::BadRequest(format!(
                "operation token length exceeds allowed limit ({}/{})",
                operation_token.len(),
                MAX_NEXUS_OPERATION_TOKEN_LENGTH
            )));
        }
    }
    Ok(())
}

#[allow(deprecated)]
fn validate_nexus_completed_response_failure_details(
    response: &tokeira_proto::public::temporal::api::nexus::v1::Response,
) -> EdgeResult<()> {
    use tokeira_proto::public::temporal::api::nexus::v1::{response, start_operation_response};

    let Some(response::Variant::StartOperation(start)) = response.variant.as_ref() else {
        return Ok(());
    };
    if let Some(start_operation_response::Variant::OperationError(error)) = start.variant.as_ref()
        && let Some(failure) = error.failure.as_ref()
    {
        validate_nexus_failure_details(&failure.details)?;
    }
    Ok(())
}

impl std::fmt::Debug for WorkflowService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkflowService").finish_non_exhaustive()
    }
}

/// Process-local dispatch pacing for matching task queues.
///
/// Temporal matching applies the API queue rate limit ahead of a worker's
/// advertised rate (`task_queue_partition_manager.go @ v1.32.0`). The limiter
/// is deliberately ephemeral: it affects delivery timing only and never owns
/// task correctness.
#[derive(Clone, Debug, Default)]
struct TaskQueueRateLimiter {
    next_dispatch: Arc<
        tokio::sync::Mutex<
            HashMap<(tokeira_types::NamespaceId, TaskQueueName), tokio::time::Instant>,
        >,
    >,
}

fn worker_rate_limit_when_api_unset(
    worker_rate_limit: Option<f64>,
    config: Option<&TaskQueueConfigEntry>,
) -> Option<f64> {
    if config.is_some_and(|config| config.queue_rate_limit.is_some()) {
        None
    } else {
        worker_rate_limit
    }
}

impl TaskQueueRateLimiter {
    async fn acquire(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: TaskQueueName,
        requests_per_second: f64,
        max_wait: Duration,
        observe_delay: impl std::future::Future<Output = ()> + Send,
    ) -> bool {
        let now = tokio::time::Instant::now();
        let wait = if requests_per_second <= 0.0 {
            max_wait
        } else {
            let interval = Duration::from_secs_f64(1.0 / requests_per_second);
            let mut next_dispatch = self.next_dispatch.lock().await;
            let next = next_dispatch
                .entry((namespace_id, task_queue))
                .or_insert(now);
            let dispatch_at = (*next).max(now);
            *next = dispatch_at + interval;
            dispatch_at.saturating_duration_since(now)
        };
        if !wait.is_zero() && !max_wait.is_zero() {
            // A ready task can arrive during the wait. Observing it must
            // neither shorten the reserved interval nor extend the poll.
            let deadline = now + wait.min(max_wait);
            if tokio::time::timeout_at(deadline, observe_delay)
                .await
                .is_ok()
            {
                tokio::time::sleep_until(deadline).await;
            }
        }
        wait < max_wait
    }

    async fn clear(&self, namespace_id: tokeira_types::NamespaceId, task_queue: &TaskQueueName) {
        self.next_dispatch
            .lock()
            .await
            .remove(&(namespace_id, task_queue.clone()));
    }
}

impl WorkflowService {
    /// Shared allocation source; callers pass generated values into pure commands.
    pub(crate) fn identities(&self) -> &Arc<dyn tokeira_types::IdentitySource> {
        self.interceptors.identities()
    }

    /// The clock this service stamps admission times and deadlines with: the
    /// interceptors' clock, which also stamps every request's `received_at`.
    pub(crate) fn clock(&self) -> &Arc<dyn Clock> {
        self.interceptors.clock()
    }

    /// Admit a transport handler that cannot yet delegate through a domain DTO.
    ///
    /// Standalone-activity and AdminService adapters use this narrow bridge so
    /// they still pass through the same authn/authz ordering as every domain
    /// method. The returned context is held for the call lifetime, preventing a
    /// long poll from re-evaluating policy after admission.
    pub async fn admit_request(
        &self,
        headers: &HeaderMap,
        namespace: Option<&str>,
        action: Action,
        is_long_poll: bool,
    ) -> EdgeResult<EdgeContext> {
        self.interceptors
            .begin(headers, namespace, action, is_long_poll)
            .await
    }

    /// Run the first phase of a fixed Worker RPC without decoding resources.
    pub(crate) async fn admit_worker_request(
        &self,
        headers: &HeaderMap,
        namespace: Option<&str>,
        action: Action,
        is_long_poll: bool,
    ) -> EdgeResult<EdgeContext> {
        self.interceptors
            .begin_worker_preflight(headers, namespace, action, is_long_poll)
            .await
    }

    /// Authorize one heartbeat's exact queue and Deployment Version.
    pub(crate) async fn authorize_worker_heartbeat(
        &self,
        context: &EdgeContext,
        action: Action,
        heartbeat: &tokeira_types::WorkerHeartbeat,
    ) -> EdgeResult<()> {
        // Both direct and piggybacked heartbeats live only in memory.
        // Authorization still applies to their exact queue and version.
        self.interceptors
            .authorize_worker_operation_target(
                context,
                action,
                tokeira_auth::WorkerOperation::RecordWorkerHeartbeat,
                tokeira_auth::WorkerTarget::VersionedTask {
                    normal_task_queue: &heartbeat.task_queue.0,
                    // RecordWorkerHeartbeat's operation shape accepts any
                    // Worker task class; the queue/version coordinates carry
                    // the authorization meaning.
                    task_class: tokeira_types::WorkerTaskClass::Workflow,
                    deployment_name: heartbeat.deployment_name.as_deref().unwrap_or_default(),
                    build_id: heartbeat.build_id.as_deref().unwrap_or_default(),
                },
            )
            .await
    }

    /// Authorize caller-authored shutdown coordinates against its poll session.
    pub(crate) async fn authorize_scoped_worker_shutdown(
        &self,
        context: &EdgeContext,
        req: &tokeira_proto::workflowservice::ShutdownWorkerRequest,
        observation_only: bool,
    ) -> EdgeResult<()> {
        self.interceptors
            .authorize_worker_target(
                context,
                Action::ShutdownWorker,
                tokeira_auth::WorkerTarget::TaskQueue {
                    normal_task_queue: &req.task_queue,
                },
            )
            .await?;
        // Only the entry node owns the poll session. The owner of the
        // registry can record an authorized heartbeat but cannot cancel a
        // poll or unload a queue on the strength of a forwarding marker.
        if observation_only {
            return Ok(());
        }
        let Some(claims) = context.claims.as_ref() else {
            return Ok(());
        };
        let Some(scope) = claims.worker_scope.as_ref() else {
            return Ok(());
        };
        let key = ScopedWorkerSessionKey {
            namespace_id: resolved_namespace_id(context, &req.namespace)?,
            subject: claims.subject.clone(),
            worker_instance_key: WorkerInstanceKey(req.worker_instance_key.clone()),
        };
        self.scoped_worker_sessions
            .authorize_shutdown(
                &key,
                scope,
                &WorkerIdentity(req.identity.clone()),
                &TaskQueueName(req.task_queue.clone()),
                (!req.sticky_task_queue.is_empty())
                    .then(|| TaskQueueName(req.sticky_task_queue.clone()))
                    .as_ref(),
                None,
                context.received_at,
            )
            .map_err(|error| {
                tracing::warn!(
                    reason = %error,
                    "scoped Worker shutdown did not match its live poll session"
                );
                edge_metrics::record_scoped_worker_authorization_denied(
                    Action::ShutdownWorker.api_name(),
                    tokeira_auth::WorkerScopeDenyReason::WorkerSession.metric_label(),
                );
                EdgeError::PermissionDenied {
                    message: "Request unauthorized.".to_owned(),
                    reason: None,
                }
            })
    }

    /// Start the span and counters before admission. Both direct callers
    /// and gRPC adapters use this boundary so a denied request and an
    /// oversized reply converted to a failure keep the original method.
    pub(crate) async fn observe_namespace_call<T, F>(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        action: Action,
        handler: impl FnOnce(EdgeContext) -> F,
    ) -> EdgeResult<T>
    where
        F: Future<Output = EdgeResult<T>>,
    {
        self.observe_edge_call(headers, action.as_str(), Some(namespace), None, async {
            let context = self
                .admit_request(headers, Some(namespace), action, false)
                .await?;
            handler(context).await
        })
        .await
    }

    async fn observe_edge_call<T, F>(
        &self,
        headers: &HeaderMap,
        method: &'static str,
        namespace: Option<&str>,
        workflow_id: Option<&str>,
        fut: F,
    ) -> EdgeResult<T>
    where
        F: Future<Output = EdgeResult<T>>,
    {
        let _active = edge_metrics::track_grpc_active_request(method);
        let namespace = namespace.unwrap_or_default().to_string();
        let started = Instant::now();
        let result = tracing_interceptor::instrument_grpc_call(
            headers,
            method,
            if namespace.is_empty() {
                None
            } else {
                Some(namespace.as_str())
            },
            workflow_id,
            crate::grpc::deadline::within_deadline(headers, fut),
        )
        .await;
        let status = if result.is_ok() { "ok" } else { "error" };
        edge_metrics::record_grpc_request(method, &namespace, status);
        edge_metrics::record_grpc_request_duration(method, &namespace, started.elapsed());
        if let Err(error) = &result {
            edge_metrics::record_grpc_error(method, &namespace, grpc_error_code(error));
        }
        result
    }

    pub fn new(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        resolver: Arc<dyn ExecutionResolver>,
        visibility: Arc<dyn VisibilityApi>,
        repo: Arc<dyn RunRepository>,
        operator_api: Arc<dyn OperatorApi>,
        namespaces: Arc<dyn NamespaceCache>,
        interceptors: Arc<EdgeInterceptors>,
        poller_registry: PollerRegistry,
        pending_queries: PendingQueryStore,
        broker: InMemoryBroker,
        long_polls: LongPollGate,
        router: Arc<dyn EdgeRouter>,
    ) -> Self {
        Self::new_with_stores_and_buffered_queries_and_history_wait_registry(
            runtime,
            resolver,
            visibility,
            repo,
            operator_api,
            namespaces,
            interceptors,
            poller_registry,
            pending_queries,
            BufferedQueryRegistry::default(),
            broker,
            NexusTaskBroker::default(),
            long_polls,
            router,
            HistoryWaitRegistry::default(),
            WorkerRegistry::default(),
            Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
            Arc::new(ScheduleStore::default()),
            Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
            Arc::new(BatchHost::default()),
        )
    }

    pub fn new_with_buffered_queries(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        resolver: Arc<dyn ExecutionResolver>,
        visibility: Arc<dyn VisibilityApi>,
        repo: Arc<dyn RunRepository>,
        operator_api: Arc<dyn OperatorApi>,
        namespaces: Arc<dyn NamespaceCache>,
        interceptors: Arc<EdgeInterceptors>,
        poller_registry: PollerRegistry,
        pending_queries: PendingQueryStore,
        buffered_queries: BufferedQueryRegistry,
        broker: InMemoryBroker,
        long_polls: LongPollGate,
        router: Arc<dyn EdgeRouter>,
    ) -> Self {
        Self::new_with_stores_and_buffered_queries_and_history_wait_registry(
            runtime,
            resolver,
            visibility,
            repo,
            operator_api,
            namespaces,
            interceptors,
            poller_registry,
            pending_queries,
            buffered_queries,
            broker,
            NexusTaskBroker::default(),
            long_polls,
            router,
            HistoryWaitRegistry::default(),
            WorkerRegistry::default(),
            Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
            Arc::new(ScheduleStore::default()),
            Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
            Arc::new(BatchHost::default()),
        )
    }

    pub fn new_with_history_wait_registry(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        resolver: Arc<dyn ExecutionResolver>,
        visibility: Arc<dyn VisibilityApi>,
        repo: Arc<dyn RunRepository>,
        operator_api: Arc<dyn OperatorApi>,
        namespaces: Arc<dyn NamespaceCache>,
        interceptors: Arc<EdgeInterceptors>,
        poller_registry: PollerRegistry,
        pending_queries: PendingQueryStore,
        broker: InMemoryBroker,
        long_polls: LongPollGate,
        router: Arc<dyn EdgeRouter>,
        history_waiters: HistoryWaitRegistry,
    ) -> Self {
        Self::new_with_stores_and_buffered_queries_and_history_wait_registry(
            runtime,
            resolver,
            visibility,
            repo,
            operator_api,
            namespaces,
            interceptors,
            poller_registry,
            pending_queries,
            BufferedQueryRegistry::default(),
            broker,
            NexusTaskBroker::default(),
            long_polls,
            router,
            history_waiters,
            WorkerRegistry::default(),
            Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
            Arc::new(ScheduleStore::default()),
            Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
            Arc::new(BatchHost::default()),
        )
    }

    pub fn new_with_stores_and_buffered_queries_and_history_wait_registry(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        resolver: Arc<dyn ExecutionResolver>,
        visibility: Arc<dyn VisibilityApi>,
        repo: Arc<dyn RunRepository>,
        operator_api: Arc<dyn OperatorApi>,
        namespaces: Arc<dyn NamespaceCache>,
        interceptors: Arc<EdgeInterceptors>,
        poller_registry: PollerRegistry,
        pending_queries: PendingQueryStore,
        buffered_queries: BufferedQueryRegistry,
        broker: InMemoryBroker,
        nexus_broker: NexusTaskBroker,
        long_polls: LongPollGate,
        router: Arc<dyn EdgeRouter>,
        history_waiters: HistoryWaitRegistry,
        worker_registry: WorkerRegistry,
        heartbeat_store: Arc<dyn HeartbeatStore>,
        schedule_store: Arc<ScheduleStore>,
        task_queue_config_store: Arc<dyn TaskQueueConfigStore>,
        batches: Arc<BatchHost>,
    ) -> Self {
        let workflow_rules = WorkflowRuleStore::new(repo.clone());
        Self {
            runtime,
            worker_deployments: None,
            resolver,
            visibility,
            repo,
            operator_api,
            namespaces,
            interceptors,
            poller_registry,
            scoped_worker_sessions: ScopedWorkerSessionRegistry::default(),
            pending_queries,
            buffered_queries,
            broker,
            nexus_broker,
            nexus_registry: Default::default(),
            nexus_http_waiters: NexusHttpWaiterRegistry::default(),
            long_polls,
            inventory: crate::grpc::worker_registry::Registry::new(router.clone(), heartbeat_store),
            poll_records: None,
            router,
            history_waiters,
            worker_registry,
            schedule_store,
            task_queue_config_store,
            worker_task_provenance: Arc::new(tokeira_storage::InMemoryStore::default()),
            batches,
            workflow_rules,
            task_queue_rate_limiter: TaskQueueRateLimiter::default(),
            task_reachability: Arc::default(),
            #[cfg(any(test, feature = "test-support"))]
            workflow_pause_gate: None,
        }
    }

    /// Turn the workflow-pause gate on or off for this service, the way the
    /// conformance override turns it on for the functional corpus. Fixtures
    /// that exercise pause itself need it on; the stock answer is off.
    #[cfg(any(test, feature = "test-support"))]
    pub fn with_workflow_pause_gate(mut self, enabled: bool) -> Self {
        self.workflow_pause_gate = Some(enabled);
        self
    }

    /// Whether this service admits `PauseWorkflowExecution`. Namespace answers
    /// advertise this same value, so the two always agree.
    pub(crate) fn workflow_pause_enabled(&self) -> bool {
        #[cfg(any(test, feature = "test-support"))]
        if let Some(enabled) = self.workflow_pause_gate {
            return enabled;
        }
        crate::workflow_pause::workflow_pause_enabled()
    }

    /// Attach the edge-owned waiters used by caller-facing Nexus HTTP dispatch.
    ///
    /// The runtime broker retains only opaque waiter IDs; sharing this registry
    /// with the HTTP handler keeps public response types and caller lifetimes in
    /// the compatibility plane.
    pub fn with_nexus_http_waiters(mut self, waiters: NexusHttpWaiterRegistry) -> Self {
        self.nexus_http_waiters = waiters;
        self
    }

    /// Attach the runtime-backed Worker Deployment registry API.
    ///
    /// Most tests and legacy deployments do not configure v2 Worker Deployment storage. Keeping
    /// this as an explicit attachment prevents accidental calls from silently constructing an
    /// in-memory registry that would not match production durability.
    pub fn with_worker_deployment_runtime(
        mut self,
        runtime: Arc<dyn WorkerDeploymentRuntimeApi>,
    ) -> Self {
        self.worker_deployments = Some(runtime);
        self
    }

    pub fn worker_deployment_runtime(&self) -> EdgeResult<Arc<dyn WorkerDeploymentRuntimeApi>> {
        self.worker_deployments.clone().ok_or_else(|| {
            EdgeError::FailedPrecondition(
                "worker deployment registry is not configured for this service".to_string(),
            )
        })
    }

    /// Membership also covers unknown pin behaviors. Only routing targets
    /// can trigger reactivation (common/worker_versioning/worker_versioning.go:654-689,821-839 @ v1.32.0).
    async fn validate_pinned_override(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: &str,
        override_: Option<&tokeira_kernel::VersioningOverride>,
        membership: bool,
    ) -> EdgeResult<Option<PinnedReactivation>> {
        let reactivation = if membership
            && let Some(version) =
                override_.and_then(tokeira_kernel::VersioningOverride::membership_version)
        {
            self.validate_version_membership(namespace_id, task_queue, version)
                .await?
        } else {
            VersionReactivation::Unchecked
        };
        if reactivation == VersionReactivation::Skip {
            return Ok(None);
        }
        Ok(override_
            .and_then(tokeira_kernel::VersioningOverride::target)
            .map(|version| PinnedReactivation {
                version: version.clone(),
                reactivation,
            }))
    }

    async fn validate_version_membership(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: &str,
        version: &tokeira_kernel::WorkerDeploymentVersionRef,
    ) -> EdgeResult<VersionReactivation> {
        if let Some(worker_deployments) = self.worker_deployments.as_ref() {
            return worker_deployments
                .validate_pinned_workflow_version(
                    namespace_id,
                    task_queue.to_owned(),
                    version.deployment_name.clone(),
                    version.build_id.clone(),
                )
                .await;
        }
        // Without a deployment adapter this service dispatches unversioned.
        // A direct request can skip membership and reactivation. Child recovery
        // must retry an empty registry slot because lanes can recover before
        // the engine installs the registry and starts serving requests.
        Ok(VersionReactivation::Skip)
    }

    fn reactivate_pinned_override(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        pinned: Option<PinnedReactivation>,
    ) {
        let (Some(worker_deployments), Some(pinned)) = (self.worker_deployments.as_ref(), pinned)
        else {
            return;
        };
        // The run is committed. Registry failure cannot change the reply
        // (service/history/api/worker_versioning_util.go:56-61 @ v1.32.0).
        worker_deployments.reactivate_pinned_version(
            namespace_id,
            pinned.version.deployment_name,
            pinned.version.build_id,
            pinned.reactivation,
        );
    }

    pub fn worker_registry(&self) -> WorkerRegistry {
        self.worker_registry.clone()
    }

    fn record_worker_poll(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: &str,
        task_class: WorkerTaskClass,
        worker_identity: &str,
        deployment: Option<&DeploymentId>,
        build_id: Option<&BuildId>,
    ) {
        // The registry answers only for versions.
        let (Some(deployment), Some(build_id)) = (deployment, build_id) else {
            return;
        };
        // This bounded observation precedes durable Deployment-Version registration:
        // v1.32.0 updates the selected physical queue's poller history before
        // `ensureRegisteredInDeploymentVersion` runs, so a query submitted as the
        // poll begins cannot be falsely rejected as blackholed
        // (`task_queue_partition_manager.go:833` and
        // `physical_task_queue_manager.go:487-502 @ v1.32.0`). A registration
        // rejection may consequently leave only this expiring, non-durable
        // observation; it never admits the poll into runtime delivery.
        self.worker_registry.register(
            WorkerVersionQueue {
                namespace_id,
                task_queue: TaskQueueName(task_queue.to_string()),
                task_class,
                deployment: deployment.clone(),
                build_id: build_id.clone(),
            },
            WorkerIdentity(worker_identity.to_string()),
            self.clock().now(),
        );
    }

    pub fn heartbeat_store(&self) -> Arc<dyn HeartbeatStore> {
        self.inventory.store()
    }

    pub fn with_heartbeat_store(mut self, heartbeat_store: Arc<dyn HeartbeatStore>) -> Self {
        self.inventory =
            crate::grpc::worker_registry::Registry::new(self.router.clone(), heartbeat_store);
        self
    }

    /// Reach the nodes that are home to the queues of a stopping worker. Without
    /// this, a shutdown is applied on this node only.
    pub fn with_peer_poll_records(
        mut self,
        records: Option<Arc<crate::grpc::version_pollers::RemotePollRecords>>,
    ) -> Self {
        self.poll_records = records;
        self
    }

    /// Attach the durable server-authored evidence store for scoped task tokens.
    pub fn with_worker_task_provenance(
        mut self,
        worker_task_provenance: Arc<dyn WorkerTaskProvenanceStore>,
    ) -> Self {
        self.worker_task_provenance = worker_task_provenance;
        self
    }

    /// Record server-authored standalone task evidence after exact-version pickup.
    pub(crate) async fn register_standalone_task_provenance(
        &self,
        context: &EdgeContext,
        token: &[u8],
        origin: &tokeira_types::WorkerTaskOrigin,
        expires_at: OffsetDateTime,
    ) -> EdgeResult<()> {
        self.register_scoped_task_provenance(
            context,
            Action::PollActivityTaskQueue,
            token,
            origin,
            expires_at,
        )
        .await
    }

    async fn register_scoped_task_provenance(
        &self,
        context: &EdgeContext,
        action: Action,
        token: &[u8],
        origin: &tokeira_types::WorkerTaskOrigin,
        expires_at: OffsetDateTime,
    ) -> EdgeResult<()> {
        if context
            .claims
            .as_ref()
            .is_none_or(|claims| claims.worker_scope.is_none())
        {
            return Ok(());
        }

        self.interceptors
            .authorize_worker_target(
                context,
                action,
                tokeira_auth::WorkerTarget::VersionedTask {
                    normal_task_queue: &origin.normal_task_queue.0,
                    task_class: origin.task_class,
                    deployment_name: &origin.deployment.0,
                    build_id: &origin.build_id.0,
                },
            )
            .await?;

        if expires_at <= context.received_at {
            edge_metrics::record_scoped_worker_authorization_denied(
                action.api_name(),
                tokeira_auth::WorkerScopeDenyReason::TaskOrigin.metric_label(),
            );
            return Err(scoped_worker_denied());
        }

        self.worker_task_provenance
            .put(WorkerTaskProvenance {
                token_digest: worker_task_token_digest(token),
                origin: origin.clone(),
                expires_at,
                created_at: context.received_at,
            })
            .await
            .map(|_| ())
            .map_err(worker_task_provenance_write_error)
    }

    async fn authorize_scoped_task_token(
        &self,
        context: &EdgeContext,
        action: Action,
        token: &[u8],
    ) -> EdgeResult<Option<[u8; 32]>> {
        if !is_scoped_worker(context) {
            return Ok(None);
        }
        let digest = worker_task_token_digest(token);
        let record = self
            .worker_task_provenance
            .get(digest)
            .await
            .map_err(worker_task_provenance_read_error)?
            .ok_or_else(|| {
                edge_metrics::record_scoped_worker_authorization_denied(
                    action.api_name(),
                    tokeira_auth::WorkerScopeDenyReason::TaskOrigin.metric_label(),
                );
                scoped_worker_denied()
            })?;
        let namespace_id = resolved_namespace_id(
            context,
            context
                .namespace
                .as_ref()
                .map_or("", |namespace| namespace.name.as_str()),
        )?;
        if record.origin.namespace_id != namespace_id {
            edge_metrics::record_scoped_worker_authorization_denied(
                action.api_name(),
                tokeira_auth::WorkerScopeDenyReason::TaskOrigin.metric_label(),
            );
            return Err(scoped_worker_denied());
        }
        self.interceptors
            .authorize_worker_target(
                context,
                action,
                tokeira_auth::WorkerTarget::VersionedTask {
                    normal_task_queue: &record.origin.normal_task_queue.0,
                    task_class: record.origin.task_class,
                    deployment_name: &record.origin.deployment.0,
                    build_id: &record.origin.build_id.0,
                },
            )
            .await?;
        Ok(Some(digest))
    }

    async fn nexus_task_deadline(&self, task: &NexusTask) -> EdgeResult<OffsetDateTime> {
        let correlation = self
            .nexus_broker
            .correlation(&task.token.task_id)
            .await
            .ok_or_else(|| {
                EdgeError::NotFound("Nexus task not found or already expired".to_owned())
            })?;
        let correlation_origin = match &correlation {
            NexusTaskCorrelation::Workflow { origin, .. }
            | NexusTaskCorrelation::Http { origin, .. }
            | NexusTaskCorrelation::WorkerCompute { origin, .. } => origin,
        };
        let token_namespace_id = Uuid::parse_str(&task.token.namespace_id)
            .map(tokeira_types::NamespaceId)
            .map_err(|_| {
                EdgeError::Internal("Nexus task token has an invalid namespace.".into())
            })?;
        if correlation_origin != &task.origin
            || token_namespace_id != task.origin.namespace_id
            || task.token.task_queue != task.origin.normal_task_queue.0
        {
            return Err(EdgeError::Internal(
                "Nexus task origin disagrees with its response correlation.".to_owned(),
            ));
        }

        match (&task.request, correlation) {
            (
                tokeira_runtime::NexusTaskRequest::Http(request),
                NexusTaskCorrelation::Http { .. } | NexusTaskCorrelation::WorkerCompute { .. },
            ) => Ok(request.dispatch_deadline),
            (
                tokeira_runtime::NexusTaskRequest::Relayed { deadline, .. },
                NexusTaskCorrelation::Http { .. },
            ) => Ok(*deadline),
            (
                _,
                NexusTaskCorrelation::Workflow {
                    run_key,
                    operation_id,
                    authority,
                    ..
                },
            ) => {
                let pending = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
                    LoadedRun::Existing(state) => {
                        state.pending_nexus_operations.get(&operation_id).cloned()
                    }
                    LoadedRun::Absent => None,
                }
                .ok_or_else(|| {
                    EdgeError::NotFound("Nexus task not found or already expired".to_owned())
                })?;
                // Most operations have no timeout of their own. Nobody takes an answer to
                // this task after its window, so no worker needs the record for longer.
                nexus_operation_deadline(&pending)?
                    .or_else(|| authority.map(|authority| authority.deadline()))
                    .ok_or_else(|| {
                        EdgeError::Internal(
                            "Scoped Nexus Task has no server-authored dispatch deadline."
                                .to_owned(),
                        )
                    })
            }
            _ => Err(EdgeError::Internal(
                "Nexus task request disagrees with its response correlation.".to_owned(),
            )),
        }
    }

    /// Best-effort removal after a successful terminal token response. A cleanup
    /// failure must not turn an already-committed activity result into an error.
    pub(crate) async fn delete_consumed_task_provenance(
        &self,
        digest: Option<[u8; 32]>,
        action: Action,
    ) {
        let Some(digest) = digest else {
            return;
        };
        if let Err(error) = self.worker_task_provenance.delete(digest).await {
            // Runtime fencing has already consumed the task. A cleanup failure
            // cannot make that work repeatable; bounded expiry maintenance owns
            // the stale evidence row.
            tracing::warn!(
                api_name = action.api_name(),
                error_kind = worker_task_provenance_error_kind(&error),
                "failed to delete consumed Worker task authorization evidence"
            );
        }
    }

    async fn register_optional_scoped_task_provenance(
        &self,
        context: &EdgeContext,
        action: Action,
        token: &[u8],
        origin: &tokeira_types::WorkerTaskOrigin,
        expires_at: OffsetDateTime,
    ) -> bool {
        match self
            .register_scoped_task_provenance(context, action, token, origin, expires_at)
            .await
        {
            Ok(()) => true,
            Err(error) => {
                // The completing Workflow Task has already committed. Optional
                // inline work is therefore withheld rather than turning that
                // successful completion into an error; its existing task
                // timeout makes it dispatchable again.
                tracing::warn!(
                    api_name = action.api_name(),
                    error_kind = optional_task_provenance_error_kind(&error),
                    "withholding optional Worker task after authorization-evidence failure"
                );
                false
            }
        }
    }

    /// Attach the process-local scoped Worker-session registry.
    pub fn with_scoped_worker_sessions(mut self, sessions: ScopedWorkerSessionRegistry) -> Self {
        self.scoped_worker_sessions = sessions;
        self
    }

    fn record_scoped_worker_poll_session(
        &self,
        context: &EdgeContext,
        action: Action,
        request_namespace: &str,
        worker_instance_key: &str,
        worker_identity: &str,
        task_queue: &str,
        normal_task_queue: Option<&str>,
        is_sticky: bool,
        worker_control_task_queue: Option<&str>,
    ) -> EdgeResult<()> {
        let Some(claims) = context.claims.as_ref() else {
            return Ok(());
        };
        let Some(scope) = claims.worker_scope.as_ref() else {
            return Ok(());
        };
        let normal_task_queue = if is_sticky {
            normal_task_queue.unwrap_or_default()
        } else {
            task_queue
        };
        let key = ScopedWorkerSessionKey {
            namespace_id: resolved_namespace_id(context, request_namespace)?,
            subject: claims.subject.clone(),
            worker_instance_key: WorkerInstanceKey(worker_instance_key.to_owned()),
        };
        let observation = ScopedWorkerPollSession {
            scope: scope.clone(),
            worker_identity: WorkerIdentity(worker_identity.to_owned()),
            normal_task_queue: TaskQueueName(normal_task_queue.to_owned()),
            sticky_task_queue: is_sticky.then(|| TaskQueueName(task_queue.to_owned())),
            worker_control_task_queue: worker_control_task_queue
                .filter(|queue| !queue.is_empty())
                .map(|queue| TaskQueueName(queue.to_owned())),
        };
        self.scoped_worker_sessions
            .record_poll(key, observation, context.received_at)
            .map_err(|error| {
                tracing::warn!(
                    reason = %error,
                    "scoped Worker poll conflicted with its established session"
                );
                edge_metrics::record_scoped_worker_authorization_denied(
                    action.api_name(),
                    tokeira_auth::WorkerScopeDenyReason::WorkerSession.metric_label(),
                );
                EdgeError::PermissionDenied {
                    message: "Request unauthorized.".to_owned(),
                    reason: None,
                }
            })
    }

    pub fn schedule_store(&self) -> Arc<ScheduleStore> {
        self.schedule_store.clone()
    }

    pub fn task_queue_config_store(&self) -> Arc<dyn TaskQueueConfigStore> {
        self.task_queue_config_store.clone()
    }

    /// This node's part in batch operations.
    pub fn batches(&self) -> &Arc<BatchHost> {
        &self.batches
    }

    /// Return the shared namespace workflow-rule registry.
    pub fn workflow_rule_store(&self) -> WorkflowRuleStore {
        self.workflow_rules.clone()
    }

    /// Resolve a namespace for a call that accepts a registered or deprecated
    /// namespace, which is every call but the two that start new work
    /// (`common/rpc/interceptor/namespace_validator.go:42-57, 366-386 @ v1.32.0`).
    pub async fn resolve_namespace_id(
        &self,
        namespace: &str,
    ) -> EdgeResult<tokeira_types::NamespaceId> {
        crate::interceptors::check_namespace_name_length(namespace)?;
        crate::interceptors::check_namespace_lookup(namespace)?;
        let resolved = self
            .namespaces
            .get(namespace)
            .await
            .map_err(EdgeError::from)?
            .ok_or_else(|| EdgeError::NamespaceNotFound(namespace.to_string()))?;
        crate::interceptors::check_namespace_state(&resolved, NAMESPACE_STATES_DEFAULT)?;
        Ok(resolved.namespace_id)
    }

    /// Look up the namespace a workflow command targets. This lookup belongs
    /// to workflow task completion, not to the admission state check: a
    /// deprecated or deleted target resolves. v1.32.0's registry keeps
    /// deleted entries and history makes no state check here, so the command
    /// is recorded and its effect meets the deleted namespace
    /// (common/namespace/nsregistry/registry.go:558-570,
    /// service/history/transfer_queue_active_task_executor.go:2000-2031 @ v1.32.0).
    /// A miss is an outcome, not an error, so the kernel can act on it in
    /// command order (the lookups are at `service/history/api/
    /// respondworkflowtaskcompleted/workflow_task_completed_handler.go:
    /// 985-990,1161-1167,1274-1279 @ v1.32.0`).
    async fn look_up_command_target(
        &self,
        namespace: &str,
    ) -> EdgeResult<Result<tokeira_types::NamespaceId, TargetNamespaceRefusal>> {
        // No stored name can contain NUL. Such a name is absent without a
        // store read.
        if crate::interceptors::check_namespace_lookup(namespace).is_err() {
            return Ok(Err(TargetNamespaceRefusal::NotFound(namespace.to_owned())));
        }
        Ok(
            match self
                .namespaces
                .get(namespace)
                .await
                .map_err(EdgeError::from)?
            {
                Some(resolved) => Ok(resolved.namespace_id),
                None => Err(TargetNamespaceRefusal::NotFound(namespace.to_owned())),
            },
        )
    }

    /// Schedule validation reads the namespace's attribute types before
    /// checking payload sizes, once for each independently authored map.
    pub(crate) fn visibility(&self) -> &dyn VisibilityApi {
        self.visibility.as_ref()
    }

    /// Check the search attributes a start sets against the namespace's
    /// registered attributes, in v1.32.0's order, as the crate's
    /// `search_attribute_admission` module checks them. An absent map passes.
    pub async fn validate_request_search_attributes(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        namespace: &str,
        attributes: Option<&tokeira_proto::public::temporal::api::common::v1::SearchAttributes>,
    ) -> EdgeResult<()> {
        crate::search_attribute_admission::admit(
            self.visibility.as_ref(),
            namespace_id,
            namespace,
            attributes,
        )
        .await
        .map(|_| ())
    }

    /// Check a workflow start's search attributes as the client sent them, and
    /// convert them for the runtime. The gRPC translation leaves both to this
    /// point because the check reads the namespace's registry, which is known
    /// only once the namespace is admitted. `None` means the caller supplied
    /// converted attributes itself, and nothing is checked.
    ///
    /// A fault translation found among the checks v1.32.0 makes after the
    /// search attributes is refused here, after them.
    pub(crate) async fn admit_start_search_attributes(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        namespace: &str,
        admission: Option<crate::translate::SearchAttributeAdmission>,
    ) -> EdgeResult<Option<tokeira_types::SearchAttributes>> {
        let Some(crate::translate::SearchAttributeAdmission {
            sent,
            later_refusal,
        }) = admission
        else {
            return Ok(None);
        };
        self.admit_search_attributes(namespace_id, namespace, Some(&sent), later_refusal)
            .await
    }

    /// Schedules need the original map for the scheduler's payload limit
    /// after admission. Borrowing it preserves both the encoding and the
    /// distinction between an omitted map and an explicit empty update
    /// (service/frontend/workflow_handler.go:4664-4669,4732-4747 @ v1.32.0).
    pub(crate) async fn admit_search_attributes(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        namespace: &str,
        sent: Option<&tokeira_proto::common::SearchAttributes>,
        later_refusal: Option<ProtoConversionError>,
    ) -> EdgeResult<Option<tokeira_types::SearchAttributes>> {
        let Some(sent) = sent else {
            return Ok(None);
        };
        let lookup = crate::search_attribute_admission::admit(
            self.visibility.as_ref(),
            namespace_id,
            namespace,
            Some(sent),
        )
        .await?;
        if let Some(error) = later_refusal {
            return Err(proto_conversion_error(error));
        }
        crate::search_attribute_admission::to_stored(sent, &lookup)
            .map(Some)
            .map_err(EdgeError::BadRequest)
    }

    async fn admit_task_reply<T>(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        bytes: Vec<u8>,
        action: Action,
        decode: impl FnOnce(&[u8]) -> EdgeResult<(T, Option<tokeira_types::NamespaceId>)>,
    ) -> EdgeResult<WorkerReply<T>> {
        let (context, namespace, (token, token_namespace_id)) = self
            .interceptors
            .begin_worker_reply(
                headers,
                namespace,
                action,
                || decode(&bytes),
                |(_, id)| Ok(*id),
            )
            .await?;
        // Scoped credentials also need an exact resource decision. Keep it
        // with the admission so a route lookup cannot repeat the store read.
        let provenance = self
            .authorize_scoped_task_token(&context, action, &bytes)
            .await?;
        Ok(WorkerReply {
            action,
            bytes,
            token,
            token_namespace_id,
            context,
            namespace,
            provenance,
        })
    }

    /// Admit before translation so both forwarding and local waiter delivery
    /// use the exact bytes whose provenance the caller proved.
    pub(crate) async fn admit_workflow_reply(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        bytes: Vec<u8>,
        action: Action,
    ) -> EdgeResult<WorkerReply<tokeira_types::WorkflowTaskToken>> {
        self.admit_task_reply(headers, namespace, bytes, action, decode_json_task_token)
            .await
    }

    /// Legacy query keys are also the opaque keys of the pending waiters.
    pub(crate) async fn admit_query_reply(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        bytes: Vec<u8>,
    ) -> EdgeResult<WorkerReply<tokeira_types::NamespaceId>> {
        self.admit_task_reply(
            headers,
            namespace,
            bytes,
            Action::RespondQueryTaskCompleted,
            |bytes| {
                let (id, _) = query_reply_queue(bytes)?;
                Ok((id, Some(id)))
            },
        )
        .await
    }

    /// Bridge recognition itself reads the token, so it belongs inside the
    /// same preflight step as the workflow decoder.
    pub(crate) async fn admit_activity_reply<'a>(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        bytes: Vec<u8>,
        action: Action,
        bridge: Option<&'a ActivityBridge>,
    ) -> EdgeResult<WorkerReply<ActivityReplyToken<'a>>> {
        self.admit_task_reply(headers, namespace, bytes, action, |bytes| {
            if let Some(bridge) = bridge
                && let Some(token) = StandaloneToken::from_worker_reply(bytes)
            {
                let id = if namespace.is_empty() {
                    Uuid::parse_str(token.namespace_id())
                        .map(tokeira_types::NamespaceId)
                        .map_err(|_| EdgeError::BadRequest("Invalid TaskToken.".into()))?
                } else {
                    named_reply_namespace_id(token.namespace_id())?
                };
                return Ok((ActivityReplyToken::Standalone(bridge, token), Some(id)));
            }
            let (token, id) = decode_json_task_token(bytes)?;
            Ok((ActivityReplyToken::Workflow(token), id))
        })
        .await
    }

    /// A standalone transition consumes the original scoped grant only on
    /// success, including when a payload limit changed the recorded outcome.
    pub(crate) async fn finish_standalone_reply(&self, reply: WorkerReply<ActivityReplyToken<'_>>) {
        self.delete_consumed_task_provenance(reply.provenance, reply.action)
            .await;
    }

    /// The node that owns the run of a workflow-task reply.
    pub(crate) async fn workflow_task_reply_route(
        &self,
        reply: &WorkerReply<tokeira_types::WorkflowTaskToken>,
    ) -> EdgeResult<crate::RouteTarget> {
        self.task_reply_route(reply.token.run_key, &reply.context)
            .await
    }

    /// The node that owns the run of an activity reply by task token. The run's
    /// home can have moved since the attempt started, so the node that started
    /// it is no guide. Any node answers for a standalone activity, whose
    /// transitions no execution home fences.
    pub(crate) async fn activity_reply_route(
        &self,
        reply: &WorkerReply<ActivityReplyToken<'_>>,
    ) -> EdgeResult<crate::RouteTarget> {
        match &reply.token {
            ActivityReplyToken::Workflow(token) => {
                self.task_reply_route(token.run_key, &reply.context).await
            }
            ActivityReplyToken::Standalone(..) => Ok(crate::RouteTarget::Local),
        }
    }

    /// The node that owns the workflow an activity reply by ID names. The
    /// request already names it, so no run is read. An empty workflow ID means
    /// a standalone activity, as for [`Self::activity_reply_route`].
    pub(crate) async fn activity_reply_by_id_route(
        &self,
        context: &EdgeContext,
        workflow_id: &str,
    ) -> EdgeResult<crate::RouteTarget> {
        if workflow_id.is_empty() || self.router.routes_locally() {
            return Ok(crate::RouteTarget::Local);
        }
        self.router
            .route_workflow(context.namespace_id()?, workflow_id)
            .await
    }

    /// Owner selection cannot consume admission. A missing run or a local
    /// owner leaves the same decision available for the local handler.
    async fn task_reply_route(
        &self,
        run_key: RunKey,
        context: &EdgeContext,
    ) -> EdgeResult<crate::RouteTarget> {
        if self.router.routes_locally() {
            return Ok(crate::RouteTarget::Local);
        }
        let Some((namespace_id, workflow_id)) = self.repo.load_run_identity(run_key).await? else {
            // Leave the existing handler responsible for its missing-task reply.
            return Ok(crate::RouteTarget::Local);
        };
        validate_authoritative_task_namespace(
            context.namespace.as_ref().map(|ns| ns.namespace_id),
            namespace_id,
        )?;
        self.router
            .route_workflow(namespace_id, &workflow_id.0)
            .await
    }

    /// Refuse a call for a run whose shard this node doesn't hold.
    ///
    /// Call it once the caller is authorized and before anything resolves or
    /// reads the run. A node that another has replaced can no longer say
    /// whether the run exists, and a run that newer code has written is one it
    /// can't read, so the refusal must not depend on either.
    async fn ensure_run_local(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        workflow_id: &str,
    ) -> EdgeResult<()> {
        ensure_local(
            self.router
                .route_workflow(namespace_id, workflow_id)
                .await?,
        )
    }

    async fn validate_legacy_task_namespace(
        &self,
        context: &EdgeContext,
        token_namespace_id: Option<tokeira_types::NamespaceId>,
        run_key: RunKey,
    ) -> EdgeResult<()> {
        // A legacy envelope lacks the ID to compare during preflight. Fence
        // the run against the admitted ID, since resolving the name again
        // could select a different namespace after deletion and recreation.
        if token_namespace_id.is_none()
            && let Some(namespace) = &context.namespace
            && let Some((owner, _)) = self.repo.load_run_identity(run_key).await?
        {
            validate_authoritative_task_namespace(Some(namespace.namespace_id), owner)?;
        }
        Ok(())
    }

    async fn workflow_activity_reply(
        &self,
        reply: WorkerReply<ActivityReplyToken<'_>>,
    ) -> EdgeResult<(ActivityTaskToken, EdgeContext, Option<[u8; 32]>)> {
        let ActivityReplyToken::Workflow(token) = reply.token else {
            return Err(EdgeError::Internal(
                "Standalone reply reached workflow activity handler".into(),
            ));
        };
        // The gRPC handler has asked `activity_reply_route`, so the router isn't
        // asked again. The runtime refuses a reply whose home this node doesn't
        // hold, before it loads the run.
        self.validate_legacy_task_namespace(
            &reply.context,
            reply.token_namespace_id,
            token.run_key,
        )
        .await?;
        Ok((token, reply.context, reply.provenance))
    }

    /// The address of the node that knows the task of a worker's answer, or `None` if
    /// this node deals with the answer itself.
    ///
    /// It asks its own broker first, so a node that has lost the queue still takes the
    /// answers to the tasks that it handed out. A token that doesn't decode stays here
    /// too, where the worker gets the usual refusal. The home admits the worker again.
    /// This node does it as well, so that nobody else can make it call another node.
    pub(crate) async fn matching_reply_home(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        task_token: &[u8],
        action: Action,
    ) -> EdgeResult<Option<String>> {
        if self.router.routes_locally() {
            return Ok(None);
        }
        let (namespace_id, queue) = if action == Action::RespondQueryTaskCompleted {
            if self.pending_queries.contains(task_token) {
                return Ok(None);
            }
            let Ok((id, queue)) = query_reply_queue(task_token) else {
                return Ok(None);
            };
            (id, queue.to_owned())
        } else {
            let Ok(token) = decode_nexus_task_token(task_token) else {
                return Ok(None);
            };
            let Ok(id) = named_reply_namespace_id(&token.namespace_id) else {
                return Ok(None);
            };
            if self
                .nexus_broker
                .correlation(&token.task_id)
                .await
                .is_some()
            {
                return Ok(None);
            }
            (id, token.task_queue)
        };
        let route = self.router.route_nexus_reply(namespace_id, &queue).await;
        if matches!(route, Ok(crate::RouteTarget::Local)) {
            return Ok(None);
        }
        self.interceptors
            .begin_worker_reply(
                headers,
                namespace,
                action,
                || Ok(()),
                |()| Ok(Some(namespace_id)),
            )
            .await?;
        Ok(match route? {
            crate::RouteTarget::Remote { target } => Some(target),
            crate::RouteTarget::Local => None,
        })
    }

    async fn admit_nexus_task_token(
        &self,
        headers: &HeaderMap,
        request_namespace: &str,
        task_token: &[u8],
        action: Action,
        response: Option<&tokeira_proto::public::temporal::api::nexus::v1::Response>,
    ) -> EdgeResult<(NexusTaskToken, String, Option<[u8; 32]>)> {
        let (context, namespace, token) = self
            .interceptors
            .begin_worker_reply(
                headers,
                request_namespace,
                action,
                || decode_nexus_task_token(task_token),
                |token| {
                    if !request_namespace.is_empty() || token.namespace_id.is_empty() {
                        return named_reply_namespace_id(&token.namespace_id).map(Some);
                    }
                    Uuid::parse_str(&token.namespace_id)
                        .map(|id| Some(tokeira_types::NamespaceId(id)))
                        .map_err(|_| EdgeError::BadRequest("Invalid TaskToken.".to_owned()))
                },
            )
            .await?;
        // The interceptor needs readable bytes before the completion handler
        // checks the operation token. Task fields are a later handler check
        // (common/rpc/interceptor/namespace_validator.go:324-353 and
        // service/frontend/workflow_handler.go:6388-6413,6455-6466 @ v1.32.0).
        if let Some(response) = response {
            validate_nexus_completed_response_token(response)?;
        }
        if token.task_queue.is_empty() || token.task_id.is_empty() {
            return Err(EdgeError::BadRequest("Invalid TaskToken.".to_string()));
        }
        let provenance = self
            .authorize_scoped_task_token(&context, action, task_token)
            .await?;
        Ok((token, namespace, provenance))
    }

    pub async fn poll_nexus_task_queue(
        &self,
        headers: &HeaderMap,
        mut req: crate::translate::nexus::PollNexusTaskQueueRequest,
    ) -> EdgeResult<Option<crate::translate::nexus::PollNexusTaskQueueResponse>> {
        let namespace_label = req.namespace.clone();
        let client_name = nexus_client_name(headers);
        self.observe_edge_call(
            headers,
            "poll_nexus_task_queue",
            Some(namespace_label.as_str()),
            None,
            async move {
                let context = self
                    .interceptors
                    .begin_worker_preflight(
                        headers,
                        Some(&req.namespace),
                        Action::PollNexusTaskQueue,
                        true,
                    )
                    .await?;
                let resolved_namespace = context.namespace.as_ref().ok_or_else(|| {
                    EdgeError::Internal(
                        "namespace-scoped worker poll admitted without namespace metadata"
                            .to_owned(),
                    )
                })?;
                let namespace_id = resolved_namespace.namespace_id;
                self.interceptors
                    .authorize_worker_target(
                        &context,
                        Action::PollNexusTaskQueue,
                        crate::interceptors::normalize_worker_poll_target(
                            &req.task_queue,
                            req.normal_task_queue.as_deref(),
                            req.is_sticky,
                            req.scoped_versioned,
                            req.deployment
                                .as_ref()
                                .map(|version| version.deployment_name.as_str()),
                            req.deployment
                                .as_ref()
                                .map(|version| version.build_id.as_str()),
                            tokeira_types::WorkerTaskClass::Nexus,
                        ),
                    )
                    .await?;
                // Peers forward observations via RecordWorkerHeartbeat.
                // Every Nexus poll needs a permit and a caller deadline
                // (service/frontend/workflow_handler.go:6286-6295 @ v1.32.0).
                let _permit = self.long_polls.try_acquire()?;
                crate::long_poll::validate_task_poll_timeout(
                    req.caller_deadline,
                    tokio::time::Instant::now(),
                )?;
                // Nexus admits heartbeat observations after identity validation
                // even if versioning later fails (service/frontend/workflow_handler.go:6287-6335 @ v1.32.0).
                validate_poll_task_queue(
                    req.task_queue_present,
                    &req.task_queue,
                    req.normal_task_queue.as_deref(),
                )?;
                check_worker_identity(&req.worker_identity)?;
                let scoped_worker = is_scoped_worker(&context);
                if !req.worker_heartbeats.is_empty() {
                    let heartbeats = req
                        .worker_heartbeats
                        .iter()
                        .cloned()
                        .map(|proto| {
                            worker_heartbeat::worker_heartbeat_from_proto(
                                namespace_id,
                                proto,
                                context.received_at,
                                context.auth_principal.as_ref(),
                            )
                        })
                        .collect::<Vec<_>>();
                    if scoped_worker {
                        for heartbeat in &heartbeats {
                            self.authorize_worker_heartbeat(
                                &context,
                                Action::PollNexusTaskQueue,
                                heartbeat,
                            )
                            .await?;
                        }
                    }
                    self.inventory
                        .observe_nexus(headers, namespace_id, &mut req, heartbeats);
                }
                validate_poll_versioning(
                    &req.versioning,
                    req.is_sticky,
                    req.normal_task_queue.as_deref(),
                    req.scoped_versioned,
                    req.deployment.as_ref().map(|v| v.deployment_name.as_str()),
                    req.deployment.as_ref().map(|v| v.build_id.as_str()),
                )?;
                self.record_scoped_worker_poll_session(
                    &context,
                    Action::PollNexusTaskQueue,
                    &req.namespace,
                    &req.worker_instance_key,
                    &req.worker_identity,
                    &req.task_queue,
                    req.normal_task_queue.as_deref(),
                    req.is_sticky,
                    None,
                )?;
                crate::metrics::record_nexus_task_request(
                    &req.namespace,
                    "PollNexusTaskQueue",
                    &client_name,
                    // Only a worker's own command queue is internal, by the kind the
                    // poll names and never by the queue's name
                    // (`common/primitives/task_queues.go:25-38 @ v1.32.0`).
                    req.is_worker_commands,
                );
                ensure_local(
                    self.router
                        .route_task_queue(
                            context.namespace_id()?,
                            &req.task_queue,
                            TaskKind::Workflow,
                        )
                        .await?,
                )?;

                let poll_cap = task_poll_cap(
                    crate::long_poll::TASK_POLL_TIMEOUT,
                    &req.namespace,
                    &req.task_queue,
                    req.is_sticky,
                    req.normal_task_queue.as_deref(),
                    TaskQueueType::Nexus,
                );
                // Answer empty at once when the caller's deadline leaves no more than the
                // tail room, before the poll registers anywhere. The frontend checks here
                // (`service/frontend/workflow_handler.go:6333-6335 @ v1.32.0`) and matching
                // jitters and buffers the Nexus wait like every task poll's (`pollTask`,
                // `service/matching/matching_engine.go:2755, 3036-3050 @ v1.32.0`).
                let Some(poll_deadline) = crate::long_poll::task_poll_deadline(
                    req.caller_deadline,
                    tokio::time::Instant::now(),
                    self.long_polls.task_poll_timeout(poll_cap()),
                ) else {
                    return Ok(None);
                };

                let (_, task_queue) =
                    crate::translate::nexus::broker_queue(context.namespace_id()?, &req.task_queue);
                let waits_unversioned =
                    waits_unversioned(req.is_sticky || req.is_worker_commands, scoped_worker);
                let queue_key = NexusQueueKey::from_version(
                    namespace_id,
                    task_queue,
                    req.deployment.as_ref().filter(|_| !waits_unversioned),
                );
                let identity = WorkerIdentity(req.worker_identity.clone());
                // The worker counts as polling even when its version is then
                // refused (service/matching/task_queue_partition_manager.go:832-835
                // and service/matching/physical_task_queue_manager.go:499-510 @ v1.32.0).
                let poller = self.poller_registry.register_nexus(
                    queue_key.clone(),
                    identity.clone(),
                    self.clock().now(),
                    req.versioning.clone(),
                );
                self.record_worker_poll(
                    namespace_id,
                    &req.task_queue,
                    WorkerTaskClass::Nexus,
                    &req.worker_identity,
                    queue_key.deployment.as_ref(),
                    queue_key.build_id.as_ref(),
                );

                // Nexus polls participate in the same Deployment-Version membership
                // contract as workflow/activity polls. Registration precedes the long
                // wait, so even an empty timeout records Nexus queue membership
                // (`WorkflowHandler.PollNexusTaskQueue`,
                // service/frontend/workflow_handler.go @ v1.32.0).
                if let (Some(worker_deployments), Some(version)) =
                    (self.worker_deployments.as_ref(), req.deployment.as_ref())
                {
                    register_poll_with_deadline(
                        worker_deployments.as_ref(),
                        poll_deadline,
                        req.caller_deadline,
                        RegisterPolledDeployment {
                            namespace_id,
                            deployment_name: DeploymentName(version.deployment_name.clone()),
                            build_id: tokeira_storage::BuildId(version.build_id.clone()),
                            task_queue: registered_queue(
                                &req.task_queue,
                                req.normal_task_queue.as_deref(),
                            ),
                            task_queue_type: DeploymentTaskQueueType::Nexus,
                            identity: req.worker_identity.clone(),
                        },
                    )
                    .await?;
                }
                let poll_started = tokio::time::Instant::now();
                let (task, matched) = tokeira_runtime::scope_poll_match(
                    None,
                    self.nexus_broker.poll_versioned_until_moved(
                        queue_key.clone(),
                        &identity,
                        poll_deadline.saturating_duration_since(tokio::time::Instant::now()),
                        self.router.task_queue_moved(
                            namespace_id,
                            &req.task_queue,
                            TaskKind::Workflow,
                        ),
                    ),
                )
                .await;

                let recent_pollers = poller.recent_count(self.clock().now());
                if task.is_none() && self.nexus_broker.is_denied(&queue_key, &identity).await {
                    poller.cancelled();
                } else {
                    poller.completed(self.clock().now());
                }

                match task {
                    Some(task) => {
                        let task_token = task.token.encode().map_err(EdgeError::from)?;
                        if scoped_worker {
                            let deadline = self.nexus_task_deadline(&task).await?;
                            self.register_scoped_task_provenance(
                                &context,
                                Action::PollNexusTaskQueue,
                                &task_token,
                                &task.origin,
                                deadline,
                            )
                            .await?;
                        }
                        let poller_scaling_decision = match matched {
                            Some(matched) => {
                                self.nexus_broker
                                    .poller_scaling_decision(
                                        &queue_key,
                                        &matched,
                                        poll_started,
                                        recent_pollers,
                                    )
                                    .await
                            }
                            None => None,
                        };
                        Ok(Some(crate::translate::nexus::PollNexusTaskQueueResponse {
                            task_token,
                            request: task.request,
                            header: task.header,
                            poller_scaling_decision,
                        }))
                    }
                    None => Ok(None),
                }
            },
        )
        .await
    }

    async fn nexus_conversion_failed(
        &self,
        delivery: tokeira_runtime::NexusDeliveryAuthority,
        run_key: RunKey,
        operation_id: &str,
        conversion_error: anyhow::Error,
    ) {
        // Matching already accepted the reply. Losing the acquisition
        // cannot change the worker acknowledgement
        // (service/matching/matching_engine.go:2803-2826 @ v1.32.0).
        if let Err(error) = self
            .runtime
            .resolve_nexus_worker_result(
                delivery,
                tokeira_runtime::NexusWorkerResult::ConversionFailed(
                    tokeira_runtime::nexus_conversion_diagnostic(&conversion_error),
                ),
            )
            .await
        {
            tracing::warn!(
                run_key = %run_key.0,
                %operation_id,
                %error,
                "Nexus delivery stop failed. Discovery retries the write only on the same acquisition. A new owner restarts the failure count."
            );
        }
    }

    pub async fn respond_nexus_task_completed(
        &self,
        headers: &HeaderMap,
        mut req: crate::translate::nexus::RespondNexusTaskCompletedRequest,
    ) -> EdgeResult<()> {
        let namespace_label = req.namespace.clone();
        let client_name = nexus_client_name(headers);
        self.observe_edge_call(
            headers,
            "respond_nexus_task_completed",
            Some(namespace_label.as_str()),
            None,
            async move {
                let response = req.response.unwrap_or_default();
                let (token, namespace, provenance) = self
                    .admit_nexus_task_token(
                        headers,
                        &req.namespace,
                        &req.task_token,
                        Action::RespondNexusTaskCompleted,
                        Some(&response),
                    )
                    .await?;
                req.namespace = namespace;
                // Invalid details must leave the admitted task answerable
                // (service/frontend/workflow_handler.go:6403-6441 @ v1.32.0).
                validate_nexus_completed_response_failure_details(&response)?;
                crate::metrics::record_nexus_task_request(
                    &req.namespace,
                    "RespondNexusTaskCompleted",
                    &client_name,
                    NEXUS_REPLY_IS_INTERNAL,
                );
                let correlation =
                    self.nexus_broker
                        .consume(&token.task_id)
                        .await
                        .ok_or_else(|| {
                            EdgeError::NotFound(
                                "Nexus task not found or already expired".to_string(),
                            )
                        })?;
                // The answer first. The task is gone from the broker now, and a call from
                // another node that ends before the answer is there tells its sender to
                // send the task again. Nothing may wait for the store in between, or
                // the handler runs a second time although its worker hears OK. A crash
                // after the answer leaves the record behind. It is of no use to anyone:
                // no node knows the task any more, and the record runs out with the
                // task's time.
                let applied = self
                    .apply_nexus_completed(&req.namespace, correlation, response)
                    .await;
                self.delete_consumed_task_provenance(provenance, Action::RespondNexusTaskCompleted)
                    .await;
                applied
            },
        )
        .await
    }

    /// Give a worker's answer from another node to whoever waits here for the task.
    ///
    /// The queue's home has authorized the worker and checked the answer, as this node
    /// does for its own workers. Nobody waits any more if the time is over or the
    /// operation has ended, and then the answer changes nothing.
    pub(crate) async fn settle_nexus_task(
        &self,
        task_id: &str,
        answer: tokeira_runtime::NexusWorkerAnswer,
    ) -> EdgeResult<()> {
        let Some(correlation) = self.nexus_broker.consume(task_id).await else {
            return Ok(());
        };
        let namespace = self.nexus_worker_namespace(&correlation).await;
        match answer {
            NexusHttpWorkerOutcome::Completed(response) => {
                self.apply_nexus_completed(&namespace, correlation, response)
                    .await
            }
            NexusHttpWorkerOutcome::Failed { error, failure } => {
                self.apply_nexus_failed(&namespace, correlation, error, failure)
                    .await
            }
        }
    }

    // A metric label. An answer counts without it too.
    async fn nexus_worker_namespace(&self, correlation: &NexusTaskCorrelation) -> String {
        let NexusTaskCorrelation::Workflow { origin, .. } = correlation else {
            return String::new();
        };
        match self
            .namespaces
            .get_by_id(&origin.namespace_id.0.to_string())
            .await
        {
            Ok(Some(namespace)) => namespace.name,
            _ => String::new(),
        }
    }

    // `namespace` is a metric label. Consuming `correlation` was the admission of the
    // answer, so nothing here refuses the worker any more.
    async fn apply_nexus_completed(
        &self,
        namespace: &str,
        correlation: NexusTaskCorrelation,
        response: tokeira_proto::public::temporal::api::nexus::v1::Response,
    ) -> EdgeResult<()> {
        let route = match correlation {
            NexusTaskCorrelation::Http { waiter_id, .. } => {
                // Once matching accepts the reply, a caller disconnect
                // cannot turn it into a worker error
                // (service/matching/matching_engine.go:2803-2813 @ v1.32.0).
                let _ = self
                    .nexus_http_waiters
                    .complete(&waiter_id, NexusHttpWorkerOutcome::Completed(response));
                return Ok(());
            }
            NexusTaskCorrelation::WorkerCompute {
                action_id,
                claim_epoch,
                ..
            } => {
                let completion =
                    crate::translate::nexus::worker_compute_completion_from_response(response);
                let _ =
                    self.nexus_broker
                        .complete_worker_compute(action_id, claim_epoch, completion);
                return Ok(());
            }
            NexusTaskCorrelation::Workflow {
                run_key,
                operation_id,
                scheduled_event_id,
                task_kind,
                attempt,
                authority,
                ..
            } => (
                run_key,
                operation_id,
                scheduled_event_id,
                task_kind,
                attempt,
                authority,
            ),
        };
        let (run_key, operation_id, scheduled_event_id, task_kind, attempt, authority) = route;

        if task_kind == NexusWorkflowTaskKind::CancelOperation {
            // Matching distinguishes a response from a failure or timeout.
            // Cancel succeeds for any response, even one carrying a start
            // variant (service/matching/matching_engine.go:2710-2717 and
            // service/frontend/nexus_handler.go:702-709 @ v1.32.0).
            tokeira_runtime::metrics::record_nexus_outbound_request(
                namespace,
                "CancelOperation",
                crate::translate::nexus::FAILURE_SOURCE_UNKNOWN,
                "successful",
            );
            let pending = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
                LoadedRun::Existing(state) => {
                    state.pending_nexus_operations.get(&operation_id).cloned()
                }
                LoadedRun::Absent => None,
            };
            let Some(pending) = pending else {
                return Ok(());
            };
            let Some(cancellation) = pending.cancellation.as_ref().filter(|cancellation| {
                Some(cancellation.requested_event_id) == attempt.requested_event_id
                    && cancellation.attempt == attempt.generation
            }) else {
                return Ok(());
            };
            let applied = if let Some(authority) = authority {
                self.runtime
                    .resolve_nexus_worker_result(
                        authority,
                        tokeira_runtime::NexusWorkerResult::Cancel(
                            NexusCancellationAttemptOutcome::Succeeded,
                        ),
                    )
                    .await
            } else {
                self.runtime
                    .record_nexus_cancellation_attempt(
                        run_key,
                        operation_id,
                        scheduled_event_id,
                        cancellation.requested_event_id,
                        attempt.generation,
                        NexusCancellationAttemptOutcome::Succeeded,
                    )
                    .await
            }
            .map_err(EdgeError::from)?;
            if applied {
                self.notify_history_run_key(
                    run_key,
                    read_last_event_id(self.repo.as_ref(), run_key).await?,
                )
                .await;
            }
            return Ok(());
        }

        // Matching has already accepted this reply. If a callback
        // won, the worker still succeeds and there is nothing left to
        // resolve (service/matching/matching_engine.go:2803-2813 and
        // tests/nexus_workflow_test.go:1457-1474 @ v1.32.0).
        let pending = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
            LoadedRun::Existing(state) => state
                .pending_nexus_operations
                .get(&operation_id)
                .filter(|op| op.scheduled_event_id == scheduled_event_id)
                .map(|op| crate::translate::nexus::NexusOperationContext {
                    endpoint: op.endpoint.clone(),
                    service: op.service.clone(),
                    operation: op.operation.clone(),
                    scheduled_event_id,
                }),
            LoadedRun::Absent => None,
        };
        if authority.is_some() && pending.is_none() {
            return Ok(());
        }
        let op_ctx = pending.unwrap_or_default();
        // Matching acknowledges the delivery independently of the
        // caller. Frontend and client errors count as calls. Only
        // history conversion retries the same task without an attempt
        // (service/matching/matching_engine.go:2803-2813,
        // service/frontend/nexus_handler.go:510-526,560-564 and
        // components/nexusoperations/executors.go:561-576 @ v1.32.0).
        // A cancel acknowledgement on a start delivery also has
        // no start variant (service/frontend/nexus_handler.go:488-490,560-564 @ v1.32.0).
        let tags = crate::translate::nexus::nexus_completed_outbound_tags(&response);
        let converted = crate::translate::nexus::proto_response_to_resolution(response, &op_ctx)
            .and_then(|resolution| {
                resolution.ok_or(tokeira_runtime::NexusWorkerFailureError::EmptyOutcome)
            });
        let outcome = match &converted {
            Err(tokeira_runtime::NexusWorkerFailureError::Client(_)) => "unknown-error",
            Err(
                tokeira_runtime::NexusWorkerFailureError::Marshal
                | tokeira_runtime::NexusWorkerFailureError::EmptyOutcome,
            ) => "handler-error:INTERNAL",
            _ => tags
                .as_ref()
                .map_or("unknown-error", |tags| tags.outcome.as_str()),
        };
        tokeira_runtime::metrics::record_nexus_outbound_request(
            namespace,
            "StartOperation",
            tags.as_ref().map_or("worker", |tags| tags.failure_source),
            outcome,
        );
        let resolution = match converted {
            Ok(resolution) => resolution,
            Err(error) => {
                let failure = match error.attempt_failure(false) {
                    Ok(failure) => failure,
                    Err(error) => {
                        if let Some(delivery) = authority {
                            self.nexus_conversion_failed(delivery, run_key, &operation_id, error)
                                .await;
                        }
                        return Ok(());
                    }
                };
                let completed_at = self.clock().now();
                NexusResolution::AttemptFailed {
                    failure: tokeira_proto::conversions::common::failure_to_payload(&failure),
                    completed_at,
                    next_attempt_at: tokeira_runtime::nexus_backoff_at(
                        self.identities().as_ref(),
                        attempt.generation,
                        completed_at,
                    ),
                }
            }
        };

        let applied = if let Some(authority) = authority {
            self.runtime
                .resolve_nexus_worker_result(
                    authority,
                    tokeira_runtime::NexusWorkerResult::Start(resolution),
                )
                .await
        } else {
            self.runtime
                .resolve_nexus_operation(
                    run_key,
                    operation_id,
                    scheduled_event_id,
                    Some(attempt.generation),
                    resolution,
                )
                .await
        }
        .map_err(EdgeError::from)?;
        if applied {
            self.notify_history_run_key(
                run_key,
                read_last_event_id(self.repo.as_ref(), run_key).await?,
            )
            .await;
        }

        Ok(())
    }

    pub async fn respond_nexus_task_failed(
        &self,
        headers: &HeaderMap,
        mut req: crate::translate::nexus::RespondNexusTaskFailedRequest,
    ) -> EdgeResult<()> {
        let namespace_label = req.namespace.clone();
        let client_name = nexus_client_name(headers);
        self.observe_edge_call(
            headers,
            "respond_nexus_task_failed",
            Some(namespace_label.as_str()),
            None,
            async move {
                let (token, effective_namespace, provenance) = self
                    .admit_nexus_task_token(
                        headers,
                        &req.namespace,
                        &req.task_token,
                        Action::RespondNexusTaskFailed,
                        None,
                    )
                    .await?;
                req.namespace = effective_namespace;
                if req.error.is_none() && req.failure.is_none() {
                    return Err(EdgeError::BadRequest(
                        "request must contain error or failure".to_string(),
                    ));
                }
                if let Some(error) = req.error.as_ref()
                    && let Some(failure) = error.failure.as_ref()
                {
                    validate_nexus_failure_details(&failure.details)?;
                }
                if let Some(failure) = req.failure.as_ref()
                    && !crate::translate::nexus::failure_has_nexus_handler_info(failure)
                {
                    return Err(EdgeError::BadRequest(
                        "request Failure must contain error or failure with NexusHandlerFailureInfo"
                        .to_string(),
                    ));
                }
                crate::metrics::record_nexus_task_request(
                    &req.namespace,
                    "RespondNexusTaskFailed",
                    &client_name,
                    NEXUS_REPLY_IS_INTERNAL,
                );
                let correlation =
                    self.nexus_broker
                        .consume(&token.task_id)
                        .await
                        .ok_or_else(|| {
                            EdgeError::NotFound(
                                "Nexus task not found or already expired".to_string(),
                            )
                        })?;
                // The answer first, as in `respond_nexus_task_completed`.
                let applied = self
                    .apply_nexus_failed(&req.namespace, correlation, req.error, req.failure)
                    .await;
                self.delete_consumed_task_provenance(provenance, Action::RespondNexusTaskFailed)
                    .await;
                applied
            },
        )
        .await
    }

    // As for `apply_nexus_completed`. One of `error` and `failure` is there: the public
    // method and the call between nodes both refuse an answer without them.
    async fn apply_nexus_failed(
        &self,
        namespace: &str,
        correlation: NexusTaskCorrelation,
        error: Option<tokeira_proto::public::temporal::api::nexus::v1::HandlerError>,
        failure: Option<tokeira_proto::failure::Failure>,
    ) -> EdgeResult<()> {
        let retryable = failure
            .as_ref()
            .map(crate::translate::nexus::nexus_handler_failure_retryable)
            .or_else(|| {
                error
                    .as_ref()
                    .map(crate::translate::nexus::legacy_nexus_handler_error_retryable)
            })
            .unwrap_or(true);
        let route = match correlation {
            NexusTaskCorrelation::Http { waiter_id, .. } => {
                let _ = self.nexus_http_waiters.complete(
                    &waiter_id,
                    NexusHttpWorkerOutcome::Failed { error, failure },
                );
                return Ok(());
            }
            NexusTaskCorrelation::WorkerCompute {
                action_id,
                claim_epoch,
                ..
            } => {
                let _ = self.nexus_broker.complete_worker_compute(
                    action_id,
                    claim_epoch,
                    tokeira_runtime::WorkerComputeProviderCompletion::HandlerError { retryable },
                );
                return Ok(());
            }
            NexusTaskCorrelation::Workflow {
                run_key,
                operation_id,
                scheduled_event_id,
                task_kind,
                attempt,
                authority,
                ..
            } => (
                run_key,
                operation_id,
                scheduled_event_id,
                task_kind,
                attempt,
                authority,
            ),
        };
        let (run_key, operation_id, scheduled_event_id, task_kind, attempt, authority) = route;
        // Both wire formats name a handler failure. A retryable one
        // leaves the operation pending (service/frontend/nexus_handler.go:461-481,679-700
        // and components/nexusoperations/executors.go:543-576,861-895 @ v1.32.0).
        let mut outbound_tags =
            crate::translate::nexus::nexus_failed_outbound_tags(failure.as_ref(), error.as_ref());
        let converted = if let Some(failure) = failure {
            tokeira_runtime::validate_nexus_failure(&failure)
                .map(|()| failure)
                .map_err(tokeira_runtime::NexusWorkerFailureError::History)
        } else {
            crate::translate::nexus::legacy_handler_error_to_failure(
                error.expect("admission requires a failure or handler error"),
            )
        };
        // A malformed client response supersedes even a terminal
        // retry override on the discarded handler error
        // (common/nexus/nexusrpc/client.go:121-133 and
        // components/nexusoperations/executors.go:861-868 @ v1.32.0).
        let failure = match converted {
            Ok(failure) => failure,
            Err(error) => {
                let failure = match error.attempt_failure(true) {
                    Ok(failure) => failure,
                    Err(error) => {
                        if let Some(delivery) = authority {
                            // The handler returned a classified error before
                            // history rejected its body. The conversion retry
                            // cannot turn that call into a success
                            // (components/nexusoperations/executors.go:339-343,797-801 @ v1.32.0).
                            delivery.report_destination(retryable, self.clock().now());
                            self.nexus_conversion_failed(delivery, run_key, &operation_id, error)
                                .await;
                        }
                        return Ok(());
                    }
                };
                outbound_tags.outcome =
                    if crate::translate::nexus::failure_has_nexus_handler_info(&failure) {
                        "handler-error:INTERNAL"
                    } else {
                        "unknown-error"
                    }
                    .into();
                failure
            }
        };
        if task_kind == NexusWorkflowTaskKind::CancelOperation {
            let pending = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
                LoadedRun::Existing(state) => {
                    state.pending_nexus_operations.get(&operation_id).cloned()
                }
                LoadedRun::Absent => None,
            };
            let Some(pending) = pending else {
                return Ok(());
            };
            let Some(cancellation) = pending.cancellation.as_ref().filter(|cancellation| {
                Some(cancellation.requested_event_id) == attempt.requested_event_id
                    && cancellation.attempt == attempt.generation
            }) else {
                return Ok(());
            };
            let retryable = crate::translate::nexus::nexus_handler_failure_retryable(&failure);
            let outcome = tokeira_runtime::publisher::cancellation_failure_outcome(
                self.identities().as_ref(),
                &pending,
                failure,
                retryable,
                self.clock().now(),
            );
            tokeira_runtime::metrics::record_nexus_outbound_request(
                namespace,
                "CancelOperation",
                outbound_tags.failure_source,
                &outbound_tags.outcome,
            );
            let applied = if let Some(authority) = authority {
                self.runtime
                    .resolve_nexus_worker_result(
                        authority,
                        tokeira_runtime::NexusWorkerResult::Cancel(outcome),
                    )
                    .await
            } else {
                self.runtime
                    .record_nexus_cancellation_attempt(
                        run_key,
                        operation_id,
                        scheduled_event_id,
                        cancellation.requested_event_id,
                        attempt.generation,
                        outcome,
                    )
                    .await
            }
            .map_err(EdgeError::from)?;
            if applied {
                self.notify_history_run_key(
                    run_key,
                    read_last_event_id(self.repo.as_ref(), run_key).await?,
                )
                .await;
            }
            return Ok(());
        }
        let resolution = {
            let pending = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
                LoadedRun::Existing(state) => {
                    state.pending_nexus_operations.get(&operation_id).cloned()
                }
                LoadedRun::Absent => None,
            };
            if authority.is_some()
                && pending
                    .as_ref()
                    .is_none_or(|op| op.scheduled_event_id != scheduled_event_id)
            {
                return Ok(());
            }
            // The timer can beat a scheduled retry without turning a
            // retryable handler error into a terminal failure
            // (components/nexusoperations/statemachine.go:276-288 @ v1.32.0).
            let completed_at = self.clock().now();
            let next_attempt_at =
                crate::translate::nexus::nexus_handler_failure_retryable(&failure).then(|| {
                    tokeira_runtime::nexus_backoff_at(
                        self.identities().as_ref(),
                        attempt.generation,
                        completed_at,
                    )
                });
            match next_attempt_at {
                Some(next_attempt_at) => NexusResolution::AttemptFailed {
                    completed_at,
                    // Describe exposes the direct handler failure
                    // (components/nexusoperations/executors.go:565-576 @ v1.32.0).
                    failure: tokeira_proto::conversions::common::failure_to_payload(&failure),
                    next_attempt_at,
                },
                None => {
                    let (endpoint, service, operation) = pending
                        .map(|op| (op.endpoint, op.service, op.operation))
                        .unwrap_or_default();
                    crate::translate::nexus::wrap_handler_failure_as_resolution(
                        failure,
                        endpoint,
                        service,
                        operation,
                        scheduled_event_id,
                    )
                }
            }
        };
        tokeira_runtime::metrics::record_nexus_outbound_request(
            namespace,
            outbound_tags.method,
            outbound_tags.failure_source,
            &outbound_tags.outcome,
        );

        let applied = if let Some(authority) = authority {
            self.runtime
                .resolve_nexus_worker_result(
                    authority,
                    tokeira_runtime::NexusWorkerResult::Start(resolution),
                )
                .await
        } else {
            self.runtime
                .resolve_nexus_operation(
                    run_key,
                    operation_id,
                    scheduled_event_id,
                    Some(attempt.generation),
                    resolution,
                )
                .await
        }
        .map_err(EdgeError::from)?;
        if applied {
            self.notify_history_run_key(
                run_key,
                read_last_event_id(self.repo.as_ref(), run_key).await?,
            )
            .await;
        }

        Ok(())
    }

    /// Create one namespace workflow rule after authorization.
    pub async fn create_workflow_rule(
        &self,
        headers: &HeaderMap,
        namespace: String,
        spec: WorkflowRuleSpec,
        identity: String,
        description: String,
    ) -> EdgeResult<WorkflowRule> {
        self.observe_namespace_call(headers, &namespace, Action::CreateWorkflowRule, |ctx| {
            self.create_workflow_rule_admitted(ctx, spec, identity, description)
        })
        .await
    }

    pub(crate) async fn create_workflow_rule_admitted(
        &self,
        ctx: EdgeContext,
        spec: WorkflowRuleSpec,
        identity: String,
        description: String,
    ) -> EdgeResult<WorkflowRule> {
        self.workflow_rules
            .create(
                ctx.namespace_id()?,
                spec,
                identity,
                description,
                self.clock().now(),
            )
            .await
            .map_err(workflow_rule_error_to_edge)
    }

    /// Read one namespace workflow rule after authorization.
    pub async fn describe_workflow_rule(
        &self,
        headers: &HeaderMap,
        namespace: String,
        rule_id: String,
    ) -> EdgeResult<WorkflowRule> {
        self.observe_namespace_call(headers, &namespace, Action::DescribeWorkflowRule, |ctx| {
            self.describe_workflow_rule_admitted(ctx, rule_id)
        })
        .await
    }

    pub(crate) async fn describe_workflow_rule_admitted(
        &self,
        ctx: EdgeContext,
        rule_id: String,
    ) -> EdgeResult<WorkflowRule> {
        self.workflow_rules
            .describe(ctx.namespace_id()?, &rule_id)
            .await
            .map_err(workflow_rule_error_to_edge)
    }

    /// Delete one namespace workflow rule after authorization.
    pub async fn delete_workflow_rule(
        &self,
        headers: &HeaderMap,
        namespace: String,
        rule_id: String,
    ) -> EdgeResult<()> {
        self.observe_namespace_call(headers, &namespace, Action::DeleteWorkflowRule, |ctx| {
            self.delete_workflow_rule_admitted(ctx, rule_id)
        })
        .await
    }

    pub(crate) async fn delete_workflow_rule_admitted(
        &self,
        ctx: EdgeContext,
        rule_id: String,
    ) -> EdgeResult<()> {
        self.workflow_rules
            .delete(ctx.namespace_id()?, &rule_id)
            .await
            .map_err(workflow_rule_error_to_edge)
    }

    /// List active namespace workflow rules after authorization.
    pub async fn list_workflow_rules(
        &self,
        headers: &HeaderMap,
        namespace: String,
    ) -> EdgeResult<Vec<WorkflowRule>> {
        self.observe_namespace_call(headers, &namespace, Action::ListWorkflowRules, |ctx| {
            self.list_workflow_rules_admitted(ctx)
        })
        .await
    }

    pub(crate) async fn list_workflow_rules_admitted(
        &self,
        ctx: EdgeContext,
    ) -> EdgeResult<Vec<WorkflowRule>> {
        self.workflow_rules
            .list(ctx.namespace_id()?)
            .await
            .map_err(workflow_rule_error_to_edge)
    }

    /// Start the batch that `start_request`, the call as it arrived, translates to.
    /// `ctx` is the admission from before the translation, so policy can't change
    /// between the checks and the write.
    pub(crate) async fn start_batch_operation_admitted(
        &self,
        headers: &HeaderMap,
        start_request: Vec<u8>,
        request: crate::translate::batch::StartBatchOperationRequest,
        ctx: EdgeContext,
    ) -> EdgeResult<()> {
        let namespace_label = request.namespace.clone();
        let namespace = request.namespace.clone();
        self.observe_edge_call(
            headers,
            "start_batch_operation",
            Some(namespace_label.as_str()),
            None,
            async move {
                // The job ID is a workflow ID in v1.32.0, and history refuses a longer
                // one (service/history/api/create_workflow_util.go,
                // common/dynamicconfig/constants.go:494-496 @ v1.32.0).
                if request.job_id.0.len() > MAX_ID_LENGTH_LIMIT {
                    return Err(EdgeError::BadRequest(
                        "WorkflowId exceeds length limit.".to_owned(),
                    ));
                }
                crate::text_admission::check_text("JobId", &request.job_id.0)
                    .map_err(EdgeError::BadRequest)?;
                let identity = if request.operation_params.identity().trim().is_empty() {
                    ctx.claims
                        .as_ref()
                        .map(|claims| claims.subject.clone())
                        // The permissive adapter intentionally has no claims,
                        // but pre-auth Tokeira recorded its synthetic `root`
                        // principal as the batch identity. Preserve that
                        // stock-default wire behavior without manufacturing a
                        // durable attribution principal.
                        .unwrap_or_else(|| "root".to_owned())
                } else {
                    request.operation_params.identity().to_owned()
                };
                let principal = ctx.event_principal();
                let batch = LoadedBatch::new(request, identity.clone(), principal.as_ref());
                let new = NewBatchOperation {
                    key: BatchOperationKey {
                        namespace_id: ctx.namespace_id()?,
                        job_id: batch.request.job_id.0.clone(),
                    },
                    owner: self.batches.node().to_owned(),
                    request: StoredBatchRequest {
                        start_request,
                        identity,
                        principal,
                    },
                    record: BatchOperationRecord {
                        incarnation: self.identities().next_uuid(),
                        operation_type: batch.request.operation_type,
                        state: BatchOperationState::Running,
                        start_time: self.clock().now(),
                        close_time: None,
                        // A query's targets are counted once the batch runs.
                        total: batch
                            .request
                            .executions
                            .as_ref()
                            .map(|targets| targets.len() as u64),
                        completed: 0,
                        failed: 0,
                        cursor: BatchCursor::default(),
                        stop: None,
                    },
                };
                let started = self
                    .batches
                    .start(self, &new, batch)
                    .await
                    .map_err(store_error)?;
                if started {
                    Ok(())
                } else {
                    Err(EdgeError::BatchOperationAlreadyExists {
                        namespace,
                        job_id: new.key.job_id,
                    })
                }
            },
        )
        .await
    }

    /// Stop a running batch, whichever node works it.
    pub async fn stop_batch_operation(
        &self,
        headers: &HeaderMap,
        req: crate::translate::batch::StopBatchOperationRequest,
    ) -> EdgeResult<()> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "stop_batch_operation",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::StopBatchOperation,
                        false,
                    )
                    .await?;
                let key = BatchOperationKey {
                    namespace_id: ctx.namespace_id()?,
                    job_id: req.job_id.0,
                };
                let stop = BatchStop {
                    reason: req.reason,
                    identity: req.identity,
                };
                let stopped = self.batches.stop(&key, &stop, self.clock().now()).await?;
                match stopped {
                    BatchStopOutcome::Stopped => Ok(()),
                    // v1.32.0 stops a batch by terminating its workflow
                    // (service/frontend/workflow_handler.go:6061-6076;
                    // service/history/consts/const.go:50-51 @ v1.32.0).
                    BatchStopOutcome::Finished => Err(EdgeError::NotFound(
                        "workflow execution already completed".to_owned(),
                    )),
                    BatchStopOutcome::NotFound => Err(EdgeError::BatchOperationNotFound {
                        namespace: req.namespace,
                        job_id: key.job_id,
                    }),
                }
            },
        )
        .await
    }

    /// Describe a batch, whichever node works it.
    pub async fn describe_batch_operation(
        &self,
        headers: &HeaderMap,
        req: crate::translate::batch::DescribeBatchOperationRequest,
    ) -> EdgeResult<tokeira_runtime::BatchOperationSnapshot> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "describe_batch_operation",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::DescribeBatchOperation,
                        false,
                    )
                    .await?;
                let key = BatchOperationKey {
                    namespace_id: ctx.namespace_id()?,
                    job_id: req.job_id.0,
                };
                self.batches
                    .describe(&key)
                    .await?
                    .ok_or(EdgeError::BatchOperationNotFound {
                        namespace: req.namespace,
                        job_id: key.job_id,
                    })
            },
        )
        .await
    }

    /// List a namespace's batches, whichever nodes work them.
    pub async fn list_batch_operations(
        &self,
        headers: &HeaderMap,
        req: crate::translate::batch::ListBatchOperationsRequest,
    ) -> EdgeResult<(Vec<tokeira_runtime::BatchOperationInfo>, Option<Vec<u8>>)> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "list_batch_operations",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::ListBatchOperations,
                        false,
                    )
                    .await?;
                self.batches
                    .list(ctx.namespace_id()?, req.page_size, &req.next_page_token)
                    .await
            },
        )
        .await
    }

    /// How long the namespace keeps what has closed. `None` once the namespace itself
    /// is gone.
    pub(crate) async fn batch_retention(
        &self,
        namespace_id: tokeira_types::NamespaceId,
    ) -> Result<Option<time::Duration>> {
        let namespace = self
            .namespaces
            .load_by_id(&namespace_id.0.to_string())
            .await?;
        Ok(namespace.map(|namespace| namespace.retention))
    }

    /// Which node owns the workflow of a batch's target now.
    pub(crate) async fn route_batch_target(
        &self,
        ctx: &BatchDispatchContext,
        target: &tokeira_runtime::WorkflowExecutionRef,
    ) -> EdgeResult<RouteTarget> {
        self.router
            .route_workflow(ctx.namespace_id, &target.workflow_id)
            .await
    }

    /// Count the targets a batch's query finds.
    pub(crate) async fn count_workflows_batch_internal(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        query: Option<String>,
    ) -> EdgeResult<u64> {
        let counted = self
            .visibility
            .count_workflows(CountWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query,
            })
            .await
            .map_err(EdgeError::from)?;
        Ok(u64::try_from(counted.total_count).unwrap_or_default())
    }

    /// Read one page of the targets a batch's query finds, and the token of the next.
    pub(crate) async fn list_workflows_batch_internal(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        query: Option<String>,
        page_token: &[u8],
        page_size: usize,
    ) -> EdgeResult<(Vec<tokeira_runtime::WorkflowExecutionRef>, Option<Vec<u8>>)> {
        let next_page_token = String::from_utf8(page_token.to_vec())
            .map_err(|_| EdgeError::BadRequest("a batch's page token is not text".to_owned()))?;
        let page = self
            .visibility
            .list_workflows(ListWorkflowExecutionsRequest {
                namespace: namespace_id.0.to_string(),
                query,
                page_size,
                next_page_token: Some(next_page_token).filter(|token| !token.is_empty()),
            })
            .await
            .map_err(EdgeError::from)?;
        let targets = page
            .executions
            .into_iter()
            .map(|execution| tokeira_runtime::WorkflowExecutionRef {
                workflow_id: execution.workflow_id,
                run_id: Some(execution.run_id.0.to_string()),
            })
            .collect();
        let next = page.next_page_token.filter(|token| !token.is_empty());
        Ok((targets, next.map(String::into_bytes)))
    }

    pub(crate) async fn terminate_workflow_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        details: Option<Payloads>,
        identity: String,
        reason: String,
    ) -> EdgeResult<()> {
        let now = self.clock().now();
        let request = TerminateRequest {
            first_execution_run_id: None,
            // The batch's own reason, as v1.32.0 passes
            // `batchOperation.Request.Reason` to each termination
            // (service/worker/batcher/activities.go:680-684 @ v1.32.0).
            reason,
            details,
            identity,
            links: Vec::new(),
            request: ctx.request(now),
            now,
        };
        let (run_key, outcome) = self
            .with_batch_run(ctx, workflow_ref, |target| {
                let call = self.runtime.terminate_workflow(target.key, request.clone());
                async move { Ok(call.await?) }
            })
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(())
    }

    pub(crate) async fn cancel_workflow_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
    ) -> EdgeResult<()> {
        let now = self.clock().now();
        let request = CancelRequest {
            first_execution_run_id: None,
            // v1.32.0's batch cancel goes through the SDK's
            // `CancelWorkflow`, whose request carries no reason
            // (service/worker/batcher/activities.go:687 @ v1.32.0;
            // internal/internal_workflow_client.go:2568-2582 at sdk
            // v1.44.0), so the cancel-requested event has none either.
            reason: String::new(),
            external_initiator: None,
            external_initiated_event_id: 0,
            links: Vec::new(),
            request: ctx.request(now),
            now,
        };
        let (run_key, outcome) = self
            .with_batch_run(ctx, workflow_ref, |target| {
                let call = self.runtime.cancel_workflow(target.key, request.clone());
                async move {
                    let outcome = call.await?;
                    if !outcome.execution_status.is_open() {
                        target.confirm_closed().await?;
                    }
                    Ok(outcome)
                }
            })
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(())
    }

    pub(crate) async fn signal_workflow_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        signal_name: String,
        input: Payloads,
    ) -> EdgeResult<()> {
        let now = self.clock().now();
        let request = SignalRequest {
            signal_name,
            input,
            header: None,
            links: Vec::new(),
            request: ctx.request(now),
            now,
        };
        let (run_key, outcome) = self
            .with_batch_run(ctx, workflow_ref, |target| {
                let call = self.runtime.signal_workflow(target.key, request.clone());
                async move {
                    let outcome = call.await?;
                    // Only a duplicate names no run. It succeeds on a closed run too
                    // (service/history/api/signalworkflow/api.go:42-57 @ v1.32.0).
                    if outcome.run_id.is_none() && target.current {
                        target.load().await?;
                    }
                    Ok(outcome)
                }
            })
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(())
    }

    pub(crate) async fn delete_workflow_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        _identity: String,
    ) -> EdgeResult<()> {
        let now = self.clock().now();
        let request = DeleteWorkflowRequest {
            request: ctx.request(now),
            now,
            // A batch purges each run before it deletes the next, so
            // the work it leaves queued stays bounded.
            purge_inline: true,
        };
        let (_, deletion) = self
            .with_batch_run(ctx, workflow_ref, |target| target.delete(request.clone()))
            .await?;
        self.visibility
            .apply_deletion(deletion.tombstone)
            .await
            .map_err(EdgeError::from)
    }

    /// Reset `target` at `fork_event_id`. `request` gives the reset once it has passed every
    /// check. A client's reset and a batch's both come here, so both refuse and apply the
    /// same `updates` of the new run's options (`service/history/api/resetworkflow/api.go:79-84`,
    /// `service/worker/batcher/activities.go:739-750 @ v1.32.0`).
    async fn reset_run(
        &self,
        target: RunTarget<'_>,
        fork_event_id: i64,
        updates: &[tokeira_runtime::PostResetUpdate],
        request: impl FnOnce() -> ResetRequest + Send,
    ) -> Result<ResetWorkflowResult, AttemptError> {
        let base = target.load().await?;
        let history = self.repo.read_history_to_end(target.key, 0).await?;
        validate_reset_target(&history, fork_event_id)?;
        let mut pinned_versions = Vec::new();
        for update in updates {
            let pinned = self
                .validate_pinned_override(
                    base.namespace_id,
                    &base.task_queue.0,
                    update.requested_override.as_ref(),
                    update.checks_membership,
                )
                .await?;
            pinned_versions.extend(pinned);
        }
        let mut request = request();
        request.post_reset_options = updates
            .iter()
            .map(|update| update.options.clone())
            .collect();
        // With a run ID, the runtime reads the current pointer when it admits the reset.
        request.expected_current_run_key = target.current.then_some(target.key);
        let execution = ExecutionRef {
            namespace_id: base.namespace_id,
            workflow_id: base.workflow_id,
            run_id: Some(base.run_id),
        };
        let result = match self.runtime.reset_workflow(execution, request).await {
            Ok(result) => result,
            Err(error) => return Err(target.reset_error(error).await),
        };
        for pinned in pinned_versions {
            self.reactivate_pinned_override(base.namespace_id, Some(pinned));
        }
        Ok(result)
    }

    pub(crate) async fn reset_workflow_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        item: BatchResetItem<'_>,
    ) -> EdgeResult<()> {
        let item = &item;
        let (_, result) = self
            .with_batch_run(ctx, workflow_ref, |target| {
                self.reset_run(target, item.fork_event_id, item.post_reset_updates, || {
                    let now = self.clock().now();
                    ResetRequest {
                        fork_event_id: item.fork_event_id,
                        new_run_id: RunId(self.identities().next_uuid()),
                        reapply_exclude_signal: item.reapply_exclusions.signal,
                        reapply_exclude_update: item.reapply_exclusions.update,
                        reapply_exclude_nexus: item.reapply_exclusions.nexus,
                        reapply_exclude_all: item.reapply_exclusions.all,
                        post_reset_options: Vec::new(),
                        expected_current_run_key: None,
                        reason: item.reason.clone(),
                        request: ctx.request(now),
                        now,
                    }
                })
            })
            .await?;
        self.notify_history_run_key(result.successor_run_key, 0)
            .await;
        Ok(())
    }

    /// Batch resets resolve and fence each run independently, as direct resets do.
    pub(crate) async fn reset_activity_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        request: tokeira_runtime::ResetActivitiesRequest,
    ) -> EdgeResult<()> {
        validate_activity_jitter(request.jitter)?;
        let (run_key, outcome) = self
            .with_batch_run(ctx, workflow_ref, |target| {
                let call = self.runtime.reset_activities(target.key, request.clone());
                async move { Ok(call.await?) }
            })
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(())
    }

    pub(crate) async fn unpause_activity_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        target: tokeira_kernel::ActivityControlTarget,
        reset_attempts: bool,
        reset_heartbeat: bool,
        jitter: Option<time::Duration>,
    ) -> EdgeResult<()> {
        validate_activity_jitter(jitter)?;
        let now = self.clock().now();
        let request = tokeira_runtime::UnpauseActivitiesRequest {
            target,
            reset_attempts,
            reset_heartbeat,
            jitter,
            request: ctx.request(now),
            now,
        };
        let (run_key, outcome) = self
            .with_batch_run(ctx, workflow_ref, |target| {
                let call = self.runtime.unpause_activities(target.key, request.clone());
                async move { Ok(call.await?) }
            })
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(())
    }

    pub(crate) async fn update_workflow_execution_options_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        versioning_override: tokeira_kernel::VersioningOverrideChange,
        priority: FieldChange<tokeira_kernel::PriorityPatch>,
        faults: &tokeira_runtime::BatchOptionsFaults,
    ) -> EdgeResult<()> {
        // Each batch item receives the direct RPC's request checks before
        // lookup and run-dependent checks before the merge
        // (service/worker/batcher/activities.go:780-791 and
        // service/history/api/updateworkflowoptions/api.go:55-94 @ v1.32.0).
        if let Some(fault) = faults.request.clone() {
            return Err(EdgeError::BadRequest(fault));
        }
        if faults.is_empty()
            && matches!(
                &versioning_override,
                tokeira_kernel::VersioningOverrideChange::Unchanged
            )
            && matches!(priority, FieldChange::Unchanged)
        {
            return Ok(());
        }
        let change = (&versioning_override, &priority);
        let (run_key, outcome) = self
            .with_batch_run(ctx, workflow_ref, |target| async move {
                let state = target.load().await?;
                if !state.is_open() {
                    let closed = "workflow execution already completed";
                    return Err(EdgeError::NotFound(closed.to_owned()).into());
                }
                if let Some(fault) = faults.versioning_override.clone() {
                    return Err(EdgeError::BadRequest(fault).into());
                }
                let queue = &state.task_queue.0;
                let reactivation = if let Some(version) = &faults.membership {
                    self.validate_version_membership(state.namespace_id, queue, version)
                        .await?
                } else {
                    VersionReactivation::Unchecked
                };
                let merge_fault = faults.merge.as_deref();
                let implied_pin = options_pin_check(faults.implied_pinned, merge_fault)?;
                let (versioning_override, priority) = change;
                let outcome = self
                    .runtime
                    .update_workflow_execution_options(
                        target.key,
                        versioning_override.clone(),
                        priority.clone(),
                        ctx.request(self.clock().now()),
                        implied_pin,
                        reactivation,
                    )
                    .await?;
                Ok(outcome)
            })
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(())
    }

    pub(crate) async fn update_activity_options_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        patch: BatchActivityOptionsPatch,
    ) -> EdgeResult<()> {
        let now = self.clock().now();
        let request = UpdateActivitiesOptionsRequest {
            target: patch.target,
            task_queue: patch.task_queue,
            schedule_to_close_timeout: patch.schedule_to_close_timeout,
            schedule_to_start_timeout: patch.schedule_to_start_timeout,
            start_to_close_timeout: patch.start_to_close_timeout,
            heartbeat_timeout: patch.heartbeat_timeout,
            retry_policy: patch.retry_policy,
            priority: patch.priority,
            restore_original_options: patch.restore_original_options,
            request: ctx.request(now),
            now,
        };
        let (run_key, (outcome, _)) = self
            .with_batch_run(ctx, workflow_ref, |target| {
                let call = self
                    .runtime
                    .update_activity_options(target.key, request.clone());
                async move { Ok(call.await?) }
            })
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(())
    }

    /// The event a batch's reset forks at, and what it resets. For a build ID that is the run
    /// in which the build began, and otherwise what the batch listed. The reset then looks
    /// for the current run again, and checks the event there
    /// (`service/worker/batcher/activities.go:718-750, 1171-1183 @ v1.32.0`).
    pub(crate) async fn resolve_reset_target_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_ref: &tokeira_runtime::WorkflowExecutionRef,
        point: &BatchResetTarget,
    ) -> EdgeResult<(i64, tokeira_runtime::WorkflowExecutionRef)> {
        let mut base = workflow_ref.clone();
        let (run_key, state) = self
            .with_batch_run(ctx, workflow_ref, RunTarget::load)
            .await?;
        if let BatchResetTarget::BuildId {
            build_id,
            current_run_only,
        } = point
        {
            let now = self.clock().now();
            let event_id = resolve_build_id_reset_point(&state.auto_reset_points, build_id, now)?;
            let run_id = Some(state.run_id.0.to_string());
            if *current_run_only && base.run_id != run_id {
                return Err(EdgeError::BadRequest(format!(
                    "Reset point for {build_id} points to previous run and CurrentRunOnly is set"
                )));
            }
            base.run_id = run_id;
            return Ok((event_id, base));
        }
        let history = self
            .repo
            .read_history_to_end(run_key, 0)
            .await
            .map_err(EdgeError::from)?;
        Ok((resolve_reset_target_from_history(&history, point)?, base))
    }

    /// The run that a batch resets to `build_id` for a target that names none.
    ///
    /// The node that works the batch asks, and the run may be another node's, so the
    /// answer comes from the store. The owner checks the reset point again when it resets.
    pub(crate) async fn find_reset_run_batch_internal(
        &self,
        ctx: &BatchDispatchContext,
        workflow_id: &str,
        build_id: &str,
    ) -> EdgeResult<RunId> {
        let namespace = (ctx.namespace_id, ctx.namespace_name.as_str());
        let (_, state) = self
            .with_run_in(namespace, workflow_id, None, RunTarget::load)
            .await?;
        let now = self.clock().now();
        resolve_build_id_reset_point(&state.auto_reset_points, build_id, now)?;
        Ok(state.run_id)
    }

    pub(crate) fn request_schedule_refresh(&self, snapshot: &tokeira_runtime::ScheduleEntry) {
        self.runtime
            .request_schedule_refresh(&self.schedule_store, snapshot);
    }

    pub(crate) async fn create_schedule(
        &self,
        entry: tokeira_runtime::ScheduleEntry,
        patch: Option<SchedulePatch>,
        request_id: &str,
    ) -> Result<Vec<u8>, tokeira_runtime::ScheduleError> {
        self.runtime
            .create_schedule(&self.schedule_store, entry, patch, request_id)
            .await
    }

    pub(crate) async fn submit_schedule_change(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        schedule_id: &tokeira_runtime::ScheduleId,
        change: tokeira_runtime::ScheduleChange,
        request_id: &str,
    ) -> Result<(), tokeira_runtime::ScheduleError> {
        self.runtime
            .submit_schedule_change(
                &self.schedule_store,
                namespace_id,
                schedule_id,
                change,
                request_id,
            )
            .await
    }

    /// Acknowledge the accepted patch independently of any workflow starts
    /// (service/frontend/workflow_handler.go:4863-4878 @ v1.32.0).
    pub async fn apply_schedule_patch(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        schedule_id: &tokeira_runtime::ScheduleId,
        patch: SchedulePatch,
        request_id: &str,
    ) -> Result<(), tokeira_runtime::ScheduleError> {
        self.submit_schedule_change(
            namespace_id,
            schedule_id,
            tokeira_runtime::ScheduleChange::Patch(patch),
            request_id,
        )
        .await
    }

    /// Return the validated predicate for list and count. An empty query
    /// includes every schedule in the namespace.
    ///
    /// v1.32.0 validates a schedule query against the namespace's registered
    /// search attributes (`service/frontend/workflow_handler.go:5138-5190`,
    /// `service/worker/scheduler/query.go:70-110 @ v1.32.0`). A custom
    /// attribute takes precedence over both the CHASM scheduler fields and
    /// the ID and pause aliases (common/persistence/visibility/store/query/resolve.go:52-78 @ v1.32.0).
    /// The registry is read through the same
    /// [`VisibilityApi::search_attribute_types`] seam that admits search
    /// attributes on writes, one async read per distinct candidate, including
    /// at most six for those schedule fields before the store scan. A deployment
    /// without a registry still checks syntax and reserved names.
    pub async fn check_schedule_query(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        query: &str,
    ) -> Result<Option<tokeira_projection::ScheduleFilter>, EdgeError> {
        if query.trim().is_empty() {
            return Ok(None);
        }
        let query = tokeira_projection::filter::ScheduleQuery::parse(query)
            .map_err(|error| EdgeError::BadRequest(error.to_string()))?;
        let mut custom = HashMap::new();
        for candidate in query.custom_candidates() {
            if custom.contains_key(candidate) {
                continue;
            }
            if candidate.contains('\0') {
                // No registered alias can contain NUL. Let the schedule
                // converter render its usual unknown-field error.
                continue;
            }
            match self
                .visibility
                .search_attribute_types(namespace_id, &[candidate.to_owned()])
                .await
                .map_err(EdgeError::from)?
            {
                tokeira_projection::SearchAttributeLookup::Registered(types) => {
                    custom.insert(candidate, types.first().copied());
                }
                tokeira_projection::SearchAttributeLookup::Unknown(_) => {
                    custom.insert(candidate, None);
                }
                tokeira_projection::SearchAttributeLookup::Unavailable => {
                    return query
                        .without_registry()
                        .map(Some)
                        .map_err(|error| EdgeError::BadRequest(error.to_string()));
                }
            }
        }
        query
            .check(|name| custom.get(name).copied().flatten())
            .map(Some)
            .map_err(|error| EdgeError::BadRequest(error.to_string()))
    }

    /// An authored clear has no stored value from which to infer a type, and
    /// a value that is kept as it was sent may have come without one.
    /// DescribeSchedule fills in missing types on the response only, using
    /// the current definitions and preserving any type the caller supplied
    /// (service/frontend/workflow_handler.go:4510-4514,4573-4586,4612-4617
    /// and common/searchattribute/search_attirbute.go:31-43 @ v1.32.0).
    pub(crate) async fn annotate_schedule_action_attributes(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        attributes: &mut tokeira_proto::common::SearchAttributes,
    ) -> EdgeResult<()> {
        let registered = if attributes.indexed_fields.iter().any(|(name, value)| {
            !value.metadata.contains_key("type") && standard_attribute(name).is_none()
        }) {
            self.visibility
                .registered_search_attributes(namespace_id)
                .await?
        } else {
            None
        };
        for (name, value) in &mut attributes.indexed_fields {
            if value.metadata.contains_key("type") {
                continue;
            }
            let kind = standard_attribute(name)
                .map(|attribute| attribute.attr_type)
                .or_else(|| registered.as_ref()?.get(name).copied());
            if let Some(kind) = kind {
                value
                    .metadata
                    .insert("type".into(), type_name(kind).as_bytes().to_vec());
            }
        }
        Ok(())
    }

    /// The schedule's tracked workflows that are still running, as describe
    /// reports them.
    ///
    /// Without a waiting start the scheduler can retain a closed chain.
    /// Describe checks the current run and its first run ID, omitting
    /// missing chains and retaining unreadable ones. The handler requests
    /// a refresh only after preparing the response successfully
    /// (service/frontend/workflow_handler.go:4516-4550 @ v1.32.0).
    pub async fn schedule_running_workflows(
        &self,
        namespace: &str,
        workflows: &[WorkflowExecution],
    ) -> Vec<WorkflowExecution> {
        let mut running = Vec::with_capacity(workflows.len());
        for workflow in workflows {
            let latest = self
                .resolver
                .describe_execution(namespace, &workflow.workflow_id.0, None)
                .await;
            let latest = latest
                .map(|found| found.map(|run| (run.status, run.run_id, run.first_run_id)))
                .ok();
            if schedule_run_still_running(latest, workflow.run_id) {
                running.push(workflow.clone());
            }
        }
        running
    }

    pub fn broker(&self) -> InMemoryBroker {
        self.broker.clone()
    }

    /// The task-poll gate, for a handler that builds a poll's deadline before it calls
    /// into this service and so draws that poll's jitter itself.
    pub(crate) fn long_polls(&self) -> &LongPollGate {
        &self.long_polls
    }

    /// Unload a stopping worker's sticky queue in the runtime
    /// ([`WorkflowRuntimeApi::unload_sticky_task_queue`]).
    pub(crate) async fn unload_sticky_task_queue(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        sticky_task_queue: tokeira_types::TaskQueueName,
    ) {
        self.runtime
            .unload_sticky_task_queue(namespace_id, sticky_task_queue)
            .await;
    }

    /// Cancel and suppress a worker's task-queue polls when the release-pinned
    /// shutdown policy is enabled, and eagerly remove its Describe poller row.
    pub async fn cancel_outstanding_worker_polls(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        task_queue: tokeira_types::TaskQueueName,
        worker: tokeira_types::WorkerIdentity,
        task_classes: &[tokeira_types::WorkerTaskClass],
    ) -> bool {
        let applied = self
            .runtime
            .cancel_outstanding_worker_polls(
                namespace_id,
                task_queue.clone(),
                worker.clone(),
                task_classes,
            )
            .await;
        if applied {
            self.poller_registry
                .remove_worker(namespace_id, &task_queue, &worker);
            self.worker_registry
                .remove_worker(namespace_id, &task_queue, &worker);
        }
        applied
    }

    pub fn new_with_buffered_queries_and_history_wait_registry(
        runtime: Arc<dyn WorkflowRuntimeApi>,
        resolver: Arc<dyn ExecutionResolver>,
        visibility: Arc<dyn VisibilityApi>,
        repo: Arc<dyn RunRepository>,
        operator_api: Arc<dyn OperatorApi>,
        namespaces: Arc<dyn NamespaceCache>,
        interceptors: Arc<EdgeInterceptors>,
        poller_registry: PollerRegistry,
        pending_queries: PendingQueryStore,
        buffered_queries: BufferedQueryRegistry,
        broker: InMemoryBroker,
        long_polls: LongPollGate,
        router: Arc<dyn EdgeRouter>,
        history_waiters: HistoryWaitRegistry,
    ) -> Self {
        Self::new_with_stores_and_buffered_queries_and_history_wait_registry(
            runtime,
            resolver,
            visibility,
            repo,
            operator_api,
            namespaces,
            interceptors,
            poller_registry,
            pending_queries,
            buffered_queries,
            broker,
            NexusTaskBroker::default(),
            long_polls,
            router,
            history_waiters,
            WorkerRegistry::default(),
            Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
            Arc::new(ScheduleStore::default()),
            Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
            Arc::new(BatchHost::default()),
        )
    }

    async fn build_direct_query_poll_response(
        &self,
        query: tokeira_runtime::QueryTask,
        worker: &WorkerIdentity,
    ) -> EdgeResult<
        Option<(
            PollWorkflowTaskQueueResponse,
            tokeira_types::WorkerTaskOrigin,
            OffsetDateTime,
        )>,
    > {
        let origin = query.origin.clone();
        let deadline = query.deadline;
        // Matching returns an empty poll and reports a failed read to
        // the query itself (service/matching/matching_engine.go:734-755,
        // 1150-1156 @ v1.32.0). Classify before the edge masks damaged
        // data as UNAVAILABLE. An outage or lag can still clear on retry.
        let state = match self.repo.load_run(query.run_key).await {
            Ok(LoadedRun::Existing(state)) => state,
            Ok(LoadedRun::Absent) => {
                if let Some(claim) = query.claim {
                    let error = unknown_run(&claim.workflow_id.0, claim.run_id);
                    claim.failed(tonic::Status::from(error).into());
                }
                return Ok(None);
            }
            Err(error) if tokeira_storage::codec::is_undecodable(&error) => {
                if let Some(claim) = query.claim {
                    claim.failed(error);
                }
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        // Admission and claim can observe different snapshots. Dropping
        // the sender here makes the owner retry even for a local claim.
        // A normal poll also checks the independently read history below.
        if state.namespace_id != query.queue.namespace_id
            || state.last_event_id < query.required_barrier
        {
            return Err(EdgeError::ServiceUnavailable(
                "query state has not reached its barrier".into(),
            ));
        }
        // A cache can be cleared between enqueue and claim. Only the
        // current sticky name can skip replay. The run supplies the type in
        // both cases (service/matching/matching_engine.go:734-761,866-887 @ v1.32.0).
        let sticky_delivery = query.sticky_preferred.as_ref() == Some(worker)
            && state
                .sticky
                .as_ref()
                .is_some_and(|cache| Some(&cache.sticky_queue) == query.sticky_queue.as_ref());
        let (history, history_principals) = if sticky_delivery {
            (Vec::new(), Vec::new())
        } else {
            let attributed = match self
                .repo
                .read_attributed_history_to_end(query.run_key, 0)
                .await
            {
                Ok(history) => history,
                Err(error) if tokeira_storage::codec::is_undecodable(&error) => {
                    if let Some(claim) = query.claim {
                        claim.failed(error);
                    }
                    return Ok(None);
                }
                Err(error) => return Err(error.into()),
            };
            if attributed
                .last()
                .is_none_or(|row| row.event.event_id < query.required_barrier)
            {
                return Err(EdgeError::ServiceUnavailable(
                    "query history has not reached its barrier".into(),
                ));
            }
            attributed
                .into_iter()
                .map(|attributed| (attributed.event, attributed.principal))
                .unzip()
        };

        // Temporal returns direct queries as workflow-poll tasks with
        // `started_event_id = 0` and a query task token, because no history
        // event is authored for the read-only query
        // (`proto/upstream/temporal/api/workflowservice/v1/request_response.proto`,
        // `service/matching/matching_engine.go:734-761,866-887 @ v1.32.0`). The token is
        // opaque to the SDK; the edge keys it to the parked caller in
        // `PendingQueryStore` and resolves it via `RespondQueryTaskCompleted`.
        let task_token = format!(
            "query-task:{}:{}:{}",
            query.queue.namespace_id.0,
            query
                .sticky_queue
                .as_ref()
                .unwrap_or(&query.queue.task_queue)
                .0,
            self.identities().next_uuid()
        )
        .into_bytes();
        self.pending_queries
            .insert(&task_token, LEGACY_QUERY_ID.to_string(), query.response_tx)
            .await;

        if let Some(claim) = query.claim {
            claim.accepted(self.pending_queries.waiting_caller());
        }

        Ok(Some((
            PollWorkflowTaskQueueResponse {
                task_token,
                started_event_id: 0,
                previous_started_event_id: state.previous_started_event_id,
                attempt: 1,
                scheduled_time: None,
                started_time: None,
                payload: crate::translate::WorkflowTaskPayloadDto {
                    query_workflow_type: Some(state.workflow_type.0.clone()),
                    workflow_id: state.workflow_id.0,
                    run_key: state.run_key,
                    run_id: state.run_id,
                    task_queue: state.task_queue.0,
                    history,
                    history_principals,
                },
                query: Some(WorkflowQueryDto {
                    query_type: query.query_type,
                    query_args: query.query_args,
                }),
                queries: std::collections::HashMap::new(),
                messages: Vec::new(),
                poller_scaling_decision: None,
            },
            origin,
            deadline,
        )))
    }

    pub async fn start_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: StartWorkflowExecutionRequest,
    ) -> EdgeResult<StartWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "start_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let namespace = req.namespace.clone();
                let workflow_id = req.workflow_id.clone();
                let completion_callback_limit = req.completion_callback_limit;
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&namespace),
                        Action::StartWorkflowExecution,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &workflow_id)
                        .await?,
                )?;

                let mut req = req;
                if let Some(attributes) = self
                    .admit_start_search_attributes(
                        ctx.namespace_id()?,
                        &namespace,
                        req.search_attribute_admission.take(),
                    )
                    .await?
                {
                    req.search_attributes = attributes;
                }
                let own_refusal = req.own_refusal.take();
                let membership = req
                    .versioning_override
                    .as_ref()
                    .is_some_and(VersioningOverride::checks_membership);
                let internal = to_internal::start_request_with_identities(
                    req,
                    &ctx,
                    self.clock().now(),
                    self.identities().as_ref(),
                )?;
                let pinned = self
                    .validate_pinned_override(
                        internal.namespace_id,
                        &internal.task_queue.0,
                        internal.versioning_override.as_ref(),
                        membership,
                    )
                    .await?;
                // Tokeira's own refusal applies only where the call is about
                // to start a run, which the runtime decides.
                let outcome = self
                    .runtime
                    .start_workflow_refusing_new_run(
                        internal.clone(),
                        completion_callback_limit,
                        own_refusal,
                    )
                    .await
                    .map_err(EdgeError::from)?;
                // Only a run this call started reactivates its pinned
                // version: not a running workflow the call used, nor a
                // repeated request
                // (service/history/api/startworkflow/api.go:212-217, 224
                // @ v1.32.0).
                if matches!(&outcome, StartWorkflowResult::Started { .. }) {
                    self.reactivate_pinned_override(internal.namespace_id, pinned);
                }
                match outcome {
                    StartWorkflowResult::Started {
                        first_execution_run_id,
                        mutation_metadata,
                        eager_workflow_task,
                        ..
                    } => {
                        self.notify_history_run_key(
                            internal.run_key,
                            mutation_metadata.last_event_id,
                        )
                        .await;
                        let mut response = from_internal::start_response(
                            &internal,
                            WorkflowMutationOutcome {
                                completion: None,

                                transition_seq: mutation_metadata.transition_seq.0,
                                last_event_id: mutation_metadata.last_event_id,
                                was_duplicate: false,
                                execution_status: mutation_metadata.execution_status,
                                new_run_id: None,
                                run_id: Some(internal.run_id),
                            },
                        );
                        response.first_execution_run_id = first_execution_run_id;
                        response.eager_workflow_task = match eager_workflow_task {
                            Some(started) => Some(
                                from_internal::poll_response(
                                    started,
                                    self.repo.as_ref(),
                                    internal.namespace_id,
                                )
                                .await
                                .map_err(EdgeError::from)?,
                            ),
                            None => None,
                        };
                        Ok(response)
                    }
                    StartWorkflowResult::UsedExisting {
                        run_key,
                        run_id,
                        first_execution_run_id,
                    } => {
                        // UseExisting attached to a running incumbent rather than
                        // creating a new run. v1.32.0 returns success here — RunId =
                        // the existing run, Started = false, Status = RUNNING — not an
                        // AlreadyStarted error; only the Fail policy errors
                        // (handleUseExistingWorkflowOnConflictOptions vs the Fail arm,
                        // service/history/api/startworkflow/api.go @ v1.32.0). The Nexus
                        // WorkflowRunOperation relies on this: with
                        // WorkflowExecutionErrorWhenAlreadyStarted set, a UseExisting
                        // caller must see success so its operation starts against the
                        // attached run (temporalnexus/operation.go @ sdk v1.41.1).
                        Ok(StartWorkflowExecutionResponse {
                            run_key,
                            run_id,
                            first_execution_run_id,
                            transition_seq: 0,
                            last_event_id: 0,
                            started: false,
                            // Attached to a running incumbent → RUNNING (api.go:343 returns the
                            // incumbent's status, which for UseExisting-on-running is RUNNING).
                            status: ExecutionStatus::Running,
                            // When the attach recorded a WorkflowExecutionOptionsUpdated event
                            // (OnConflictOptions{AttachRequestId}), v1.32.0 returns a RequestIdRef
                            // link to it rather than the EventRef-to-start link
                            // (generateRequestIdRefLink, startworkflow/api.go:704-668/833).
                            attached_request_id: internal
                                .on_conflict_options
                                .as_ref()
                                .filter(|options| options.attach_request_id)
                                .map(|_| internal.request.request_id.0.clone()),
                            eager_workflow_task: None,
                        })
                    }
                    StartWorkflowResult::Deduped {
                        run_key,
                        run_id,
                        first_execution_run_id,
                        execution_status,
                        started_by_request,
                        eager_workflow_task,
                    } => {
                        // A retried start whose request ID authored this run's
                        // WorkflowExecutionStarted gets the existing run with
                        // Started=true and the run's status; the EventRef
                        // self-link to event 1 is synthesised by the proto layer
                        // from run_id. A request ID the run records against
                        // another event, one an earlier start attached or an
                        // update's, gets Started=false, the run's status and a
                        // RequestIdRef link to that ID
                        // (startworkflow/api.go:338-359, 877-885 @ v1.32.0).
                        let eager_workflow_task = match eager_workflow_task {
                            Some(started) => Some(
                                from_internal::poll_response(
                                    started,
                                    self.repo.as_ref(),
                                    internal.namespace_id,
                                )
                                .await
                                .map_err(EdgeError::from)?,
                            ),
                            None => None,
                        };
                        Ok(StartWorkflowExecutionResponse {
                            run_key,
                            run_id,
                            first_execution_run_id,
                            transition_seq: 0,
                            last_event_id: 0,
                            started: started_by_request,
                            status: execution_status,
                            attached_request_id: (!started_by_request)
                                .then(|| internal.request.request_id.0.clone()),
                            eager_workflow_task,
                        })
                    }
                    StartWorkflowResult::Rejected {
                        run_id,
                        first_execution_run_id,
                        start_request_id,
                        reason,
                        ..
                    } => Err(EdgeError::WorkflowStartRejected {
                        message: start_reject_message(reason, &workflow_id, run_id),
                        run_id: run_id.0.to_string(),
                        first_execution_run_id: first_execution_run_id.0.to_string(),
                        start_request_id,
                    }),
                }
            },
        )
        .await
        .map_err(public_start_error)
    }

    pub async fn signal_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: SignalWorkflowExecutionRequest,
    ) -> EdgeResult<SignalWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "signal_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::SignalWorkflowExecution,
                        false,
                    )
                    .await?;

                // Worker Deployment entity-workflow surface: a `sync-drainage-status`
                // signal addressed to `temporal-sys-worker-deployment-version:<name>:<build>`
                // drives registry drainage state rather than a per-run workflow (Tokeira
                // backs the entity-workflow surface with the registry; see
                // `deployment_registry`). Mirrors the version entity workflow's signal
                // handler (`version_workflow.go:120 @ v1.32.0`). A `force-continue-as-new`
                // signal to either the version or deployment entity is a no-op success:
                // tokeira holds the registry as durable state, so there is no per-run
                // history to continue-as-new. Other signals to these ids fall through to
                // normal routing (and surface NotFound).
                if req.signal_name == crate::grpc::translate::SYNC_DRAINAGE_SIGNAL_NAME
                    && let Some((deployment_name, build_id)) =
                        crate::grpc::translate::parse_worker_deployment_version_workflow_id(
                            &req.workflow_id,
                        )
                {
                    if let Some(worker_deployments) = self.worker_deployments.as_ref() {
                        let status =
                            crate::grpc::translate::decode_version_drainage_status(&req.input)
                                .map_err(|error| EdgeError::BadRequest(error.to_string()))?;
                        worker_deployments
                            .apply_version_drainage(
                                ctx.namespace_id()?,
                                tokeira_storage::DeploymentName(deployment_name),
                                tokeira_storage::BuildId(build_id),
                                status,
                            )
                            .await?;
                    }
                    return Ok(SignalWorkflowExecutionResponse {
                        run_id: None,
                        request_id: req.request_id.clone().unwrap_or_default(),
                        accepted: true,
                        transition_seq: 0,
                        last_event_id: 0,
                    });
                }
                if req.signal_name == crate::grpc::translate::FORCE_CAN_SIGNAL_NAME
                    && crate::grpc::translate::is_worker_deployment_entity_workflow_id(
                        &req.workflow_id,
                    )
                {
                    return Ok(SignalWorkflowExecutionResponse {
                        run_id: None,
                        request_id: req.request_id.clone().unwrap_or_default(),
                        accepted: true,
                        transition_seq: 0,
                        last_event_id: 0,
                    });
                }

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let requested_run_id = parse_request_run_id(req.run_id.as_deref())?;
                let (req, ctx) = (&req, &ctx);
                let (run_key, (outcome, request_id, run_id)) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        |target| async move {
                            let internal =
                                to_internal::signal_request(req.clone(), ctx, self.clock().now());
                            let request_id = internal.request.request_id.0.clone();
                            let outcome =
                                self.runtime.signal_workflow(target.key, internal).await?;
                            // A duplicate can succeed on a closed run. Only this
                            // effect-free case lacks a committed image for the link
                            // (service/history/api/signalworkflow/api.go:42-57,115-122 @ v1.32.0).
                            let run_id = match outcome.run_id.or(requested_run_id) {
                                Some(id) => Some(id),
                                None => match self.repo.load_run(target.key).await? {
                                    LoadedRun::Existing(state) => {
                                        if !state.is_open() {
                                            target.confirm_closed().await?;
                                        }
                                        Some(state.run_id)
                                    }
                                    LoadedRun::Absent => None,
                                },
                            };
                            Ok((outcome, request_id, run_id))
                        },
                    )
                    .await?;
                self.notify_history_run_key(run_key, outcome.last_event_id)
                    .await;

                let mut response = from_internal::signal_response(outcome);
                response.run_id = run_id;
                response.request_id = request_id;
                Ok(response)
            },
        )
        .await
    }

    /// Poll for a workflow task, attaching buffered queries and pending
    /// update messages to the response.
    ///
    /// After the runtime returns a started WFT, we do two things before
    /// handing the response to the caller:
    ///
    /// 1. **Barrier-gated query attachment** — drain queries from the
    ///    `BufferedQueryRegistry` whose `required_barrier` is satisfied by
    ///    the history included in this response. These come from the
    ///    buffered registry (not the broker) because they need consistency
    ///    guarantees that the broker's fire-and-forget dispatch cannot
    ///    provide.
    ///
    /// 2. **Update message construction** — for each pending update
    ///    transport, we build a `ProtocolMessage` with the update request
    ///    body and a `sequencing_event_id` set to `started_event_id - 1`.
    ///    The SDK uses this to determine where in the history replay the
    ///    update should be processed.
    pub async fn poll_workflow_task_queue(
        &self,
        headers: &HeaderMap,
        req: PollWorkflowTaskQueueRequest,
    ) -> EdgeResult<Option<PollWorkflowTaskQueueResponse>> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "poll_workflow_task_queue",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin_worker_preflight(
                        headers,
                        Some(&req.namespace),
                        Action::PollWorkflowTaskQueue,
                        true,
                    )
                    .await?;
                let namespace_id = resolved_namespace_id(&ctx, &req.namespace)?;
                self.interceptors
                    .authorize_worker_target(
                        &ctx,
                        Action::PollWorkflowTaskQueue,
                        crate::interceptors::normalize_worker_poll_target(
                            &req.task_queue,
                            req.normal_task_queue.as_deref(),
                            req.is_sticky,
                            req.scoped_versioned,
                            req.deployment.as_ref().map(|value| value.0.as_str()),
                            req.build_id.as_ref().map(|value| value.0.as_str()),
                            tokeira_types::WorkerTaskClass::Workflow,
                        ),
                    )
                    .await?;
                // Count the poll where v1.32.0 does: straight after authorization, before any
                // check of the poll's own (see `LongPollGate`). The permit lives as long as this
                // future, so every end of the poll, the caller's disconnect included, releases
                // its place.
                let _permit = self.long_polls.try_acquire()?;
                crate::long_poll::validate_task_poll_timeout(
                    req.caller_deadline,
                    tokio::time::Instant::now(),
                )?;
                // Workflow polls check the worker before the queue
                // (service/frontend/workflow_handler.go:1071-1097 @ v1.32.0).
                check_worker_identity(&req.worker_identity)?;
                validate_poll_versioning(
                    &req.versioning,
                    req.is_sticky,
                    req.normal_task_queue.as_deref(),
                    req.scoped_versioned,
                    req.deployment.as_ref().map(|value| value.0.as_str()),
                    req.build_id.as_ref().map(|value| value.0.as_str()),
                )?;
                validate_poll_task_queue(
                    req.task_queue_present,
                    &req.task_queue,
                    req.normal_task_queue.as_deref(),
                )?;
                self.record_scoped_worker_poll_session(
                    &ctx,
                    Action::PollWorkflowTaskQueue,
                    &req.namespace,
                    &req.worker_instance_key,
                    &req.worker_identity,
                    &req.task_queue,
                    req.normal_task_queue.as_deref(),
                    req.is_sticky,
                    Some(&req.worker_control_task_queue),
                )?;

                ensure_local(
                    self.router
                        .route_task_queue(ctx.namespace_id()?, &req.task_queue, TaskKind::Workflow)
                        .await?,
                )?;

                let poll_cap = task_poll_cap(
                    req.timeout,
                    &req.namespace,
                    &req.task_queue,
                    req.is_sticky,
                    req.normal_task_queue.as_deref(),
                    TaskQueueType::Workflow,
                );
                // Answer empty at once when the caller's deadline leaves no more than the
                // tail room: an empty response is a success the SDK re-polls at once, a
                // deadline error one it backs off from. The frontend checks after admission
                // and before registering the poller
                // (`service/frontend/workflow_handler.go:1112-1114 @ v1.32.0`).
                // The wait cap takes this poll's jitter
                // (`pollTask`, `service/matching/matching_engine.go:3036-3050 @ v1.32.0`).
                let Some(poll_deadline) = crate::long_poll::task_poll_deadline(
                    req.caller_deadline,
                    tokio::time::Instant::now(),
                    self.long_polls.task_poll_timeout(poll_cap()),
                ) else {
                    return Ok(None);
                };
                let poller_queue = queue_key_for_poll(
                    namespace_id,
                    &req.task_queue,
                    TaskKind::Workflow,
                    req.deployment.clone(),
                    req.build_id.clone(),
                );
                let poller = self.poller_registry.register_task(
                    poller_queue,
                    WorkerIdentity(req.worker_identity.clone()),
                    self.clock().now(),
                    req.is_sticky,
                    None,
                    req.versioning.clone(),
                );
                self.record_worker_poll(
                    namespace_id,
                    &req.task_queue,
                    WorkerTaskClass::Workflow,
                    &req.worker_identity,
                    req.deployment.as_ref(),
                    req.build_id.as_ref(),
                );
                // Registration must finish before matching can hand out a task.
                // service/matching/physical_task_queue_manager.go:499-510 @ v1.32.0
                if let (Some(worker_deployments), Some(deployment), Some(build_id)) = (
                    self.worker_deployments.as_ref(),
                    req.deployment.as_ref(),
                    req.build_id.as_ref(),
                ) {
                    register_poll_with_deadline(
                        worker_deployments.as_ref(),
                        poll_deadline,
                        req.caller_deadline,
                        RegisterPolledDeployment {
                            namespace_id: ctx.namespace_id()?,
                            deployment_name: DeploymentName(deployment.0.clone()),
                            build_id: tokeira_storage::BuildId(build_id.0.clone()),
                            task_queue: registered_queue(
                                &req.task_queue,
                                req.normal_task_queue.as_deref(),
                            ),
                            task_queue_type: DeploymentTaskQueueType::Workflow,
                            identity: req.worker_identity.clone(),
                        },
                    )
                    .await?;
                }
                let forwarded_decorations = Arc::new(std::sync::Mutex::new(None));
                let forwarding = crate::grpc::workflow_dispatch::ForwardedPoll {
                    headers: self.interceptors.forwarding_headers(headers),
                    namespace: req.namespace.clone(),
                    sticky: req.is_sticky,
                    normal_task_queue: req.normal_task_queue.clone(),
                    scoped_versioned: req.scoped_versioned,
                    decorations: forwarded_decorations.clone(),
                };
                let is_sticky = req.is_sticky;
                let caller_deadline = req.caller_deadline;
                let rewait = || self.long_polls.task_poll_wait(caller_deadline, poll_cap());
                let internal = to_internal::poll_request(req, &ctx)?;
                let scaling_queue = internal.queue.clone();
                let scaling_normal_queue = internal.normal_queue.clone();
                // Include time spent waiting for matching, excluding the later
                // start commit (service/matching/task_queue_partition_manager.go:848-851 @ v1.32.0).
                let poll_started = tokio::time::Instant::now();
                // A sticky queue has no routing of its own to follow.
                if internal.queue.deployment.is_some() && !is_sticky {
                    // A task can be offered before this version's first poll
                    // has registered task-queue membership, or before the
                    // version was made current or ramping. Its offer follows
                    // the routing that the registry gives now, as v1.32.0
                    // resolves spooled work again when user data changes
                    // (service/matching/task_queue_partition_manager.go:889-950,2460-2487
                    // @ v1.32.0). History remains the source of the pending WFT.
                    self.runtime.reroute_waiting_tasks(&internal.queue).await;
                }
                let (activation, matched) = tokeira_runtime::scope_poll_match(
                    None,
                    crate::grpc::workflow_dispatch::FORWARDED_POLL.scope(
                        forwarding,
                        self.runtime.poll_workflow_activation_within(
                            internal.queue,
                            internal.normal_queue,
                            is_sticky,
                            internal.worker_identity.clone(),
                            poll_deadline.saturating_duration_since(tokio::time::Instant::now()),
                            caller_deadline,
                            &rewait,
                            self.router.task_queue_moved(
                                namespace_id,
                                &scaling_queue.task_queue.0,
                                TaskKind::Workflow,
                            ),
                        ),
                    ),
                )
                .await;
                // Reaching this point distinguishes a matched task, long-poll
                // timeout, or runtime error from tonic cancellation, which
                // drops the handler future before this finalizer can run
                // (`service/matching/task_queue_partition_manager.go:853-857 @ v1.32.0`).
                let activation = activation.map_err(EdgeError::from)?;
                let scaling_decision = if activation.is_some()
                    && let Some(matched) = matched
                {
                    let recent_pollers = poller.recent_count(self.clock().now());
                    self.runtime
                        .workflow_poller_scaling_decision(
                            &scaling_queue,
                            scaling_normal_queue.as_ref(),
                            &matched,
                            poll_started,
                            recent_pollers,
                            is_sticky,
                        )
                        .await
                } else {
                    None
                };

                if activation.is_none()
                    && self
                        .runtime
                        .workflow_poll_cancelled(&scaling_queue, &internal.worker_identity)
                        .await
                {
                    poller.cancelled();
                } else {
                    poller.completed(self.clock().now());
                }
                match activation {
                    Some(WorkflowActivation::WorkflowTask(started)) => {
                        let mut response = from_internal::poll_response(
                            started.clone(),
                            self.repo.as_ref(),
                            namespace_id,
                        )
                        .await
                        .map_err(EdgeError::from)?;
                        let decorations = forwarded_decorations
                            .lock()
                            .expect("forwarded decorations lock poisoned")
                            .take();
                        if let Some(decorations) = decorations {
                            response.queries.extend(decorations.queries);
                            response.messages.extend(decorations.messages);
                        } else {
                            self.decorate_workflow_task_response(&started, &mut response)
                                .await?;
                        }
                        response.poller_scaling_decision = scaling_decision;
                        if is_scoped_worker(&ctx) {
                            let expires_at = started
                                .started_time
                                .checked_add(started.workflow_task_timeout)
                                .ok_or_else(|| {
                                    EdgeError::Internal(
                                        "Workflow Task deadline exceeds the supported time range."
                                            .to_owned(),
                                    )
                                })?;
                            self.register_scoped_task_provenance(
                                &ctx,
                                Action::PollWorkflowTaskQueue,
                                &response.task_token,
                                &started.origin,
                                expires_at,
                            )
                            .await?;
                        }

                        Ok(Some(response))
                    }
                    Some(WorkflowActivation::QueryTask(query)) => {
                        let Some((mut response, origin, deadline)) = self
                            .build_direct_query_poll_response(query, &internal.worker_identity)
                            .await?
                        else {
                            return Ok(None);
                        };
                        response.poller_scaling_decision = scaling_decision;
                        self.register_scoped_task_provenance(
                            &ctx,
                            Action::PollWorkflowTaskQueue,
                            &response.task_token,
                            &origin,
                            deadline,
                        )
                        .await?;
                        Ok(Some(response))
                    }
                    None => Ok(None),
                }
            },
        )
        .await
    }

    async fn decorate_workflow_task_response(
        &self,
        started: &StartedWorkflowTask,
        response: &mut PollWorkflowTaskQueueResponse,
    ) -> EdgeResult<()> {
        let observable_barrier = response
            .payload
            .history
            .last()
            .map(|event| event.event_id)
            .unwrap_or(response.started_event_id);
        let decorations = self
            .workflow_task_decorations(started, observable_barrier)
            .await?;
        response.queries.extend(decorations.queries);
        response.messages.extend(decorations.messages);
        Ok(())
    }

    /// Collect owner-local attachments at the committed start boundary. Their
    /// waiters remain here so a forwarded start has the same completion path.
    pub(crate) async fn workflow_task_decorations(
        &self,
        started: &StartedWorkflowTask,
        observable_barrier: i64,
    ) -> EdgeResult<crate::grpc::workflow_dispatch::WorkflowTaskDecorations> {
        let mut decorations = crate::grpc::workflow_dispatch::WorkflowTaskDecorations {
            queries: crate::grpc::workflow_dispatch::queries_for_task(
                self.buffered_queries.snapshot(started.run_key),
                observable_barrier,
            ),
            ..Default::default()
        };

        // Selection is fixed by the committed start. A slow poll response
        // cannot consume a later admission (service/history/api/recordworkflowtaskstarted/api.go:452-457 @ v1.32.0).
        for update in self
            .runtime
            .started_update_transports(&started.token)
            .await
            .map_err(EdgeError::from)?
        {
            // The SDK requires sequencing_event_id to determine where in the
            // history replay the update should be processed. Temporal sets
            // this to workflowTaskStartedEventID - 1.
            decorations
                .messages
                .push(crate::grpc::workflow_dispatch::update_message(
                    &update,
                    started.token.started_event_id - 1,
                ));
        }

        Ok(decorations)
    }

    /// Admit a completion's command targets in command order. Authorization
    /// covers every distinct target before any lookup. Each lookup is a read
    /// before the commit; the first miss stops the lookups and is returned
    /// with its command index for the kernel to act on when it reaches that
    /// command, so an earlier command's failure still decides first
    /// (service/history/api/respondworkflowtaskcompleted/
    /// workflow_task_completed_handler.go:168-185,985-990,1161-1167,1274-1279 @ v1.32.0).
    ///
    /// Only commands before `reached` are looked up: history never handles a
    /// command after one that stops it, nor any command after a refusal on
    /// receipt. Authorization still covers every target, so it answers before
    /// any history check.
    async fn admit_completion_targets(
        &self,
        reply: &WorkerReply<tokeira_types::WorkflowTaskToken>,
        targets: Vec<(usize, &str, Action)>,
        reached: usize,
        allow_cross_namespace: bool,
    ) -> EdgeResult<(
        HashMap<String, tokeira_types::NamespaceId>,
        Option<(usize, TargetNamespaceRefusal)>,
    )> {
        reply.require_action(Action::RespondWorkflowTaskCompleted)?;
        self.validate_legacy_task_namespace(
            &reply.context,
            reply.token_namespace_id,
            reply.token.run_key,
        )
        .await?;
        let distinct = distinct_command_targets(
            &reply.namespace,
            targets.iter().map(|(_, name, action)| (*name, *action)),
        );
        if !scoped_worker_allows_completion_targets(&reply.context, &distinct) {
            // A scoped Worker may schedule work onto another queue in
            // its current namespace, but its credential never grants
            // authority to mutate another namespace. Reject the whole
            // completion before query resolution or the authoritative
            // Workflow Task transition.
            edge_metrics::record_scoped_worker_authorization_denied(
                Action::RespondWorkflowTaskCompleted.api_name(),
                tokeira_auth::WorkerScopeDenyReason::Namespace.metric_label(),
            );
            return Err(scoped_worker_denied());
        }
        if allow_cross_namespace {
            for (target_namespace, action) in &distinct {
                self.interceptors
                    .authorize_existing_context(&reply.context, *action, target_namespace)
                    .await?;
            }
        }
        let mut bindings = HashMap::new();
        for (index, name, _) in targets.into_iter().filter(|(index, ..)| *index < reached) {
            if name.is_empty() || name == reply.namespace || bindings.contains_key(name) {
                continue;
            }
            match self.look_up_command_target(name).await? {
                Ok(id) => {
                    bindings.insert(name.to_owned(), id);
                }
                Err(refusal) => return Ok((bindings, Some((index, refusal)))),
            }
        }
        Ok((bindings, None))
    }

    /// Process a WFT completion from the SDK.
    ///
    /// Three non-obvious things happen here:
    ///
    /// 1. **ProtocolMessage command resolution** — the translate layer has
    ///    already decoded `ProtocolMessage` commands from the `messages`
    ///    field. For `Accepted` bodies we fill in `update_name`/`input`
    ///    from the `UpdateRegistry` (the SDK doesn't echo these back). For
    ///    `Completed`/`Rejected` bodies we notify the registry so the
    ///    original `UpdateWorkflowExecution` caller gets unblocked.
    ///
    /// 2. **Query-only short-circuit** — if the task token has
    ///    `logical_seq = 0` (a synthetic query-only WFT) and there are no
    ///    commands, we return immediately without touching the runtime.
    ///
    /// 3. **Post-completion quiescence check** — after committing the
    ///    completion, if the run is still open, has buffered queries, and
    ///    is now quiescent (no pending WFT), the remaining buffered queries
    ///    are UNBLOCKED into direct broker dispatch (v1.32.0's
    ///    QueryCompletionTypeUnblocked model), regardless of
    ///    `return_new_workflow_task`. This avoids queries sitting in the
    ///    buffer until the next unrelated mutation.
    pub async fn respond_workflow_task_completed(
        &self,
        headers: &HeaderMap,
        mut req: RespondWorkflowTaskCompletedRequest,
    ) -> EdgeResult<RespondWorkflowTaskCompletedResponse> {
        let started = Instant::now();
        let reply = self
            .admit_workflow_reply(
                headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondWorkflowTaskCompleted,
            )
            .await
            .inspect_err(|error| {
                record_unobserved_edge_error(
                    "respond_workflow_task_completed",
                    started,
                    grpc_error_code(error),
                );
            })?;
        self.respond_workflow_task_completed_admitted(
            headers,
            reply,
            AdmittedCompletion::Translated(req),
        )
        .await
    }

    /// A gRPC reply from an admitted worker. Its request fields are checked
    /// first, and its commands are translated only after their targets are
    /// looked up.
    pub(crate) async fn respond_wire_workflow_task_completed(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<tokeira_types::WorkflowTaskToken>,
        request: tokeira_proto::workflowservice::RespondWorkflowTaskCompletedRequest,
        versioned_options: Result<
            Option<tokeira_kernel::WorkerDeploymentVersionRef>,
            ProtoConversionError,
        >,
    ) -> EdgeResult<RespondWorkflowTaskCompletedResponse> {
        self.respond_workflow_task_completed_admitted(
            headers,
            reply,
            AdmittedCompletion::Wire(request, versioned_options),
        )
        .await
    }

    /// Check the request, then bind the command targets and stop the commands
    /// at the first refusal. The command sequence and the stored text are
    /// checked here but answer only after the task matches. A page has no
    /// commands to process
    /// (service/history/api/respondworkflowtaskcompleted/api.go:278-291,833-840 @ v1.32.0).
    async fn admit_completion_commands(
        &self,
        headers: &HeaderMap,
        reply: &WorkerReply<tokeira_types::WorkflowTaskToken>,
        completion: AdmittedCompletion,
        allow_cross_namespace: bool,
    ) -> EdgeResult<(
        RespondWorkflowTaskCompletedRequest,
        HashMap<String, tokeira_types::NamespaceId>,
    )> {
        match completion {
            AdmittedCompletion::Translated(mut req) => {
                let targets: Vec<_> = if req.paginated {
                    Vec::new()
                } else {
                    req.commands
                        .iter()
                        .enumerate()
                        .filter_map(|(index, command)| {
                            command_target(command).map(|(name, action)| (index, name, action))
                        })
                        .collect()
                };
                let sequence = if req.paginated {
                    None
                } else {
                    crate::grpc::translate::command_sequence_error(
                        req.commands
                            .iter()
                            .map(|command| Ok(workflow_command_type(command))),
                    )
                };
                let reached = if sequence.is_some() {
                    0
                } else {
                    req.commands.len()
                };
                let (bindings, refusal) = self
                    .admit_completion_targets(reply, targets, reached, allow_cross_namespace)
                    .await?;
                if let Some(message) = sequence {
                    // The kernel refuses this once the task matches.
                    // A heartbeat reply has no commands, so it carries no
                    // sequence error to keep past a timeout.
                    req.commands = vec![WorkflowCommand::RefusedOnReceipt {
                        message,
                        on_timeout: None,
                    }];
                    req.command_sizes = vec![Default::default()];
                    req.command_annotations.clear();
                    req.command_admission.clear();
                } else if let Some((index, refusal)) = refusal {
                    // Nothing after the refused command is reached, and
                    // nothing before it may be skipped.
                    req.commands.truncate(index);
                    req.command_sizes.truncate(index);
                    req.command_annotations.retain(|at, _| *at < index);
                    req.command_admission.retain(|at, _| *at < index);
                    req.commands
                        .push(WorkflowCommand::UnresolvedTargetNamespace { refusal });
                    if req.command_sizes.len() == index {
                        req.command_sizes.push(Default::default());
                    }
                }
                Ok((req, bindings))
            }
            AdmittedCompletion::Wire(mut request, versioned_options) => {
                let mut fields = crate::grpc::translate::completion_request_fields(
                    &request,
                    versioned_options.map_err(proto_conversion_error)?,
                )
                .map_err(proto_conversion_error)?;
                // A query-only reply with nothing to process answers without
                // touching the run, so it stores no text a NUL could break.
                if reply.token.logical_seq.0 == 0
                    && request.commands.is_empty()
                    && request.messages.is_empty()
                {
                    fields.receipt_refusal = None;
                    fields.timeout_refusal = None;
                }
                let page = crate::grpc::translate::is_completion_page(&request);
                if !page {
                    crate::grpc::translate::disable_eager_activity_for_buggy_clients(
                        &mut request,
                        headers,
                    );
                }
                // History handles commands in order and stops at one whose
                // attributes are not those of its declared type, so neither a
                // target nor the Nexus registry is read from it or after it.
                let reached = if page || fields.receipt_refusal.is_some() {
                    0
                } else {
                    request
                        .commands
                        .iter()
                        .position(|command| {
                            crate::grpc::translate::missing_attributes(command).is_some()
                        })
                        .unwrap_or(request.commands.len())
                };
                let targets = if page {
                    Vec::new()
                } else {
                    request
                        .commands
                        .iter()
                        .enumerate()
                        .filter(|(_, command)| {
                            crate::grpc::translate::missing_attributes(command).is_none()
                        })
                        .filter_map(|(index, command)| {
                            wire_command_target(command).map(|(name, action)| (index, name, action))
                        })
                        .collect()
                };
                let (bindings, target_refusal) = self
                    .admit_completion_targets(reply, targets, reached, allow_cross_namespace)
                    .await?;
                // Only the commands before a missing target are reached, so
                // only they can answer from the Nexus registry.
                let reached = target_refusal.as_ref().map_or(reached, |(index, _)| *index);
                let refusal = self
                    .command_registry_refusal(
                        reply,
                        &request.commands[..reached],
                        &mut fields.nexus_endpoint_ids,
                    )
                    .await?
                    .map(|(index, refusal)| {
                        (index, WorkflowCommand::InvalidNexusOperation { refusal })
                    })
                    .or_else(|| {
                        target_refusal.map(|(index, refusal)| {
                            (
                                index,
                                WorkflowCommand::UnresolvedTargetNamespace { refusal },
                            )
                        })
                    });
                let req = crate::grpc::translate::translate_checked_completion(
                    request,
                    fields,
                    self.identities().as_ref(),
                    refusal,
                )
                .map_err(proto_conversion_error)?;
                Ok((req, bindings))
            }
        }
    }

    /// Owner-local waiter delivery and cross-namespace checks use the original admitted caller.
    async fn respond_workflow_task_completed_admitted(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<tokeira_types::WorkflowTaskToken>,
        completion: AdmittedCompletion,
    ) -> EdgeResult<RespondWorkflowTaskCompletedResponse> {
        self.observe_edge_call(
            headers,
            "respond_workflow_task_completed",
            None,
            None,
            async move {
                // A live override must never enable a target we skipped
                // authorizing, even if it changes while a lookup is in flight.
                let allow_cross_namespace = cross_namespace_commands_enabled();
                let (mut req, bindings) = self
                    .admit_completion_commands(headers, &reply, completion, allow_cross_namespace)
                    .await?;
                let WorkerReply {
                    token: task_token,
                    bytes,
                    context,
                    namespace,
                    provenance,
                    ..
                } = reply;
                req.namespace.clone_from(&namespace);
                let namespace_id = match context.namespace.as_ref() {
                    Some(_) => resolved_namespace_id(&context, &req.namespace)?,
                    None => match self
                        .repo
                        .load_run(task_token.run_key)
                        .await
                        .map_err(EdgeError::from)?
                    {
                        LoadedRun::Existing(state) => state.namespace_id,
                        LoadedRun::Absent => {
                            return Err(EdgeError::BadRequest(
                                "task namespace cannot be resolved".to_owned(),
                            ));
                        }
                    },
                };
                // A page cannot answer a query, even with a stale token.
                // Check it before resolving command targets, taking waiters or
                // consuming task provenance (service/history/api/respondworkflowtaskcompleted/api.go:278-284,768 @ v1.32.0).
                if req.paginated {
                    let deployment = req.completion_deployment;
                    let name = match &context.namespace {
                        Some(namespace) => namespace.name.clone(),
                        None => {
                            let id = namespace_id.0.to_string();
                            self.namespaces
                                .get_by_id(&id)
                                .await
                                .map_err(EdgeError::from)?
                                .ok_or_else(|| EdgeError::NamespaceNotFound(id))?
                                .name
                        }
                    };
                    // Admission took the wire bytes, so match the page against
                    // the same decoded token as a complete reply.
                    let internal = to_internal::workflow_task_completed_with_token(
                        req,
                        task_token,
                        &context,
                        self.clock().now(),
                    )
                    .map_err(EdgeError::from)?;
                    return self
                        .runtime
                        .reject_paginated_workflow_task(internal, &name, deployment)
                        .await
                        .map(|never| match never {})
                        .map_err(|error| completion_error(error, &bytes));
                }
                let query_only = task_token.logical_seq.0 == 0;
                let deployment = req.completion_deployment;
                let answers: tokeira_runtime::QueryAnswers = std::mem::take(&mut req.query_results)
                    .into_iter()
                    .map(|(query_id, result)| (query_id, result.into()))
                    .collect();
                let command_admission = std::mem::take(&mut req.command_admission);
                let mut req = to_internal::workflow_task_completed_with_token(
                    req,
                    task_token,
                    &context,
                    self.clock().now(),
                )
                .map_err(EdgeError::from)?;
                // A missing target needs no early check: its placeholder is
                // refused only after the lane's version check. A failed
                // search-attribute registry read would end the call first, so
                // it must not mask a version refusal
                // (service/history/api/respondworkflowtaskcompleted/api.go:202-283
                // and service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1172-1179 @ v1.32.0).
                let reads_search_attributes = command_admission
                    .values()
                    .any(|entry| entry.search_attributes.is_some())
                    || req.commands.iter().enumerate().any(|(index, command)| {
                        match command.semantic_command() {
                            WorkflowCommand::UpsertSearchAttributesPatch(_) => true,
                            // A nil value drops out of history but its wire
                            // key still needs a mapping in the target namespace.
                            WorkflowCommand::StartChildWorkflow {
                                search_attributes, ..
                            }
                            | WorkflowCommand::ContinueAsNew {
                                search_attributes, ..
                            } => req
                                .command_sizes
                                .get(index)
                                .and_then(|sizes| sizes.search_attributes.as_ref())
                                .map_or_else(
                                    || !search_attributes.0.is_empty(),
                                    |sizes| !sizes.value_sizes.is_empty(),
                                ),
                            _ => false,
                        }
                    });
                if reads_search_attributes && !query_only {
                    self.runtime
                        .preflight_workflow_task_completion(&req, deployment)
                        .await
                        .map_err(|error| completion_error(error, &bytes))?;
                }
                // Reuse the admitted source and the exact targets already
                // authorized and resolved, even if a name is recreated.
                for command in &mut req.commands {
                    let (name, id) = match command {
                        WorkflowCommand::StartChildWorkflow {
                            namespace,
                            namespace_id,
                            ..
                        } => (namespace.as_deref(), namespace_id),
                        WorkflowCommand::SignalExternalWorkflowExecution {
                            target_namespace,
                            target_namespace_id,
                            ..
                        }
                        | WorkflowCommand::RequestCancelExternalWorkflowExecution {
                            target_namespace,
                            target_namespace_id,
                            ..
                        } => (target_namespace.as_deref(), target_namespace_id),
                        _ => continue,
                    };
                    *id = match name {
                        Some(name) if !name.is_empty() && name != namespace => {
                            *bindings.get(name).ok_or_else(|| {
                                EdgeError::Internal(
                                    "workflow command target was not admitted".into(),
                                )
                            })?
                        }
                        _ => namespace_id,
                    };
                }

                let successor_error = crate::search_attribute_admission::admit_commands(
                    self.visibility.as_ref(),
                    namespace_id,
                    &namespace,
                    allow_cross_namespace,
                    &mut req.commands,
                    &req.command_sizes,
                    &command_admission,
                )
                .await?;
                drop(command_admission);

                // Hydrate an Acceptance message's command body with the update's
                // name/input from the registry (the worker echoes only the message
                // id). We deliberately do NOT resolve Completed/Rejected waiters
                // here: the update outcome must be published only after the
                // `WorkflowExecutionUpdateCompleted`/`Rejected` event durably
                // commits, which the lane does post-commit. v1.32.0 sets the
                // outcome future in `OnAfterCommit` for exactly this reason — a
                // waiter woken before the event is durable would re-read history
                // and see only `Accepted` (`update.go:onResponseMsg @ v1.32.0`).
                // Notifying here pre-commit removed the registry waiter and made
                // the lane's correct post-commit notify a no-op, stranding the
                // COMPLETED caller at the Accepted stage.
                for cmd in &mut req.commands {
                    let tokeira_kernel::WorkflowCommand::ProtocolMessage { body, .. } = cmd else {
                        continue;
                    };
                    let (tokeira_kernel::UpdateProtocolBody::Accepted { update_id, .. }
                    | tokeira_kernel::UpdateProtocolBody::AcceptedWithoutMessageId {
                        update_id,
                        ..
                    }) = &*body
                    else {
                        continue;
                    };
                    let Ok(Some(admitted)) = self
                        .runtime
                        .peek_update_info(req.token.run_key, update_id.clone())
                        .await
                    else {
                        continue;
                    };
                    // The request this node admitted is the one the accepted
                    // event records. The worker's echo stands in only for an
                    // update the registry does not hold (`update/update.go:625-647`,
                    // `update/registry.go:238-281 @ v1.32.0`).
                    match body {
                        tokeira_kernel::UpdateProtocolBody::Accepted {
                            accepted_request, ..
                        } => *accepted_request = Some(admitted),
                        tokeira_kernel::UpdateProtocolBody::AcceptedWithoutMessageId {
                            has_request,
                            ..
                        } => *has_request = true,
                        _ => {}
                    }
                }

                if query_only && req.commands.is_empty() {
                    self.delete_consumed_task_provenance(
                        provenance,
                        Action::RespondWorkflowTaskCompleted,
                    )
                    .await;
                    return Ok(RespondWorkflowTaskCompletedResponse {
                        transition_seq: 0,
                        last_event_id: 0,
                        execution_status: ExecutionStatus::Running,
                        new_run_id: None,
                        was_duplicate: false,
                        workflow_task: None,
                        activity_tasks: Vec::new(),
                        reset_history_event_id: 0,
                    });
                }

                let requests_eager_activity = req.commands.iter().any(|command| {
                    matches!(
                        command.semantic_command(),
                        tokeira_kernel::WorkflowCommand::ScheduleActivity {
                            request_eager_execution: true,
                            ..
                        }
                    )
                });
                let eager_activity_namespace = if !requests_eager_activity {
                    None
                } else if let Some(namespace) = context.namespace.as_ref() {
                    Some(namespace.name.clone())
                } else {
                    // Legacy Tokeira task tokens did not carry a namespace ID.
                    // Resolve the run's already-established stable ID before the
                    // completion commits so eager delivery cannot fail after the
                    // authoritative transition. v1.32.0 exposes the current name,
                    // never the ID, on this path
                    // (`workflow_task_completed_handler.go:657 @ v1.32.0`).
                    let namespace_id_string = namespace_id.0.to_string();
                    Some(
                        self.namespaces
                            .get_by_id(&namespace_id_string)
                            .await
                            .map_err(EdgeError::from)?
                            .ok_or_else(|| {
                                EdgeError::NamespaceNotFound(namespace_id_string.clone())
                            })?
                            .name,
                    )
                };

                let run_key = req.token.run_key;
                // The run's lane gives the answers out once the task has ended, also
                // when this call has ended before. A persisted task failure still
                // carries them. A version refusal, a refused command target or a
                // dropped transient failure doesn't: history answers only once it has
                // handled every command or failed the task
                // (service/history/api/respondworkflowtaskcompleted/api.go:221-272,442-451,510-513,768-780 @ v1.32.0).
                let mut outcome = self
                    .runtime
                    .complete_workflow_task_with_validation(
                        req,
                        deployment,
                        successor_error,
                        answers,
                    )
                    .await
                    .map_err(|error| completion_error(error, &bytes))?;
                self.delete_consumed_task_provenance(
                    provenance,
                    Action::RespondWorkflowTaskCompleted,
                )
                .await;
                self.notify_history_run_key(run_key, outcome.last_event_id)
                    .await;

                let details = outcome.completion.take();
                let mut resp = from_internal::completed_response(outcome);
                if let Some(details) = &details {
                    resp.reset_history_event_id = details.reset_history_event_id;
                }

                if let (Some(workflow_namespace), Some(details)) =
                    (eager_activity_namespace.as_deref(), details.as_ref())
                {
                    let preflight = crate::grpc::activity_dispatch::ActivityResponsePreflight::new(
                        context.clone(),
                        workflow_namespace.to_owned(),
                        namespace_id,
                    );
                    for started in &details.activity_tasks {
                        // A reply failure cannot undo a committed start. Withhold
                        // only this task and let its authoritative deadlines recover it.
                        let Ok(task) = from_internal::poll_activity_response(
                            started.clone(),
                            namespace_id,
                            workflow_namespace,
                        ) else {
                            continue;
                        };
                        if tokeira_runtime::ActivityStartResponsePreflight::validate(
                            preflight.as_ref(),
                            started,
                        )
                        .is_err()
                        {
                            continue;
                        }
                        let Ok(deadline) = activity_task_deadline(started) else {
                            continue;
                        };
                        if self
                            .register_optional_scoped_task_provenance(
                                &context,
                                Action::PollActivityTaskQueue,
                                &task.task_token,
                                &started.origin,
                                deadline,
                            )
                            .await
                        {
                            resp.activity_tasks.push(task);
                        }
                    }
                }

                if let Some(started) = details.and_then(|details| details.workflow_task) {
                    let mut workflow_task = from_internal::poll_response(
                        started.clone(),
                        self.repo.as_ref(),
                        namespace_id,
                    )
                    .await
                    .map_err(EdgeError::from)?;
                    // Completion update processing precedes decoration. Inline
                    // tasks carry incremental history even without a sticky poll
                    // (respondworkflowtaskcompleted/api.go:784-801 @ v1.32.0).
                    self.decorate_workflow_task_response(&started, &mut workflow_task)
                        .await?;
                    let deadline_message =
                        "Workflow Task deadline exceeds the supported time range.";
                    let expires_at = started
                        .started_time
                        .checked_add(started.workflow_task_timeout)
                        .ok_or_else(|| EdgeError::Internal(deadline_message.to_owned()))?;
                    if self
                        .register_optional_scoped_task_provenance(
                            &context,
                            Action::PollWorkflowTaskQueue,
                            &workflow_task.task_token,
                            &started.origin,
                            expires_at,
                        )
                        .await
                    {
                        resp.workflow_task = Some(workflow_task);
                    }
                    // A withheld reply remains started. Only its timeout may
                    // make it pollable again; never republish on evidence failure.
                }

                Ok(resp)
            },
        )
        .await
    }

    /// Direct callers supply the original headers and token for admission.
    pub async fn respond_query_task_completed(
        &self,
        headers: &HeaderMap,
        namespace: String,
        task_token: Vec<u8>,
        result: QueryResult,
    ) -> EdgeResult<()> {
        let reply = self
            .admit_query_reply(headers, &namespace, task_token)
            .await?;
        self.respond_query_task_completed_admitted(headers, reply, result)
            .await
    }

    /// Deliver only to the waiter keyed by the admitted bytes.
    pub(crate) async fn respond_query_task_completed_admitted(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<tokeira_types::NamespaceId>,
        result: QueryResult,
    ) -> EdgeResult<()> {
        self.observe_edge_call(
            headers,
            "respond_query_task_completed",
            None,
            None,
            async move {
                reply.require_action(Action::RespondQueryTaskCompleted)?;
                let WorkerReply {
                    bytes: task_token,
                    provenance,
                    ..
                } = reply;
                // Only the first reply to a live query succeeds. The caller
                // can also leave between taking the sender and using it
                // (service/matching/matching_engine.go:1190-1208 @ v1.32.0).
                let expired =
                    || EdgeError::NotFound("query task not found, or already expired".into());
                let sender = self
                    .pending_queries
                    .take(&task_token, LEGACY_QUERY_ID)
                    .await
                    .ok_or_else(expired)?;
                let delivered = sender.send(result);
                self.delete_consumed_task_provenance(provenance, Action::RespondQueryTaskCompleted)
                    .await;
                delivered.map_err(|_| expired())?;
                Ok(())
            },
        )
        .await
    }

    #[cfg(test)]
    pub(crate) async fn insert_legacy_query_waiter(
        &self,
        task_token: Vec<u8>,
        tx: tokio::sync::oneshot::Sender<QueryResult>,
    ) {
        self.pending_queries
            .insert(&task_token, LEGACY_QUERY_ID.to_string(), tx)
            .await;
    }

    /// Return the run with current custom definitions applied to the response
    /// copy. Preserve an incompatible value because Describe does no validation.
    pub async fn describe_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: DescribeWorkflowExecutionRequest,
    ) -> EdgeResult<WorkflowExecutionDescription> {
        let (resolved, types) = self
            .describe_workflow_execution_with_types(headers, req)
            .await?;
        let mut description = resolved.into_description();
        for (key, value) in &mut description.search_attributes.0 {
            if let Some(&kind) = types.get(key)
                && let Ok(typed) = tokeira_projection::normalize_search_attr_value(kind, value)
            {
                *value = typed;
            }
        }
        Ok(description)
    }

    /// Keep the wire type separate so gRPC can attach metadata without
    /// changing the JSON data, even when a new definition cannot decode it.
    pub(crate) async fn describe_workflow_execution_with_types(
        &self,
        headers: &HeaderMap,
        req: DescribeWorkflowExecutionRequest,
    ) -> EdgeResult<(
        ResolvedWorkflowExecution,
        HashMap<String, tokeira_projection::SearchAttrType>,
    )> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "describe_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::DescribeWorkflowExecution,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                // The gRPC frontend has refused a bad ID already; this keeps
                // its text for any other caller.
                let run_id = req
                    .run_id
                    .as_deref()
                    .map(|value| validated_run_id(value, FRONTEND_INVALID_RUN_ID))
                    .transpose()?;
                // A named run that is missing gets the execution manager's
                // answer, as history loads it by both IDs
                // (service/history/api/describeworkflow/api.go:77-87 @ v1.32.0).
                let mut resolved = self
                    .retry_moved(|| async {
                        let resolved = self
                            .resolver
                            .describe_execution_details(&req.namespace, &req.workflow_id, run_id)
                            .await?
                            .ok_or_else(|| {
                                missing_execution(&req.namespace, &req.workflow_id, run_id)
                            })?;
                        if run_id.is_none()
                            && !resolved.workflow.status.is_open()
                            && self
                                .resolve_run_key(&req.namespace, &req.workflow_id)
                                .await?
                                != resolved.workflow.run_key
                        {
                            return Err(AttemptError::Moved);
                        }
                        Ok(resolved)
                    })
                    .await?;
                // ApplyTypeMap and AliasFields share one view of the namespace.
                // Only a missing mapping hides a custom name. Older runs and
                // schedule actions can carry Keyword for an untyped Text value
                // (service/frontend/workflow_handler.go:3320-3333,
                // common/searchattribute/search_attirbute.go:31-43 and
                // common/searchattribute/mapper.go:153-175 @ v1.32.0).
                let description = &mut resolved.workflow;
                // ensure_local selected the source home. A routing miss can
                // also fall back here, where an unknown destination is closed.
                let namespace = ctx.namespace_id()?;
                for op in &mut description.pending_nexus_operations {
                    let missing = self.nexus_registry.known_to_wait(op.scheduled_time)
                        && self.nexus_broker.is_endpoint_missing(&op.endpoint);
                    let held = |cancel| {
                        if missing {
                            Some(crate::translate::ENDPOINT_MISSING)
                        } else {
                            self.nexus_broker
                                .nexus_blocked(namespace, &op.endpoint, cancel)
                                .then_some(crate::translate::BREAKER_OPEN)
                        }
                    };
                    op.blocked = held(false);
                    if let Some(cancel) = &mut op.cancellation {
                        cancel.blocked = held(true);
                    }
                }
                let run_key = description.run_key;
                for (index, callback) in description.callbacks.iter_mut().enumerate() {
                    if self.runtime.callback_waits_for_upgrade(run_key, index) {
                        callback.state = tokeira_kernel::CallbackState::Blocked;
                    }
                }
                let keys = crate::search_attribute_admission::mappable_keys(
                    description.search_attributes.0.keys(),
                );
                let mut types = HashMap::new();
                if !keys.is_empty()
                    && let Some(registered) = self
                        .visibility
                        .registered_search_attributes(ctx.namespace_id()?)
                        .await
                        .map_err(EdgeError::from)?
                {
                    for key in keys {
                        if let Some(&kind) = registered.get(&key) {
                            types.insert(key, kind);
                        } else {
                            description.search_attributes.0.remove(&key);
                        }
                    }
                }
                Ok((resolved, types))
            },
        )
        .await
    }

    /// Authorize the original visibility method even when it uses the shared query.
    pub(crate) async fn list_workflow_executions(
        &self,
        headers: &HeaderMap,
        action: Action,
        mut req: ListWorkflowExecutionsRequest,
    ) -> EdgeResult<ListWorkflowExecutionsResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            action.as_str(),
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(headers, Some(&req.namespace), action, false)
                    .await?;

                req.namespace = ctx.namespace_id()?.0.to_string();
                self.visibility.list_workflows(req).await.map_err(|error| {
                    EdgeError::failed_read(error, "ListWorkflowExecutions operation failed.")
                })
            },
        )
        .await
    }

    pub async fn count_workflow_executions(
        &self,
        headers: &HeaderMap,
        mut req: CountWorkflowExecutionsRequest,
    ) -> EdgeResult<CountWorkflowExecutionsResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "count_workflow_executions",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::CountWorkflowExecutions,
                        false,
                    )
                    .await?;

                req.namespace = ctx.namespace_id()?.0.to_string();
                self.visibility.count_workflows(req).await.map_err(|error| {
                    EdgeError::failed_read(error, "CountWorkflowExecutions operation failed.")
                })
            },
        )
        .await
    }

    /// Admit the caller before consulting the standalone switch. Visibility
    /// queries bypass the engine and must enforce the opt-out themselves
    /// (common/rpc/interceptor/namespace_validator.go:315-320 and
    /// chasm/lib/activity/frontend.go:178-184,238-244 @ v1.32.0).
    pub async fn list_activity_executions(
        &self,
        headers: &HeaderMap,
        bridge: &ActivityBridge,
        req: ListActivityExecutionsRequest,
    ) -> EdgeResult<ListActivityExecutionsResponse> {
        let namespace = req.namespace.clone();
        self.observe_namespace_call(headers, &namespace, Action::ListActivityExecutions, |ctx| {
            self.list_activity_executions_admitted(ctx, bridge, req)
        })
        .await
    }

    pub(crate) async fn list_activity_executions_admitted(
        &self,
        ctx: EdgeContext,
        bridge: &ActivityBridge,
        mut req: ListActivityExecutionsRequest,
    ) -> EdgeResult<ListActivityExecutionsResponse> {
        req.namespace = ctx.namespace_id()?.0.to_string();
        bridge.ensure_enabled()?;
        self.visibility
            .list_activities(bridge.archetype_id(), req)
            .await
            .map_err(|error| {
                EdgeError::failed_read(error, "ListWorkflowExecutions operation failed.")
            })
    }

    /// Count standalone-activity executions, scoped to the activity archetype.
    pub async fn count_activity_executions(
        &self,
        headers: &HeaderMap,
        bridge: &ActivityBridge,
        req: tokeira_proto::workflowservice::CountActivityExecutionsRequest,
    ) -> EdgeResult<CountActivityExecutionsResponse> {
        let namespace = req.namespace.clone();
        self.observe_namespace_call(
            headers,
            &namespace,
            Action::CountActivityExecutions,
            |ctx| self.count_activity_executions_admitted(ctx, bridge, req),
        )
        .await
    }

    pub(crate) async fn count_activity_executions_admitted(
        &self,
        ctx: EdgeContext,
        bridge: &ActivityBridge,
        req: tokeira_proto::workflowservice::CountActivityExecutionsRequest,
    ) -> EdgeResult<CountActivityExecutionsResponse> {
        let namespace = ctx.namespace_id()?.0.to_string();
        bridge.ensure_enabled()?;
        // Even an invalid GROUP BY must not mask an admission or switch
        // error (chasm/lib/activity/frontend.go:238-250 @ v1.32.0).
        let mut req = crate::grpc::translate::count_activity_request_to_edge(req)
            .map_err(|error| EdgeError::BadRequest(error.to_string()))?;
        req.namespace = namespace;
        self.visibility
            .count_activities(bridge.archetype_id(), req)
            .await
            .map_err(|error| {
                EdgeError::failed_read(error, "CountChasmExecutions operation failed. Query failed")
            })
    }

    pub async fn get_cluster_info(&self, headers: &HeaderMap) -> EdgeResult<ClusterInfo> {
        self.observe_edge_call(headers, "get_cluster_info", None, None, async move {
            let _ctx = self
                .interceptors
                .begin(headers, None, Action::GetClusterInfo, false)
                .await?;

            self.operator_api
                .cluster_info()
                .await
                .map_err(EdgeError::from)
        })
        .await
    }

    pub async fn get_system_info(&self, headers: &HeaderMap) -> EdgeResult<SystemInfo> {
        self.observe_edge_call(headers, "get_system_info", None, None, async move {
            let _ctx = self
                .interceptors
                .begin(headers, None, Action::GetSystemInfo, false)
                .await?;

            Ok(SystemInfo {
                // SDKs choose what they send by this, so it is the server release that
                // Tokeira matches, not the version of Tokeira
                // (service/frontend/workflow_handler.go:3482 @ v1.32.0).
                server_version: TEMPORAL_SERVER_COMPAT.to_owned(),
                // A flag says that the server knows the feature: an older server
                // leaves the field out, which reads as false. v1.32.0 returns
                // literals, except that `nexus` needs its HTTP port, and never
                // sets the Cloud Run flag
                // (service/frontend/workflow_handler.go:3486-3499 @ v1.32.0).
                capabilities: SystemCapabilities {
                    server_scaled_provider_cloud_run: false,
                    signal_and_query_header: true,
                    internal_error_differentiation: true,
                    activity_failure_include_heartbeat: true,
                    supports_schedules: true,
                    encoded_failure_attributes: true,
                    build_id_based_versioning: true,
                    upsert_memo: true,
                    eager_workflow_start: true,
                    // Gates every SDK lang-flag behavior (sdkFlags.tryUse
                    // returns false without it — internal_flags.go @ sdk
                    // v1.41.1), including SDKPriorityUpdateHandling: without
                    // it the Go SDK REJECTS updates delivered before any
                    // handler is registered instead of queueing them. The
                    // round-trip it implies is already real: the completion's
                    // sdk_metadata (lang_used_flags) persists on the
                    // WorkflowTaskCompleted event and returns in history.
                    sdk_metadata: true,
                    count_group_by_execution_status: true,
                    nexus: true,
                    // True whether or not the worker compute controller is
                    // enabled, as v1.32.0 answers with no provider enabled.
                    server_scaled_deployments: true,
                    worker_heartbeats: true,
                },
            })
        })
        .await
    }

    /// Read namespace metadata directly from persistence, keeping the existing
    /// unpaged active-only output (`service/frontend/namespace_handler.go:287 @ v1.32.0`).
    pub async fn list_namespaces(
        &self,
        headers: &HeaderMap,
    ) -> EdgeResult<EdgeListNamespacesResponse> {
        self.observe_edge_call(headers, "list_namespaces", None, None, async move {
            let _ctx = self
                .interceptors
                .begin(headers, None, Action::ListNamespaces, false)
                .await?;

            let mut namespaces = self.namespaces.list_all().await.map_err(EdgeError::from)?;
            namespaces.sort_by(|left, right| left.name.cmp(&right.name));

            Ok(EdgeListNamespacesResponse {
                namespaces: namespaces
                    .into_iter()
                    .filter(|namespace| !namespace.is_deleted())
                    .map(namespace_to_description)
                    .collect(),
                next_page_token: None,
            })
        })
        .await
    }

    /// Read current persisted metadata by name, bypassing admission staleness
    /// (`service/frontend/namespace_handler.go:334 @ v1.32.0`).
    pub async fn describe_namespace(
        &self,
        headers: &HeaderMap,
        namespace_name: &str,
    ) -> EdgeResult<NamespaceDescription> {
        self.describe_namespace_in_view(headers, namespace_name, "", false)
            .await
    }

    pub(crate) async fn describe_namespace_in_view(
        &self,
        headers: &HeaderMap,
        namespace_name: &str,
        id: &str,
        weak: bool,
    ) -> EdgeResult<NamespaceDescription> {
        if namespace_name.is_empty() && !id.is_empty() {
            return self.describe_namespace_id_in_view(headers, id, weak).await;
        }
        let namespace_label = namespace_name.to_string();
        self.observe_edge_call(
            headers,
            "describe_namespace",
            Some(namespace_label.as_str()),
            None,
            async move {
                // Two-phase Worker admission so a scoped credential can
                // describe its own namespace by name, the check its SDK makes
                // before polling; the namespace is the whole target. Ordinary
                // identities take the unchanged role decision, for which the
                // Worker target is inert.
                let context = self
                    .interceptors
                    .begin_worker_preflight(
                        headers,
                        Some(namespace_name),
                        Action::DescribeNamespace,
                        false,
                    )
                    .await?;
                self.interceptors
                    .authorize_worker_namespace_target(
                        &context,
                        Action::DescribeNamespace,
                        namespace_name,
                    )
                    .await?;

                // Admission has already refused an empty name, after
                // authorization and in both consistency modes. Refuse two
                // keys here, before consulting either store. Registry and
                // SQL errors differ by one space
                // (service/frontend/namespace_handler.go:350-362 and
                // common/persistence/sql/metadata.go:83-91 @ v1.32.0).
                if !id.is_empty() {
                    return Err(EdgeError::BadRequest(
                        if weak {
                            "GetNamespace operation failed. Both ID and Name specified in request."
                        } else {
                            "GetNamespace operation failed.  Both ID and Name specified in request."
                        }
                        .to_owned(),
                    ));
                }
                let namespace = if weak {
                    self.namespaces
                        .cached(namespace_name)
                        .await
                        .map_err(EdgeError::from)?
                } else {
                    self.namespaces
                        .load(namespace_name)
                        .await
                        .map_err(EdgeError::from)?
                }
                .ok_or_else(|| EdgeError::NamespaceNotFound(namespace_name.to_owned()))?;

                Ok(namespace_to_description(namespace))
            },
        )
        .await
    }

    /// Describe a namespace by stable ID, including its deletion tombstone.
    ///
    /// `DescribeNamespace` is a metadata read that bypasses ordinary active-state
    /// admission in v1.32.0. That exception is required so callers can observe
    /// `NAMESPACE_STATE_DELETED` between mark-and-rename and final namespace removal
    /// (`tests/namespace_test.go @ v1.32.0`).
    pub async fn describe_namespace_by_id(
        &self,
        headers: &HeaderMap,
        namespace_id: &str,
    ) -> EdgeResult<NamespaceDescription> {
        self.describe_namespace_id_in_view(headers, namespace_id, false)
            .await
    }

    async fn describe_namespace_id_in_view(
        &self,
        headers: &HeaderMap,
        namespace_id: &str,
        weak: bool,
    ) -> EdgeResult<NamespaceDescription> {
        self.observe_edge_call(headers, "describe_namespace", None, None, async move {
            let (_ctx, namespace) = self
                .interceptors
                .describe_namespace_by_id_in_view(headers, namespace_id, weak)
                .await?;
            Ok(namespace_to_description(namespace))
        })
        .await
    }

    /// Check and atomically create in persistence; duplicate names are refused
    /// (`service/frontend/namespace_handler.go:123,246 @ v1.32.0`).
    pub async fn register_namespace(
        &self,
        headers: &HeaderMap,
        req: RegisterNamespaceRequest,
    ) -> EdgeResult<()> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "register_namespace",
            Some(namespace_label.as_str()),
            None,
            async move {
                let _ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::RegisterNamespace,
                        false,
                    )
                    .await?;

                // The global flag, then the retention, both before the name is
                // looked up (`service/frontend/namespace_handler.go:102-120 @ v1.32.0`).
                if req.is_global_namespace {
                    return Err(EdgeError::BadRequest(
                        "Cannot register global namespace when not enabled".to_owned(),
                    ));
                }
                let retention = validate_namespace_retention(req.retention, false)?;
                // Registration alone stores the name. Reject unrepresentable
                // text at the first persistence boundary, after the global
                // and retention checks (service/frontend/namespace_handler.go:
                // 102-123,189-196 @ v1.32.0).
                crate::text_admission::check_text("Namespace", &req.namespace)
                    .map_err(EdgeError::BadRequest)?;

                if self
                    .namespaces
                    .load(&req.namespace)
                    .await
                    .map_err(EdgeError::from)?
                    .is_some()
                {
                    return Err(EdgeError::NamespaceAlreadyExists(req.namespace));
                }

                // Allocate once and seed before publishing the record: a failed seed
                // cannot expose an unusable namespace. Unreferenced seed rows after a
                // failed create are harmless (`namespace_handler.go:190 @ v1.32.0`).
                let namespace_id = tokeira_types::NamespaceId(self.identities().next_uuid());
                self.operator_api
                    .seed_predefined_search_attributes(namespace_id)
                    .await
                    .map_err(EdgeError::from)?;
                self.namespaces
                    .create(ResolvedNamespace {
                        namespace_id,
                        description: req.description,
                        owner_email: req.owner_email,
                        data: req.data,
                        retention,
                        ..ResolvedNamespace::active(req.namespace)
                    })
                    .await
                    .map_err(EdgeError::from)
            },
        )
        .await
    }

    /// Update a namespace's lifecycle state and caller metadata.
    ///
    /// Reads persistence and replaces at the read revision; a concurrent update
    /// fails with Unavailable (`service/frontend/namespace_handler.go:385-393,617;
    /// common/persistence/sql/common.go:64-75 @ v1.32.0`).
    ///
    /// Tokeira runs a single non-global cluster, so the replication and
    /// security-token request fields, and every config field but the retention,
    /// are accepted at the wire layer but ignored here. A retention the request
    /// carries is checked after the state and stored; a promotion to a global
    /// namespace is refused after it
    /// (`service/frontend/namespace_handler.go:406, 477-489, 558-571 @ v1.32.0`).
    /// Non-empty descriptions and owner emails replace their stored
    /// values; empty strings leave them unchanged. Data merges by key, overwriting
    /// sent values without removing omitted keys; an empty map changes nothing
    /// (`service/frontend/namespace_handler.go:456-468, 977-987 @ v1.32.0`).
    ///
    /// State-transition validity mirrors v1.32.0 `validateStateUpdate`
    /// (`service/frontend/namespace_handler.go @ v1.32.0`): `Unspecified` or a
    /// same-state target is a no-op; `Registered → {Deleted, Deprecated}` and
    /// `Deprecated → Deleted` are allowed; every other transition (notably any
    /// transition out of `Deleted`) is rejected with `INVALID_ARGUMENT`.
    pub async fn update_namespace(
        &self,
        headers: &HeaderMap,
        req: UpdateNamespaceRequest,
    ) -> EdgeResult<NamespaceDescription> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "update_namespace",
            Some(namespace_label.as_str()),
            None,
            async move {
                // Admission refuses a deleted namespace before this handler runs:
                // UpdateNamespace accepts a registered or deprecated namespace,
                // like every call v1.32.0 does not name
                // (`common/rpc/interceptor/namespace_validator.go:42-57 @ v1.32.0`).
                let _ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::UpdateNamespace,
                        false,
                    )
                    .await?;

                let mut namespace = self
                    .namespaces
                    .load(&req.namespace)
                    .await
                    .map_err(EdgeError::from)?
                    .ok_or_else(|| EdgeError::NamespaceNotFound(req.namespace.clone()))?;

                // The state is stored and nothing else: an update starts no
                // reclaim, which only DeleteNamespace does
                // (`service/frontend/namespace_handler.go:472-478 @ v1.32.0`).
                if let Some(state) = validate_namespace_state_update(namespace.state, req.state)? {
                    namespace.state = state;
                }

                if let Some(description) = req.description.filter(|value| !value.is_empty()) {
                    namespace.description = description;
                }
                if let Some(owner_email) = req.owner_email.filter(|value| !value.is_empty()) {
                    namespace.owner_email = owner_email;
                }
                namespace.data.extend(req.data);

                // A promotion would make the namespace global, so its retention
                // answers to the global minimum, and the promotion itself is
                // refused only after the retention
                // (`service/frontend/namespace_handler.go:406, 477-489, 558-571 @ v1.32.0`).
                let becomes_global = namespace.is_global || req.promote_namespace;
                if let Some(retention) = req.retention {
                    namespace.retention = validate_namespace_retention(retention, becomes_global)?;
                }
                if req.promote_namespace {
                    return Err(EdgeError::BadRequest(format!(
                        "global namespace is not enabled on this cluster, cannot update global \
                         namespace or promote local namespace: {}",
                        req.namespace
                    )));
                }

                let expected_revision = namespace.revision;
                let namespace = self
                    .namespaces
                    .replace(namespace, expected_revision)
                    .await
                    .map_err(EdgeError::from)?;

                Ok(namespace_to_description(namespace))
            },
        )
        .await
    }

    /// Store the `DEPRECATED` state. A deprecated namespace refuses the calls
    /// that start new work and keeps serving the rest; nothing is reclaimed
    /// (`service/frontend/workflow_handler.go:518-534`;
    /// `service/frontend/namespace_handler.go:657-701 @ v1.32.0`).
    ///
    /// Admission has already refused a deleted namespace, as it does for every
    /// call v1.32.0 does not name. A repeat stores nothing.
    pub async fn deprecate_namespace(
        &self,
        headers: &HeaderMap,
        namespace: &str,
    ) -> EdgeResult<()> {
        self.observe_edge_call(
            headers,
            "deprecate_namespace",
            Some(namespace),
            None,
            async move {
                let _ctx = self
                    .interceptors
                    .begin(headers, Some(namespace), Action::DeprecateNamespace, false)
                    .await?;

                let mut record = self
                    .namespaces
                    .load(namespace)
                    .await
                    .map_err(EdgeError::from)?
                    .ok_or_else(|| EdgeError::NamespaceNotFound(namespace.to_owned()))?;
                if record.state == NamespaceState::Deprecated {
                    return Ok(());
                }
                record.state = NamespaceState::Deprecated;
                let expected_revision = record.revision;
                self.namespaces
                    .replace(record, expected_revision)
                    .await
                    .map_err(EdgeError::from)?;
                Ok(())
            },
        )
        .await
    }

    /// Statistics of one type of `queue`, which a name has three of.
    async fn queue_stats_by_version(
        &self,
        queue: &tokeira_types::QueueKey,
        task_queue_type: DeploymentTaskQueueType,
        report_stats: bool,
    ) -> EdgeResult<tokeira_runtime::TaskQueueVersionStats> {
        let task_kind = match task_queue_type {
            DeploymentTaskQueueType::Nexus => {
                return self
                    .runtime
                    .nexus_queue_stats_by_version(
                        queue.namespace_id,
                        &queue.task_queue,
                        report_stats,
                    )
                    .await;
            }
            DeploymentTaskQueueType::Activity => TaskKind::Activity,
            _ => TaskKind::Workflow,
        };
        let queue = tokeira_types::QueueKey {
            task_kind,
            ..queue.clone()
        };
        self.runtime
            .task_queue_stats_by_version(&queue, report_stats)
            .await
    }

    async fn enhanced_task_queue_info(
        &self,
        queue: &tokeira_types::QueueKey,
        selection: crate::translate::EnhancedTaskQueueSelection,
        report_stats: bool,
    ) -> EdgeResult<BTreeMap<String, TaskQueueVersionInfo>> {
        let mut versions = BTreeMap::<String, TaskQueueVersionInfo>::new();
        // Only an explicit ID (including unversioned) starts the partition
        // lookup that expands all_active (service/matching/matching_engine.go:1466-1509 @ v1.32.0).
        if selection.build_ids.is_empty() {
            return Ok(versions);
        }
        for kind in selection.task_queue_types {
            let task_queue_type = match TaskQueueType::try_from(kind) {
                Ok(TaskQueueType::Workflow) => DeploymentTaskQueueType::Workflow,
                Ok(TaskQueueType::Activity) => DeploymentTaskQueueType::Activity,
                Ok(TaskQueueType::Nexus) => DeploymentTaskQueueType::Nexus,
                _ => continue,
            };
            let mut sources = self
                .queue_stats_by_version(queue, task_queue_type, report_stats)
                .await?;
            let mut pollers = BTreeMap::<String, Vec<_>>::new();
            if selection.report_pollers {
                for (id, poller) in self.poller_registry.pollers_by_version(
                    queue.namespace_id,
                    &queue.task_queue,
                    task_queue_type,
                    self.clock().now(),
                ) {
                    pollers
                        .entry(id)
                        .or_default()
                        .push(active_poller_to_edge(poller));
                }
            }
            // A loaded deployment queue also accepts the legacy dotted ID.
            // Both spellings identify one source and return its canonical key
            // (service/matching/task_queue_partition_manager.go:1323-1356,1483-1491 @ v1.32.0).
            let aliases: BTreeMap<_, _> = sources
                .keys()
                .filter(|id| id.contains(':'))
                .map(|id| (id.replacen(':', ".", 1), id.clone()))
                .collect();
            let mut selected = std::collections::BTreeSet::new();
            for id in &selection.build_ids {
                selected.insert(aliases.get(id).unwrap_or(id).clone());
            }
            if selection.all_active {
                selected.extend(sources.keys().cloned());
            }
            for id in selected {
                let stats = report_stats.then(|| {
                    let bands = sources.remove(&id).unwrap_or_default();
                    tokeira_runtime::aggregate_priority_stats(&bands).into()
                });
                let info = crate::translate::TaskQueueTypeInfo {
                    pollers: pollers.remove(&id).unwrap_or_default(),
                    stats,
                };
                versions.entry(id).or_default().types.insert(kind, info);
            }
        }
        // Once per version, however many types it has, and only for the
        // versions in the reply (service/matching/matching_engine.go:1549-1590 @ v1.32.0).
        if selection.report_task_reachability {
            for (id, version) in &mut versions {
                if self
                    .may_name_deployment_version(queue.namespace_id, id)
                    .await?
                {
                    continue;
                }
                version.task_reachability = self
                    .task_reachability
                    .of_build_id(
                        self.visibility.as_ref(),
                        queue.namespace_id,
                        &queue.task_queue.0,
                        id,
                    )
                    .await?;
            }
        }
        // `1.32.0` makes an entry for a requested ID before it looks at a queue,
        // so `orders.blue` alone gets one without types beside `orders:blue`.
        // Of several IDs, the unversioned queue included, it makes entries in
        // Go's random map order, up to the first that isn't in its short-lived
        // cache. Whether the older spelling shows then depends on that order and
        // on which of the others are cached, so it stays out here
        // (service/matching/matching_engine.go:1473-1489,1551-1585 @ v1.32.0).
        // Every type that was read knew an ID without an entry by its newer
        // spelling, so it is a deployment version and its reachability stays
        // "not reported". If the request names no type that Tokeira has, nothing
        // was read, and the ID could as well be the unversioned queue.
        if selection.build_ids.len() == 1
            && !versions.is_empty()
            && let Some(id) = selection.build_ids.first()
        {
            versions.entry(id.clone()).or_default();
        }
        Ok(versions)
    }

    /// Whether `id`, a version in an enhanced describe, is or could be a worker
    /// deployment version, whose reachability is "not reported".
    ///
    /// `1.32.0` looks up `orders:blue` as the build ID `assigned:orders:blue`,
    /// but a run pinned to that version carries `pinned:orders:blue`
    /// (service/matching/reachability.go:233-277 and
    /// common/worker_versioning/worker_versioning.go:91-113 @ v1.32.0). It would
    /// therefore call a version unreachable while it is current and has open
    /// runs, and somebody could stop workers that are still needed.
    /// `DescribeWorkerDeploymentVersion` has the drainage status that answers
    /// the question for a version. A string that could be either is treated as a
    /// version for the same reason:
    ///
    /// - `orders:blue` is read as a version even if no worker has polled with it,
    ///   as `1.32.0` reads it. Every version the queue knows is listed this way
    ///   (service/matching/task_queue_partition_manager.go:1323-1356,1483-1491 @ v1.32.0).
    /// - `orders.blue`, the older spelling, looks like an old-style build ID such
    ///   as `1.0.3`. A deployment's name has no dot, so the string can only mean
    ///   a version if the namespace has a deployment with the name before the
    ///   first dot. A poll registers its version before it waits for work, so
    ///   that holds for any version with workers to stop.
    async fn may_name_deployment_version(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        id: &str,
    ) -> EdgeResult<bool> {
        let parts = |delimiter: char| {
            id.split_once(delimiter)
                .filter(|(name, build_id)| !name.is_empty() && !build_id.is_empty())
        };
        if parts(':').is_some() {
            return Ok(true);
        }
        let (Some((name, _)), Some(deployments)) = (parts('.'), &self.worker_deployments) else {
            return Ok(false);
        };
        deployments
            .worker_deployment_exists(DeploymentKey {
                namespace_id,
                deployment_name: DeploymentName(name.to_owned()),
            })
            .await
    }

    /// Default mode combines the selected type across versions. Enhanced mode
    /// keeps the versions separate even for a queue without a backlog.
    pub async fn describe_task_queue(
        &self,
        headers: &HeaderMap,
        req: DescribeTaskQueueRequest,
    ) -> EdgeResult<DescribeTaskQueueResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "describe_task_queue",
            Some(namespace_label.as_str()),
            None,
            async move {
                let context = self
                    .interceptors
                    .begin_worker_preflight(
                        headers,
                        Some(&req.namespace),
                        Action::DescribeTaskQueue,
                        false,
                    )
                    .await?;
                self.interceptors
                    .authorize_worker_target(
                        &context,
                        Action::DescribeTaskQueue,
                        tokeira_auth::WorkerTarget::TaskQueue {
                            normal_task_queue: &req.task_queue,
                        },
                    )
                    .await?;

                // The placement router distinguishes workflow and activity homes.
                // Keep the wire type for matching, where Nexus has separate data.
                // service/matching/task_queue_partition_manager.go:1256-1262 @ v1.32.0
                let task_kind = match req.task_queue_type {
                    DeploymentTaskQueueType::Activity => TaskKind::Activity,
                    _ => TaskKind::Workflow,
                };
                ensure_local(
                    self.router
                        .route_task_queue(context.namespace_id()?, &req.task_queue, task_kind)
                        .await?,
                )?;

                let queue = queue_key_for_poll(
                    context.namespace_id()?,
                    &req.task_queue,
                    task_kind,
                    None,
                    None,
                );
                // Enhanced describe initializes the workflow root even
                // when no build is selected and no versioning view is sent.
                // service/matching/matching_engine.go:1438-1450,2037-2049 @ v1.32.0
                let versioning_view = match self.worker_deployments.as_ref() {
                    Some(worker_deployments) => {
                        worker_deployments
                            .task_queue_versioning(
                                context.namespace_id()?,
                                req.task_queue.clone(),
                                req.task_queue_type,
                            )
                            .await?
                    }
                    None => None,
                };
                if let Some(selection) = req.enhanced {
                    let versions_info = self
                        .enhanced_task_queue_info(&queue, selection, req.report_stats)
                        .await?;
                    return Ok(DescribeTaskQueueResponse {
                        pollers: Vec::new(),
                        backlog_count_hint: None,
                        config: Default::default(),
                        versioning_info: None,
                        stats: None,
                        stats_by_priority_key: BTreeMap::new(),
                        versions_info: Some(versions_info),
                    });
                }
                let namespace_id = context.namespace_id()?;
                let task_queue = TaskQueueName(req.task_queue.clone());
                let config = self
                    .task_queue_config_store
                    .get(&TaskQueueConfigKey {
                        namespace_id,
                        task_queue,
                        kind: match req.task_queue_type {
                            DeploymentTaskQueueType::Activity => TaskQueueConfigKind::Activity,
                            DeploymentTaskQueueType::Nexus => TaskQueueConfigKind::Nexus,
                            _ => TaskQueueConfigKind::Workflow,
                        },
                    })
                    .await
                    .map_err(task_queue_config_store_error_to_edge)?
                    .map(task_queue_config_to_edge)
                    .unwrap_or_default();

                let (stats, stats_by_priority_key) = if req.report_stats {
                    let bands =
                        if req.sticky && req.task_queue_type != DeploymentTaskQueueType::Nexus {
                            self.runtime
                                .sticky_task_queue_backlog_stats_by_priority(&queue)
                                .await
                        } else {
                            // Matching totals every adjusted source exactly once,
                            // including inactive builds with pinned tasks
                            // (service/matching/matching_engine.go:1631-1696 @ v1.32.0).
                            let mut bands = BTreeMap::new();
                            for source in self
                                .queue_stats_by_version(&queue, req.task_queue_type, true)
                                .await?
                                .into_values()
                            {
                                tokeira_runtime::merge_priority_stats(&mut bands, source);
                            }
                            bands
                        };
                    let total = tokeira_runtime::aggregate_priority_stats(&bands);
                    (
                        Some(crate::translate::TaskQueueStatsDto::from(total)),
                        bands
                            .into_iter()
                            .map(|(key, band)| (key, band.into()))
                            .collect(),
                    )
                } else {
                    (None, BTreeMap::new())
                };

                let versioning_info = versioning_view.map(task_queue_versioning_view_to_edge);

                Ok(DescribeTaskQueueResponse {
                    pollers: self
                        .poller_registry
                        .pollers(
                            namespace_id,
                            &queue.task_queue,
                            req.task_queue_type,
                            self.clock().now(),
                        )
                        .into_iter()
                        .map(active_poller_to_edge)
                        .collect(),
                    backlog_count_hint: req
                        .include_status
                        .then_some(stats.map_or(0, |value| value.approximate_backlog_count)),
                    config,
                    versioning_info,
                    stats,
                    stats_by_priority_key,
                    versions_info: None,
                })
            },
        )
        .await
    }

    /// List the partition topology of a task queue.
    ///
    /// tokeira runs a single (root) partition per task queue per task type. v1.32.0's
    /// matching engine returns one `TaskQueuePartitionMetadata` per partition for the
    /// activity and workflow types (`matching_engine.go:1808 @ v1.32.0`); with a single
    /// partition the root key is the bare task-queue name (no `/_sys/<name>/<n>` suffix,
    /// which v1.32.0 only adds for partitions 1..N). `owner_host_name` is left empty: the
    /// edge plane has no matching-host membership to attribute, and the field is purely
    /// diagnostic — SDKs discover topology from `key`. Validation (namespace / task-queue
    /// presence, recognized kind) runs at the gRPC translation boundary before this call.
    pub async fn list_task_queue_partitions(
        &self,
        headers: &HeaderMap,
        req: ListTaskQueuePartitionsRequest,
    ) -> EdgeResult<ListTaskQueuePartitionsResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "list_task_queue_partitions",
            Some(namespace_label.as_str()),
            None,
            async move {
                let _ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::ListTaskQueuePartitions,
                        false,
                    )
                    .await?;

                let root = TaskQueuePartition {
                    key: req.task_queue,
                    owner_host_name: String::new(),
                };
                Ok(ListTaskQueuePartitionsResponse {
                    activity_partitions: vec![root.clone()],
                    workflow_partitions: vec![root],
                })
            },
        )
        .await
    }

    /// Update a running workflow's execution options (`versioning_override`).
    ///
    /// Validates the run id and resolves the target execution before mutating
    /// (`NOT_FOUND` for an absent execution; `INVALID_ARGUMENT` for a malformed run id —
    /// both surfaced by `with_run`). The change has already been reduced
    /// from the `update_mask` at the gRPC boundary, so here we only translate the override
    /// to the kernel and submit the per-run command. The response echoes the post-update
    /// options.
    pub async fn update_workflow_execution_options(
        &self,
        headers: &HeaderMap,
        req: UpdateWorkflowExecutionOptionsRequest,
    ) -> EdgeResult<UpdateWorkflowExecutionOptionsResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "update_workflow_execution_options",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::UpdateWorkflowExecutionOptions,
                        false,
                    )
                    .await?;
                self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
                    .await?;

                // The frontend leaves the run ID's form to history, which
                // refuses one google/uuid does not validate as it loads the run.
                let (_, response) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        |target| self.update_workflow_execution_options_on_run(target, &ctx, &req),
                    )
                    .await?;
                Ok(response)
            },
        )
        .await
    }

    async fn update_workflow_execution_options_on_run(
        &self,
        target: RunTarget<'_>,
        ctx: &EdgeContext,
        req: &UpdateWorkflowExecutionOptionsRequest,
    ) -> Result<UpdateWorkflowExecutionOptionsResponse, AttemptError> {
        let run_key = target.key;
        let state = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
            LoadedRun::Existing(state) => state,
            LoadedRun::Absent => {
                return Err(AttemptError::Missing(missing_execution(
                    &req.namespace,
                    &req.workflow_id,
                    None,
                )));
            }
        };

        // Even unselected overrides must pass validation before the
        // merge. The lane checks implied pins against its own run image
        // (service/history/api/updateworkflowoptions/api.go:55-94,149-156 @ v1.32.0).
        if !state.is_open() {
            return Err(AttemptError::Closed(EdgeError::NotFound(
                "workflow execution already completed".to_string(),
            )));
        }
        if let Some(fault) = req.override_fault.clone() {
            return Err(EdgeError::BadRequest(fault).into());
        }
        let checked_override = req
            .checked_override
            .as_ref()
            .map(to_internal::versioning_override_to_kernel);
        // No requested override means "do not skip". A priority
        // change can still reactivate the merged pin
        // (common/worker_versioning/worker_versioning.go:814-829 and
        // service/history/api/updateworkflowoptions/api.go:85-107 @ v1.32.0).
        let reactivation = if req
            .checked_override
            .as_ref()
            .is_some_and(VersioningOverride::checks_membership)
            && let Some(version) = checked_override
                .as_ref()
                .and_then(tokeira_kernel::VersioningOverride::membership_version)
        {
            self.validate_version_membership(state.namespace_id, &state.task_queue.0, version)
                .await?
        } else {
            VersionReactivation::Unchecked
        };
        let implied_pin = options_pin_check(req.implied_pinned, req.merge_fault.as_deref())?;

        let versioning_override =
            to_internal::versioning_override_change_to_kernel(&req.versioning_override);
        let priority = to_internal::priority_change_to_kernel(req.priority.clone());
        if matches!(
            versioning_override,
            tokeira_kernel::VersioningOverrideChange::Unchanged
        ) && matches!(priority, FieldChange::Unchanged)
            && implied_pin.is_none()
        {
            return Ok(UpdateWorkflowExecutionOptionsResponse {
                versioning_override: state
                    .versioning_override()
                    .map(kernel_versioning_override_to_edge),
                priority: state.priority.as_ref().map(kernel_priority_to_edge),
            });
        }
        let request = RequestContext {
            request_id: RequestId(self.identities().next_uuid().to_string()),
            caller_identity: (!req.identity.is_empty()).then(|| req.identity.clone()),
            principal: ctx.event_principal(),
            received_at: self.clock().now(),
        };

        self.runtime
            .update_workflow_execution_options(
                run_key,
                versioning_override,
                priority,
                request,
                implied_pin,
                reactivation,
            )
            .await?;
        let post_state = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
            LoadedRun::Existing(post_state) => post_state,
            LoadedRun::Absent => {
                return Err(AttemptError::Missing(missing_execution(
                    &req.namespace,
                    &req.workflow_id,
                    None,
                )));
            }
        };
        Ok(UpdateWorkflowExecutionOptionsResponse {
            versioning_override: post_state
                .versioning_override()
                .map(kernel_versioning_override_to_edge),
            priority: post_state.priority.as_ref().map(kernel_priority_to_edge),
        })
    }

    /// Reads the custom search-attribute catalog for WorkflowService callers.
    ///
    /// Temporal exposes this catalog on WorkflowService even though custom
    /// attribute mutation lives on OperatorService. The edge therefore
    /// authorizes it as an operator read and delegates to the same catalog
    /// source instead of creating a second registry.
    pub async fn get_search_attributes(
        &self,
        headers: &HeaderMap,
    ) -> EdgeResult<Vec<SearchAttributeDefinition>> {
        self.observe_edge_call(headers, "get_search_attributes", None, None, async move {
            let _ctx = self
                .interceptors
                .begin(headers, None, Action::GetSearchAttributes, false)
                .await?;

            self.operator_api
                .list_search_attributes(None)
                .await
                .map_err(EdgeError::from)
        })
        .await
    }

    pub async fn delete_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: DeleteWorkflowExecutionRequest,
    ) -> EdgeResult<()> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "delete_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::DeleteWorkflowExecution,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let request = DeleteWorkflowRequest {
                    request: RequestContext {
                        request_id: RequestId(ctx.request_id.as_str().to_string()),
                        caller_identity: None,
                        principal: ctx.event_principal(),
                        received_at: ctx.received_at,
                    },
                    now: self.clock().now(),
                    // The purger can finish once the run is unreachable.
                    purge_inline: false,
                };
                let (_, deletion) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        |target| target.delete(request.clone()),
                    )
                    .await?;
                self.visibility
                    .apply_deletion(deletion.tombstone)
                    .await
                    .map_err(EdgeError::from)
            },
        )
        .await
    }

    pub async fn reset_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: ResetWorkflowExecutionRequest,
    ) -> EdgeResult<ResetWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "reset_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::ResetWorkflowExecution,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (_, response) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        |target| self.reset_workflow_execution_on_run(target, &ctx, &req),
                    )
                    .await?;
                Ok(response)
            },
        )
        .await
    }

    async fn reset_workflow_execution_on_run(
        &self,
        target: RunTarget<'_>,
        ctx: &EdgeContext,
        req: &ResetWorkflowExecutionRequest,
    ) -> Result<ResetWorkflowExecutionResponse, AttemptError> {
        let fork_event_id = req.workflow_task_finish_event_id;
        let outcome = self
            .reset_run(target, fork_event_id, &req.post_reset_updates, || {
                to_internal::reset_request_with_identities(
                    req.clone(),
                    ctx,
                    self.clock().now(),
                    self.identities().as_ref(),
                )
            })
            .await?;

        let last_event_id =
            read_last_event_id(self.repo.as_ref(), outcome.successor_run_key).await?;
        self.notify_history_run_key(outcome.successor_run_key, last_event_id)
            .await;

        Ok(from_internal::reset_response(outcome))
    }

    pub async fn signal_with_start_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: SignalWithStartWorkflowExecutionRequest,
    ) -> EdgeResult<SignalWithStartWorkflowExecutionResponse> {
        let mut req = req;
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "signal_with_start_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::SignalWithStartWorkflowExecution,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;
                let (internal, pinned) = self.prepare_signal_with_start(&ctx, &mut req).await?;
                let signal_request_id = internal.request.request_id.0.clone();
                let outcome = self
                    .retry_moved(|| async {
                        self.runtime
                            .signal_with_start_workflow(internal.clone())
                            .await
                            .map_err(AttemptError::from)
                    })
                    .await?;
                self.finish_signal_with_start(&ctx, &req, pinned, signal_request_id, outcome)
                    .await
            },
        )
        .await
        .map_err(public_start_error)
    }

    // The system endpoint has no client headers to authenticate. Its
    // namespace and request ID are bound to the admitted caller operation
    // (chasm/lib/workflow/nexus_service.go:35-42,86-108 @ v1.32.0).
    async fn prepare_signal_with_start(
        &self,
        ctx: &EdgeContext,
        req: &mut SignalWithStartWorkflowExecutionRequest,
    ) -> EdgeResult<(SignalWithStartRequest, Option<PinnedReactivation>)> {
        if let Some(attributes) = self
            .admit_start_search_attributes(
                ctx.namespace_id()?,
                &req.namespace,
                req.search_attribute_admission.take(),
            )
            .await?
        {
            req.search_attributes = attributes;
        }
        let internal = to_internal::signal_with_start_request_with_identities(
            req.clone(),
            ctx,
            self.clock().now(),
            self.identities().as_ref(),
        )?;
        // Membership errors take precedence over signal size errors on both paths
        // (service/history/api/signalwithstartworkflow/api.go:72-85,
        // service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:106-113,319-326 @ v1.32.0).
        let pinned = self
            .validate_pinned_override(
                internal.namespace_id,
                &internal.task_queue.0,
                internal.versioning_override.as_ref(),
                req.versioning_override
                    .as_ref()
                    .is_some_and(VersioningOverride::checks_membership),
            )
            .await?;
        if let Some(fault) = req.signal_refusal.clone() {
            return Err(EdgeError::BadRequest(fault));
        }
        Ok((internal, pinned))
    }

    async fn finish_signal_with_start(
        &self,
        ctx: &EdgeContext,
        req: &SignalWithStartWorkflowExecutionRequest,
        pinned: Option<PinnedReactivation>,
        signal_request_id: String,
        outcome: SignalWithStartResult,
    ) -> EdgeResult<SignalWithStartWorkflowExecutionResponse> {
        // Only a new run uses the generation observed at admission. Signalling
        // an existing run leaves its routing unchanged
        // (service/history/api/signalwithstartworkflow/api.go:72-93 @ v1.32.0).
        if matches!(&outcome, SignalWithStartResult::Started { .. }) {
            self.reactivate_pinned_override(ctx.namespace_id()?, pinned);
        }
        match outcome {
            SignalWithStartResult::Started {
                run_key,
                run_id,
                first_execution_run_id,
            } => {
                let last_event_id = read_last_event_id(self.repo.as_ref(), run_key).await?;
                self.notify_history_run_key(run_key, last_event_id).await;
                Ok(SignalWithStartWorkflowExecutionResponse {
                    run_id,
                    first_execution_run_id,
                    request_id: signal_request_id,
                    started: true,
                })
            }
            SignalWithStartResult::Signaled {
                run_key,
                run_id,
                first_execution_run_id,
            } => {
                let last_event_id = read_last_event_id(self.repo.as_ref(), run_key).await?;
                self.notify_history_run_key(run_key, last_event_id).await;
                Ok(SignalWithStartWorkflowExecutionResponse {
                    run_id,
                    first_execution_run_id,
                    request_id: signal_request_id,
                    started: false,
                })
            }
            SignalWithStartResult::Rejected {
                run_id,
                first_execution_run_id,
                start_request_id,
                reason,
                ..
            } => Err(EdgeError::WorkflowStartRejected {
                message: start_reject_message(reason, &req.workflow_id, run_id),
                run_id: run_id.0.to_string(),
                first_execution_run_id: first_execution_run_id.0.to_string(),
                start_request_id,
            }),
        }
    }

    /// Check the start's search attributes even if the update failed. The
    /// caller receives both operations' faults without starting a workflow
    /// (`service/frontend/workflow_handler.go:817-839 @ v1.32.0`).
    pub async fn multi_operation_start_refusal(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        admission: crate::translate::SearchAttributeAdmission,
    ) -> EdgeResult<Option<ProtoConversionError>> {
        let ctx = self
            .admit_request(
                headers,
                Some(namespace),
                Action::ExecuteMultiOperation,
                false,
            )
            .await?;
        self.multi_operation_start_refusal_admitted(headers, namespace, admission, ctx)
            .await
    }

    /// Settle the start under the outer call's policy even when only the
    /// start still needs a namespace-scoped check.
    pub(crate) async fn multi_operation_start_refusal_admitted(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        admission: crate::translate::SearchAttributeAdmission,
        ctx: EdgeContext,
    ) -> EdgeResult<Option<ProtoConversionError>> {
        self.observe_edge_call(
            headers,
            "execute_multi_operation",
            Some(namespace),
            None,
            async move {
                match self
                    .admit_start_search_attributes(ctx.namespace_id()?, namespace, Some(admission))
                    .await
                {
                    Ok(_) => Ok(None),
                    Err(EdgeError::BadRequest(text)) => {
                        Ok(Some(ProtoConversionError::InvalidArgument(text)))
                    }
                    Err(EdgeError::Unimplemented(text)) => {
                        Ok(Some(ProtoConversionError::Unimplemented(text)))
                    }
                    Err(error) => Err(error),
                }
            },
        )
        .await
    }

    /// Admit an already translated Update-with-Start. The start supplies the
    /// routing key, but the full RPC name determines both permission and
    /// namespace states (`common/authorization/interceptor.go:160-174`,
    /// `common/rpc/interceptor/namespace_validator.go:42-55,366-385 @ v1.32.0`).
    pub async fn execute_multi_operation(
        &self,
        headers: &HeaderMap,
        req: ExecuteMultiOperationRequest,
    ) -> EdgeResult<ExecuteMultiOperationOutcome> {
        let ctx = self
            .admit_request(
                headers,
                Some(&req.namespace),
                Action::ExecuteMultiOperation,
                false,
            )
            .await?;
        self.execute_multi_operation_admitted(headers, req, ctx)
            .await
    }

    /// Route both operations in the admitted namespace. A leg failure carries
    /// its sibling's status too, even when the runtime rejects the start.
    pub(crate) async fn execute_multi_operation_admitted(
        &self,
        headers: &HeaderMap,
        req: ExecuteMultiOperationRequest,
        ctx: EdgeContext,
    ) -> EdgeResult<ExecuteMultiOperationOutcome> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "execute_multi_operation",
            Some(namespace_label.as_str()),
            None,
            async move {
                // It waits for the update's stage, as an update alone does.
                self.long_polls.admit_wait()?;
                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.start.workflow_id)
                        .await?,
                )?;

                let workflow_id = req.start.workflow_id.clone();
                // A search attribute fault is the start operation's own error,
                // and the update is aborted, as for its other request checks
                // (`convertToHistoryMultiOperationRequest`,
                // service/frontend/workflow_handler.go:811-844 @ v1.32.0).
                let mut start = req.start;
                match self
                    .admit_start_search_attributes(
                        ctx.namespace_id()?,
                        &req.namespace,
                        start.search_attribute_admission.take(),
                    )
                    .await
                {
                    Ok(Some(attributes)) => start.search_attributes = attributes,
                    Ok(None) => {}
                    Err(error @ (EdgeError::BadRequest(_) | EdgeError::Unimplemented(_))) => {
                        return Ok(ExecuteMultiOperationOutcome::Failed(
                            MultiOperationFailure::Start(error),
                        ));
                    }
                    Err(error) => return Err(error),
                }
                let pinned_version_membership = start
                    .versioning_override
                    .as_ref()
                    .is_some_and(VersioningOverride::checks_membership);
                let internal = to_internal::start_request_with_identities(
                    start,
                    &ctx,
                    self.clock().now(),
                    self.identities().as_ref(),
                )?;

                // Wait-policy defaulting matches standalone update
                // (`update_workflow_execution` above): Unspecified waits for
                // Completed. The gRPC translation refuses ADMITTED as the
                // update operation's own fault; a request built another way
                // is refused here.
                let wait_policy = match req.update.wait_policy {
                    crate::translate::UpdateWaitPolicyDto::Unspecified
                    | crate::translate::UpdateWaitPolicyDto::Completed => {
                        UpdateWaitPolicy::Completed
                    }
                    crate::translate::UpdateWaitPolicyDto::Accepted => UpdateWaitPolicy::Accepted,
                    crate::translate::UpdateWaitPolicyDto::Admitted => {
                        return Ok(ExecuteMultiOperationOutcome::Failed(
                            MultiOperationFailure::Update {
                                started: false,
                                error: update_admitted_wait_not_supported(),
                            },
                        ));
                    }
                };
                // The update's own RequestContext, as for a standalone update:
                // its identity is the update's `meta.identity`, not the
                // start's.
                let update_request = RequestContext {
                    request_id: tokeira_types::RequestId(self.identities().next_uuid().to_string()),
                    caller_identity: req.update.identity.clone(),
                    principal: ctx.event_principal(),
                    received_at: self.clock().now(),
                };

                let update = AdmittedUpdateRequest {
                    update_id: req.update.update_id,
                    identity: req.update.identity.unwrap_or_default(),
                    update_name: req.update.update_name,
                    header: req.update.header,
                    input: req.update.input,
                    request_id: req.update.request_id,
                    completion_callbacks: req.update.completion_callbacks,
                    links: req.update.links,
                };
                let refusals = tokeira_runtime::NewRunRefusals {
                    history: req.start_new_run_refusal,
                    pinned_version_membership,
                    own: None,
                };
                // Only lease acquisition can restart both legs. Keep the
                // operation-specific errors intact, including the start error
                // on exhaustion (service/history/api/multioperation/api.go:286-300 @ v1.32.0).
                let outcome = self
                    .retry_moved(|| async {
                        match self
                            .runtime
                            .execute_multi_operation(
                                internal.clone(),
                                update.clone(),
                                update_request.clone(),
                                req.update.timeout,
                                wait_policy.clone(),
                                req.update.request_bytes,
                                req.update.callbacks_without_request_id,
                                refusals.clone(),
                            )
                            .await
                        {
                            Err(error) if error.is::<tokeira_runtime::CurrentRunChanged>() => {
                                Err(AttemptError::Moved)
                            }
                            result => Ok(result),
                        }
                    })
                    .await;
                let outcome = match outcome {
                    Ok(result) => result,
                    Err(error) => {
                        return Ok(ExecuteMultiOperationOutcome::Failed(
                            MultiOperationFailure::Start(error),
                        ));
                    }
                };
                match outcome {
                    Ok(result) => {
                        let last_event_id =
                            read_last_event_id(self.repo.as_ref(), result.run_key).await?;
                        self.notify_history_run_key(result.run_key, last_event_id)
                            .await;
                        Ok(ExecuteMultiOperationOutcome::Completed(
                            ExecuteMultiOperationResponse {
                                run_id: result.run_id,
                                first_execution_run_id: result.first_execution_run_id,
                                started: result.started,
                                update_already_completed: result.update_already_completed,
                                status: result.execution_status,
                                update: from_internal::update_response(result.update),
                            },
                        ))
                    }
                    Err(error) => match error.downcast::<MultiOperationError>() {
                        // Start leg rejected by conflict/reuse policy: op0
                        // carries the SAME `WorkflowExecutionAlreadyStarted`
                        // error standalone start produces for that reason
                        // (Req 4.2); op1 aborts as the sibling.
                        Ok(MultiOperationError::StartRejected {
                            run_id,
                            first_execution_run_id,
                            start_request_id,
                            reason,
                            ..
                        }) => Ok(ExecuteMultiOperationOutcome::Failed(
                            MultiOperationFailure::Start(EdgeError::WorkflowStartRejected {
                                message: start_reject_message(reason, &workflow_id, run_id),
                                run_id: run_id.0.to_string(),
                                first_execution_run_id: first_execution_run_id.0.to_string(),
                                start_request_id,
                            }),
                        )),
                        // The call goes to the start, and history's checks of
                        // the start, or where a run is about to start a
                        // refusal of Tokeira's own, refuse it: the start's own
                        // error, with the update aborted
                        // (service/history/api/multioperation/api.go:344-353
                        // @ v1.32.0).
                        Ok(MultiOperationError::StartRefused { message }) => {
                            Ok(ExecuteMultiOperationOutcome::Failed(
                                MultiOperationFailure::Start(EdgeError::BadRequest(message)),
                            ))
                        }
                        // The same, for a pinned version that is not present
                        // in the task queue: a FailedPrecondition
                        // (common/worker_versioning/worker_versioning.go:722-746
                        // @ v1.32.0).
                        Ok(MultiOperationError::StartVersionRefused(error)) => Ok(
                            ExecuteMultiOperationOutcome::Failed(MultiOperationFailure::Start(
                                crate::grpc::runtime_adapter::registry_error_to_edge(error),
                            )),
                        ),
                        // A closed run deduplicated the start, so no run was
                        // started for the update: the start's own Unavailable,
                        // with the update aborted
                        // (service/history/api/multioperation/api.go:354-367
                        // @ v1.32.0). A start that kept losing the current run
                        // to other calls started nothing either. It is
                        // Unavailable by choice, since the caller can try
                        // again; v1.32.0 answers Unknown at the first refused
                        // create (api.go:344-353, 399-418 @ v1.32.0).
                        Ok(
                            error @ (MultiOperationError::StartDeduped
                            | MultiOperationError::StartLost),
                        ) => Ok(ExecuteMultiOperationOutcome::Failed(
                            MultiOperationFailure::Start(EdgeError::ServiceUnavailable(
                                error.to_string(),
                            )),
                        )),
                        // The start would create a run while the engine is
                        // overloaded: the start leg carries the overloaded
                        // refusal and the update aborts as the sibling, as
                        // any start-leg error does
                        // (service/history/api/multioperation/api.go:344-353
                        // @ v1.32.0).
                        Ok(MultiOperationError::StartRefusedForLoad(refused)) => Ok(
                            ExecuteMultiOperationOutcome::Failed(MultiOperationFailure::Start(
                                EdgeError::StartRefusedForLoad(refused.to_string()),
                            )),
                        ),
                        // Update leg failed: run its source through the same
                        // anyhow→EdgeError pipeline standalone update uses so
                        // typed aborts (NotFound closing-abort,
                        // ResourceExhausted WorkflowClosing) keep their codes
                        // and details (Req 4.6).
                        Ok(MultiOperationError::UpdateFailed { started, source }) => Ok(
                            ExecuteMultiOperationOutcome::Failed(MultiOperationFailure::Update {
                                started,
                                error: public_start_error(map_update_lifecycle_error(
                                    source,
                                    &req.namespace,
                                    &workflow_id,
                                    None,
                                )),
                            }),
                        ),
                        // Anything else is a plain edge failure with no
                        // structured multi-operation detail, matching the
                        // frontend, which only wraps per-operation errors.
                        Err(error) => Err(EdgeError::from(error)),
                    },
                }
            },
        )
        .await
        // A start that failed inside a well-formed answer failed all the same.
        .map(|outcome| match outcome {
            ExecuteMultiOperationOutcome::Failed(MultiOperationFailure::Start(error)) => {
                ExecuteMultiOperationOutcome::Failed(MultiOperationFailure::Start(
                    public_start_error(error),
                ))
            }
            outcome => outcome,
        })
        .map_err(public_start_error)
    }

    // ── Activity endpoints ──

    pub async fn poll_activity_task_queue(
        &self,
        headers: &HeaderMap,
        req: PollActivityTaskQueueRequest,
    ) -> EdgeResult<Option<PollActivityTaskQueueResponse>> {
        match self
            .poll_activity_task_queue_inner(headers, req, None, None, None)
            .await?
        {
            ActivityPollResult::Workflow(response) => Ok(response),
            ActivityPollResult::Standalone(_) => unreachable!("no standalone bridge supplied"),
        }
    }

    /// Admit an activity task poll: authorize it, take its place under the emergency poll
    /// cap, and run the poll's own checks.
    ///
    /// The caller keeps the returned permit for as long as the poll is open, across both
    /// the standalone-activity pickup and the workflow-activity wait, so a poll over the
    /// cap is refused before it can claim either kind of task.
    pub(crate) async fn admit_activity_task_queue_poll(
        &self,
        headers: &HeaderMap,
        req: &PollActivityTaskQueueRequest,
    ) -> EdgeResult<(EdgeContext, LongPollPermit)> {
        let context = self
            .interceptors
            .begin_worker_preflight(
                headers,
                Some(&req.namespace),
                Action::PollActivityTaskQueue,
                true,
            )
            .await?;
        self.interceptors
            .authorize_worker_target(
                &context,
                Action::PollActivityTaskQueue,
                crate::interceptors::normalize_worker_poll_target(
                    &req.task_queue,
                    req.normal_task_queue.as_deref(),
                    req.is_sticky,
                    req.scoped_versioned,
                    req.deployment.as_ref().map(|value| value.0.as_str()),
                    req.build_id.as_ref().map(|value| value.0.as_str()),
                    tokeira_types::WorkerTaskClass::Activity,
                ),
            )
            .await?;
        // Count the poll where v1.32.0 does: straight after authorization, before any check
        // of the poll's own (see `LongPollGate`).
        let permit = self.long_polls.try_acquire()?;
        crate::long_poll::validate_task_poll_timeout(
            req.caller_deadline,
            tokio::time::Instant::now(),
        )?;
        // Activity polls check the queue first, before either delivery path
        // can claim work (service/frontend/workflow_handler.go:1341-1369 @ v1.32.0).
        validate_poll_task_queue(
            req.task_queue_present,
            &req.task_queue,
            req.normal_task_queue.as_deref(),
        )?;
        check_worker_identity(&req.worker_identity)?;
        validate_poll_versioning(
            &req.versioning,
            req.is_sticky,
            req.normal_task_queue.as_deref(),
            req.scoped_versioned,
            req.deployment.as_ref().map(|value| value.0.as_str()),
            req.build_id.as_ref().map(|value| value.0.as_str()),
        )?;
        self.record_scoped_worker_poll_session(
            &context,
            Action::PollActivityTaskQueue,
            &req.namespace,
            &req.worker_instance_key,
            &req.worker_identity,
            &req.task_queue,
            req.normal_task_queue.as_deref(),
            req.is_sticky,
            Some(&req.worker_control_task_queue),
        )?;
        Ok((context, permit))
    }

    /// Run an activity poll that `admit_activity_task_queue_poll` already admitted.
    ///
    /// The caller holds the admission's `LongPollPermit` until this future ends, so the
    /// poll keeps its place under the emergency poll cap for as long as it is open.
    pub(crate) async fn poll_activity_task_queue_admitted(
        &self,
        headers: &HeaderMap,
        req: PollActivityTaskQueueRequest,
        context: EdgeContext,
        standalone: Option<&ActivityBridge>,
        deadline: tokio::time::Instant,
    ) -> EdgeResult<ActivityPollResult> {
        self.poll_activity_task_queue_inner(
            headers,
            req,
            Some(context),
            standalone,
            standalone.map(|_| deadline),
        )
        .await
    }

    async fn poll_activity_task_queue_inner(
        &self,
        headers: &HeaderMap,
        req: PollActivityTaskQueueRequest,
        admitted: Option<EdgeContext>,
        standalone: Option<&ActivityBridge>,
        poll_deadline: Option<tokio::time::Instant>,
    ) -> EdgeResult<ActivityPollResult> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "poll_activity_task_queue",
            Some(namespace_label.as_str()),
            None,
            async move {
                // An admitted poll's caller holds its permit; otherwise this future does, so
                // every end of the poll, the caller's disconnect included, releases its place.
                let (ctx, _permit) = match admitted {
                    Some(context) => (context, None),
                    None => {
                        let (context, permit) =
                            self.admit_activity_task_queue_poll(headers, &req).await?;
                        (context, Some(permit))
                    }
                };
                let target = ctx
                    .claims
                    .as_ref()
                    .and_then(|claims| claims.worker_scope.as_ref())
                    .map(|scope| tokeira_chasm::DeploymentVersionTarget {
                        deployment_name: scope.deployment_name().to_owned(),
                        build_id: scope.build_id().to_owned(),
                    });
                // Both activity kinds use matching's activity queue, including a
                // queue's first dispatch (chasm/lib/activity/activity_tasks.go:62-79
                // and service/matching/matching_engine.go:632-668,972-1010 @ v1.32.0).
                // Preserve standalone priority when work is already queued. Pickup
                // completes its durable start before any other claim is attempted.
                // The queue is the one of the namespace this poll was admitted for.
                let namespace_id = resolved_namespace_id(&ctx, &req.namespace)?;
                let activity_namespace = namespace_id.0.to_string();
                if let Some(bridge) = standalone
                    && let Some(task) = bridge
                        .poll_activity_task_with_headers(
                            &activity_namespace,
                            &req.task_queue,
                            &req.worker_identity,
                            target.as_ref(),
                            headers,
                        )
                        .await?
                {
                    return Ok(ActivityPollResult::Standalone(task));
                }
                let workflow_namespace = ctx
                    .namespace
                    .as_ref()
                    .map(|namespace| namespace.name.clone())
                    .ok_or_else(|| {
                        EdgeError::Internal(
                            "activity poll admission returned no namespace".to_owned(),
                        )
                    })?;

                ensure_local(
                    self.router
                        .route_task_queue(ctx.namespace_id()?, &req.task_queue, TaskKind::Activity)
                        .await?,
                )?;

                // Answer empty at once when the caller's deadline leaves no more than the
                // tail room: an empty response is a success the SDK re-polls at once, a
                // deadline error one it backs off from. The frontend checks after admission
                // and before registering the poller
                // (`service/frontend/workflow_handler.go:1367-1369 @ v1.32.0`).
                // A caller that built the deadline
                // already drew this poll's jitter; otherwise it is drawn here (`pollTask`,
                // `service/matching/matching_engine.go:3036-3050 @ v1.32.0`).
                let poll_cap = activity_poll_cap(&req);
                let Some(deadline) = poll_deadline.or_else(|| {
                    crate::long_poll::task_poll_deadline(
                        req.caller_deadline,
                        tokio::time::Instant::now(),
                        self.long_polls.task_poll_timeout(poll_cap()),
                    )
                }) else {
                    return Ok(ActivityPollResult::Workflow(None));
                };
                let waits_unversioned = waits_unversioned(req.is_sticky, is_scoped_worker(&ctx));
                let poller_queue = queue_key_for_poll(
                    namespace_id,
                    &req.task_queue,
                    TaskKind::Activity,
                    req.deployment.clone().filter(|_| !waits_unversioned),
                    req.build_id.clone().filter(|_| !waits_unversioned),
                );
                let poller = self.poller_registry.register_task(
                    poller_queue.clone(),
                    WorkerIdentity(req.worker_identity.clone()),
                    self.clock().now(),
                    false,
                    req.worker_rate_limit,
                    req.versioning.clone(),
                );
                self.record_worker_poll(
                    namespace_id,
                    &req.task_queue,
                    WorkerTaskClass::Activity,
                    &req.worker_identity,
                    poller_queue.deployment.as_ref(),
                    poller_queue.build_id.as_ref(),
                );
                if let (Some(worker_deployments), Some(deployment), Some(build_id)) = (
                    self.worker_deployments.as_ref(),
                    req.deployment.as_ref(),
                    req.build_id.as_ref(),
                ) {
                    register_poll_with_deadline(
                        worker_deployments.as_ref(),
                        deadline,
                        req.caller_deadline,
                        RegisterPolledDeployment {
                            namespace_id: ctx.namespace_id()?,
                            deployment_name: DeploymentName(deployment.0.clone()),
                            build_id: tokeira_storage::BuildId(build_id.0.clone()),
                            task_queue: registered_queue(
                                &req.task_queue,
                                req.normal_task_queue.as_deref(),
                            ),
                            task_queue_type: DeploymentTaskQueueType::Activity,
                            identity: req.worker_identity.clone(),
                        },
                    )
                    .await?;
                }
                let forwarding = crate::grpc::activity_dispatch::ForwardedActivityPoll {
                    headers: self.interceptors.forwarding_headers(headers),
                    namespace: req.namespace.clone(),
                    scoped_versioned: req.scoped_versioned,
                };
                let preflight = crate::grpc::activity_dispatch::ActivityResponsePreflight::new(
                    ctx.clone(),
                    workflow_namespace.clone(),
                    namespace_id,
                );
                let caller_deadline = req.caller_deadline;
                // A discarded task restarts the wait, and the end of that fresh wait is
                // kept here: a standalone wake that finds no work re-enters the poll,
                // which must resume the wait it is in, not the one it began with.
                let wait_ends = std::sync::Mutex::new(deadline);
                let wait_end = || *wait_ends.lock().expect("poll wait end lock poisoned");
                let rewait = || {
                    let wait = self.long_polls.task_poll_wait(caller_deadline, poll_cap());
                    *wait_ends.lock().expect("poll wait end lock poisoned") =
                        tokio::time::Instant::now() + wait;
                    wait
                };
                let internal = to_internal::poll_activity_request(req, &ctx)?;
                // One future for the whole poll: a wake by standalone work must not
                // begin the wait for a settled route anew.
                let mut moved = self.router.task_queue_moved(
                    namespace_id,
                    &poller_queue.task_queue.0,
                    TaskKind::Activity,
                );
                // A worker rate limit delays the match and counts toward the
                // poll wait (service/matching/task_queue_partition_manager.go:846-851 @ v1.32.0).
                let poll_started = tokio::time::Instant::now();
                if poller_queue.deployment.is_some() {
                    self.runtime.reroute_waiting_tasks(&poller_queue).await;
                }
                if let Some(rate) = internal.worker_rate_limit {
                    let config_key = TaskQueueConfigKey {
                        namespace_id: internal.queue.namespace_id,
                        task_queue: internal.queue.task_queue.clone(),
                        kind: TaskQueueConfigKind::Activity,
                    };
                    let config = self
                        .task_queue_config_store
                        .get(&config_key)
                        .await
                        .map_err(task_queue_config_store_error_to_edge)?;
                    let worker_rate = worker_rate_limit_when_api_unset(Some(rate), config.as_ref());

                    // Matching selects exactly one rate source: API config has
                    // highest priority, then the poller's worker rate, then the
                    // system default. Applying the first two independently
                    // would incorrectly take their minimum and keep a stale
                    // worker schedule after API unset
                    // (`service/matching/task_queue_partition_manager.go:837-846`
                    // and `service/matching/ratelimit_manager.go:135-167 @ v1.32.0`).
                    if let Some(worker_rate) = worker_rate {
                        let acquired = tokio::select! {
                            biased;
                            acquired = self.task_queue_rate_limiter.acquire(
                                internal.queue.namespace_id,
                                internal.queue.task_queue.clone(),
                                worker_rate,
                                deadline.saturating_duration_since(tokio::time::Instant::now()),
                                self.runtime.observe_worker_rate_limit(&internal.queue),
                            ) => acquired,
                            // The slot stays taken at a node that gets no more tasks for
                            // the queue. The new home keeps its own schedule.
                            _ = moved.as_mut() => false,
                            // The poll has no task yet, so a stop ends it here.
                            () = self.long_polls.stopped() => false,
                        };
                        if !acquired {
                            poller.completed(self.clock().now());
                            return Ok(ActivityPollResult::Workflow(None));
                        }
                    } else {
                        self.task_queue_rate_limiter
                            .clear(internal.queue.namespace_id, &internal.queue.task_queue)
                            .await;
                    }
                }
                // The runtime evaluates durable rules when the broker offer is about to become a
                // Started transition. Poll admission deliberately carries no CRUD-gate decision.
                // The poll runs in parts when standalone work wakes it; each
                // part carries the last part's match on (`scope_poll_match`).
                let mut matched = None;
                let mut waited = false;
                let started = loop {
                    let mut wake_result = None;
                    let poll = self.runtime.poll_activity_task_until_woken(
                        internal.queue.clone(),
                        waits_unversioned,
                        internal.worker_identity.clone(),
                        wait_end().saturating_duration_since(tokio::time::Instant::now()),
                        caller_deadline,
                        &rewait,
                        Box::pin(async {
                            let standalone_work = async {
                                match standalone {
                                    Some(bridge) => {
                                        bridge
                                            .wait_for_pollable_activity(
                                                &activity_namespace,
                                                &internal.queue.task_queue.0,
                                                target.as_ref(),
                                            )
                                            .await
                                    }
                                    None => std::future::pending().await,
                                }
                            };
                            tokio::select! {
                                result = standalone_work => wake_result = Some(result),
                                // No result: the poll ends as at the end of its wait.
                                _ = moved.as_mut() => {}
                            }
                        }),
                    );
                    let (started, part_matched) = tokeira_runtime::scope_poll_match(
                        matched,
                        crate::grpc::activity_dispatch::FORWARDED_ACTIVITY_POLL.scope(
                            forwarding.clone(),
                            tokeira_runtime::scope_activity_start_response(preflight.clone(), poll),
                        ),
                    )
                    .await;
                    matched = part_matched;
                    // To the runtime each part is a new poll, which it refuses if the
                    // queue's home has left. This one has waited, so it ends empty, as in
                    // v1.32.0 when its queue unloads
                    // (service/matching/pri_matcher.go:633-645 @ v1.32.0). It ends empty
                    // too if the start of its task was refused because the shard of the
                    // task's run has left. That shard's next owner offers the task again.
                    let started = match started {
                        Err(error) if waited && error.is::<tokeira_runtime::NotShardOwner>() => {
                            Ok(None)
                        }
                        started => started,
                    };
                    waited = true;
                    // The runtime observes the wake only with no offer held. A start
                    // that wins must be served even if standalone work arrived meanwhile.
                    if !matches!(started, Ok(None)) {
                        break started;
                    }
                    let Some(wake_result) = wake_result else {
                        break started;
                    };
                    wake_result?;
                    if tokio::time::Instant::now() >= wait_end() {
                        break Ok(None);
                    }
                    if let Some(bridge) = standalone
                        && let Some(task) = bridge
                            .poll_activity_task_with_headers(
                                &activity_namespace,
                                &internal.queue.task_queue.0,
                                &internal.worker_identity.0,
                                target.as_ref(),
                                headers,
                            )
                            .await?
                    {
                        poller.completed(self.clock().now());
                        return Ok(ActivityPollResult::Standalone(task));
                    }
                    // Another poller or a stale dispatch can consume the wake. Keep
                    // this poll's current wait, admission, rate slot and permit.
                };
                let started = started.map_err(EdgeError::from)?;
                let scaling_decision = if started.is_some()
                    && let Some(matched) = matched
                {
                    let recent_pollers = poller.recent_count(self.clock().now());
                    self.runtime
                        .activity_poller_scaling_decision(
                            &poller_queue,
                            &matched,
                            poll_started,
                            recent_pollers,
                        )
                        .await
                } else {
                    None
                };

                // An ordinary timeout also refreshes history. Dropping the
                // handler on cancellation skips it (service/matching/task_queue_partition_manager.go:853-857 @ v1.32.0).
                poller.completed(self.clock().now());

                match started {
                    Some(started) => {
                        let mut response = from_internal::poll_activity_response(
                            started.clone(),
                            namespace_id,
                            &workflow_namespace,
                        )
                        .map_err(EdgeError::from)?;
                        response.poller_scaling_decision = scaling_decision;
                        if is_scoped_worker(&ctx) {
                            self.register_scoped_task_provenance(
                                &ctx,
                                Action::PollActivityTaskQueue,
                                &response.task_token,
                                &started.origin,
                                activity_task_deadline(&started)?,
                            )
                            .await?;
                        }
                        Ok(ActivityPollResult::Workflow(Some(response)))
                    }
                    None => Ok(ActivityPollResult::Workflow(None)),
                }
            },
        )
        .await
    }

    /// Direct callers supply the original headers and token for admission.
    pub async fn respond_activity_task_completed(
        &self,
        headers: &HeaderMap,
        mut req: RespondActivityTaskCompletedRequest,
    ) -> EdgeResult<RespondActivityTaskCompletedResponse> {
        let reply = self
            .admit_activity_reply(
                headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondActivityTaskCompleted,
                None,
            )
            .await?;
        self.respond_activity_task_completed_admitted(headers, reply, req)
            .await
    }

    /// Apply the admitted completion after the wire result has passed size checks.
    pub(crate) async fn respond_activity_task_completed_admitted(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<ActivityReplyToken<'_>>,
        req: RespondActivityTaskCompletedRequest,
    ) -> EdgeResult<RespondActivityTaskCompletedResponse> {
        self.observe_edge_call(
            headers,
            "respond_activity_task_completed",
            None,
            None,
            async move {
                reply.require_action(Action::RespondActivityTaskCompleted)?;
                let (token, ctx, provenance) = self.workflow_activity_reply(reply).await?;
                // service/frontend/workflow_handler.go:1656-1658 @ v1.32.0.
                check_worker_identity(&req.identity)?;
                let request =
                    activity_control_request_context(&ctx, &req.identity, ctx.received_at);
                let _outcome = self
                    .runtime
                    .complete_activity_task(
                        token.clone(),
                        req.result,
                        Some(tokeira_types::WorkerIdentity(req.identity)),
                        request,
                    )
                    .await
                    .map_err(EdgeError::from)?;
                self.delete_consumed_task_provenance(
                    provenance,
                    Action::RespondActivityTaskCompleted,
                )
                .await;
                self.notify_history_run_key(
                    token.run_key,
                    read_last_event_id(self.repo.as_ref(), token.run_key).await?,
                )
                .await;

                Ok(RespondActivityTaskCompletedResponse)
            },
        )
        .await
    }

    /// Direct callers supply the original headers and token for admission.
    pub async fn respond_activity_task_failed(
        &self,
        headers: &HeaderMap,
        mut req: RespondActivityTaskFailedRequest,
    ) -> EdgeResult<RespondActivityTaskFailedResponse> {
        let reply = self
            .admit_activity_reply(
                headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondActivityTaskFailed,
                None,
            )
            .await?;
        self.respond_activity_task_failed_admitted(headers, reply, req)
            .await
    }

    /// A server failure synthesized for an oversized reply retains the original API and provenance.
    pub(crate) async fn respond_activity_task_failed_admitted(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<ActivityReplyToken<'_>>,
        req: RespondActivityTaskFailedRequest,
    ) -> EdgeResult<RespondActivityTaskFailedResponse> {
        self.observe_edge_call(
            headers,
            "respond_activity_task_failed",
            None,
            None,
            async move {
                let action = reply.action;
                let (token, ctx, provenance) = self.workflow_activity_reply(reply).await?;
                // A failure that is present must be an application failure,
                // then the identity's length
                // (service/frontend/workflow_handler.go:1851-1857 @ v1.32.0).
                if req.non_application_failure {
                    return Err(EdgeError::BadRequest(
                        crate::grpc::translate::FAILURE_MUST_HAVE_APPLICATION_FAILURE_INFO
                            .to_owned(),
                    ));
                }
                check_worker_identity(&req.identity)?;
                let request =
                    activity_control_request_context(&ctx, &req.identity, ctx.received_at);
                self.runtime
                    .fail_activity_task(
                        token.clone(),
                        req.failure,
                        req.failure_classification,
                        req.last_heartbeat_details,
                        Some(tokeira_types::WorkerIdentity(req.identity)),
                        request,
                    )
                    .await
                    .map_err(EdgeError::from)?;
                self.delete_consumed_task_provenance(provenance, action)
                    .await;
                self.notify_history_run_key(
                    token.run_key,
                    read_last_event_id(self.repo.as_ref(), token.run_key).await?,
                )
                .await;

                Ok(RespondActivityTaskFailedResponse)
            },
        )
        .await
    }

    /// `RespondWorkflowTaskFailed`. Routing on cause happens in the runtime:
    /// `GrpcMessageTooLarge` force-close-terminates the run
    /// (`respondworkflowtaskfailed/api.go:88 @ v1.32.0`); other causes take
    /// the WFT-failed retry path.
    pub async fn respond_workflow_task_failed(
        &self,
        headers: &HeaderMap,
        namespace: String,
        task_token: Vec<u8>,
        failure_cause: tokeira_kernel::WorkflowTaskFailedCause,
        failure_details: Option<tokeira_types::Payload>,
        identity: String,
    ) -> EdgeResult<()> {
        let reply = self
            .admit_workflow_reply(
                headers,
                &namespace,
                task_token,
                Action::RespondWorkflowTaskFailed,
            )
            .await?;
        self.respond_workflow_task_failed_admitted(
            headers,
            reply,
            failure_cause,
            failure_details,
            identity,
        )
        .await
    }

    /// Local fallback after owner lookup must retain the original caller.
    pub(crate) async fn respond_workflow_task_failed_admitted(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<tokeira_types::WorkflowTaskToken>,
        failure_cause: tokeira_kernel::WorkflowTaskFailedCause,
        failure_details: Option<tokeira_types::Payload>,
        identity: String,
    ) -> EdgeResult<()> {
        self.observe_edge_call(
            headers,
            "respond_workflow_task_failed",
            None,
            None,
            async move {
                reply.require_action(Action::RespondWorkflowTaskFailed)?;
                self.validate_legacy_task_namespace(
                    &reply.context,
                    reply.token_namespace_id,
                    reply.token.run_key,
                )
                .await?;
                let WorkerReply {
                    token,
                    context: ctx,
                    provenance,
                    ..
                } = reply;
                // service/frontend/workflow_handler.go:1281-1283 @ v1.32.0.
                check_worker_identity(&identity)?;

                let run_key = token.run_key;
                self.runtime
                    .fail_workflow_task(
                        token,
                        failure_cause,
                        failure_details,
                        tokeira_types::WorkerIdentity(identity),
                        tokeira_types::RequestContext {
                            request_id: tokeira_types::RequestId(
                                ctx.request_id.as_str().to_string(),
                            ),
                            caller_identity: None,
                            principal: ctx.event_principal(),
                            received_at: self.clock().now(),
                        },
                        self.clock().now(),
                    )
                    .await
                    .map_err(EdgeError::from)?;
                self.delete_consumed_task_provenance(provenance, Action::RespondWorkflowTaskFailed)
                    .await;
                self.notify_history_run_key(
                    run_key,
                    read_last_event_id(self.repo.as_ref(), run_key).await?,
                )
                .await;

                Ok(())
            },
        )
        .await
    }

    /// Direct callers supply the original headers and token for admission.
    pub async fn record_activity_task_heartbeat(
        &self,
        headers: &HeaderMap,
        mut req: RecordActivityTaskHeartbeatRequest,
    ) -> EdgeResult<RecordActivityTaskHeartbeatResponse> {
        let reply = self
            .admit_activity_reply(
                headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RecordActivityTaskHeartbeat,
                None,
            )
            .await?;
        self.record_activity_task_heartbeat_admitted(headers, reply, req)
            .await
    }

    /// A successful heartbeat leaves its scoped grant live for the terminal reply.
    pub(crate) async fn record_activity_task_heartbeat_admitted(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<ActivityReplyToken<'_>>,
        req: RecordActivityTaskHeartbeatRequest,
    ) -> EdgeResult<RecordActivityTaskHeartbeatResponse> {
        self.observe_edge_call(
            headers,
            "record_activity_task_heartbeat",
            None,
            None,
            async move {
                reply.require_action(Action::RecordActivityTaskHeartbeat)?;
                let (token, _, _) = self.workflow_activity_reply(reply).await?;

                let outcome = self
                    .runtime
                    .record_activity_heartbeat(
                        token,
                        req.details,
                        worker_identity_from_request(req.identity),
                    )
                    .await
                    .map_err(EdgeError::from)?;

                Ok(RecordActivityTaskHeartbeatResponse {
                    cancel_requested: outcome.cancel_requested,
                    activity_paused: outcome.activity_paused,
                    activity_reset: outcome.activity_reset,
                })
            },
        )
        .await
    }

    /// Direct callers supply the original headers and token for admission.
    pub async fn respond_activity_task_canceled(
        &self,
        headers: &HeaderMap,
        mut req: RespondActivityTaskCanceledRequest,
    ) -> EdgeResult<RespondActivityTaskCanceledResponse> {
        let reply = self
            .admit_activity_reply(
                headers,
                &req.namespace,
                std::mem::take(&mut req.task_token),
                Action::RespondActivityTaskCanceled,
                None,
            )
            .await?;
        self.respond_activity_task_canceled_admitted(headers, reply, req)
            .await
    }

    /// Apply the admitted cancellation after the wire details have passed size checks.
    pub(crate) async fn respond_activity_task_canceled_admitted(
        &self,
        headers: &HeaderMap,
        reply: WorkerReply<ActivityReplyToken<'_>>,
        req: RespondActivityTaskCanceledRequest,
    ) -> EdgeResult<RespondActivityTaskCanceledResponse> {
        self.observe_edge_call(
            headers,
            "respond_activity_task_canceled",
            None,
            None,
            async move {
                reply.require_action(Action::RespondActivityTaskCanceled)?;
                let (token, ctx, provenance) = self.workflow_activity_reply(reply).await?;
                // service/frontend/workflow_handler.go:2072-2074 @ v1.32.0.
                check_worker_identity(&req.identity)?;
                let request =
                    activity_control_request_context(&ctx, &req.identity, ctx.received_at);
                let outcome = self
                    .runtime
                    .cancel_activity_task(
                        token.clone(),
                        req.details,
                        worker_identity_from_request(req.identity),
                        request,
                    )
                    .await
                    .map_err(EdgeError::from)?;
                self.delete_consumed_task_provenance(
                    provenance,
                    Action::RespondActivityTaskCanceled,
                )
                .await;
                self.notify_history_run_key(token.run_key, outcome.last_event_id)
                    .await;

                Ok(RespondActivityTaskCanceledResponse)
            },
        )
        .await
    }

    pub async fn record_activity_task_heartbeat_by_id(
        &self,
        headers: &HeaderMap,
        req: RecordActivityTaskHeartbeatByIdRequest,
    ) -> EdgeResult<RecordActivityTaskHeartbeatByIdResponse> {
        let namespace = req.namespace.clone();
        self.observe_namespace_call(
            headers,
            &namespace,
            Action::RecordActivityTaskHeartbeatById,
            |ctx| self.record_activity_task_heartbeat_by_id_admitted(ctx, req),
        )
        .await
    }

    pub(crate) async fn record_activity_task_heartbeat_by_id_admitted(
        &self,
        ctx: EdgeContext,
        req: RecordActivityTaskHeartbeatByIdRequest,
    ) -> EdgeResult<RecordActivityTaskHeartbeatByIdResponse> {
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let run_key = self
            .resolve_execution_run_key(&req.namespace, &req.workflow_id, req.run_id.as_deref())
            .await?;
        let outcome = self
            .runtime
            .record_activity_heartbeat_by_id(
                run_key,
                &req.activity_id,
                req.details,
                worker_identity_from_request(req.identity),
            )
            .await
            .map_err(|error| {
                self.map_by_id_activity_error(
                    error,
                    &req.namespace,
                    &req.workflow_id,
                    &req.activity_id,
                )
            })?;
        Ok(RecordActivityTaskHeartbeatByIdResponse {
            cancel_requested: outcome.cancel_requested,
            activity_paused: outcome.activity_paused,
            activity_reset: outcome.activity_reset,
        })
    }

    pub async fn respond_activity_task_completed_by_id(
        &self,
        headers: &HeaderMap,
        req: RespondActivityTaskCompletedByIdRequest,
    ) -> EdgeResult<RespondActivityTaskCompletedByIdResponse> {
        let namespace = req.namespace.clone();
        self.observe_namespace_call(
            headers,
            &namespace,
            Action::RespondActivityTaskCompletedById,
            |ctx| self.respond_activity_task_completed_by_id_admitted(ctx, req),
        )
        .await
    }

    pub(crate) async fn respond_activity_task_completed_by_id_admitted(
        &self,
        ctx: EdgeContext,
        req: RespondActivityTaskCompletedByIdRequest,
    ) -> EdgeResult<RespondActivityTaskCompletedByIdResponse> {
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let request = activity_control_request_context(&ctx, &req.identity, ctx.received_at);
        let run_key = self
            .resolve_execution_run_key(&req.namespace, &req.workflow_id, req.run_id.as_deref())
            .await?;
        let outcome = self
            .runtime
            .complete_activity_task_by_id(
                run_key,
                &req.activity_id,
                req.result,
                worker_identity_from_request(req.identity),
                request,
            )
            .await
            .map_err(|error| {
                self.map_by_id_activity_error(
                    error,
                    &req.namespace,
                    &req.workflow_id,
                    &req.activity_id,
                )
            })?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(RespondActivityTaskCompletedByIdResponse)
    }

    pub async fn respond_activity_task_failed_by_id(
        &self,
        headers: &HeaderMap,
        req: RespondActivityTaskFailedByIdRequest,
    ) -> EdgeResult<RespondActivityTaskFailedByIdResponse> {
        let namespace = req.namespace.clone();
        self.observe_namespace_call(
            headers,
            &namespace,
            Action::RespondActivityTaskFailedById,
            |ctx| self.respond_activity_task_failed_by_id_admitted(ctx, req),
        )
        .await
    }

    pub(crate) async fn respond_activity_task_failed_by_id_admitted(
        &self,
        ctx: EdgeContext,
        req: RespondActivityTaskFailedByIdRequest,
    ) -> EdgeResult<RespondActivityTaskFailedByIdResponse> {
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let request = activity_control_request_context(&ctx, &req.identity, ctx.received_at);
        let run_key = self
            .resolve_execution_run_key(&req.namespace, &req.workflow_id, req.run_id.as_deref())
            .await?;
        self.runtime
            .fail_activity_task_by_id(
                run_key,
                &req.activity_id,
                req.failure,
                req.failure_classification,
                req.last_heartbeat_details,
                worker_identity_from_request(req.identity),
                request,
            )
            .await
            .map_err(|error| {
                self.map_by_id_activity_error(
                    error,
                    &req.namespace,
                    &req.workflow_id,
                    &req.activity_id,
                )
            })?;
        self.notify_history_run_key(
            run_key,
            read_last_event_id(self.repo.as_ref(), run_key).await?,
        )
        .await;
        Ok(RespondActivityTaskFailedByIdResponse)
    }

    pub async fn respond_activity_task_canceled_by_id(
        &self,
        headers: &HeaderMap,
        req: RespondActivityTaskCanceledByIdRequest,
    ) -> EdgeResult<RespondActivityTaskCanceledByIdResponse> {
        let namespace = req.namespace.clone();
        self.observe_namespace_call(
            headers,
            &namespace,
            Action::RespondActivityTaskCanceledById,
            |ctx| self.respond_activity_task_canceled_by_id_admitted(ctx, req),
        )
        .await
    }

    pub(crate) async fn respond_activity_task_canceled_by_id_admitted(
        &self,
        ctx: EdgeContext,
        req: RespondActivityTaskCanceledByIdRequest,
    ) -> EdgeResult<RespondActivityTaskCanceledByIdResponse> {
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let request = activity_control_request_context(&ctx, &req.identity, ctx.received_at);
        let run_key = self
            .resolve_execution_run_key(&req.namespace, &req.workflow_id, req.run_id.as_deref())
            .await?;
        let outcome = self
            .runtime
            .cancel_activity_task_by_id(
                run_key,
                &req.activity_id,
                req.details,
                worker_identity_from_request(req.identity),
                request,
            )
            .await
            .map_err(|error| {
                self.map_by_id_activity_error(
                    error,
                    &req.namespace,
                    &req.workflow_id,
                    &req.activity_id,
                )
            })?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(RespondActivityTaskCanceledByIdResponse)
    }

    pub async fn update_activity_options(
        &self,
        headers: &HeaderMap,
        req: UpdateActivityOptionsRequest,
    ) -> EdgeResult<UpdateActivityOptionsResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "update_activity_options",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::UpdateActivityOptions,
                        false,
                    )
                    .await?;
                self.update_activity_options_admitted(ctx, req).await
            },
        )
        .await
    }

    /// Both activity APIs share this operation after admission under their own action.
    pub(crate) async fn update_activity_options_admitted(
        &self,
        ctx: EdgeContext,
        req: UpdateActivityOptionsRequest,
    ) -> EdgeResult<UpdateActivityOptionsResponse> {
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let (req, ctx) = (&req, &ctx);
        let (run_key, (outcome, restored)) = self
            .with_run(
                &req.namespace,
                &req.workflow_id,
                req.run_id.as_deref(),
                |target| async move {
                    let command =
                        build_update_activity_options_command(ctx, req, self.clock().now())?;
                    let outcome = self
                        .runtime
                        .update_activity_options(target.key, command)
                        .await?;
                    Ok(outcome)
                },
            )
            .await?;
        let activity_options = if req.restore_original {
            // The scheduled policy in the response can differ from the one
            // retained for retries (service/history/api/updateactivityoptions/api.go:288-291,359-382 @ v1.32.0).
            let options = restored.ok_or_else(|| EdgeError::ActivityNotFound {
                namespace: req.namespace.clone(),
                workflow_id: req.workflow_id.clone(),
                activity_id: activity_control_target(req.target.clone()).label(),
            })?;
            crate::translate::ActivityOptions {
                task_queue: Some(options.task_queue.0),
                schedule_to_close_timeout: options.schedule_to_close_timeout,
                schedule_to_start_timeout: options.schedule_to_start_timeout,
                start_to_close_timeout: options.start_to_close_timeout,
                heartbeat_timeout: options.heartbeat_timeout,
                retry_policy: options.retry_policy,
                priority: options.priority.as_ref().map(kernel_priority_to_edge),
            }
        } else {
            self.load_activity_options_for_target(run_key, req).await?
        };
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(UpdateActivityOptionsResponse {
            activity_options: Some(activity_options),
        })
    }

    pub async fn pause_activity(
        &self,
        headers: &HeaderMap,
        req: PauseActivityRequest,
    ) -> EdgeResult<PauseActivityResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "pause_activity",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(headers, Some(&req.namespace), Action::PauseActivity, false)
                    .await?;
                self.pause_activity_admitted(ctx, req).await
            },
        )
        .await
    }

    /// Both activity APIs share this operation after admission under their own action.
    pub(crate) async fn pause_activity_admitted(
        &self,
        ctx: EdgeContext,
        req: PauseActivityRequest,
    ) -> EdgeResult<PauseActivityResponse> {
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let (req, ctx) = (&req, &ctx);
        let (run_key, outcome) = self
            .with_run(
                &req.namespace,
                &req.workflow_id,
                req.run_id.as_deref(),
                |target| async move {
                    let now = self.clock().now();
                    let outcome = self
                        .runtime
                        .pause_activities(
                            target.key,
                            tokeira_kernel::PauseActivityRequest {
                                pause_request_id: req.pause_request_id.clone(),
                                target: activity_control_target(req.target.clone()),
                                identity: req.identity.clone(),
                                reason: req.reason.clone(),
                                rule_id: None,
                                request: activity_control_request_context(ctx, &req.identity, now),
                                now,
                            },
                        )
                        .await?;
                    Ok(outcome)
                },
            )
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(PauseActivityResponse)
    }

    pub async fn unpause_activity(
        &self,
        headers: &HeaderMap,
        req: UnpauseActivityRequest,
    ) -> EdgeResult<UnpauseActivityResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "unpause_activity",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::UnpauseActivity,
                        false,
                    )
                    .await?;
                self.unpause_activity_admitted(ctx, req).await
            },
        )
        .await
    }

    /// Both activity APIs share this operation after admission under their own action.
    pub(crate) async fn unpause_activity_admitted(
        &self,
        ctx: EdgeContext,
        req: UnpauseActivityRequest,
    ) -> EdgeResult<UnpauseActivityResponse> {
        validate_activity_jitter(req.jitter)?;
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let (req, ctx) = (&req, &ctx);
        let (run_key, outcome) = self
            .with_run(
                &req.namespace,
                &req.workflow_id,
                req.run_id.as_deref(),
                |target| async move {
                    let now = self.clock().now();
                    let outcome = self
                        .runtime
                        .unpause_activities(
                            target.key,
                            tokeira_runtime::UnpauseActivitiesRequest {
                                target: activity_control_target(req.target.clone()),
                                reset_attempts: req.reset_attempts,
                                reset_heartbeat: req.reset_heartbeat,
                                jitter: req.jitter,
                                request: activity_control_request_context(ctx, &req.identity, now),
                                now,
                            },
                        )
                        .await?;
                    Ok(outcome)
                },
            )
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(UnpauseActivityResponse)
    }

    pub async fn reset_activity(
        &self,
        headers: &HeaderMap,
        req: ResetActivityRequest,
    ) -> EdgeResult<ResetActivityResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "reset_activity",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(headers, Some(&req.namespace), Action::ResetActivity, false)
                    .await?;
                self.reset_activity_admitted(ctx, req).await
            },
        )
        .await
    }

    /// Both activity APIs share this operation after admission under their own action.
    pub(crate) async fn reset_activity_admitted(
        &self,
        ctx: EdgeContext,
        req: ResetActivityRequest,
    ) -> EdgeResult<ResetActivityResponse> {
        validate_activity_jitter(req.jitter)?;
        self.ensure_run_local(ctx.namespace_id()?, &req.workflow_id)
            .await?;
        let (req, ctx) = (&req, &ctx);
        let (run_key, outcome) = self
            .with_run(
                &req.namespace,
                &req.workflow_id,
                req.run_id.as_deref(),
                |target| async move {
                    let now = self.clock().now();
                    let outcome = self
                        .runtime
                        .reset_activities(
                            target.key,
                            tokeira_runtime::ResetActivitiesRequest {
                                target: activity_control_target(req.target.clone()),
                                reset_heartbeat: req.reset_heartbeat,
                                keep_paused: req.keep_paused,
                                jitter: req.jitter,
                                restore_original_options: req.restore_original_options,
                                request: activity_control_request_context(ctx, &req.identity, now),
                                now,
                            },
                        )
                        .await?;
                    Ok(outcome)
                },
            )
            .await?;
        self.notify_history_run_key(run_key, outcome.last_event_id)
            .await;
        Ok(ResetActivityResponse)
    }

    // ── Advanced workflow endpoints ──

    /// `ResetStickyTaskQueue`: clear the run's sticky affinity (sticky raise
    /// S5). Deliberately leaves any pending sticky-dispatched WFT and its
    /// schedule-to-start deadline in place — v1.32.0's reset only clears
    /// mutable-state stickiness; the dispatched task still times out onto the
    /// normal queue (stickytq leaf 2).
    pub async fn reset_sticky_task_queue(
        &self,
        headers: &HeaderMap,
        namespace: String,
        workflow_id: String,
        run_id: Option<String>,
    ) -> EdgeResult<()> {
        let namespace_label = namespace.clone();
        self.observe_edge_call(
            headers,
            "reset_sticky_task_queue",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&namespace),
                        Action::ResetStickyTaskQueue,
                        false,
                    )
                    .await?;
                self.ensure_run_local(ctx.namespace_id()?, &workflow_id)
                    .await?;
                self.with_run(
                    &namespace,
                    &workflow_id,
                    run_id.as_deref(),
                    |target| async move {
                        self.runtime.reset_sticky_task_queue(target.key).await?;
                        Ok(())
                    },
                )
                .await?;
                Ok(())
            },
        )
        .await
    }

    pub async fn terminate_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: TerminateWorkflowExecutionRequest,
    ) -> EdgeResult<TerminateWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "terminate_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::TerminateWorkflowExecution,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (req, ctx) = (&req, &ctx);
                let (run_key, outcome) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        current_run::target_id(
                            req.run_id.as_deref(),
                            req.first_execution_run_id.as_deref(),
                        ),
                        |target| async move {
                            let internal = to_internal::terminate_request(
                                req.clone(),
                                ctx,
                                self.clock().now(),
                            );
                            let outcome = self
                                .runtime
                                .terminate_workflow(target.key, internal)
                                .await?;
                            Ok(outcome)
                        },
                    )
                    .await?;
                self.notify_history_run_key(run_key, outcome.last_event_id)
                    .await;

                Ok(from_internal::terminate_response(outcome))
            },
        )
        .await
    }

    pub async fn pause_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: PauseWorkflowExecutionRequest,
    ) -> EdgeResult<PauseWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "pause_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::PauseWorkflowExecution,
                        false,
                    )
                    .await?;

                // Gate, then field lengths, then the workflow: nothing about the
                // workflow is examined for a call the gate refuses
                // (`crate::workflow_pause`).
                crate::workflow_pause::admit_pause(
                    &req.namespace,
                    self.workflow_pause_enabled(),
                    &req.reason,
                    req.request_id.as_deref().unwrap_or_default(),
                    &req.identity,
                )?;

                crate::text_admission::check_text("WorkflowId", &req.workflow_id)
                    .map_err(EdgeError::BadRequest)?;
                crate::text_admission::check_text(
                    "RunId",
                    req.run_id.as_deref().unwrap_or_default(),
                )
                .map_err(EdgeError::BadRequest)?;
                // The workflow lease refuses an empty id after the lengths
                // (`pauseworkflow/api.go:34-45 @ v1.32.0`).
                if req.workflow_id.is_empty() {
                    return Err(EdgeError::BadRequest(
                        crate::workflow_pause::WORKFLOW_ID_NOT_SET.to_string(),
                    ));
                }

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (req, ctx) = (&req, &ctx);
                let (run_key, outcome) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        |target| async move {
                            let internal =
                                to_internal::pause_request(req.clone(), ctx, self.clock().now());
                            let outcome = self.runtime.pause_workflow(target.key, internal).await?;
                            Ok(outcome)
                        },
                    )
                    .await?;
                self.notify_history_run_key(run_key, outcome.last_event_id)
                    .await;

                Ok(PauseWorkflowExecutionResponse)
            },
        )
        .await
    }

    pub async fn unpause_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: UnpauseWorkflowExecutionRequest,
    ) -> EdgeResult<UnpauseWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "unpause_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::UnpauseWorkflowExecution,
                        false,
                    )
                    .await?;

                crate::workflow_pause::admit_unpause(
                    &req.reason,
                    req.request_id.as_deref().unwrap_or_default(),
                    &req.identity,
                )?;

                crate::text_admission::check_text("WorkflowId", &req.workflow_id)
                    .map_err(EdgeError::BadRequest)?;
                crate::text_admission::check_text(
                    "RunId",
                    req.run_id.as_deref().unwrap_or_default(),
                )
                .map_err(EdgeError::BadRequest)?;
                // The workflow lease refuses an empty id after the lengths
                // (`unpauseworkflow/api.go:34-45 @ v1.32.0`).
                if req.workflow_id.is_empty() {
                    return Err(EdgeError::BadRequest(
                        crate::workflow_pause::WORKFLOW_ID_NOT_SET.to_string(),
                    ));
                }

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (req, ctx) = (&req, &ctx);
                let (run_key, outcome) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        |target| async move {
                            let internal =
                                to_internal::unpause_request(req.clone(), ctx, self.clock().now());
                            let outcome =
                                self.runtime.unpause_workflow(target.key, internal).await?;
                            Ok(outcome)
                        },
                    )
                    .await?;
                self.notify_history_run_key(run_key, outcome.last_event_id)
                    .await;

                Ok(UnpauseWorkflowExecutionResponse)
            },
        )
        .await
    }

    pub async fn request_cancel_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: RequestCancelWorkflowExecutionRequest,
    ) -> EdgeResult<RequestCancelWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "request_cancel_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::RequestCancelWorkflowExecution,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (req, ctx) = (&req, &ctx);
                let (run_key, outcome) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        current_run::target_id(
                            req.run_id.as_deref(),
                            req.first_execution_run_id.as_deref(),
                        ),
                        |target| async move {
                            let internal =
                                to_internal::cancel_request(req.clone(), ctx, self.clock().now());
                            let outcome =
                                self.runtime.cancel_workflow(target.key, internal).await?;
                            if !outcome.execution_status.is_open() {
                                target.confirm_closed().await?;
                            }
                            Ok(outcome)
                        },
                    )
                    .await?;
                self.notify_history_run_key(run_key, outcome.last_event_id)
                    .await;

                Ok(from_internal::cancel_response(outcome))
            },
        )
        .await
    }

    /// Execute a synchronous query against a workflow.
    ///
    /// This delegates to the runtime's `query_workflow`, which internally
    /// uses a two-path dispatch: if the run is idle (quiescent), the query
    /// is sent directly through the broker to a poller; if the run has an
    /// active WFT, the query is buffered behind a consistency barrier and
    /// attached to the next poll response. The edge layer doesn't need to
    /// know which path was taken — the runtime handles the routing and
    /// returns the result through the same `QueryResult` channel.
    pub async fn query_workflow(
        &self,
        headers: &HeaderMap,
        req: QueryWorkflowRequest,
    ) -> EdgeResult<QueryWorkflowResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "query_workflow",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(headers, Some(&req.namespace), Action::QueryWorkflow, false)
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                // A malformed run id is rejected up front, as the frontend's
                // validateExecution does (workflow_handler.go:3242 @ v1.32.0).
                let run_id = req
                    .run_id
                    .as_deref()
                    .filter(|value| !value.is_empty())
                    .map(|value| validated_run_id(value, FRONTEND_INVALID_RUN_ID))
                    .transpose()?;
                let execution = ExecutionRef {
                    namespace_id: ctx.namespace_id()?,
                    workflow_id: tokeira_types::WorkflowId(req.workflow_id.clone()),
                    run_id,
                };

                // Only resolution can report a move. Once pinned, the
                // query stays with that run even if it closes
                // (service/history/api/queryworkflow/api.go:52-73 @ v1.32.0).
                let result = self
                    .retry_moved(|| async {
                        self.runtime
                            .query_workflow(
                                execution.clone(),
                                req.query_type.clone(),
                                req.query_args.clone(),
                                req.reject_condition,
                                req.timeout,
                            )
                            .await
                            .map_err(|error| {
                                if let Some(missing) =
                                    error.downcast_ref::<tokeira_runtime::QueriedRunNotFound>()
                                {
                                    unknown_run(&req.workflow_id, missing.0).into()
                                } else if matches!(
                                    error.downcast_ref::<tokeira_runtime::KernelRejected>(),
                                    Some(tokeira_runtime::KernelRejected(
                                        tokeira_kernel::Reject::MissingRun
                                    ))
                                ) {
                                    missing_execution(&req.namespace, &req.workflow_id, run_id)
                                        .into()
                                } else {
                                    AttemptError::from(error)
                                }
                            })
                    })
                    .await?;

                // A worker-failed query is the typed `QueryFailed` ERROR on
                // the wire (INVALID_ARGUMENT + QueryFailedFailure detail),
                // never an empty success (matching_engine.go:1162-1163 +
                // serviceerror/query_failed.go @ v1.63.5).
                if let tokeira_runtime::QueryResult::Failed { message, failure } = result {
                    return Err(EdgeError::QueryFailed { message, failure });
                }
                // An answer over the blob size limit is v1.32.0's plain
                // `ErrBlobSizeExceedsLimit` (`workflow-task-command-limits`
                // criterion 2.11).
                if matches!(result, tokeira_runtime::QueryResult::ResultTooLarge) {
                    return Err(EdgeError::BadRequest(
                        crate::grpc::payload_limits::BLOB_SIZE_EXCEEDS_LIMIT.to_owned(),
                    ));
                }

                Ok(from_internal::query_response(result))
            },
        )
        .await
    }

    /// Submit a workflow update and optionally wait for its outcome.
    ///
    /// The `wait_policy` controls how long the caller blocks. The update RPC
    /// defaults an absent/unspecified policy to `Completed` and rejects
    /// `Admitted`; poll requests preserve all stages so callers can ask for the
    /// current lifecycle state without blocking.
    pub async fn update_workflow_execution(
        &self,
        headers: &HeaderMap,
        req: UpdateWorkflowExecutionRequest,
    ) -> EdgeResult<UpdateWorkflowExecutionResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "update_workflow_execution",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::UpdateWorkflowExecution,
                        false,
                    )
                    .await?;

                // The handler checks the wait stage after namespace admission
                // and before loading a run (service/frontend/fx.go:294-305 and
                // service/frontend/workflow_handler.go:5469-5471 @ v1.32.0).
                if req.wait_policy == crate::translate::UpdateWaitPolicyDto::Admitted {
                    return Err(update_admitted_wait_not_supported());
                }
                // Each stage that is left is a wait, which a node that stops
                // ends at once: its caller would ask again without a pause.
                self.long_polls.admit_wait()?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (_, response) = self
                    .with_run(
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        |target| self.update_workflow_execution_on_run(target, &ctx, &req),
                    )
                    .await?;
                Ok(response)
            },
        )
        .await
    }

    async fn update_workflow_execution_on_run(
        &self,
        target: RunTarget<'_>,
        ctx: &EdgeContext,
        req: &UpdateWorkflowExecutionRequest,
    ) -> Result<UpdateWorkflowExecutionResponse, AttemptError> {
        let run_key = target.key;
        let state = match self.repo.load_run(run_key).await.map_err(EdgeError::from)? {
            LoadedRun::Existing(state) => state,
            LoadedRun::Absent => {
                return Err(AttemptError::Missing(missing_execution(
                    &req.namespace,
                    &req.workflow_id,
                    None,
                )));
            }
        };
        // A closed run can still answer a known update. Verify the
        // target before the first-run check and that lookup
        // (service/history/api/updateworkflow/api.go:109-125 @ v1.32.0).
        if !state.is_open() {
            target.confirm_closed().await?;
        }
        if let Some(first_execution_run_id) = req
            .first_execution_run_id
            .as_deref()
            .filter(|value| !value.is_empty())
        {
            // v1.32.0 never validates this ID: it compares it, as
            // sent, with the stored chain's first run ID, which is in
            // the standard form. Any other text, another form of the
            // same UUID included, finds no execution
            // (service/history/api/updateworkflow/api.go:109-111;
            // service/history/consts/const.go:55 @ v1.32.0).
            if state.first_run().0.to_string() != first_execution_run_id {
                return Err(EdgeError::NotFound("workflow execution not found".to_owned()).into());
            }
        }

        let update_id = if req.update_id.is_empty() {
            self.identities().next_uuid().to_string()
        } else {
            req.update_id.clone()
        };
        let execution = ExecutionRef {
            namespace_id: ctx.namespace_id()?,
            workflow_id: tokeira_types::WorkflowId(req.workflow_id.clone()),
            run_id: Some(state.run_id),
        };

        let wait_policy = match req.wait_policy {
            crate::translate::UpdateWaitPolicyDto::Unspecified => UpdateWaitPolicy::Completed,
            crate::translate::UpdateWaitPolicyDto::Admitted => {
                return Err(update_admitted_wait_not_supported().into());
            }
            crate::translate::UpdateWaitPolicyDto::Accepted => UpdateWaitPolicy::Accepted,
            crate::translate::UpdateWaitPolicyDto::Completed => UpdateWaitPolicy::Completed,
        };

        let request = RequestContext {
            request_id: tokeira_types::RequestId(self.identities().next_uuid().to_string()),
            caller_identity: req.identity.clone(),
            principal: ctx.event_principal(),
            received_at: self.clock().now(),
        };

        let outcome = self
            .runtime
            .update_workflow(
                execution,
                // The request as the caller sent it: the worker
                // receives it whole and the accepted event records it
                // (`service/history/workflow/update/update.go:320-352,
                // 563-591, 625-647 @ v1.32.0`).
                AdmittedUpdateRequest {
                    update_id,
                    identity: req.identity.clone().unwrap_or_default(),
                    update_name: req.update_name.clone(),
                    header: req.header.clone(),
                    input: req.input.clone(),
                    request_id: req.request_id.clone(),
                    completion_callbacks: req.completion_callbacks.clone(),
                    links: req.links.clone(),
                },
                request,
                req.timeout,
                wait_policy,
                req.request_bytes,
                req.callbacks_without_request_id,
            )
            .await
            .map_err(|error| {
                let named = (!target.current).then_some(state.run_id);
                let map = |error| {
                    map_update_lifecycle_error(error, &req.namespace, &req.workflow_id, named)
                };
                if state.is_open() {
                    AttemptError::runtime(error, map)
                } else {
                    AttemptError::Failed(map(error))
                }
            })?;
        let last_event_id = read_last_event_id(self.repo.as_ref(), run_key).await?;
        self.notify_history_run_key(run_key, last_event_id).await;

        Ok(from_internal::update_response(outcome))
    }

    pub async fn poll_workflow_execution_update(
        &self,
        headers: &HeaderMap,
        namespace: String,
        workflow_id: String,
        run_id_str: String,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
    ) -> EdgeResult<UpdateLifecycleSnapshot> {
        self.observe_namespace_call(
            headers,
            &namespace,
            Action::PollWorkflowExecutionUpdate,
            |ctx| {
                self.poll_workflow_execution_update_admitted(
                    ctx,
                    &namespace,
                    workflow_id,
                    run_id_str,
                    update_id,
                    wait_policy,
                )
            },
        )
        .await
    }

    pub(crate) async fn poll_workflow_execution_update_admitted(
        &self,
        ctx: EdgeContext,
        namespace: &str,
        workflow_id: String,
        run_id_str: String,
        update_id: String,
        wait_policy: UpdateWaitPolicy,
    ) -> EdgeResult<UpdateLifecycleSnapshot> {
        // A caller that waits asks again as soon as it is told that nothing has
        // changed, so a node that stops refuses instead of answering at once.
        if matches!(
            wait_policy,
            UpdateWaitPolicy::Accepted | UpdateWaitPolicy::Completed
        ) {
            self.long_polls.admit_wait()?;
        }
        ensure_local(
            self.router
                .route_workflow(ctx.namespace_id()?, &workflow_id)
                .await?,
        )?;

        let named = Some(run_id_str.as_str()).filter(|value| !value.is_empty());
        let state = self
            .read_selected_run(namespace, &workflow_id, named)
            .await?;
        let execution = ExecutionRef {
            namespace_id: ctx.namespace_id()?,
            workflow_id: tokeira_types::WorkflowId(workflow_id.clone()),
            run_id: Some(state.run_id),
        };
        let named = named.map(|_| state.run_id);

        self.runtime
            .poll_workflow_update(
                execution,
                update_id,
                wait_policy,
                std::time::Duration::from_secs(60),
            )
            .await
            .map_err(|error| map_update_lifecycle_error(error, namespace, &workflow_id, named))
    }

    // ── History ──

    /// Read a history page, optionally holding for events matching the filter.
    ///
    /// An empty waiting read subscribes once, then repeats the same read before
    /// waiting: a commit between the first read and subscription must not be lost
    /// (`service/history/api/get_workflow_util.go:130-144 @ v1.32.0`). The receiver
    /// stays subscribed through subsequent reads and waits.
    ///
    /// The first wait fixes one deadline: twenty seconds from then, or one second
    /// before the caller's deadline if sooner, floored at zero. Wakes cannot extend
    /// it (`get_workflow_util.go:189-191`, `common/contextutil/deadline.go @ v1.32.0`).
    /// Expiry or a closed notification channel returns an empty page with a live token.
    /// So does a stop of the node, for a read that already waits; a waiting read that
    /// arrives later is refused with `UNAVAILABLE`.
    pub async fn get_workflow_execution_history(
        &self,
        headers: &HeaderMap,
        req: crate::translate::GetWorkflowExecutionHistoryRequest,
    ) -> EdgeResult<crate::translate::GetWorkflowExecutionHistoryResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "get_workflow_execution_history",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::GetWorkflowExecutionHistory,
                        false,
                    )
                    .await?;
                if req.wait_new_event {
                    self.long_polls.admit_wait()?;
                }

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (run_key, mut token_run_id, caller_last_event_id) = self
                    .resolve_history_page(
                        HistoryPageDirection::Forward,
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        &req.next_page_token,
                    )
                    .await?;
                let caller_last_event_id = caller_last_event_id.unwrap_or(0);
                // Transient events go to every client except the CLI/UI
                // (`ClientSupportsTranOrSpecEvents`, get_history_util.go:427 @ v1.32.0).
                let client_supports_transient_events = !matches!(
                    headers
                        .get("client-name")
                        .and_then(|value| value.to_str().ok()),
                    Some("temporal-cli") | Some("temporal-ui")
                );
                let limit = effective_history_page_size(req.maximum_page_size);
                let mut cursor = caller_last_event_id;
                let mut history_wait: Option<tokio::sync::watch::Receiver<i64>> = None;
                let mut poll_deadline = None;

                loop {
                    let history = self
                        .repo
                        .read_attributed_history(run_key, cursor, limit)
                        .await
                        .map_err(EdgeError::from)?;
                    let current_last_event_id = history
                        .last()
                        .map(|attributed| attributed.event.event_id)
                        .unwrap_or(cursor);
                    let filtered =
                        filter_attributed_history_events(&history, req.history_event_filter_type);
                    // A close-event read skips a full page that holds no close event:
                    // more events follow it, so waiting for new ones would stall the
                    // poll until it expired, once per page.
                    if req.history_event_filter_type == 2
                        && filtered.is_empty()
                        && history.len() >= limit
                    {
                        cursor = current_last_event_id;
                        continue;
                    }

                    tracing::debug!(
                        run_key = ?run_key,
                        caller_last_event_id,
                        current_last_event_id,
                        total_events = history.len(),
                        filtered_count = filtered.len(),
                        filter_type = req.history_event_filter_type,
                        wait_new_event = req.wait_new_event,
                        "get_workflow_execution_history loop iteration"
                    );

                    if !filtered.is_empty() || !req.wait_new_event {
                        // v1.32.0 emits an empty next_page_token once there is no more history to
                        // return AND (the workflow is closed OR this is not a long-poll); a
                        // non-empty token tells the client to keep paging / following, an empty
                        // token tells it to stop. tokeira previously always encoded a token, so
                        // the Go `GetHistory` helper (loops until len(token)==0) span-looped
                        // forever against finished workflows — the source of the apparent suite
                        // hang. service/history/api/getworkflowexecutionhistory/api.go:501 (v1.32.0).
                        let more_events = history.len() >= limit;
                        let reached_close = history
                            .iter()
                            .any(|attributed| is_close_history_event(&attributed.event.kind));
                        // Nothing follows a run's close event, so the page that holds it
                        // ends the read even when it is full, as v1.32.0 ends a closed
                        // run's read (api.go:340-411, 501 @ v1.32.0). A token there would
                        // send a following client to wait on a closed run.
                        let next_page_token =
                            if !reached_close && (more_events || req.wait_new_event) {
                                self.history_page_token(
                                    HistoryPageDirection::Forward,
                                    &mut token_run_id,
                                    run_key,
                                    current_last_event_id,
                                    (&req.namespace, &req.workflow_id),
                                )
                                .await?
                            } else {
                                Vec::new()
                            };
                        let (mut events, mut history_principals): (Vec<_>, Vec<_>) = filtered
                            .into_iter()
                            .take(limit)
                            .map(|attributed| (attributed.event, attributed.principal))
                            .unzip();
                        // Transient-suffix synthesis (spec transient-wft Req B.7): on the
                        // FINAL page of an unfiltered read, append the transient (attempt>1)
                        // pending task's unpersisted Scheduled(+Started) at their virtual
                        // ids so a mid-retry reader sees the task Temporal would show
                        // (`appendTransientTasks`, getworkflowexecutionhistory/api.go:32-116
                        // @ v1.32.0). Gated off for CLI/UI clients
                        // (`ClientSupportsTranOrSpecEvents`, get_history_util.go:427: every
                        // client EXCEPT temporal-cli / temporal-ui receives them).
                        if next_page_token.is_empty()
                            && req.history_event_filter_type != 2
                            && client_supports_transient_events
                        {
                            append_transient_suffix(
                                &mut events,
                                &mut history_principals,
                                self.repo.as_ref(),
                                run_key,
                                current_last_event_id,
                            )
                            .await?;
                        }
                        return Ok(crate::translate::GetWorkflowExecutionHistoryResponse {
                            history: events,
                            history_principals,
                            next_page_token,
                        });
                    }

                    if req.history_event_filter_type != 2
                        && current_last_event_id > caller_last_event_id
                    {
                        return Ok(crate::translate::GetWorkflowExecutionHistoryResponse {
                            history: Vec::new(),
                            history_principals: Vec::new(),
                            next_page_token: self
                                .history_page_token(
                                    HistoryPageDirection::Forward,
                                    &mut token_run_id,
                                    run_key,
                                    current_last_event_id,
                                    (&req.namespace, &req.workflow_id),
                                )
                                .await?,
                        });
                    }

                    let Some(wait) = history_wait.as_mut() else {
                        history_wait = Some(
                            self.history_waiters
                                .receiver(run_key, current_last_event_id)
                                .await,
                        );
                        // Reuse the whole read path so filtering, page skipping and
                        // transient suffixes are identical after subscribing.
                        continue;
                    };
                    let deadline = *poll_deadline.get_or_insert_with(|| {
                        let now = tokio::time::Instant::now();
                        let remaining = req
                            .caller_deadline
                            .map(|deadline| deadline.saturating_duration_since(now));
                        now + crate::long_poll::long_poll_budget(
                            remaining,
                            HISTORY_LONG_POLL_TIMEOUT,
                            HISTORY_LONG_POLL_SOFT_TIMEOUT,
                        )
                    });
                    // Check expiry before consuming an already-ready hint. A busy
                    // run must not extend the hold, even with a zero initial budget.
                    // A closed channel also expires: retrying it would spin forever.
                    let woken = tokio::time::Instant::now() < deadline
                        && tokio::select! {
                            biased;
                            changed = tokio::time::timeout_at(deadline, wait.changed()) => {
                                matches!(changed, Ok(Ok(())))
                            }
                            () = self.long_polls.stopped() => false,
                        };
                    if !woken {
                        return Ok(crate::translate::GetWorkflowExecutionHistoryResponse {
                            history: Vec::new(),
                            history_principals: Vec::new(),
                            next_page_token: self
                                .history_page_token(
                                    HistoryPageDirection::Forward,
                                    &mut token_run_id,
                                    run_key,
                                    current_last_event_id,
                                    (&req.namespace, &req.workflow_id),
                                )
                                .await?,
                        });
                    }
                }
            },
        )
        .await
    }

    pub async fn get_workflow_execution_history_reverse(
        &self,
        headers: &HeaderMap,
        req: crate::translate::GetWorkflowExecutionHistoryReverseRequest,
    ) -> EdgeResult<crate::translate::GetWorkflowExecutionHistoryReverseResponse> {
        let namespace_label = req.namespace.clone();
        self.observe_edge_call(
            headers,
            "get_workflow_execution_history_reverse",
            Some(namespace_label.as_str()),
            None,
            async move {
                let ctx = self
                    .interceptors
                    .begin(
                        headers,
                        Some(&req.namespace),
                        Action::GetWorkflowExecutionHistoryReverse,
                        false,
                    )
                    .await?;

                ensure_local(
                    self.router
                        .route_workflow(ctx.namespace_id()?, &req.workflow_id)
                        .await?,
                )?;

                let (run_key, mut token_run_id, before_event_id) = self
                    .resolve_history_page(
                        HistoryPageDirection::Reverse,
                        &req.namespace,
                        &req.workflow_id,
                        req.run_id.as_deref(),
                        &req.next_page_token,
                    )
                    .await?;
                let page_size = effective_history_page_size(req.maximum_page_size);
                // The first page ends at the run's last event, from its state.
                let before_event_id = match before_event_id {
                    Some(before_event_id) => before_event_id,
                    None => read_last_event_id(self.repo.as_ref(), run_key).await? + 1,
                };
                // Event ids are dense, so the page before `before_event_id` is a
                // forward read of the events ending at `before_event_id - 1`.
                let (after_event_id, count) = reverse_history_window(before_event_id, page_size);
                let mut page = if count == 0 {
                    Vec::new()
                } else {
                    self.repo
                        .read_attributed_history(run_key, after_event_id, count)
                        .await
                        .map_err(EdgeError::from)?
                };
                page.reverse();
                // Empty once the page reaches event 1: nothing is older.
                let next_page_token = match page.last() {
                    Some(oldest) if oldest.event.event_id > 1 => {
                        self.history_page_token(
                            HistoryPageDirection::Reverse,
                            &mut token_run_id,
                            run_key,
                            oldest.event.event_id,
                            (&req.namespace, &req.workflow_id),
                        )
                        .await?
                    }
                    _ => Vec::new(),
                };
                let (history, history_principals): (Vec<_>, Vec<_>) = page
                    .into_iter()
                    .map(|attributed| (attributed.event, attributed.principal))
                    .unzip();

                Ok(
                    crate::translate::GetWorkflowExecutionHistoryReverseResponse {
                        history,
                        history_principals,
                        next_page_token,
                    },
                )
            },
        )
        .await
    }

    // ── Helpers ──

    async fn resolve_run_key(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> EdgeResult<tokeira_types::RunKey> {
        self.resolver
            .current_run_key(namespace, workflow_id)
            .await
            .map_err(EdgeError::from)?
            .ok_or(EdgeError::WorkflowNotFound {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
            })
    }

    /// The answer to a response by ID the runtime refused: a run or activity
    /// it could not resolve answers as the resolution failed, and anything
    /// else as it does for a response by token.
    fn map_by_id_activity_error(
        &self,
        error: anyhow::Error,
        namespace: &str,
        workflow_id: &str,
        activity_id: &str,
    ) -> EdgeError {
        match error.downcast::<ActivityTokenResolutionError>() {
            Ok(resolution) => {
                self.map_activity_resolution_error(resolution, namespace, workflow_id, activity_id)
            }
            Err(error) => EdgeError::from(error),
        }
    }

    fn map_activity_resolution_error(
        &self,
        error: ActivityTokenResolutionError,
        namespace: &str,
        workflow_id: &str,
        activity_id: &str,
    ) -> EdgeError {
        match error {
            ActivityTokenResolutionError::RunNotFound { .. } => EdgeError::WorkflowNotFound {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
            },
            // v1.32.0's `ErrWorkflowCompleted` (consts/const.go:51 @ v1.32.0),
            // the answer every other mutation of a closed run gets.
            ActivityTokenResolutionError::RunClosed { .. } => {
                EdgeError::NotFound("workflow execution already completed".to_string())
            }
            ActivityTokenResolutionError::ActivityNotFound { .. } => EdgeError::ActivityNotFound {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
                activity_id: activity_id.to_string(),
            },
            ActivityTokenResolutionError::ActivityNotStarted { .. } => {
                // Failure, cancellation and heartbeat share the missing-start
                // check, before any write (service/history/api/activity_util.go:58-67
                // and service/history/consts/const.go:44-45 @ v1.32.0).
                EdgeError::NotFound(
                    "invalid activityID or activity already timed out or invoking workflow is completed"
                        .to_string(),
                )
            }
            ActivityTokenResolutionError::Runtime(error) => EdgeError::from(error),
        }
    }

    async fn load_activity_options_for_target(
        &self,
        run_key: RunKey,
        req: &UpdateActivityOptionsRequest,
    ) -> EdgeResult<crate::translate::ActivityOptions> {
        let namespace = &req.namespace;
        let workflow_id = &req.workflow_id;
        let loaded = self.repo.load_run(run_key).await.map_err(EdgeError::from)?;
        let tokeira_kernel::LoadedRun::Existing(state) = loaded else {
            return Err(EdgeError::WorkflowNotFound {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
            });
        };
        // Reuse the kernel's selector predicate/label so this response-builder
        // uses the same selector as the command.
        let kernel_target = activity_control_target(req.target.clone());
        let activity = state
            .activities
            .values()
            .rfind(|activity| kernel_target.matches(activity))
            .ok_or_else(|| EdgeError::ActivityNotFound {
                namespace: namespace.to_string(),
                workflow_id: workflow_id.to_string(),
                activity_id: kernel_target.label(),
            })?;
        // Only a whole replacement supplies exclusions in a patch response
        // (service/history/api/updateactivityoptions/api.go:186-201,288-291,321
        // and common/activityoptions/merge.go:77-122 @ v1.32.0).
        let options = req
            .activity_options
            .as_ref()
            .expect("validated update options");
        let patch = build_activity_retry_policy_patch(&req.update_mask, options)?;
        let mut retry_policy = activity.retry_policy.clone();
        if let Some(policy) = &mut retry_policy {
            policy.non_retryable_error_types.clear();
        }
        patch
            .apply_to(&mut retry_policy)
            .map_err(|reason| EdgeError::BadRequest(reason.into()))?;
        Ok(crate::translate::ActivityOptions {
            task_queue: Some(activity.task_queue.0.clone()),
            schedule_to_close_timeout: activity.schedule_to_close_timeout,
            schedule_to_start_timeout: activity.schedule_to_start_timeout,
            start_to_close_timeout: activity.start_to_close_timeout,
            heartbeat_timeout: activity.heartbeat_timeout,
            retry_policy,
            priority: activity.priority.as_ref().map(kernel_priority_to_edge),
        })
    }

    /// History pins the first lookup before loading mutable state, even
    /// when the selected run closes. Later pages name the token's run.
    /// A conflicting request ID fails before any lookup
    /// (service/history/api/get_workflow_util.go:43-67,307-315 @ v1.32.0,
    /// service/history/api/getworkflowexecutionhistory/api.go:237-241,273-286 @ v1.32.0,
    /// service/history/api/getworkflowexecutionhistoryreverse/api.go:83-105 @ v1.32.0).
    ///
    /// The second value is the run ID for the tokens this page returns, when it
    /// is already known.
    async fn resolve_history_page(
        &self,
        direction: HistoryPageDirection,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<&str>,
        next_page_token: &[u8],
    ) -> EdgeResult<(RunKey, Option<RunId>, Option<i64>)> {
        let requested = parse_request_run_id(run_id)?;
        let token = decode_history_page_token(direction, next_page_token)?;
        if let Some(token) = &token
            && requested.is_some_and(|requested| requested != token.run_id)
        {
            return Err(EdgeError::BadRequest(
                NEXT_PAGE_TOKEN_RUN_ID_MISMATCH.to_owned(),
            ));
        }
        // The first successful lookup pins every page in both directions
        // (service/history/api/getworkflowexecutionhistory/api.go:273-286 and
        // service/history/api/getworkflowexecutionhistoryreverse/api.go:83-92 @ v1.32.0).
        let id = token.as_ref().map(|token| token.run_id).or(requested);
        let run_key = self
            .retry_moved(|| self.resolve_parsed_execution_run_key(namespace, workflow_id, id))
            .await?;
        Ok((run_key, id, token.map(|token| token.event_id)))
    }

    /// A page token for `run_key` at `event_id`. Every token carries the run's
    /// ID; a first page read by workflow ID alone learns it here, once.
    async fn history_page_token(
        &self,
        direction: HistoryPageDirection,
        run_id: &mut Option<RunId>,
        run_key: RunKey,
        event_id: i64,
        execution: (&str, &str),
    ) -> EdgeResult<Vec<u8>> {
        let run_id = match *run_id {
            Some(run_id) => run_id,
            None => {
                let LoadedRun::Existing(state) =
                    self.repo.load_run(run_key).await.map_err(EdgeError::from)?
                else {
                    let (namespace, workflow_id) = execution;
                    return Err(EdgeError::WorkflowNotFound {
                        namespace: namespace.to_owned(),
                        workflow_id: workflow_id.to_owned(),
                    });
                };
                *run_id.insert(state.run_id)
            }
        };
        Ok(encode_history_page_token(direction, run_id, event_id))
    }

    async fn resolve_execution_run_key(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<&str>,
    ) -> EdgeResult<RunKey> {
        let run_id = parse_request_run_id(run_id)?;
        self.retry_moved(|| self.resolve_parsed_execution_run_key(namespace, workflow_id, run_id))
            .await
    }

    async fn resolve_parsed_execution_run_key(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<RunId>,
    ) -> Result<RunKey, AttemptError> {
        let execution = ExecutionRef {
            namespace_id: self.resolve_namespace_id(namespace).await?,
            workflow_id: tokeira_types::WorkflowId(workflow_id.to_string()),
            run_id,
        };
        tokeira_runtime::resolve_published_run(self.repo.as_ref(), &execution)
            .await?
            .ok_or_else(|| missing_execution(namespace, workflow_id, run_id).into())
    }

    /// Read the small internal mutable-state summary exposed by AdminService.
    ///
    /// This is deliberately not the full persistence image: reset tests consume
    /// lineage/status, while the V3 conformance bridge consumes the current sticky
    /// queue to reproduce HistoryService's read-only `GetMutableState` observation.
    pub async fn describe_mutable_state(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<&str>,
    ) -> EdgeResult<MutableStateSummary> {
        self.ensure_run_local(self.resolve_namespace_id(namespace).await?, workflow_id)
            .await?;
        let state = self
            .read_selected_run(namespace, workflow_id, run_id)
            .await?;
        Ok(MutableStateSummary {
            status: state.status,
            reset_run_id: state.reset_run_id,
            original_execution_run_id: state.original_execution_run_id,
            sticky_task_queue: state.sticky.map(|sticky| sticky.sticky_queue),
        })
    }

    async fn notify_history_run_key(&self, run_key: RunKey, last_event_id: i64) {
        self.history_waiters.notify(run_key, last_event_id).await;
    }
}

#[async_trait]
impl crate::operator_service::NamespaceDeletionApi for WorkflowService {
    async fn reclaim_namespace_runs(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        stopping: &CancellationToken,
    ) -> Result<()> {
        // First, so that no batch goes on working on runs that are being deleted.
        self.batches
            .delete_namespace(namespace_id, stopping)
            .await?;
        loop {
            // Before the runs, because a schedule starts new ones. The last start of a
            // node that hasn't noticed, and a schedule that was being created, are found
            // when nothing else is left.
            let schedules = self
                .schedule_store
                .delete_namespace(namespace_id, stopping)
                .await?;
            let listing = self.repo.list_runs_for_namespace(namespace_id);
            let Some(run_keys) = stopping.run_until_cancelled(listing).await else {
                return Ok(());
            };
            let run_keys = run_keys?;
            if run_keys.is_empty() && schedules == 0 {
                return Ok(());
            }

            for run_key in run_keys {
                // Only between two runs. One that is deleted isn't listed again,
                // so a stop must not come between that and the update of its
                // visibility record below. If the store refuses the update, the
                // record stays as it was, as after a crash at that point.
                if stopping.is_cancelled() {
                    return Ok(());
                }
                let deletion = match self
                    .runtime
                    .delete_workflow(
                        run_key,
                        DeleteWorkflowRequest {
                            request: RequestContext {
                                request_id: RequestId(format!(
                                    "namespace-delete-{}-{}",
                                    namespace_id.0, run_key.0
                                )),
                                caller_identity: Some("tokeira-namespace-reclaimer".to_owned()),
                                principal: None,
                                received_at: self.clock().now(),
                            },
                            now: self.clock().now(),
                            // The reclaim purges each run before it deletes the
                            // next, so the work it leaves queued stays bounded.
                            purge_inline: true,
                        },
                    )
                    .await
                {
                    Ok(deletion) => deletion,
                    Err(error) if error.downcast_ref::<WorkflowDeletionNotFound>().is_some() => {
                        // A concurrent/retried namespace reclaimer may have removed a
                        // key from the enumeration snapshot. Re-listing below proves the
                        // namespace is empty before final removal.
                        continue;
                    }
                    Err(error) => {
                        // The caller only knows the namespace. A run that can't be read
                        // keeps it from going away, so say which one.
                        tracing::warn!(
                            error = format!("{error:#}"),
                            namespace_id = %namespace_id.0,
                            run_key = %run_key.0,
                            "a run could not be deleted, and its namespace stays until it is"
                        );
                        return Err(error);
                    }
                };
                self.visibility.apply_deletion(deletion.tombstone).await?;
            }
        }
    }
}

fn validate_authoritative_task_namespace(
    request_namespace_id: Option<tokeira_types::NamespaceId>,
    token_namespace_id: tokeira_types::NamespaceId,
) -> EdgeResult<()> {
    // Task-token namespace takes precedence, but v1.32.0 still rejects a request
    // that names a different namespace instead of silently applying the token there
    // (`checkNamespaceMatch`, `common/rpc/interceptor/namespace_validator.go @
    // v1.32.0`). Calling this before consuming query results keeps rejection free of
    // edge effects. An omitted namespace deliberately defers to the token.
    if request_namespace_id.is_some_and(|id| id != token_namespace_id) {
        return Err(EdgeError::BadRequest(
            "Operation requested with a token from a different namespace.".to_owned(),
        ));
    }
    Ok(())
}

pub(crate) fn resolved_namespace_id(
    context: &EdgeContext,
    _request_namespace: &str,
) -> EdgeResult<tokeira_types::NamespaceId> {
    let Some(namespace) = context.namespace.as_ref() else {
        return Err(EdgeError::Internal(
            "namespace-scoped admission returned no namespace".to_owned(),
        ));
    };
    Ok(namespace.namespace_id)
}

fn scoped_worker_denied() -> EdgeError {
    EdgeError::PermissionDenied {
        message: "Request unauthorized.".to_owned(),
        reason: None,
    }
}

fn is_scoped_worker(context: &EdgeContext) -> bool {
    context
        .claims
        .as_ref()
        .is_some_and(|claims| claims.worker_scope.is_some())
}

pub(crate) fn scoped_worker_allows_task_origin(
    context: &EdgeContext,
    action: Action,
    origin: &tokeira_types::WorkerTaskOrigin,
) -> bool {
    let Some(scope) = context
        .claims
        .as_ref()
        .and_then(|claims| claims.worker_scope.as_ref())
    else {
        return true;
    };
    let Some(namespace) = context.namespace.as_ref() else {
        return false;
    };
    let Some(operation) = action.worker_operation() else {
        return false;
    };
    matches!(
        scope.authorize(
            operation,
            &namespace.name,
            tokeira_auth::WorkerTarget::VersionedTask {
                normal_task_queue: &origin.normal_task_queue.0,
                task_class: origin.task_class,
                deployment_name: &origin.deployment.0,
                build_id: &origin.build_id.0,
            },
        ),
        tokeira_auth::WorkerScopeDecision::Allow
    )
}

fn scoped_worker_allows_completion_targets(
    context: &EdgeContext,
    cross_namespace_targets: &[(String, Action)],
) -> bool {
    !is_scoped_worker(context) || cross_namespace_targets.is_empty()
}

fn optional_task_provenance_error_kind(error: &EdgeError) -> &'static str {
    match error {
        EdgeError::ServiceUnavailable(_) | EdgeError::StoreUnavailable(_) => "unavailable",
        EdgeError::ForwardedStatus(_) => "forwarded_status",
        EdgeError::Internal(_) => "internal",
        EdgeError::PermissionDenied { .. } => "denied",
        _ => "other",
    }
}

fn activity_task_deadline(started: &StartedActivityTask) -> EdgeResult<OffsetDateTime> {
    let schedule_to_close = started
        .schedule_to_close_timeout
        .map(|timeout| {
            started.scheduled_time.checked_add(timeout).ok_or_else(|| {
                EdgeError::Internal(
                    "Activity schedule-to-close deadline exceeds the supported time range."
                        .to_owned(),
                )
            })
        })
        .transpose()?;
    let start_to_close = started
        .start_to_close_timeout
        .map(|timeout| {
            started.started_time.checked_add(timeout).ok_or_else(|| {
                EdgeError::Internal(
                    "Activity start-to-close deadline exceeds the supported time range.".to_owned(),
                )
            })
        })
        .transpose()?;
    schedule_to_close
        .into_iter()
        .chain(start_to_close)
        .min()
        .ok_or_else(|| {
            EdgeError::Internal(
                "Scoped Activity Task has no server-authored completion deadline.".to_owned(),
            )
        })
}

/// The first of the operation's own timeouts to end, if it has any.
fn nexus_operation_deadline(pending: &PendingNexusOperation) -> EdgeResult<Option<OffsetDateTime>> {
    let mut deadlines = Vec::with_capacity(2);
    if let Some(timeout) = pending.schedule_to_close_timeout {
        deadlines.push(pending.scheduled_at.checked_add(timeout).ok_or_else(|| {
            EdgeError::Internal(
                "Nexus schedule-to-close deadline exceeds the supported time range.".to_owned(),
            )
        })?);
    }
    if !pending.started {
        if let Some(timeout) = pending.schedule_to_start_timeout {
            deadlines.push(pending.scheduled_at.checked_add(timeout).ok_or_else(|| {
                EdgeError::Internal(
                    "Nexus schedule-to-start deadline exceeds the supported time range.".to_owned(),
                )
            })?);
        }
    } else if let (Some(started_at), Some(timeout)) =
        (pending.started_at, pending.start_to_close_timeout)
    {
        deadlines.push(started_at.checked_add(timeout).ok_or_else(|| {
            EdgeError::Internal(
                "Nexus start-to-close deadline exceeds the supported time range.".to_owned(),
            )
        })?);
    }
    Ok(deadlines.into_iter().min())
}

fn worker_task_provenance_write_error(error: WorkerTaskProvenanceError) -> EdgeError {
    match error {
        WorkerTaskProvenanceError::Unavailable { .. } => EdgeError::ServiceUnavailable(
            "Worker task authorization evidence could not be recorded.".to_owned(),
        ),
        WorkerTaskProvenanceError::DigestConflict | WorkerTaskProvenanceError::Corrupt { .. } => {
            EdgeError::Internal("Worker task authorization evidence is inconsistent.".to_owned())
        }
    }
}

fn worker_task_provenance_read_error(error: WorkerTaskProvenanceError) -> EdgeError {
    match error {
        WorkerTaskProvenanceError::Unavailable { .. } => EdgeError::ServiceUnavailable(
            "Worker task authorization evidence could not be loaded.".to_owned(),
        ),
        WorkerTaskProvenanceError::DigestConflict | WorkerTaskProvenanceError::Corrupt { .. } => {
            EdgeError::Internal("Worker task authorization evidence is inconsistent.".to_owned())
        }
    }
}

fn worker_task_provenance_error_kind(error: &WorkerTaskProvenanceError) -> &'static str {
    match error {
        WorkerTaskProvenanceError::Unavailable { .. } => "unavailable",
        WorkerTaskProvenanceError::DigestConflict => "digest_conflict",
        WorkerTaskProvenanceError::Corrupt { .. } => "corrupt",
    }
}

// Only the poll queue must be a root. Sticky normal names share the
// length limit but may name a partition (common/tqid/task_queue_validator.go:87-120,136-148 @ v1.32.0).
fn validate_poll_task_queue(
    task_queue_present: bool,
    task_queue: &str,
    normal_name: Option<&str>,
) -> EdgeResult<()> {
    if !task_queue_present {
        return Err(EdgeError::BadRequest("taskQueue is not set".to_owned()));
    }
    if task_queue.is_empty() {
        return Err(EdgeError::BadRequest("missing task queue name".to_owned()));
    }
    let limit = crate::grpc::translate::MAX_ID_LENGTH_LIMIT;
    crate::nexus_endpoint::validate_task_queue(task_queue, limit).map_err(EdgeError::BadRequest)?;
    if normal_name.is_some_and(|name| name.len() > limit) {
        return Err(EdgeError::BadRequest(
            "taskQueue length exceeds limit".to_owned(),
        ));
    }
    Ok(())
}

/// Validate only after authorizing the target. A scoped caller must not
/// learn queue details from malformed options. Legacy routes can carry a
/// deployment too, but only explicit VERSIONED options require the pair.
pub(crate) fn validate_poll_versioning(
    versioning: &crate::translate::PollVersioning,
    is_sticky: bool,
    normal_name: Option<&str>,
    scoped_versioned: bool,
    deployment_name: Option<&str>,
    build_id: Option<&str>,
) -> EdgeResult<()> {
    let name = deployment_name.unwrap_or_default();
    let build = build_id.unwrap_or_default();
    crate::grpc::translate::validate_versioning_info(
        crate::grpc::translate::poll_versioning_metadata(versioning),
        is_sticky && normal_name.is_none_or(str::is_empty),
        scoped_versioned.then_some((name, build)),
    )
    .map_err(|error| EdgeError::BadRequest(error.to_string()))?;
    // Legacy routes also reach DSQL, even though only VERSIONED options
    // require both fields. Preserve the first versioning error above.
    crate::text_admission::check_version(name, build).map_err(EdgeError::BadRequest)
}

/// Render v1.32.0's `WorkflowExecutionAlreadyStarted` message for a start
/// rejected by the workflow-id conflict/reuse policy — the corpus asserts the
/// policy suffixes verbatim (`workflow_id_dedup.go:99-134 @ v1.32.0`).
fn start_reject_message(
    reason: tokeira_runtime::StartRejectReason,
    workflow_id: &str,
    run_id: tokeira_types::RunId,
) -> String {
    match reason {
        tokeira_runtime::StartRejectReason::ConflictPolicyFail => format!(
            "Workflow execution is already running. WorkflowId: {workflow_id}, RunId: {run_id}.",
            run_id = run_id.0
        ),
        tokeira_runtime::StartRejectReason::ReuseRejectDuplicate => format!(
            "Workflow execution already finished. WorkflowId: {workflow_id}, RunId: {run_id}. \
             Workflow Id reuse policy: reject duplicate workflow Id.",
            run_id = run_id.0
        ),
        tokeira_runtime::StartRejectReason::ReuseAllowFailedOnly => format!(
            "Workflow execution already finished successfully. WorkflowId: {workflow_id}, \
             RunId: {run_id}. Workflow Id reuse policy: allow duplicate workflow Id if last \
             run failed.",
            run_id = run_id.0
        ),
    }
}

/// Count a call that ended before it reached `observe_edge_call`: a reply
/// refused at admission, or one that could not be routed to its owner. A
/// call that reaches the observed call is counted there, and a forwarded
/// call by the owner that answers it, so each call is counted once.
pub(crate) fn record_unobserved_edge_error(
    method: &'static str,
    started: Instant,
    error_code: &'static str,
) {
    edge_metrics::record_grpc_request(method, "", "error");
    edge_metrics::record_grpc_request_duration(method, "", started.elapsed());
    edge_metrics::record_grpc_error(method, "", error_code);
}

/// The error label a status code gives, named as [`grpc_error_code`] names
/// the edge's own errors.
pub(crate) fn status_error_code(code: tonic::Code) -> &'static str {
    match code {
        tonic::Code::Ok => "ok",
        tonic::Code::Cancelled => "cancelled",
        tonic::Code::Unknown => "unknown",
        tonic::Code::InvalidArgument => "invalid_argument",
        tonic::Code::DeadlineExceeded => "deadline_exceeded",
        tonic::Code::NotFound => "not_found",
        tonic::Code::AlreadyExists => "already_exists",
        tonic::Code::PermissionDenied => "permission_denied",
        tonic::Code::ResourceExhausted => "resource_exhausted",
        tonic::Code::FailedPrecondition => "failed_precondition",
        tonic::Code::Aborted => "aborted",
        tonic::Code::OutOfRange => "out_of_range",
        tonic::Code::Unimplemented => "unimplemented",
        tonic::Code::Internal => "internal",
        tonic::Code::Unavailable => "unavailable",
        tonic::Code::DataLoss => "data_loss",
        tonic::Code::Unauthenticated => "unauthenticated",
    }
}

pub(crate) fn grpc_error_code(error: &EdgeError) -> &'static str {
    match error {
        EdgeError::BadRequest(_) => "invalid_argument",
        EdgeError::Unimplemented(_) => "unimplemented",
        EdgeError::NotFound(_) => "not_found",
        EdgeError::AlreadyExists(_) => "already_exists",
        EdgeError::Aborted(_) => "aborted",
        EdgeError::ResourceExhausted(_) => "resource_exhausted",
        EdgeError::ConcurrentLimitExceeded(_) => "resource_exhausted",
        EdgeError::WorkflowClosing => "resource_exhausted",
        EdgeError::WorkflowBusy => "resource_exhausted",
        EdgeError::LaneOverloaded(_) => "resource_exhausted",
        EdgeError::StartRefusedForLoad(_) => "resource_exhausted",
        EdgeError::PersistenceLimitExceeded => "resource_exhausted",
        EdgeError::ConsistentQueryBufferExceeded => "resource_exhausted",
        EdgeError::WorkflowNotReady(_) => "failed_precondition",
        EdgeError::QueryFailed { .. } => "invalid_argument",
        EdgeError::QueryTimedOut => "deadline_exceeded",
        EdgeError::Unauthorized(_) => "unauthenticated",
        EdgeError::PermissionDenied { .. } => "permission_denied",
        EdgeError::Forbidden { .. } => "permission_denied",
        EdgeError::NamespaceNotFound(_)
        | EdgeError::WorkflowNotFound { .. }
        | EdgeError::ActivityNotFound { .. }
        | EdgeError::BatchOperationNotFound { .. } => "not_found",
        EdgeError::WorkflowAlreadyStarted { .. }
        | EdgeError::WorkflowStartRejected { .. }
        | EdgeError::BatchOperationAlreadyExists { .. }
        | EdgeError::NamespaceAlreadyExists(_) => "already_exists",
        EdgeError::ActivityExecutionAlreadyStarted { .. } => "already_exists",
        EdgeError::NamespaceInvalidState { .. }
        | EdgeError::ClientVersionNotSupported { .. }
        | EdgeError::ServerVersionNotSupported { .. } => "failed_precondition",
        EdgeError::TooManyLongPolls => "resource_exhausted",
        EdgeError::RemoteRouteUnsupported { .. } => "unavailable",
        EdgeError::ServiceUnavailable(_) => "unavailable",
        EdgeError::StoreUnavailable(_) => "unavailable",
        EdgeError::NotShardOwner { .. } => "unavailable",
        EdgeError::FailedPrecondition(_) => "failed_precondition",
        EdgeError::ForwardedStatus(_) => "forwarded_status",
        EdgeError::Internal(_) => "internal",
    }
}

fn resolve_build_id_reset_point(
    points: &[tokeira_kernel::state::AutoResetPoint],
    build_id: &str,
    now: OffsetDateTime,
) -> EdgeResult<i64> {
    let point = points
        .iter()
        .find(|point| point.build_id == build_id)
        .ok_or_else(|| EdgeError::BadRequest(format!("Can't find reset point for {build_id}")))?;
    if !point.resettable {
        return Err(EdgeError::BadRequest(format!(
            "Reset point for {build_id} is not resettable"
        )));
    }
    if point
        .expire_time
        .is_some_and(|expire_time| expire_time < now)
    {
        return Err(EdgeError::BadRequest(format!(
            "Reset point for {build_id} is expired"
        )));
    }
    Ok(point.first_workflow_task_completed_id)
}

/// Append the unpersisted transient-WFT suffix to a final-page history read
/// (spec transient-wft Req B.7). A transient (attempt>1) pending task's
/// Scheduled/Started events exist only virtually (`GetTransientWorkflowTaskInfo`
/// workflow_task_state_machine.go:1226-1284 @ v1.32.0); mid-retry readers see them
/// appended after the last persisted event, and they vanish once the retry
/// chain materializes or the run closes. Synthesizes Scheduled always and
/// Started only when the task is started, at ids last+1 / last+2.
async fn append_transient_suffix(
    events: &mut Vec<tokeira_kernel::HistoryEvent>,
    principals: &mut Vec<Option<tokeira_types::EventPrincipal>>,
    repo: &dyn tokeira_storage::RunRepository,
    run_key: tokeira_types::RunKey,
    read_position: i64,
) -> EdgeResult<()> {
    let tokeira_kernel::LoadedRun::Existing(state) =
        repo.load_run(run_key).await.map_err(EdgeError::from)?
    else {
        return Ok(());
    };
    if !state.is_open() {
        return Ok(());
    }
    let Some(pending) = state.pending_workflow_task.as_ref() else {
        return Ok(());
    };
    // Virtual task = transient (attempt>1) or speculative (attempt-1 with
    // the existence bit; spec speculative-wft E1) — both carry an
    // unpersisted scheduled id one past the last real event.
    let is_virtual =
        pending.attempt > 1 || pending.task_type == tokeira_kernel::WorkflowTaskType::Speculative;
    if !is_virtual || pending.scheduled_event_id != state.last_event_id + 1 {
        return Ok(());
    }
    // Only append when the read actually reached the end of persisted
    // history. The reader's position — last event id covered by this page,
    // or the page-token position when the final page is EMPTY (the previous
    // page's events exactly filled its size limit) — must sit at the run's
    // last event, mirroring v1.32.0's suffix validation that the transient
    // ids continue from nextEventID (`ValidateTransientWorkflowTaskEvents`,
    // get_history_util.go:438-457 @ v1.32.0).
    if read_position != state.last_event_id {
        return Ok(());
    }
    events.push(tokeira_kernel::HistoryEvent {
        event_group_markers: Vec::new(),
        user_metadata: None,
        event_id: pending.scheduled_event_id,
        happened_at: pending.scheduled_at,
        kind: tokeira_kernel::HistoryEventKind::WorkflowTaskScheduled {
            logical_seq: pending.logical_seq,
            task_queue: state.task_queue.clone(),
            workflow_task_timeout: state.workflow_task_timeout,
            attempt: pending.attempt,
        },
    });
    principals.push(None);
    if let (Some(started_event_id), Some(started_at)) =
        (pending.started_event_id, pending.started_at)
    {
        events.push(tokeira_kernel::HistoryEvent {
            event_group_markers: Vec::new(),
            user_metadata: None,
            event_id: started_event_id,
            happened_at: started_at,
            kind: tokeira_kernel::HistoryEventKind::WorkflowTaskStarted {
                worker_version: pending.transient_worker_version(),
                build_id_redirect_counter: 0,
                logical_seq: pending.logical_seq,
                scheduled_event_id: pending.scheduled_event_id,
                attempt: pending.attempt,
                identity: tokeira_types::WorkerIdentity(String::new()),
                request_id: format!("transient-{}-{}", pending.logical_seq.0, pending.attempt),
                // Synthesized from the pending record's Advice, decided when
                // this attempt started, not from the thresholds in force at
                // read time (continue-as-new-advice, Requirements 4.1, 4.4).
                history_size_bytes: pending.advice.history_size_bytes,
                suggest_continue_as_new: pending.advice.suggest_continue_as_new,
                suggest_continue_as_new_reasons: pending
                    .advice
                    .suggest_continue_as_new_reasons
                    .clone(),
                target_worker_deployment_version_changed: pending
                    .target_worker_deployment_version_changed,
                target_version_changed_enabled: pending.target_version_changed_enabled,
                target_revision_number: pending.target_revision_number,
                target_deployment_version: pending.target_deployment_version.clone(),
            },
        });
        principals.push(None);
    }
    Ok(())
}

/// Which history call a page token belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HistoryPageDirection {
    /// `GetWorkflowExecutionHistory`: the cursor is the last event ID read.
    Forward,
    /// `GetWorkflowExecutionHistoryReverse`: the cursor is the oldest event ID read.
    Reverse,
}

/// What a history page token carries: the run the first page resolved, and the
/// cursor within it. Later pages read that run whatever the current run is by
/// then (`service/history/api/getworkflowexecutionhistory/api.go:230-289`;
/// `service/history/api/getworkflowexecutionhistoryreverse/api.go:83-123 @ v1.32.0`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct HistoryPageToken {
    pub(crate) run_id: RunId,
    pub(crate) event_id: i64,
}

/// The only token layout in use: a version byte, a direction byte, the run ID's
/// sixteen bytes and the cursor's eight. A token is opaque to its holder.
const HISTORY_PAGE_TOKEN_VERSION: u8 = 1;
const HISTORY_PAGE_TOKEN_LEN: usize = 2 + 16 + 8;

/// v1.32.0's refusal of a page token it cannot decode
/// (`service/history/consts/const.go:119 @ v1.32.0`).
const INVALID_NEXT_PAGE_TOKEN: &str = "Invalid NextPageToken.";

/// v1.32.0's refusal of a request whose run ID is not the token's
/// (`service/history/consts/const.go:120 @ v1.32.0`).
const NEXT_PAGE_TOKEN_RUN_ID_MISMATCH: &str =
    "RunId in the request does not match the NextPageToken.";

impl HistoryPageDirection {
    const fn tag(self) -> u8 {
        match self {
            Self::Forward => 1,
            Self::Reverse => 2,
        }
    }

    /// The smallest cursor a token of this direction can carry. A forward read
    /// starts after event 0, and a reverse token follows a page that stopped
    /// short of event 1.
    const fn least_event_id(self) -> i64 {
        match self {
            Self::Forward => 0,
            Self::Reverse => 2,
        }
    }
}

pub(crate) fn encode_history_page_token(
    direction: HistoryPageDirection,
    run_id: RunId,
    event_id: i64,
) -> Vec<u8> {
    let mut token = Vec::with_capacity(HISTORY_PAGE_TOKEN_LEN);
    token.push(HISTORY_PAGE_TOKEN_VERSION);
    token.push(direction.tag());
    token.extend_from_slice(run_id.0.as_bytes());
    token.extend_from_slice(&event_id.to_be_bytes());
    token
}

/// Decode a page token, `None` for the empty token that asks for the first page.
/// Anything but a token this release wrote for this call is invalid, the eight
/// bytes an earlier release wrote included.
fn decode_history_page_token(
    direction: HistoryPageDirection,
    token: &[u8],
) -> EdgeResult<Option<HistoryPageToken>> {
    if token.is_empty() {
        return Ok(None);
    }
    let invalid = || EdgeError::BadRequest(INVALID_NEXT_PAGE_TOKEN.to_owned());
    let [version, tag, rest @ ..] = token else {
        return Err(invalid());
    };
    if token.len() != HISTORY_PAGE_TOKEN_LEN
        || *version != HISTORY_PAGE_TOKEN_VERSION
        || *tag != direction.tag()
    {
        return Err(invalid());
    }
    let (run_id, event_id) = rest.split_at(16);
    let run_id = Uuid::from_slice(run_id).map_err(|_| invalid())?;
    let event_id = i64::from_be_bytes(event_id.try_into().map_err(|_| invalid())?);
    if event_id < direction.least_event_id() {
        return Err(invalid());
    }
    Ok(Some(HistoryPageToken {
        run_id: RunId(run_id),
        event_id,
    }))
}

fn filter_attributed_history_events(
    history: &[AttributedHistoryEvent],
    filter_type: i32,
) -> Vec<AttributedHistoryEvent> {
    if filter_type != 2 {
        return history.to_vec();
    }
    history
        .iter()
        .filter(|attributed| is_close_history_event(&attributed.event.kind))
        .cloned()
        .collect()
}

fn is_close_history_event(kind: &HistoryEventKind) -> bool {
    matches!(
        kind,
        HistoryEventKind::WorkflowExecutionCompleted { .. }
            | HistoryEventKind::WorkflowExecutionFailed { .. }
            | HistoryEventKind::WorkflowExecutionTimedOut { .. }
            | HistoryEventKind::WorkflowExecutionCanceled { .. }
            | HistoryEventKind::WorkflowExecutionTerminated { .. }
            | HistoryEventKind::WorkflowExecutionContinuedAsNew { .. }
    )
}

fn validate_reset_target(history: &[HistoryEvent], fork_event_id: i64) -> EdgeResult<()> {
    // v1.32.0 accepts any `WorkflowTaskFinishEventId ∈ [2, NextEventID-1]`
    // (resetworkflow/api.go:74-77) that resolves to a pending workflow task: the
    // resetter rebuilds to `finish - 1` and requires a WFT there, i.e. the id must
    // fall in some WFT's `[WorkflowTaskScheduled+1, WorkflowTaskStarted+1]` range
    // (workflow_resetter.go:588-597). A `finish` inside that range but not itself a
    // WFT event (e.g. a `WorkflowExecutionSignaled` between Scheduled and Started)
    // is valid — it forks before the signal and re-drives the same task.
    let last_event_id = history.last().map(|event| event.event_id).unwrap_or(0);
    if fork_event_id < 2 || fork_event_id > last_event_id {
        return Err(EdgeError::BadRequest(format!(
            "reset target event_id {fork_event_id} must be in range [2, {last_event_id}]",
        )));
    }

    let mut scheduled: Option<i64> = None;
    for event in history {
        match event.kind {
            HistoryEventKind::WorkflowTaskScheduled { .. } => {
                // A trailing scheduled-not-started task only covers `[Scheduled+1]`.
                if scheduled.is_some_and(|s| fork_event_id == s + 1) {
                    return Ok(());
                }
                scheduled = Some(event.event_id);
            }
            HistoryEventKind::WorkflowTaskStarted { .. } => {
                if let Some(s) = scheduled
                    && fork_event_id > s
                    && fork_event_id <= event.event_id + 1
                {
                    return Ok(());
                }
                scheduled = None;
            }
            _ => {}
        }
    }
    if scheduled.is_some_and(|s| fork_event_id == s + 1) {
        return Ok(());
    }

    Err(EdgeError::BadRequest(format!(
        "reset target event_id {fork_event_id} does not resolve to a workflow task boundary",
    )))
}

// Even a priority-only mask must resolve an implied version and check
// membership before reporting a merge error (service/history/api/updateworkflowoptions/api.go:55-91 @ v1.32.0).
fn options_pin_check(
    behavior: Option<i32>,
    merge_fault: Option<&str>,
) -> EdgeResult<Option<tokeira_runtime::ImpliedPin>> {
    match (behavior, merge_fault) {
        (Some(behavior), fault) => Ok(Some(tokeira_runtime::ImpliedPin {
            behavior,
            merge_fault: fault.map(str::to_owned),
        })),
        (None, Some(fault)) => Err(EdgeError::BadRequest(fault.to_owned())),
        (None, None) => Ok(None),
    }
}

fn kernel_priority_to_edge(priority: &tokeira_kernel::Priority) -> crate::translate::Priority {
    crate::translate::Priority {
        priority_key: priority.priority_key,
        fairness_key: priority.fairness_key.clone(),
        fairness_weight: priority.fairness_weight,
    }
}

fn kernel_versioning_override_to_edge(
    override_: &tokeira_kernel::VersioningOverride,
) -> VersioningOverride {
    match override_ {
        tokeira_kernel::VersioningOverride::Pinned { version } => VersioningOverride::Pinned {
            deployment_series: version.deployment_name.clone(),
            build_id: version.build_id.clone(),
        },
        tokeira_kernel::VersioningOverride::OneTime { target } => VersioningOverride::OneTime {
            target: target.clone(),
        },
        tokeira_kernel::VersioningOverride::PinnedUnrecognised { version, behavior } => {
            VersioningOverride::PinnedUnrecognised {
                version: version.clone(),
                behavior: *behavior,
            }
        }
        tokeira_kernel::VersioningOverride::AutoUpgrade => VersioningOverride::AutoUpgrade,
    }
}

/// v1.32.0's refusal of an update that asks to wait for ADMITTED
/// (service/frontend/errors.go:109 @ v1.32.0).
fn update_admitted_wait_not_supported() -> EdgeError {
    EdgeError::PermissionDenied {
        message: crate::grpc::translate::UPDATE_ADMITTED_WAIT_NOT_SUPPORTED.to_owned(),
        reason: None,
    }
}

struct PinnedReactivation {
    version: tokeira_kernel::WorkerDeploymentVersionRef,
    reactivation: VersionReactivation,
}

/// Whether an activity or Nexus poll waits for unversioned work, whatever version its
/// worker has. Only a normal task queue keeps a queue for each version. The worker's
/// version is registered, and its tasks start on it, all the same
/// (`service/matching/task_queue_partition_manager.go:747-763` and
/// `common/tqid/task_queue_id.go:314,365 @ v1.32.0`).
///
/// A worker whose credentials limit it to one version stays with that version's work.
/// They are checked against the normal task queue that the poll names, so they don't
/// show that it may take what others put on this queue.
fn waits_unversioned(special_queue: bool, scoped_worker: bool) -> bool {
    special_queue && !scoped_worker
}

/// The task queue that a poll registers for its version. A sticky queue belongs
/// to the normal task queue that its poll names. Every worker process has a sticky
/// queue of its own, so registering those would list them with the version's task
/// queues and use up its limit of them
/// (`service/matching/physical_task_queue_manager.go:820-822` and
/// `common/tqid/task_queue_id.go:300-302 @ v1.32.0`).
fn registered_queue(polled: &str, normal: Option<&str>) -> String {
    normal.unwrap_or(polled).to_owned()
}

// The lock wait shares matching's jittered, buffered deadline even without
// an RPC deadline. Temporal sleeps through that cutoff on a refusal. Tokeira
// releases the lock when the RPC itself ends so a departed caller cannot
// delay the next worker.
// service/matching/matching_engine.go:3036-3050,3069 and
// service/matching/physical_task_queue_manager.go:771-786,809-817,823-838 @ v1.32.0
async fn register_poll_with_deadline(
    deployments: &dyn WorkerDeploymentRuntimeApi,
    poll_deadline: tokio::time::Instant,
    caller_deadline: Option<tokio::time::Instant>,
    request: RegisterPolledDeployment,
) -> EdgeResult<()> {
    let registration = deployments.register_polled_deployment(request, poll_deadline);
    match caller_deadline {
        None => registration.await,
        Some(deadline) => tokio::time::timeout_at(deadline, registration)
            .await
            .map_err(|_| {
                EdgeError::ForwardedStatus(Box::new(tonic::Status::deadline_exceeded(
                    crate::grpc::deadline::DEADLINE_EXCEEDED_MESSAGE,
                )))
            })?,
    }
}

/// Keep backend diagnostics in the server log. The caller can identify the
/// failure by the same hash the frontend computes from the original message.
/// common/dynamicconfig/constants.go:864-868,
/// common/rpc/interceptor/mask_internal_error.go:21,67-87 and
/// common/util.go:409-414 @ v1.32.0
pub(crate) fn masked_internal_error(message: &str, operation: &str) -> EdgeError {
    let hash = format!("{:08x}", tokeira_runtime::fingerprint32(message.as_bytes()));
    tracing::warn!(error = %message, %hash, "{operation} failed");
    EdgeError::Internal(format!("{MASKED_ERROR}{hash})"))
}

/// How a masked error begins. One that begins so is in the log already.
const MASKED_ERROR: &str = "something went wrong, please retry (";

/// The answer to a call that failed to start a workflow, after one line in the log if the
/// server is at fault.
///
/// v1.32.0 logs such a failure once, whatever the caller reads, and says nothing about a
/// refusal of the request or of the load
/// (common/rpc/interceptor/request_error_handler.go:55-165 @ v1.32.0).
fn public_start_error(error: EdgeError) -> EdgeError {
    match error {
        // Masking it again would log it twice, and would give the caller the hash of the
        // masked text, which leads to no line that says what happened.
        EdgeError::Internal(message) if message.starts_with(MASKED_ERROR) => {
            EdgeError::Internal(message)
        }
        EdgeError::Internal(message) => masked_internal_error(&message, "workflow start"),
        error @ (EdgeError::StoreUnavailable(_)
        | EdgeError::ServiceUnavailable(_)
        | EdgeError::NotShardOwner { .. }
        | EdgeError::RemoteRouteUnsupported { .. }) => {
            tracing::warn!(%error, "workflow start failed");
            error
        }
        error => error,
    }
}

/// Whether the runtime found that the call's run is gone.
fn is_missing_run(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<tokeira_runtime::KernelRejected>(),
        Some(tokeira_runtime::KernelRejected(
            tokeira_kernel::Reject::MissingRun
        ))
    )
}

fn workflow_rule_error_to_edge(error: WorkflowRuleError) -> EdgeError {
    match error {
        WorkflowRuleError::AlreadyExists => {
            EdgeError::BadRequest("Workflow Rule with this ID already exists.".to_string())
        }
        WorkflowRuleError::NotFound => {
            EdgeError::BadRequest("Workflow Rule with this ID not Found.".to_string())
        }
        WorkflowRuleError::LimitExceeded => {
            EdgeError::BadRequest("Workflow Rule limit exceeded. Max: 10".to_string())
        }
        WorkflowRuleError::InvalidExpiration => {
            EdgeError::BadRequest("workflow rule expiration time is invalid".to_string())
        }
        WorkflowRuleError::Storage(error) => EdgeError::from(error),
    }
}

/// The answer to a failed update or poll. `run_id` is the run that the caller
/// named, which the answer for a missing run repeats.
fn map_update_lifecycle_error(
    error: anyhow::Error,
    namespace: &str,
    workflow_id: &str,
    run_id: Option<RunId>,
) -> EdgeError {
    match error.downcast::<UpdateLifecycleError>() {
        Ok(UpdateLifecycleError::UpdateNotFound { update_id, .. }) => {
            EdgeError::NotFound(format!("update {update_id} not found"))
        }
        Err(error) if is_missing_run(&error) => missing_execution(namespace, workflow_id, run_id),
        Err(error) => EdgeError::from(error),
    }
}

/// The frontend's answer to a run ID google/uuid's `Validate` refuses
/// (`validateExecution`, service/frontend/validators.go:15-28 @ v1.32.0).
pub(crate) const FRONTEND_INVALID_RUN_ID: &str = "Invalid RunId.";

/// History's answer to a run ID google/uuid's `Validate` refuses, given as it
/// loads the run for any call the frontend passes on unchecked
/// (service/history/workflow/cache/cache.go:435-437 @ v1.32.0).
pub(crate) const HISTORY_INVALID_RUN_ID: &str = "RunId is not valid UUID.";

/// A run ID as v1.32.0 reads one before it loads the run: google/uuid's
/// `Validate`, which takes a `urn:uuid:` prefix in any case and a
/// 38-character form only inside braces. The store then reads the ID as its
/// 16 bytes (common/primitives/uuid.go:19-25 @ v1.32.0), so every form
/// `Validate` takes names the same run; Tokeira keeps the parsed UUID.
/// `refusal` is the text of the layer that refuses it, as `INVALID_ARGUMENT`.
pub(crate) fn validated_run_id(value: &str, refusal: &str) -> EdgeResult<RunId> {
    crate::grpc::translate::go_uuid(value, crate::grpc::translate::GoUuid::Validate)
        .map(RunId)
        .ok_or_else(|| EdgeError::BadRequest(refusal.to_owned()))
}

/// A request's run ID: absent when empty, and otherwise validated as history
/// validates it on load. Calls whose frontend checks the ID first have
/// already refused a bad one with the frontend's own text.
fn parse_request_run_id(run_id: Option<&str>) -> EdgeResult<Option<RunId>> {
    run_id
        .filter(|value| !value.is_empty())
        .map(|value| validated_run_id(value, HISTORY_INVALID_RUN_ID))
        .transpose()
}

/// The run's last event id, from its state rather than its history
/// (`history-pagination` criterion 2.7).
async fn read_last_event_id(repo: &dyn RunRepository, run_key: RunKey) -> Result<i64> {
    Ok(match repo.load_run(run_key).await? {
        LoadedRun::Existing(state) => state.last_event_id,
        LoadedRun::Absent => 0,
    })
}

/// The page size both history calls use: 256 when the request asks for 0 or for
/// more than 256, as v1.32.0 does (`service/frontend/workflow_handler.go:963-981,
/// 1030-1046`; `common/primitives/constants.go:20-21 @ v1.32.0`).
fn effective_history_page_size(requested: usize) -> usize {
    if requested == 0 || requested > HISTORY_MAX_PAGE_SIZE {
        HISTORY_MAX_PAGE_SIZE
    } else {
        requested
    }
}

/// The largest history page, v1.32.0's `GetHistoryMaxPageSize`.
const HISTORY_MAX_PAGE_SIZE: usize = 256;

/// `history.longPollExpirationInterval`'s default
/// (`HistoryLongPollExpirationInterval`, common/dynamicconfig/constants.go @ v1.32.0).
const HISTORY_LONG_POLL_TIMEOUT: Duration = Duration::from_secs(20);

/// Buffer before the caller's deadline (`DefaultLongPollBuffer`,
/// common/constants.go:36-39 @ v1.32.0).
const HISTORY_LONG_POLL_SOFT_TIMEOUT: Duration = Duration::from_secs(1);

/// The forward read that yields the reverse page before `before_event_id`:
/// the cursor to read after and how many events to read, for at most
/// `page_size` events ending at `before_event_id - 1`.
fn reverse_history_window(before_event_id: i64, page_size: usize) -> (i64, usize) {
    let page_size = i64::try_from(page_size).unwrap_or(i64::MAX);
    let first_event_id = before_event_id.saturating_sub(page_size).max(1);
    let count = usize::try_from(before_event_id - first_event_id).unwrap_or(0);
    (first_event_id - 1, count)
}

/// Validate a requested namespace state against the stored one, returning the
/// state to store, or `None` for no change.
///
/// An unspecified or unchanged state is no change. `Registered` may move to
/// `Deprecated` or `Deleted`, and `Deprecated` to `Deleted`; every other move,
/// any move out of `Deleted` included, is refused
/// (`service/frontend/namespace_handler.go:63, 1168-1203 @ v1.32.0`).
fn validate_namespace_state_update(
    current: NamespaceState,
    target: NamespaceStateUpdate,
) -> EdgeResult<Option<NamespaceState>> {
    let target = match target {
        NamespaceStateUpdate::Unspecified => return Ok(None),
        NamespaceStateUpdate::Registered => NamespaceState::Registered,
        NamespaceStateUpdate::Deprecated => NamespaceState::Deprecated,
        NamespaceStateUpdate::Deleted => NamespaceState::Deleted,
    };
    match (current, target) {
        (current, target) if current == target => Ok(None),
        (NamespaceState::Registered, NamespaceState::Deprecated | NamespaceState::Deleted)
        | (NamespaceState::Deprecated, NamespaceState::Deleted) => Ok(Some(target)),
        _ => Err(EdgeError::BadRequest(
            "Invalid namespace state update.".to_owned(),
        )),
    }
}

/// Check a retention period a request set, returning the period to store.
///
/// A malformed period, or one below the minimum for the kind of namespace, is
/// refused; a missing one arrives as zero and is refused with them. There is no
/// maximum: translation has already capped the period at 100 years
/// (`service/frontend/namespace_handler.go:62, 1116-1132 @ v1.32.0`).
fn validate_namespace_retention(
    requested: RequestedRetention,
    is_global_namespace: bool,
) -> EdgeResult<time::Duration> {
    let minimum = if is_global_namespace {
        MIN_NAMESPACE_RETENTION_GLOBAL
    } else {
        MIN_NAMESPACE_RETENTION_LOCAL
    };
    match requested {
        RequestedRetention::Period(period) if period >= minimum => Ok(period),
        RequestedRetention::Period(_) | RequestedRetention::Malformed => Err(
            EdgeError::BadRequest("A valid retention period is not set on request.".to_owned()),
        ),
    }
}

fn namespace_to_description(namespace: ResolvedNamespace) -> NamespaceDescription {
    let namespace_id = Some(namespace.namespace_id.0.to_string());
    NamespaceDescription {
        name: namespace.name,
        namespace_id,
        is_global: namespace.is_global,
        visibility_enabled: namespace.visibility_enabled,
        state: namespace.state,
        description: namespace.description,
        owner_email: namespace.owner_email,
        data: namespace.data,
        cluster_name: "local".to_string(),
        custom_search_attribute_aliases: std::collections::BTreeMap::new(),
        capabilities: NamespaceCapabilities {
            worker_commands: false,
            standalone_nexus_operation: false,
            workflow_update_callbacks: false,
            poller_autoscaling_auto_enroll: false,
            workflow_task_completion_pagination: false,
            standalone_activity_start_delay: false,
            standalone_activity_batch_operations: false,
            standalone_activity_operator_commands: false,
            worker_heartbeats: true,
            // v1.32.0 advertises this whenever the consecutive-problem
            // threshold is non-zero (`namespace_handler.go:889-903`). Tokeira
            // pins the enabled release default of five.
            reported_problems_search_attribute: true,
        },
        retention: namespace.retention,
    }
}

fn queue_key_for_poll(
    namespace_id: tokeira_types::NamespaceId,
    task_queue: &str,
    task_kind: TaskKind,
    deployment: Option<tokeira_types::DeploymentId>,
    build_id: Option<tokeira_types::BuildId>,
) -> tokeira_types::QueueKey {
    tokeira_types::QueueKey {
        namespace_id,
        task_queue: TaskQueueName(task_queue.to_string()),
        task_kind,
        deployment,
        build_id,
    }
}

fn nexus_client_name(headers: &HeaderMap) -> String {
    headers
        .get("client-name")
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned()
}

/// Whether a worker's Nexus reply counts as one from an internal queue. The task
/// token would have to name the queue's kind, and Tokeira's doesn't. A token
/// without a kind counts as one from a normal queue
/// (`service/frontend/workflow_handler.go:6427-6430,6484-6487 @ v1.32.0`).
const NEXUS_REPLY_IS_INTERNAL: bool = false;

/// The namespace a translated command names, with the action it needs there.
fn command_target(command: &tokeira_kernel::WorkflowCommand) -> Option<(&str, Action)> {
    match command {
        tokeira_kernel::WorkflowCommand::SignalExternalWorkflowExecution {
            target_namespace,
            ..
        } => target_namespace
            .as_deref()
            .map(|namespace| (namespace, Action::SignalWorkflowExecution)),
        tokeira_kernel::WorkflowCommand::StartChildWorkflow { namespace, .. } => namespace
            .as_deref()
            .map(|namespace| (namespace, Action::StartWorkflowExecution)),
        tokeira_kernel::WorkflowCommand::RequestCancelExternalWorkflowExecution {
            target_namespace,
            ..
        } => target_namespace
            .as_deref()
            .map(|namespace| (namespace, Action::RequestCancelWorkflowExecution)),
        _ => None,
    }
}

/// The namespace a wire command names. Read before translation, which can
/// replace a command with invalid attributes and so lose its target.
#[allow(deprecated)] // Target namespaces remain on the wire.
fn wire_command_target(
    command: &tokeira_proto::public::temporal::api::command::v1::Command,
) -> Option<(&str, Action)> {
    match command.attributes.as_ref()? {
        WireAttributes::StartChildWorkflowExecutionCommandAttributes(a) => {
            Some((a.namespace.as_str(), Action::StartWorkflowExecution))
        }
        WireAttributes::SignalExternalWorkflowExecutionCommandAttributes(a) => {
            Some((a.namespace.as_str(), Action::SignalWorkflowExecution))
        }
        WireAttributes::RequestCancelExternalWorkflowExecutionCommandAttributes(a) => {
            Some((a.namespace.as_str(), Action::RequestCancelWorkflowExecution))
        }
        _ => None,
    }
}

/// The gRPC status `proto_conversion_status` gives the same error.
/// Preserve the translator's gRPC code when admission and translation
/// share an edge call and its error counter.
pub(crate) fn proto_conversion_error(error: ProtoConversionError) -> EdgeError {
    match error {
        ProtoConversionError::Unimplemented(message) => EdgeError::Unimplemented(message),
        ProtoConversionError::Internal(message) => EdgeError::Internal(message),
        other => EdgeError::BadRequest(other.to_string()),
    }
}

fn missing_execution(namespace: &str, workflow_id: &str, run_id: Option<RunId>) -> EdgeError {
    match run_id {
        Some(id) => unknown_run(workflow_id, id),
        None => EdgeError::WorkflowNotFound {
            namespace: namespace.to_owned(),
            workflow_id: workflow_id.to_owned(),
        },
    }
}

/// v1.32.0's answer for a run ID that names no run: history loads the named
/// run by both IDs, and the execution manager names both when it is missing
/// (service/history/api/consistency_checker.go:186-188,270-300;
/// common/persistence/execution_manager.go:474-481 @ v1.32.0). Tokeira gives
/// the run ID in its standard form, where v1.32.0 gives the text as sent.
fn unknown_run(workflow_id: &str, run_id: RunId) -> EdgeError {
    EdgeError::NotFound(format!(
        "workflow execution not found for workflow ID {} and run ID {}",
        tokeira_runtime::go_quote::go_quote(workflow_id),
        tokeira_runtime::go_quote::go_quote(&run_id.0.to_string())
    ))
}

/// A completion's answer from history.
///
/// A run that no longer exists answers as v1.32.0 does: it loads the run
/// before it reads the task, and the execution manager replaces the store's
/// own message, so the call answers `NotFound` with `workflow execution not
/// found for workflow ID "<id>" and run ID "<id>"`
/// (service/history/api/respondworkflowtaskcompleted/api.go:132-150,
/// common/persistence/execution_manager.go:474-481 @ v1.32.0). The IDs come
/// from the task token, because the run's row is gone. A token encoded before
/// tokens carried them keeps the status and the words before the IDs.
///
/// A run that has closed has no task to complete. History answers that the
/// task was not found, as it does for a page
/// (service/history/api/respondworkflowtaskcompleted/api.go:202-219 @ v1.32.0),
/// where other calls on a closed run answer that it already completed.
fn completion_error(error: anyhow::Error, token: &[u8]) -> EdgeError {
    match error.downcast_ref::<tokeira_runtime::KernelRejected>() {
        Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::MissingRun)) => {
            EdgeError::NotFound(match crate::task_token::execution_ids(token) {
                Some((workflow_id, run_id)) => format!(
                    "workflow execution not found for workflow ID {} and run ID {}",
                    tokeira_runtime::go_quote::go_quote(&workflow_id),
                    tokeira_runtime::go_quote::go_quote(&run_id)
                ),
                None => "workflow execution not found".to_owned(),
            })
        }
        Some(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::RunClosed(_))) => {
            EdgeError::NotFound("Workflow task not found.".to_owned())
        }
        _ => EdgeError::from(error),
    }
}

/// A completion as the edge admitted it. A wire reply is translated only
/// after its command targets are looked up, so a miss can stand in for the
/// command before its attributes are checked.
#[derive(Debug)]
enum AdmittedCompletion {
    /// Carry the pre-routing verdict into the observed call so identity and
    /// versioning refusals are counted exactly once.
    Wire(
        tokeira_proto::workflowservice::RespondWorkflowTaskCompletedRequest,
        Result<Option<tokeira_kernel::WorkerDeploymentVersionRef>, ProtoConversionError>,
    ),
    /// A reply translated by its caller.
    Translated(RespondWorkflowTaskCompletedRequest),
}

/// The wire type of a command built through the Rust API. A placeholder for
/// a failed command keeps that command's type, found from its cause, so a
/// close command still closes. The other refusals and requests the edge adds
/// for itself count as protocol messages, which may stand anywhere but after
/// a close.
fn workflow_command_type(command: &WorkflowCommand) -> CommandType {
    match command.semantic_command() {
        WorkflowCommand::ScheduleActivity { .. } => CommandType::ScheduleActivityTask,
        WorkflowCommand::StartTimer { .. } | WorkflowCommand::StartTimerWithTimeout { .. } => {
            CommandType::StartTimer
        }
        WorkflowCommand::UpsertMemo(_) | WorkflowCommand::UpsertMemoPatch(_) => {
            CommandType::ModifyWorkflowProperties
        }
        WorkflowCommand::UpsertSearchAttributes(_)
        | WorkflowCommand::UpsertSearchAttributesPatch(_) => {
            CommandType::UpsertWorkflowSearchAttributes
        }
        WorkflowCommand::RecordMarker { .. } => CommandType::RecordMarker,
        WorkflowCommand::CompleteWorkflow { .. } => CommandType::CompleteWorkflowExecution,
        WorkflowCommand::FailWorkflow { .. } => CommandType::FailWorkflowExecution,
        WorkflowCommand::ContinueAsNew { .. }
        | WorkflowCommand::ContinueAsNewWithBackoff { .. } => {
            CommandType::ContinueAsNewWorkflowExecution
        }
        WorkflowCommand::CancelWorkflow { .. } => CommandType::CancelWorkflowExecution,
        WorkflowCommand::RequestCancelActivity { .. } => CommandType::RequestCancelActivityTask,
        WorkflowCommand::CancelTimer { .. } => CommandType::CancelTimer,
        WorkflowCommand::StartChildWorkflow { .. } => CommandType::StartChildWorkflowExecution,
        WorkflowCommand::SignalExternalWorkflowExecution { .. } => {
            CommandType::SignalExternalWorkflowExecution
        }
        WorkflowCommand::RequestCancelExternalWorkflowExecution { .. } => {
            CommandType::RequestCancelExternalWorkflowExecution
        }
        WorkflowCommand::ScheduleNexusOperation { .. } => CommandType::ScheduleNexusOperation,
        WorkflowCommand::CancelNexusOperation { .. } => CommandType::RequestCancelNexusOperation,
        WorkflowCommand::InvalidDuration { cause, .. }
        | WorkflowCommand::MissingAttributes { cause, .. } => cause_command_type(cause),
        WorkflowCommand::InvalidNexusOperation { .. } => CommandType::ScheduleNexusOperation,
        // Several command types carry search attributes and this placeholder
        // does not say which, so it stands where a protocol message may.
        WorkflowCommand::InvalidSearchAttributes { .. }
        | WorkflowCommand::UpdateCompleted { .. }
        | WorkflowCommand::UpdateRejected { .. }
        | WorkflowCommand::ProtocolMessage { .. }
        | WorkflowCommand::RequestNewWorkflowTask
        | WorkflowCommand::UnresolvedTargetNamespace { .. }
        | WorkflowCommand::RefusedOnReceipt { .. } => CommandType::ProtocolMessage,
    }
}

/// The command type whose attributes a failure cause belongs to.
fn cause_command_type(cause: &tokeira_kernel::WorkflowTaskFailedCause) -> CommandType {
    use tokeira_kernel::WorkflowTaskFailedCause as Cause;
    match cause {
        Cause::BadScheduleActivityAttributes => CommandType::ScheduleActivityTask,
        Cause::BadStartTimerAttributes => CommandType::StartTimer,
        Cause::BadCancelTimerAttributes => CommandType::CancelTimer,
        Cause::BadRecordMarkerAttributes => CommandType::RecordMarker,
        Cause::BadRequestCancelActivityAttributes => CommandType::RequestCancelActivityTask,
        Cause::BadSignalWorkflowExecutionAttributes => CommandType::SignalExternalWorkflowExecution,
        Cause::BadRequestCancelExternalWorkflowExecutionAttributes => {
            CommandType::RequestCancelExternalWorkflowExecution
        }
        Cause::BadStartChildExecutionAttributes => CommandType::StartChildWorkflowExecution,
        Cause::BadContinueAsNewAttributes => CommandType::ContinueAsNewWorkflowExecution,
        Cause::BadSearchAttributes => CommandType::UpsertWorkflowSearchAttributes,
        Cause::BadFailWorkflowExecutionAttributes => CommandType::FailWorkflowExecution,
        Cause::BadModifyWorkflowPropertiesAttributes => CommandType::ModifyWorkflowProperties,
        Cause::BadScheduleNexusOperationAttributes => CommandType::ScheduleNexusOperation,
        Cause::Reported(7) => CommandType::CompleteWorkflowExecution,
        Cause::Reported(9) => CommandType::CancelWorkflowExecution,
        Cause::Reported(34) => CommandType::RequestCancelNexusOperation,
        _ => CommandType::ProtocolMessage,
    }
}

fn distinct_command_targets<'a>(
    source_namespace: &str,
    commands: impl Iterator<Item = (&'a str, Action)>,
) -> Vec<(String, Action)> {
    let mut seen = HashSet::new();
    let mut targets = Vec::new();
    for (namespace, action) in commands {
        if namespace.is_empty() || namespace == source_namespace {
            continue;
        }
        let key = (namespace.to_owned(), action.api_name());
        if seen.insert(key) {
            targets.push((namespace.to_owned(), action));
        }
    }
    targets
}

fn active_poller_to_edge(poller: ActivePoller) -> crate::translate::PollerInfo {
    crate::translate::PollerInfo {
        identity: poller.identity.0,
        last_access_time: Some(poller.last_accessed_at),
        rate_per_second: poller.rate_per_second,
        versioning: poller.versioning,
    }
}

pub(crate) fn task_queue_config_to_edge(entry: TaskQueueConfigEntry) -> TaskQueueConfig {
    TaskQueueConfig {
        queue_rate_limit: entry.queue_rate_limit,
        queue_rate_limit_metadata: entry
            .queue_rate_limit_metadata
            .map(task_queue_config_metadata_to_edge),
        fairness_key_rate_limit_default: entry.fairness_key_rate_limit_default,
        fairness_key_rate_limit_metadata: entry
            .fairness_key_rate_limit_metadata
            .map(task_queue_config_metadata_to_edge),
        fairness_weight_overrides: entry.fairness_weight_overrides,
    }
}

fn task_queue_config_store_error_to_edge(error: TaskQueueConfigStoreError) -> EdgeError {
    match error {
        TaskQueueConfigStoreError::Validation(error) => EdgeError::BadRequest(error.to_string()),
        TaskQueueConfigStoreError::Storage { .. }
        | TaskQueueConfigStoreError::ConflictExhausted => {
            EdgeError::ServiceUnavailable(error.to_string())
        }
    }
}

pub(crate) fn task_queue_config_metadata_to_edge(
    metadata: tokeira_runtime::TaskQueueConfigMetadata,
) -> crate::translate::TaskQueueConfigMetadata {
    crate::translate::TaskQueueConfigMetadata {
        reason: metadata.reason,
        update_identity: metadata.update_identity,
        update_time: metadata.update_time,
    }
}

/// Map the registry's task-queue versioning view onto the edge DTO. The storage
/// `WorkerDeploymentVersionKey` becomes a proto-free `(deployment_name, build_id)`
/// pair; the deprecated string fields are derived later in the gRPC layer.
fn task_queue_versioning_view_to_edge(
    view: TaskQueueVersioningView,
) -> crate::translate::TaskQueueVersioningInfo {
    let to_id = |version: tokeira_storage::WorkerDeploymentVersionKey| {
        crate::translate::WorkerDeploymentVersionId {
            deployment_name: version.deployment_name.0,
            build_id: version.build_id.0,
        }
    };
    crate::translate::TaskQueueVersioningInfo {
        current_deployment_version: view.current_version.map(to_id),
        ramping_deployment_version: view.ramping_version.map(to_id),
        ramping_to_unversioned: view.ramping_to_unversioned,
        ramping_version_percentage: view.ramping_percentage,
        update_time: view.update_time,
    }
}

impl From<serde_json::Error> for EdgeError {
    fn from(value: serde_json::Error) -> Self {
        EdgeError::BadRequest(value.to_string())
    }
}

impl From<std::io::Error> for EdgeError {
    fn from(value: std::io::Error) -> Self {
        EdgeError::Internal(value.to_string())
    }
}

pub fn not_wired_runtime() -> anyhow::Error {
    anyhow!("tokeira-edge runtime adapter is not wired to the current runtime yet")
}

#[cfg(test)]
pub(crate) use tests::{
    LogLines, Outage, schedule_test_service, started_heartbeat_activity,
    started_workflow_activities,
};

#[cfg(test)]
mod tests {
    // Rates join the backlog bands key by key; a key with rates and no backlog
    // is still a band, and the task queue's stats sum both across bands.
    #[test]
    fn describe_stats_carry_rates_by_priority() {
        let mut backlog = tokeira_runtime::PriorityBacklogStats::from([(
            3,
            tokeira_runtime::BrokerBacklogStats {
                count: 4,
                oldest_age: std::time::Duration::from_secs(2),
                add_rate: 1.0,
                dispatch_rate: 0.25,
                ..Default::default()
            },
        )]);
        tokeira_runtime::merge_priority_stats(
            &mut backlog,
            tokeira_runtime::PriorityBacklogStats::from([
                (
                    3,
                    tokeira_runtime::BrokerBacklogStats {
                        add_rate: 0.5,
                        dispatch_rate: 0.25,
                        ..Default::default()
                    },
                ),
                (
                    1,
                    tokeira_runtime::BrokerBacklogStats {
                        add_rate: 2.0,
                        ..Default::default()
                    },
                ),
            ]),
        );
        let total = crate::translate::TaskQueueStatsDto::from(
            tokeira_runtime::aggregate_priority_stats(&backlog),
        );
        let bands = backlog
            .into_iter()
            .map(|(key, stats)| (key, crate::translate::TaskQueueStatsDto::from(stats)))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(bands.keys().copied().collect::<Vec<_>>(), vec![1, 3]);
        assert_eq!(bands[&1].approximate_backlog_count, 0);
        assert_eq!(bands[&1].tasks_add_rate, 2.0);
        assert_eq!(bands[&3].approximate_backlog_count, 4);
        assert_eq!(bands[&3].tasks_add_rate, 1.5);
        assert_eq!(bands[&3].tasks_dispatch_rate, 0.5);

        assert_eq!(total.approximate_backlog_count, 4);
        assert_eq!(
            total.approximate_backlog_age,
            std::time::Duration::from_secs(2)
        );
        assert_eq!(total.tasks_add_rate, 3.5);
        assert_eq!(total.tasks_dispatch_rate, 0.5);
    }

    #[test]
    fn describe_drops_a_scheduled_run_once_its_chain_has_closed() {
        use super::{ExecutionStatus, RunId, schedule_run_still_running};
        let started = RunId(uuid::Uuid::from_u128(1));
        let successor = RunId(uuid::Uuid::from_u128(2));
        let unrelated = RunId(uuid::Uuid::from_u128(3));
        let open = ExecutionStatus::Running;
        let closed = ExecutionStatus::Completed;
        for (latest, expected) in [
            (Some(Some((open, started, None))), true),
            (Some(Some((open, started, Some(started)))), true),
            (Some(Some((closed, started, Some(started)))), false),
            (Some(Some((open, successor, Some(started)))), true),
            (Some(Some((closed, successor, Some(started)))), false),
            (Some(Some((open, unrelated, Some(unrelated)))), false),
            (Some(None), false),
            (None, true),
        ] {
            assert_eq!(
                schedule_run_still_running(latest, started),
                expected,
                "{latest:?}"
            );
        }
    }

    #[test]
    fn start_internal_errors_hide_storage_identifiers_without_changing_status() {
        let original = "run-key=private bundle=17 shard=4 store-reason";
        let expected = format!(
            "something went wrong, please retry ({:08x})",
            tokeira_runtime::fingerprint32(original.as_bytes())
        );
        assert_eq!(expected, "something went wrong, please retry (a0df9fde)");
        let error = super::public_start_error(crate::EdgeError::Internal(original.into()));
        assert!(matches!(error, crate::EdgeError::Internal(ref message) if message == &expected));
        let status = tonic::Status::from(error);
        assert_eq!(status.code(), tonic::Code::Internal);
        assert_eq!(status.message(), expected);
        for identifier in ["run-key", "private", "bundle=17", "shard=4", "store-reason"] {
            assert!(!status.message().contains(identifier));
        }
        assert!(
            matches!(super::public_start_error(crate::EdgeError::BadRequest("invalid policy".into())),
            crate::EdgeError::BadRequest(message) if message == "invalid policy")
        );
    }

    /// The text of every line that is logged, with its fields.
    #[derive(Clone, Default)]
    pub(crate) struct LogLines(Arc<std::sync::Mutex<Vec<String>>>);

    impl LogLines {
        pub(crate) fn take(&self) -> Vec<String> {
            std::mem::take(&mut *self.0.lock().unwrap())
        }

        /// Collect what this thread logs, until the returned guard is dropped.
        pub(crate) fn collect(&self) -> tracing::subscriber::DefaultGuard {
            use tracing_subscriber::layer::SubscriberExt as _;
            tracing::subscriber::set_default(tracing_subscriber::registry().with(self.clone()))
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for LogLines {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _: tracing_subscriber::layer::Context<'_, S>,
        ) {
            if *event.metadata().level() > tracing::Level::WARN {
                return;
            }
            let mut line = String::new();
            event.record(
                &mut |field: &tracing::field::Field, value: &dyn std::fmt::Debug| {
                    line.push_str(&format!("{}={value:?} ", field.name()));
                },
            );
            self.0.lock().unwrap().push(line);
        }
    }

    #[test]
    fn a_failed_start_leaves_one_line_and_a_refused_one_leaves_none() {
        use crate::EdgeError;
        let lines = LogLines::default();
        let _collecting = lines.collect();
        for (error, text) in [
            (EdgeError::Internal("broken record".into()), "broken record"),
            (EdgeError::StoreUnavailable("timed out".into()), "timed out"),
            (EdgeError::ServiceUnavailable("no home".into()), "no home"),
            (
                EdgeError::RemoteRouteUnsupported {
                    target: "there:7233".into(),
                },
                "there:7233",
            ),
            (
                EdgeError::NotShardOwner {
                    bundle_id: tokeira_types::ShardId(4),
                    current_epoch: tokeira_types::ShardEpoch(11),
                    current_owner_node_id: None,
                },
                "4",
            ),
        ] {
            let answered = super::public_start_error(error);
            let logged = lines.take();
            assert_eq!(logged.len(), 1, "{logged:?}");
            assert!(logged[0].contains("workflow start failed"), "{logged:?}");
            assert!(logged[0].contains(text), "{logged:?}");
            // An inner step can mask an error before the call ends.
            if let EdgeError::Internal(masked) = answered {
                let again = super::public_start_error(EdgeError::Internal(masked.clone()));
                assert!(matches!(again, EdgeError::Internal(text) if text == masked));
                assert!(lines.take().is_empty());
            }
        }
        for refused in [
            EdgeError::BadRequest("invalid policy".into()),
            EdgeError::PersistenceLimitExceeded,
            EdgeError::StartRefusedForLoad("busy".into()),
        ] {
            super::public_start_error(refused);
            assert!(lines.take().is_empty());
        }
    }

    #[test]
    fn start_owner_errors_preserve_the_routing_contract() {
        let error = || crate::EdgeError::NotShardOwner {
            bundle_id: tokeira_types::ShardId(4),
            current_epoch: tokeira_types::ShardEpoch(11),
            current_owner_node_id: None,
        };
        let expected = tonic::Status::from(error());
        let status = tonic::Status::from(super::public_start_error(error()));
        assert_eq!(status.code(), tonic::Code::Unavailable);
        assert_eq!(status.message(), expected.message());
        assert_eq!(status.metadata().get("tokeira-bundle-id").unwrap(), "4");
        assert_eq!(
            status.metadata().get("tokeira-current-epoch").unwrap(),
            "11"
        );
    }

    mod moved_queue_tests;
    mod retry_defaults_tests;
    mod schedule_wakes;

    pub(crate) async fn schedule_test_service() -> (
        super::WorkflowService,
        Arc<tokeira_runtime::TokeiraRuntime<tokeira_storage::InMemoryStore>>,
    ) {
        let (service, runtime, _) = retry_defaults_tests::fixture().await;
        (service, runtime)
    }
    use std::{collections::BTreeMap, sync::Arc};

    use super::{
        EmptyVisibilityApi, ExecutionResolver, WorkflowService,
        activity_offer_requires_rule_evaluation, build_update_activity_options_command,
        command_target, distinct_command_targets, resolve_build_id_reset_point,
        scoped_worker_allows_completion_targets, scoped_worker_allows_task_origin,
        worker_identity_from_request, worker_rate_limit_when_api_unset,
        workflow_rule_crud_admitted,
    };
    use anyhow::Result;
    use async_trait::async_trait;
    use http::HeaderMap;
    use proptest::prelude::*;
    use time::{Duration, OffsetDateTime};
    use tokeira_kernel::{
        ActivityPriorityPatch, FieldChange, ParentClosePolicy, StartRequest, WorkflowCommand,
    };
    use tokeira_proto::{
        enums::{CommandType, WorkerVersioningMode, WorkflowTaskFailedCause as WireFailureCause},
        history::history_event::Attributes as WireEvent,
        public::temporal::api::{
            command::v1::{self as wire_command, command::Attributes},
            deployment::v1::WorkerDeploymentOptions,
        },
        taskqueue::TaskQueue,
        workflowservice::{self, workflow_service_server::WorkflowService as _},
    };
    use tokeira_runtime::{
        InMemoryBroker, LaneConfig, QueryResult, TaskQueueConfigEntry, TaskQueueConfigKind,
        TimerScannerConfig, TokeiraRuntime, UpdateLifecycleStage, UpdateWaitPolicy,
        WorkflowTimeoutScannerConfig,
    };
    use tokeira_storage::{
        CommitResult, InMemoryStore, ProvenancePut, RunRepository, WorkerTaskProvenance,
        WorkerTaskProvenanceError, WorkerTaskProvenanceStore,
        test_hooks::{
            StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
            repository::HookedRepository,
        },
        worker_task_token_digest,
    };
    use tokeira_types::{
        BuildId, DeploymentId, ExecutionRef, Memo, NamespaceId, Payload, Payloads, RequestContext,
        RequestId, RunId, RunKey, SearchAttributes, TaskKind, TaskQueueName, WorkerIdentity,
        WorkerTaskClass, WorkerTaskOrigin, WorkflowId, WorkflowType,
    };

    use crate::{
        errors::EdgeError,
        grpc::runtime_adapter::RuntimeAdapter,
        interceptors::{Action, EdgeContext, EdgeInterceptors, PolicyAuthenticator},
        long_poll::LongPollGate,
        namespace_cache::{InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace},
        operator_service::InMemoryOperatorApi,
        poller_registry::PollerRegistry,
        routing::LocalOnlyRouter,
        translate::{
            ActivityOptions, ExecuteMultiOperationOutcome, ExecuteMultiOperationRequest,
            PollWorkflowTaskQueueRequest, Priority, QueryResultDto,
            RespondWorkflowTaskCompletedRequest, SignalWorkflowExecutionRequest,
            UpdateActivityOptionsRequest, UpdateWaitPolicyDto, UpdateWorkflowExecutionRequest,
        },
    };
    use prost::Message as _;
    use tokeira_auth::{AuthError, ClaimMapper, Claims, DefaultAuthorizer, WorkerScope};

    #[tokio::test(start_paused = true)]
    async fn worker_pacing_observes_only_delayed_polls() {
        let limiter = super::TaskQueueRateLimiter::default();
        let namespace = NamespaceId::new();
        let queue = TaskQueueName("q".into());
        let wait = std::time::Duration::from_secs(2);
        assert!(
            limiter
                .acquire(namespace, queue.clone(), 1.0, wait, async {
                    panic!("unlimited first poll recorded a delay")
                })
                .await
        );
        for (rate, admitted) in [(1.0, true), (0.0, false)] {
            let mut observed = false;
            let before = tokio::time::Instant::now();
            let result = limiter
                .acquire(namespace, queue.clone(), rate, wait, async {
                    observed = true;
                })
                .await;
            assert!(observed);
            assert_eq!(result, admitted);
            assert_eq!(before.elapsed(), if admitted { wait / 2 } else { wait });
        }
    }

    #[test]
    fn api_queue_rate_limit_suppresses_worker_rate_source() {
        let mut config = TaskQueueConfigEntry {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName("activity-queue".to_owned()),
            kind: TaskQueueConfigKind::Activity,
            queue_rate_limit: Some(4.0),
            queue_rate_limit_metadata: None,
            fairness_key_rate_limit_default: None,
            fairness_key_rate_limit_metadata: None,
            fairness_weight_overrides: BTreeMap::new(),
        };

        assert_eq!(
            worker_rate_limit_when_api_unset(Some(2.0), Some(&config)),
            None
        );
        config.queue_rate_limit = None;
        assert_eq!(
            worker_rate_limit_when_api_unset(Some(2.0), Some(&config)),
            Some(2.0)
        );
        assert_eq!(worker_rate_limit_when_api_unset(Some(2.0), None), Some(2.0));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        fn batch_build_id_resolution_matches_retained_point_model(
            raw_points in prop::collection::vec(
                (
                    "[a-z]{0,6}",
                    1i64..10_000,
                    any::<bool>(),
                    prop::option::of(-10i64..=10),
                ),
                0..20,
            ),
            requested_build_id in "[a-z]{0,6}",
            _current_state_build_id in "[a-z]{0,6}",
        ) {
            // Feature: api-conformance-client-misc, Property 10: batch build-ID resolution
            let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(100);
            let points: Vec<tokeira_kernel::state::AutoResetPoint> = raw_points
                .iter()
                .enumerate()
                .map(
                    |(index, (build_id, event_id, resettable, expiry_offset))| {
                        tokeira_kernel::state::AutoResetPoint {
                            binary_checksum: format!("checksum-{index}"),
                            build_id: build_id.clone(),
                            run_id: RunId::new(),
                            first_workflow_task_completed_id: *event_id,
                            create_time: OffsetDateTime::UNIX_EPOCH,
                            expire_time: expiry_offset
                                .map(|offset| now + Duration::seconds(offset)),
                            resettable: *resettable,
                        }
                    },
                )
                .collect();

            let expected = match points
                .iter()
                .find(|point| point.build_id == requested_build_id)
            {
                None => Err(format!("Can't find reset point for {requested_build_id}")),
                Some(point) if !point.resettable => {
                    Err(format!("Reset point for {requested_build_id} is not resettable"))
                }
                Some(point) if point.expire_time.is_some_and(|expiry| expiry < now) => {
                    Err(format!("Reset point for {requested_build_id} is expired"))
                }
                Some(point) => Ok(point.first_workflow_task_completed_id),
            };
            let actual = resolve_build_id_reset_point(
                &points,
                &requested_build_id,
                now,
            )
            .map_err(|error| match error {
                EdgeError::BadRequest(message) => message,
                other => format!("unexpected error: {other}"),
            });

            prop_assert_eq!(actual, expected);
        }
    }

    #[test]
    fn batch_build_id_resolution_covers_absent_unresettable_expired_and_valid_points() {
        let now = OffsetDateTime::UNIX_EPOCH + Duration::seconds(100);
        let point = |build_id: &str,
                     event_id: i64,
                     resettable: bool,
                     expire_time: Option<OffsetDateTime>| {
            tokeira_kernel::state::AutoResetPoint {
                binary_checksum: format!("checksum-{build_id}"),
                build_id: build_id.to_owned(),
                run_id: RunId::new(),
                first_workflow_task_completed_id: event_id,
                create_time: OffsetDateTime::UNIX_EPOCH,
                expire_time,
                resettable,
            }
        };
        let points = vec![
            point("unresettable", 11, false, None),
            point("expired", 22, true, Some(now - Duration::NANOSECOND)),
            point("valid", 33, true, Some(now)),
        ];
        let resolve = |build_id| {
            resolve_build_id_reset_point(&points, build_id, now).map_err(|error| match error {
                EdgeError::BadRequest(message) => message,
                other => format!("unexpected error: {other}"),
            })
        };

        assert_eq!(
            resolve("absent"),
            Err("Can't find reset point for absent".to_owned())
        );
        assert_eq!(
            resolve("unresettable"),
            Err("Reset point for unresettable is not resettable".to_owned())
        );
        assert_eq!(
            resolve("expired"),
            Err("Reset point for expired is expired".to_owned())
        );
        assert_eq!(resolve("valid"), Ok(33));
    }

    #[test]
    fn cross_namespace_targets_skip_local_and_deduplicate_by_api() {
        let target_namespace_id = NamespaceId::new();
        let external_signal = WorkflowCommand::SignalExternalWorkflowExecution {
            child_workflow_only: false,
            target_namespace_id,
            target_namespace: Some("target".into()),
            target_workflow_id: WorkflowId("external".into()),
            target_run_id: None,
            signal_name: "signal".into(),
            input: Payloads::default(),
            header: None,
            control: String::new(),
        };
        let child = WorkflowCommand::StartChildWorkflow {
            inherit_build_id: false,
            versioning_override: None,
            child_workflow_id: WorkflowId("child".into()),
            namespace_id: target_namespace_id,
            namespace: Some("target".into()),
            workflow_type: WorkflowType("child-type".into()),
            task_queue: TaskQueueName("queue".into()),
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: ParentClosePolicy::Terminate,
            reuse_policy: Default::default(),
            priority: None,
        };
        let local_cancel = WorkflowCommand::RequestCancelExternalWorkflowExecution {
            reason: String::new(),
            child_workflow_only: false,
            target_namespace_id: NamespaceId::new(),
            target_namespace: Some("source".into()),
            target_workflow_id: WorkflowId("local".into()),
            target_run_id: None,
            control: String::new(),
        };

        let targets = distinct_command_targets(
            "source",
            [
                external_signal.clone(),
                external_signal,
                child,
                local_cancel,
            ]
            .iter()
            .filter_map(command_target),
        );

        assert_eq!(
            targets,
            vec![
                ("target".into(), Action::SignalWorkflowExecution),
                ("target".into(), Action::StartWorkflowExecution),
            ]
        );
    }

    #[test]
    fn namespace_state_update_matches_v1_31_0_rules() {
        use super::validate_namespace_state_update;
        use crate::{namespace_cache::NamespaceState, translate::NamespaceStateUpdate};

        let states = [
            (NamespaceState::Registered, NamespaceStateUpdate::Registered),
            (NamespaceState::Deprecated, NamespaceStateUpdate::Deprecated),
            (NamespaceState::Deleted, NamespaceStateUpdate::Deleted),
        ];
        // The moves v1.32.0 allows; every other change of state is refused
        // (`service/frontend/namespace_handler.go:1168-1203 @ v1.32.0`).
        let allowed = [
            (NamespaceState::Registered, NamespaceState::Deprecated),
            (NamespaceState::Registered, NamespaceState::Deleted),
            (NamespaceState::Deprecated, NamespaceState::Deleted),
        ];
        for (current, _) in states {
            // Unspecified is no change, whatever the current state.
            assert!(matches!(
                validate_namespace_state_update(current, NamespaceStateUpdate::Unspecified),
                Ok(None)
            ));
            for (target, requested) in states {
                let outcome = validate_namespace_state_update(current, requested);
                if current == target {
                    assert!(matches!(outcome, Ok(None)), "{current:?} unchanged");
                } else if allowed.contains(&(current, target)) {
                    assert!(
                        matches!(outcome, Ok(Some(stored)) if stored == target),
                        "{current:?} to {target:?}"
                    );
                } else {
                    assert!(
                        matches!(
                            &outcome,
                            Err(EdgeError::BadRequest(message))
                                if message == "Invalid namespace state update."
                        ),
                        "{current:?} to {target:?}: {outcome:?}"
                    );
                }
            }
        }
    }

    proptest! {
        /// A non-empty request namespace is accepted exactly when its identity equals
        /// the task token's; rejection is a pure admission decision.
        // Feature: api-conformance-namespace-full, Property 5: task-token namespace mismatch is side-effect free
        #[test]
        fn task_token_namespace_guard_matches_identity(
            request_namespace in "[a-z][a-z0-9-]{0,20}",
            token_namespace in "[a-z][a-z0-9-]{0,20}",
        ) {
            let request_record = ResolvedNamespace::active(&request_namespace);
            let token_record = if request_namespace == token_namespace { request_record.clone() } else { ResolvedNamespace::active(&token_namespace) };
            let token_namespace_id = token_record.namespace_id;
            let result = super::validate_authoritative_task_namespace(
                Some(request_record.namespace_id),
                token_namespace_id,
            );
            prop_assert_eq!(
                result.is_ok(),
                request_record.namespace_id == token_namespace_id
            );
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: scoped-worker-authorization, Property 7: Exact-token origin binding
        #[test]
        fn property_exact_token_origin_binding(
            token in prop::collection::vec(any::<u8>(), 1..64),
            byte_index in any::<usize>(),
            coordinate in 0u8..5,
        ) {
            let scope = WorkerScope::try_new(
                "payments".to_owned(),
                vec!["payments-worker".to_owned()],
                "payments".to_owned(),
                "build-a".to_owned(),
            )
            .expect("scope");
            let context = scoped_edge_context(scope);
            let expected_namespace_id = payments_namespace().namespace_id;
            let origin = WorkerTaskOrigin {
                namespace_id: expected_namespace_id,
                normal_task_queue: TaskQueueName("payments-worker".to_owned()),
                task_class: WorkerTaskClass::Activity,
                deployment: DeploymentId("payments".to_owned()),
                build_id: BuildId("build-a".to_owned()),
            };

            prop_assert!(scoped_worker_allows_task_origin(
                &context,
                Action::PollActivityTaskQueue,
                &origin,
            ));

            let mut changed_token = token.clone();
            let changed_index = byte_index % changed_token.len();
            changed_token[changed_index] ^= 1;
            prop_assert_ne!(
                tokeira_storage::worker_task_token_digest(&token),
                tokeira_storage::worker_task_token_digest(&changed_token),
            );

            let mut changed_origin = origin.clone();
            match coordinate {
                0 => changed_origin.namespace_id = NamespaceId(uuid::Uuid::nil()),
                1 => {
                    changed_origin.normal_task_queue =
                        TaskQueueName("other-worker".to_owned());
                }
                2 => changed_origin.task_class = WorkerTaskClass::Workflow,
                3 => changed_origin.deployment = DeploymentId("other".to_owned()),
                _ => changed_origin.build_id = BuildId("other".to_owned()),
            }
            let admitted = changed_origin.namespace_id == expected_namespace_id
                && scoped_worker_allows_task_origin(
                    &context,
                    Action::PollActivityTaskQueue,
                    &changed_origin,
                );
            prop_assert!(!admitted);
        }

        // Feature: scoped-worker-authorization, Property 10: Workflow-completion return filtering
        #[test]
        fn property_workflow_completion_return_filtering(
            cross_namespace in any::<bool>(),
            in_scope in any::<bool>(),
            workflow_task in any::<bool>(),
        ) {
            let scope = WorkerScope::try_new(
                "payments".to_owned(),
                vec!["payments-worker".to_owned()],
                "payments".to_owned(),
                "build-a".to_owned(),
            )
            .expect("scope");
            let context = scoped_edge_context(scope);
            let targets = if cross_namespace {
                vec![("other".to_owned(), Action::StartWorkflowExecution)]
            } else {
                Vec::new()
            };
            prop_assert_eq!(
                scoped_worker_allows_completion_targets(&context, &targets),
                !cross_namespace,
            );

            let (task_class, action) = if workflow_task {
                (WorkerTaskClass::Workflow, Action::PollWorkflowTaskQueue)
            } else {
                (WorkerTaskClass::Activity, Action::PollActivityTaskQueue)
            };
            let origin = WorkerTaskOrigin {
                namespace_id: payments_namespace().namespace_id,
                normal_task_queue: TaskQueueName(if in_scope {
                    "payments-worker".to_owned()
                } else {
                    "other-worker".to_owned()
                }),
                task_class,
                deployment: DeploymentId("payments".to_owned()),
                build_id: BuildId("build-a".to_owned()),
            };
            prop_assert_eq!(
                scoped_worker_allows_task_origin(&context, action, &origin),
                in_scope,
            );

            let ordinary = test_edge_context();
            prop_assert!(scoped_worker_allows_completion_targets(
                &ordinary,
                &targets,
            ));
            prop_assert!(scoped_worker_allows_task_origin(
                &ordinary,
                action,
                &origin,
            ));
        }
    }

    fn test_edge_context() -> EdgeContext {
        EdgeContext {
            request_id: crate::request_id::RequestId::new("edge-request"),
            claims: None,
            auth_principal: None,
            namespace: Some(ResolvedNamespace::default()),
            received_at: time::OffsetDateTime::UNIX_EPOCH,
            is_long_poll: false,
        }
    }

    fn payments_namespace() -> ResolvedNamespace {
        static NAMESPACE: std::sync::OnceLock<ResolvedNamespace> = std::sync::OnceLock::new();
        NAMESPACE
            .get_or_init(|| ResolvedNamespace::active("payments"))
            .clone()
    }

    fn scoped_edge_context(scope: WorkerScope) -> EdgeContext {
        EdgeContext {
            request_id: crate::request_id::RequestId::new("scoped-edge-request"),
            claims: Some(Claims {
                subject: "worker-subject".to_owned(),
                worker_scope: Some(scope),
                ..Claims::default()
            }),
            auth_principal: None,
            namespace: Some(payments_namespace()),
            received_at: time::OffsetDateTime::UNIX_EPOCH,
            is_long_poll: false,
        }
    }

    #[derive(Default)]
    struct NoopResolver;

    struct StaticScopedMapper;

    #[async_trait]
    impl ClaimMapper for StaticScopedMapper {
        async fn get_claims(&self, _token: &str, _extra: &str) -> Result<Claims, AuthError> {
            Ok(Claims {
                subject: "worker-subject".to_owned(),
                auth_type: "fixture".to_owned(),
                worker_scope: Some(payments_worker_scope()),
                ..Claims::default()
            })
        }
    }

    struct UnavailableProvenanceStore;

    struct RefuseNewProvenanceStore(Arc<dyn WorkerTaskProvenanceStore>);

    #[async_trait]
    impl WorkerTaskProvenanceStore for RefuseNewProvenanceStore {
        async fn put(
            &self,
            _record: WorkerTaskProvenance,
        ) -> Result<ProvenancePut, WorkerTaskProvenanceError> {
            Err(WorkerTaskProvenanceError::Unavailable {
                message: "fixture unavailable".into(),
            })
        }

        async fn get(
            &self,
            token_digest: [u8; 32],
        ) -> Result<Option<WorkerTaskProvenance>, WorkerTaskProvenanceError> {
            self.0.get(token_digest).await
        }

        async fn delete(&self, token_digest: [u8; 32]) -> Result<(), WorkerTaskProvenanceError> {
            self.0.delete(token_digest).await
        }

        async fn delete_expired(
            &self,
            now: OffsetDateTime,
            limit: usize,
        ) -> Result<usize, WorkerTaskProvenanceError> {
            self.0.delete_expired(now, limit).await
        }
    }

    struct RefuseFirstProvenanceStore(
        Arc<dyn WorkerTaskProvenanceStore>,
        std::sync::atomic::AtomicBool,
    );

    #[async_trait]
    impl WorkerTaskProvenanceStore for RefuseFirstProvenanceStore {
        async fn put(
            &self,
            record: WorkerTaskProvenance,
        ) -> Result<ProvenancePut, WorkerTaskProvenanceError> {
            if self.1.swap(false, std::sync::atomic::Ordering::SeqCst) {
                Err(WorkerTaskProvenanceError::Unavailable {
                    message: "fixture unavailable".into(),
                })
            } else {
                self.0.put(record).await
            }
        }

        async fn get(
            &self,
            token_digest: [u8; 32],
        ) -> Result<Option<WorkerTaskProvenance>, WorkerTaskProvenanceError> {
            self.0.get(token_digest).await
        }

        async fn delete(&self, token_digest: [u8; 32]) -> Result<(), WorkerTaskProvenanceError> {
            self.0.delete(token_digest).await
        }

        async fn delete_expired(
            &self,
            now: OffsetDateTime,
            limit: usize,
        ) -> Result<usize, WorkerTaskProvenanceError> {
            self.0.delete_expired(now, limit).await
        }
    }

    #[async_trait]
    impl WorkerTaskProvenanceStore for UnavailableProvenanceStore {
        async fn put(
            &self,
            _record: WorkerTaskProvenance,
        ) -> Result<ProvenancePut, WorkerTaskProvenanceError> {
            Err(WorkerTaskProvenanceError::Unavailable {
                message: "fixture unavailable".to_owned(),
            })
        }

        async fn get(
            &self,
            _token_digest: [u8; 32],
        ) -> Result<Option<WorkerTaskProvenance>, WorkerTaskProvenanceError> {
            Err(WorkerTaskProvenanceError::Unavailable {
                message: "fixture unavailable".to_owned(),
            })
        }

        async fn delete(&self, _token_digest: [u8; 32]) -> Result<(), WorkerTaskProvenanceError> {
            Err(WorkerTaskProvenanceError::Unavailable {
                message: "fixture unavailable".to_owned(),
            })
        }

        async fn delete_expired(
            &self,
            _now: OffsetDateTime,
            _limit: usize,
        ) -> Result<usize, WorkerTaskProvenanceError> {
            Err(WorkerTaskProvenanceError::Unavailable {
                message: "fixture unavailable".to_owned(),
            })
        }
    }

    #[async_trait]
    impl ExecutionResolver for NoopResolver {
        async fn current_run_key(
            &self,
            _namespace: &str,
            _workflow_id: &str,
        ) -> Result<Option<RunKey>> {
            Ok(None)
        }

        async fn describe_execution(
            &self,
            _namespace: &str,
            _workflow_id: &str,
            _run_id: Option<RunId>,
        ) -> Result<Option<crate::WorkflowExecutionDescription>> {
            Ok(None)
        }
    }

    pub(super) async fn update_test_service() -> Result<(
        WorkflowService,
        Arc<TokeiraRuntime<InMemoryStore>>,
        NamespaceId,
        WorkflowId,
        RunId,
    )> {
        update_test_service_with_nexus(Default::default()).await
    }

    pub(super) async fn update_test_service_with_nexus(
        registry: tokeira_runtime::NexusEndpointRegistry,
    ) -> Result<(
        WorkflowService,
        Arc<TokeiraRuntime<InMemoryStore>>,
        NamespaceId,
        WorkflowId,
        RunId,
    )> {
        routed_update_test_service(registry, Arc::new(LocalOnlyRouter)).await
    }

    async fn routed_update_test_service(
        registry: tokeira_runtime::NexusEndpointRegistry,
        router: Arc<dyn crate::routing::EdgeRouter>,
    ) -> Result<(
        WorkflowService,
        Arc<TokeiraRuntime<InMemoryStore>>,
        NamespaceId,
        WorkflowId,
        RunId,
    )> {
        let store = Arc::new(InMemoryStore::default());
        let runtime = Arc::new(TokeiraRuntime::new_with_nexus(
            store.clone(),
            2,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            Default::default(),
            Default::default(),
            registry.clone(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            Default::default(),
        ));
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await?;
        cache.insert(payments_namespace()).await?;
        let mut service = WorkflowService::new(
            Arc::new(RuntimeAdapter::new(runtime.clone())),
            Arc::new(NoopResolver),
            Arc::new(EmptyVisibilityApi),
            store,
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache.clone(),
            Arc::new(crate::interceptors::EdgeInterceptors::permissive(cache)),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            InMemoryBroker::default(),
            LongPollGate::new(None),
            router,
        )
        .with_nexus_registry(registry);
        service.buffered_queries = runtime.buffered_queries();

        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let workflow_id = WorkflowId("update-edge-workflow".to_string());
        let run_id = RunId::new();
        let result = runtime
            .start_workflow(StartRequest {
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                initiator: None,
                run_key: RunKey::derive(namespace_id, &workflow_id, run_id),
                namespace_id,
                workflow_id: workflow_id.clone(),
                run_id,
                workflow_type: WorkflowType("workflow-type".to_string()),
                task_queue: TaskQueueName("queue-a".to_string()),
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
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                continued_execution_run_id: None,
                attempt: 1,
                first_execution_run_id: Some(run_id),
                first_run_started_at: None,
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
                request: RequestContext {
                    request_id: RequestId("start-edge-update".to_string()),
                    caller_identity: None,
                    principal: None,
                    received_at: OffsetDateTime::now_utc(),
                },
                now: OffsetDateTime::now_utc(),
                cron_schedule: None,
                reserved_poller_identity: None,
                eager_execution_accepted: false,
                inherited_versioning_info: None,
            })
            .await?;
        assert!(matches!(result, CommitResult::Applied { .. }));

        Ok((service, runtime, namespace_id, workflow_id, run_id))
    }

    // A batch sends each listed run ID, as listed, through the item's
    // frontend call, which takes any form google/uuid validates and refuses
    // the rest; only an empty ID names the current run
    // (service/worker/batcher/activities.go:255-300;
    // service/frontend/validators.go:15-28 @ v1.32.0).
    #[tokio::test]
    #[allow(deprecated)]
    async fn batch_items_read_run_ids_as_the_frontend_validates_them() -> Result<()> {
        let (service, _runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let ctx = super::BatchDispatchContext {
            namespace_id,
            namespace_name: "default".into(),
            identity: "batch".into(),
            principal: None,
            request_id: tokeira_types::RequestId("item".into()),
        };
        let upper_urn = format!("URN:UUID:{}", run_id.0.to_string().to_uppercase());
        let listed = crate::translate::batch::start_batch_request_to_edge(
            tokeira_proto::workflowservice::StartBatchOperationRequest {
                namespace: "default".into(),
                job_id: "job".into(),
                reason: "reason".into(),
                executions: [upper_urn.as_str(), " "]
                    .map(|run| tokeira_proto::common::WorkflowExecution {
                        workflow_id: workflow_id.0.clone(),
                        run_id: run.into(),
                    })
                    .into(),
                operation: Some(
                    tokeira_proto::workflowservice::start_batch_operation_request::Operation::TerminationOperation(
                        Default::default(),
                    ),
                ),
                ..Default::default()
            },
        )?
        .executions
        .expect("listed executions");
        let load = super::RunTarget::load;
        let (_, state) = service.with_batch_run(&ctx, &listed[0], load).await?;
        assert_eq!(state.run_id, run_id);
        let blank = service
            .with_batch_run(&ctx, &listed[1], load)
            .await
            .unwrap_err();
        assert!(
            matches!(&blank, EdgeError::BadRequest(message) if message == "Invalid RunId."),
            "{blank:?}"
        );
        Ok(())
    }

    // Every call that takes the key of a run says that the run is missing if it was
    // deleted after the key was found.
    #[tokio::test]
    async fn a_call_with_the_key_of_a_deleted_run_finds_no_run() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let execution = ExecutionRef {
            namespace_id,
            workflow_id,
            run_id: Some(run_id),
        };
        let found = service.repo.resolve_execution(&execution).await?;
        let key = found.expect("the service has started the run");
        let now = OffsetDateTime::now_utc();
        let request = || RequestContext::unattributed(now);
        let delete = tokeira_runtime::DeleteWorkflowRequest {
            request: request(),
            now,
            purge_inline: true,
        };
        Box::pin(runtime.delete_workflow(key, delete)).await?;

        let api = &service.runtime;
        let signal = tokeira_kernel::SignalRequest {
            signal_name: "signal".into(),
            input: Default::default(),
            header: None,
            links: Vec::new(),
            request: request(),
            now,
        };
        let terminate = tokeira_kernel::TerminateRequest {
            first_execution_run_id: None,
            reason: String::new(),
            details: None,
            identity: String::new(),
            links: Vec::new(),
            request: request(),
            now,
        };
        let cancel = tokeira_kernel::CancelRequest {
            first_execution_run_id: None,
            reason: String::new(),
            external_initiator: None,
            external_initiated_event_id: 0,
            links: Vec::new(),
            request: request(),
            now,
        };
        let pause = tokeira_kernel::PauseWorkflowRequest {
            identity: String::new(),
            reason: String::new(),
            request: request(),
            now,
        };
        let unpause = tokeira_kernel::UnpauseWorkflowRequest {
            identity: String::new(),
            reason: String::new(),
            request: request(),
            now,
        };
        let options = api.update_workflow_execution_options(
            key,
            tokeira_kernel::VersioningOverrideChange::Clear,
            tokeira_kernel::FieldChange::Unchanged,
            request(),
            None,
            tokeira_runtime::VersionReactivation::Skip,
        );
        for (call, answer) in [
            ("signal", api.signal_workflow(key, signal).await),
            ("terminate", api.terminate_workflow(key, terminate).await),
            ("cancel", api.cancel_workflow(key, cancel).await),
            ("pause", api.pause_workflow(key, pause).await),
            ("unpause", api.unpause_workflow(key, unpause).await),
            ("options", options.await),
        ] {
            let error = answer
                .err()
                .unwrap_or_else(|| panic!("{call} found the run"));
            assert!(super::is_missing_run(&error), "{call}: {error:#}");
        }
        Ok(())
    }

    // The answer names the run ID if the caller did
    // (common/persistence/execution_manager.go:474-481 @ v1.32.0).
    #[test]
    fn an_update_of_a_deleted_run_is_not_found() {
        let missing = || tokeira_runtime::KernelRejected(tokeira_kernel::Reject::MissingRun).into();
        let unnamed = super::map_update_lifecycle_error(missing(), "default", "wf", None);
        assert!(
            matches!(&unnamed, EdgeError::WorkflowNotFound { workflow_id, .. } if workflow_id == "wf"),
            "{unnamed:?}"
        );
        let run_id = RunId::new();
        let named = super::map_update_lifecycle_error(missing(), "default", "wf", Some(run_id));
        assert!(
            matches!(&named, EdgeError::NotFound(message) if *message == format!(
                "workflow execution not found for workflow ID \"wf\" and run ID \"{}\"", run_id.0
            )),
            "{named:?}"
        );
    }

    #[tokio::test]
    async fn batch_implied_pin_is_checked_per_workflow_before_merge() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let ctx = super::BatchDispatchContext {
            namespace_id,
            namespace_name: "default".into(),
            identity: "batch".into(),
            principal: None,
            request_id: tokeira_types::RequestId("item".into()),
        };
        let item = tokeira_runtime::WorkflowExecutionRef {
            workflow_id: workflow_id.0.clone(),
            run_id: Some(run_id.0.to_string()),
        };
        let apply = |merge| async {
            let checks = tokeira_runtime::BatchOptionsFaults {
                implied_pinned: Some(42),
                merge,
                ..Default::default()
            };
            service
                .update_workflow_execution_options_batch_internal(
                    &ctx,
                    &item,
                    tokeira_kernel::VersioningOverrideChange::SetImpliedPinned,
                    FieldChange::Unchanged,
                    &checks,
                )
                .await
        };
        let partial =
            "error applying update_options: versioning_override doesn't support partial updates";
        let error = tonic::Status::from(apply(Some(partial.into())).await.unwrap_err());
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            error.message(),
            "must specify a specific pinned override version because workflow with id update-edge-workflow has behavior Unspecified and is not yet pinned to any version"
        );
        let version = tokeira_kernel::WorkerDeploymentVersionRef {
            deployment_name: "d".into(),
            build_id: "b".into(),
        };
        runtime
            .update_workflow_execution_options(
                tokeira_types::ExecutionRef {
                    namespace_id,
                    workflow_id,
                    run_id: Some(run_id),
                },
                tokeira_kernel::VersioningOverrideChange::Set(
                    tokeira_kernel::VersioningOverride::Pinned {
                        version: version.clone(),
                    },
                ),
                FieldChange::Unchanged,
                RequestContext::unattributed(OffsetDateTime::now_utc()),
                None,
                tokeira_runtime::VersionReactivation::Unchecked,
            )
            .await?;
        let error = tonic::Status::from(apply(Some(partial.into())).await.unwrap_err());
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), partial);
        apply(None).await?;
        let load = super::RunTarget::load;
        let (_, state) = service.with_batch_run(&ctx, &item, load).await?;
        assert_eq!(
            state.versioning_override(),
            Some(&tokeira_kernel::VersioningOverride::PinnedUnrecognised {
                version,
                behavior: 42
            })
        );
        Ok(())
    }

    #[test]
    fn completion_version_refusals_have_the_history_status_and_text() {
        for (error, code, text) in [
            (
                tokeira_runtime::WorkflowTaskPageError::MissingDeployment,
                tonic::Code::InvalidArgument,
                "versioning behavior cannot be specified without deployment options being set with versioned mode",
            ),
            (
                tokeira_runtime::WorkflowTaskPageError::WrongBuild {
                    expected: "old".into(),
                    actual: "new".into(),
                },
                tonic::Code::NotFound,
                "this workflow task was dispatched to Build ID old, not new",
            ),
            (
                tokeira_runtime::WorkflowTaskPageError::VersioningRequired,
                tonic::Code::InvalidArgument,
                "Workflow using versioning must continue to use versioning.",
            ),
        ] {
            let status = tonic::Status::from(EdgeError::from(anyhow::Error::new(error)));
            assert_eq!(status.code(), code);
            assert_eq!(status.message(), text);
        }
    }

    #[tokio::test]
    #[allow(deprecated)] // Target namespaces are deprecated on the wire.
    async fn nul_command_target_leaves_history_unchanged_and_bad_timer_delivers_a_retry()
    -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .unwrap();
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        let before = service.repo.read_history_to_end(task.run_key, 0).await?;
        let reply = |kind: CommandType, attributes| {
            tonic::Request::new(workflowservice::RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_token: token.clone(),
                commands: vec![wire_command::Command {
                    command_type: kind as i32,
                    attributes: Some(attributes),
                    ..Default::default()
                }],
                ..Default::default()
            })
        };
        for target in ["missing", "missing\0"] {
            for (kind, attrs) in [
                (
                    CommandType::StartChildWorkflowExecution,
                    Attributes::StartChildWorkflowExecutionCommandAttributes(
                        wire_command::StartChildWorkflowExecutionCommandAttributes {
                            namespace: target.into(),
                            ..Default::default()
                        },
                    ),
                ),
                (
                    CommandType::SignalExternalWorkflowExecution,
                    Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                        wire_command::SignalExternalWorkflowExecutionCommandAttributes {
                            namespace: target.into(),
                            execution: Some(tokeira_proto::common::WorkflowExecution {
                                workflow_id: "id".into(),
                                run_id: "run\0".into(),
                            }),
                            ..Default::default()
                        },
                    ),
                ),
                (
                    CommandType::RequestCancelExternalWorkflowExecution,
                    Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                        wire_command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                            namespace: target.into(),
                            workflow_id: "id".into(),
                            run_id: "run\0".into(),
                            ..Default::default()
                        },
                    ),
                ),
            ] {
                let mut request = reply(kind, attrs.clone());
                let mut stale = task.token.clone();
                stale.attempt += 1;
                request.get_mut().task_token = crate::task_token::encode(stale, namespace_id)?;
                request.get_mut().versioning_behavior =
                    tokeira_proto::enums::VersioningBehavior::Pinned as i32;
                let status = grpc
                    .respond_workflow_task_completed(request)
                    .await
                    .unwrap_err();
                assert_eq!(status.code(), tonic::Code::NotFound);
                assert_eq!(status.message(), "Workflow task not found.");

                let mut request = reply(kind, attrs.clone());
                request.get_mut().versioning_behavior =
                    tokeira_proto::enums::VersioningBehavior::Pinned as i32;
                let status = grpc
                    .respond_workflow_task_completed(request)
                    .await
                    .unwrap_err();
                assert_eq!(status.code(), tonic::Code::InvalidArgument);
                assert!(
                    status
                        .message()
                        .starts_with("versioning behavior cannot be specified"),
                    "{status}"
                );

                let status = grpc
                    .respond_workflow_task_completed(reply(kind, attrs))
                    .await
                    .unwrap_err();
                assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
                assert_eq!(
                    status.message(),
                    format!("Namespace {target} is not found.")
                );
                assert_eq!(
                    service.repo.read_history_to_end(task.run_key, 0).await?,
                    before
                );
            }
        }
        let timer =
            Attributes::StartTimerCommandAttributes(wire_command::StartTimerCommandAttributes {
                timer_id: "timer\0".into(),
                ..Default::default()
            });
        let status = grpc
            .respond_workflow_task_completed(reply(CommandType::StartTimer, timer))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(
            status
                .message()
                .contains("TimerId must not contain the NUL character"),
            "{status}"
        );
        let retry = grpc
            .poll_workflow_task_queue(wire_poll())
            .await?
            .into_inner();
        assert_eq!(retry.attempt, 2);
        assert!(!retry.task_token.is_empty());
        assert_ne!(retry.task_token, token);
        assert!(retry.history.unwrap().events.iter().any(|event| matches!(
            &event.attributes, Some(WireEvent::WorkflowTaskFailedEventAttributes(failure))
                if failure.cause == WireFailureCause::BadStartTimerAttributes as i32
        )));
        Ok(())
    }

    #[tokio::test]
    #[allow(deprecated)] // Target namespaces are deprecated on the wire.
    async fn earlier_command_failure_precedes_a_missing_target() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .unwrap();
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        let before = service.repo.read_history_to_end(task.run_key, 0).await?;
        let activity = wire_command::Command {
            command_type: CommandType::ScheduleActivityTask as i32,
            attributes: Some(Attributes::ScheduleActivityTaskCommandAttributes(
                wire_command::ScheduleActivityTaskCommandAttributes::default(),
            )),
            ..Default::default()
        };
        let child = wire_command::Command {
            command_type: CommandType::StartChildWorkflowExecution as i32,
            attributes: Some(Attributes::StartChildWorkflowExecutionCommandAttributes(
                wire_command::StartChildWorkflowExecutionCommandAttributes {
                    namespace: "missing".into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let reply = |commands| {
            tonic::Request::new(workflowservice::RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_token: token.clone(),
                commands,
                ..Default::default()
            })
        };

        let mut versioned = reply(vec![child.clone()]);
        versioned.get_mut().deployment_options = Some(
            tokeira_proto::public::temporal::api::deployment::v1::WorkerDeploymentOptions {
                deployment_name: "deployment".into(),
                worker_versioning_mode: tokeira_proto::enums::WorkerVersioningMode::Versioned
                    as i32,
                ..Default::default()
            },
        );
        let status = grpc
            .respond_workflow_task_completed(versioned)
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(
            service.repo.read_history_to_end(task.run_key, 0).await?,
            before
        );

        let status = grpc
            .respond_workflow_task_completed(reply(vec![child.clone(), activity.clone()]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
        assert_eq!(status.message(), "Namespace missing is not found.");
        assert_eq!(
            service.repo.read_history_to_end(task.run_key, 0).await?,
            before
        );

        let status = grpc
            .respond_workflow_task_completed(reply(vec![activity, child]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert!(
            status.message().contains("taskQueue is not set"),
            "{status}"
        );
        let after = service.repo.read_history_to_end(task.run_key, 0).await?;
        assert!(after[before.len()..].iter().any(|event| matches!(
            event.kind,
            tokeira_kernel::HistoryEventKind::WorkflowTaskFailed {
                failure_cause:
                    tokeira_kernel::WorkflowTaskFailedCause::BadScheduleActivityAttributes,
                ..
            }
        )));
        Ok(())
    }

    async fn poll_default_task(
        runtime: &TokeiraRuntime<InMemoryStore>,
        namespace_id: NamespaceId,
    ) -> Result<tokeira_runtime::StartedWorkflowTask> {
        Ok(runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("a workflow task"))
    }

    fn wire_reply(
        token: &[u8],
        commands: Vec<wire_command::Command>,
    ) -> tonic::Request<workflowservice::RespondWorkflowTaskCompletedRequest> {
        tonic::Request::new(workflowservice::RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token: token.to_vec(),
            commands,
            ..Default::default()
        })
    }

    fn wire_poll() -> tonic::Request<workflowservice::PollWorkflowTaskQueueRequest> {
        let mut poll = tonic::Request::new(workflowservice::PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(TaskQueue {
                name: "queue-a".into(),
                ..Default::default()
            }),
            identity: "worker".into(),
            ..Default::default()
        });
        poll.set_timeout(std::time::Duration::from_secs(60));
        poll
    }

    #[allow(deprecated)] // Target namespaces are deprecated on the wire.
    fn wire_child(namespace: &str) -> wire_command::Command {
        wire_command::Command {
            command_type: CommandType::StartChildWorkflowExecution as i32,
            attributes: Some(Attributes::StartChildWorkflowExecutionCommandAttributes(
                wire_command::StartChildWorkflowExecutionCommandAttributes {
                    namespace: namespace.into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    fn wire_timer() -> wire_command::Command {
        wire_command::Command {
            command_type: CommandType::StartTimer as i32,
            attributes: Some(Attributes::StartTimerCommandAttributes(
                wire_command::StartTimerCommandAttributes {
                    timer_id: "timer".into(),
                    start_to_fire_timeout: Some(prost_types::Duration {
                        seconds: 1,
                        nanos: 0,
                    }),
                },
            )),
            ..Default::default()
        }
    }

    fn wire_complete() -> wire_command::Command {
        wire_command::Command {
            command_type: CommandType::CompleteWorkflowExecution as i32,
            attributes: Some(Attributes::CompleteWorkflowExecutionCommandAttributes(
                wire_command::CompleteWorkflowExecutionCommandAttributes::default(),
            )),
            ..Default::default()
        }
    }

    // v1.32.0 answers the request's own checks, then, once the task matches,
    // the command order, then each command's target in order; none of these
    // refusals persists anything. A deleted entry still resolves and an
    // alias with the source ID passes the namespace check
    // (service/frontend/workflow_handler.go:1219-1231,
    // service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:168-175,
    // common/namespace/nsregistry/registry.go:558-570 and
    // service/history/api/command_attr_validator.go:592-599 @ v1.32.0).
    #[tokio::test]
    #[allow(deprecated)] // Target namespaces are deprecated on the wire.
    async fn request_and_command_order_checks_precede_every_target() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        let before = service.repo.read_history_to_end(task.run_key, 0).await?;
        let unchanged = || async {
            assert_eq!(
                service
                    .repo
                    .read_history_to_end(task.run_key, 0)
                    .await
                    .expect("history"),
                before
            );
        };

        // A NUL checksum is Tokeira's check, so the deployment options answer.
        let versioned = |binary_checksum: &str| {
            let mut request = wire_reply(&token, vec![wire_child("missing")]);
            request.get_mut().binary_checksum = binary_checksum.into();
            request.get_mut().deployment_options = Some(
                tokeira_proto::public::temporal::api::deployment::v1::WorkerDeploymentOptions {
                    build_id: "build".into(),
                    worker_versioning_mode: tokeira_proto::enums::WorkerVersioningMode::Versioned
                        as i32,
                    ..Default::default()
                },
            );
            request
        };
        let options = grpc
            .respond_workflow_task_completed(versioned(""))
            .await
            .unwrap_err();
        assert_eq!(options.code(), tonic::Code::InvalidArgument, "{options}");
        let status = grpc
            .respond_workflow_task_completed(versioned("a\0"))
            .await
            .unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (options.code(), options.message())
        );
        let mut checksum = wire_reply(&token, vec![wire_child("missing")]);
        checksum.get_mut().binary_checksum = "a\0".into();
        let status = grpc
            .respond_workflow_task_completed(checksum)
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert!(status.message().contains("NUL"), "{status}");
        unchanged().await;

        let status = grpc
            .respond_workflow_task_completed(wire_reply(
                &token,
                vec![wire_child("missing"), wire_complete(), wire_timer()],
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(
            status.message(),
            "invalid command sequence: [COMMAND_TYPE_START_CHILD_WORKFLOW_EXECUTION, \
             COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, COMMAND_TYPE_START_TIMER], command \
             COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION must be the last command."
        );
        unchanged().await;

        // History stops at the refused command, so a leftover message after
        // it is never read, even when it cannot be decoded.
        let mut leftover = wire_reply(&token, vec![wire_timer(), wire_child("missing")]);
        leftover.get_mut().messages = vec![
            tokeira_proto::public::temporal::api::protocol::v1::Message {
                id: "acceptance".into(),
                protocol_instance_id: "update".into(),
                body: Some(prost_types::Any {
                    type_url: "type.googleapis.com/temporal.api.update.v1.Acceptance".into(),
                    value: vec![0xff],
                }),
                ..Default::default()
            },
        ];
        for request in [
            wire_reply(&token, vec![wire_timer(), wire_child("missing")]),
            leftover,
        ] {
            let status = grpc
                .respond_workflow_task_completed(request)
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
            assert_eq!(status.message(), "Namespace missing is not found.");
            unchanged().await;
        }

        service
            .namespaces
            .insert(ResolvedNamespace {
                namespace_id,
                state: crate::namespace_cache::NamespaceState::Deleted,
                ..ResolvedNamespace::active("gone")
            })
            .await?;
        let mut child = wire_child("gone");
        if let Some(Attributes::StartChildWorkflowExecutionCommandAttributes(attributes)) =
            &mut child.attributes
        {
            attributes.workflow_id = "child".into();
            attributes.workflow_type = Some(
                tokeira_proto::public::temporal::api::common::v1::WorkflowType {
                    name: "child-type".into(),
                },
            );
            attributes.task_queue = Some(TaskQueue {
                name: "child-queue".into(),
                ..Default::default()
            });
        }
        grpc.respond_workflow_task_completed(wire_reply(&token, vec![wire_timer(), child]))
            .await?;
        let history = service.repo.read_history_to_end(task.run_key, 0).await?;
        assert!(
            history.iter().any(|event| matches!(
                &event.kind,
                tokeira_kernel::HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 {
                    namespace: Some(namespace),
                    ..
                } if namespace == "gone"
            )),
            "{history:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn a_deleted_target_with_a_different_id_reaches_the_namespace_check() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        service
            .namespaces
            .insert(ResolvedNamespace {
                state: crate::namespace_cache::NamespaceState::Deleted,
                ..ResolvedNamespace::active("gone")
            })
            .await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service);
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token, namespace_id)?;
        let status = grpc
            .respond_workflow_task_completed(wire_reply(&token, vec![wire_child("gone")]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            "BadStartChildExecutionAttributes: cross namespace commands are not allowed"
        );
        Ok(())
    }

    // The Rust API takes the same order check and stops at the same missing
    // target as the wire path.
    #[tokio::test]
    async fn rust_api_completion_checks_order_and_stops_at_a_missing_target() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        let before = service.repo.read_history_to_end(task.run_key, 0).await?;
        let timer = WorkflowCommand::StartTimer {
            timer_id: "timer".to_owned(),
            fire_at: OffsetDateTime::now_utc() + Duration::seconds(60),
        };
        let complete = WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        };
        let child = WorkflowCommand::StartChildWorkflow {
            inherit_build_id: false,
            child_workflow_id: WorkflowId("child".to_owned()),
            namespace_id: ResolvedNamespace::active("missing").namespace_id,
            namespace: Some("missing".to_owned()),
            workflow_type: WorkflowType("child-type".to_owned()),
            task_queue: TaskQueueName("child-queue".to_owned()),
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: ParentClosePolicy::Terminate,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            priority: None,
            versioning_override: None,
        };
        let reply = |commands| RespondWorkflowTaskCompletedRequest {
            namespace: "default".to_owned(),
            ..scoped_workflow_completion(token.clone(), commands)
        };

        let error = service
            .respond_workflow_task_completed(
                &HeaderMap::new(),
                reply(vec![complete, timer.clone()]),
            )
            .await
            .expect_err("a close command must be last");
        assert!(
            matches!(&error, EdgeError::BadRequest(message) if message
                == "invalid command sequence: [COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, \
                    COMMAND_TYPE_START_TIMER], command COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION \
                    must be the last command."),
            "{error:?}"
        );

        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let metrics_guard = metrics::set_default_local_recorder(&recorder);
        let error = service
            .respond_workflow_task_completed(&HeaderMap::new(), reply(vec![timer, child]))
            .await
            .expect_err("a missing target refuses the completion");
        drop(metrics_guard);
        assert!(
            matches!(&error, EdgeError::NamespaceNotFound(name) if name == "missing"),
            "{error:?}"
        );
        // It commits nothing, so it counts as a refused token or page does.
        let outcomes: Vec<_> = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, ..)| {
                key.key().name() == tokeira_runtime::metrics::WORKFLOW_TASK_COMPLETED_TOTAL
            })
            .map(|(key, .., value)| {
                let outcome = key
                    .key()
                    .labels()
                    .find(|label| label.key() == "outcome")
                    .map(|label| label.value().to_owned());
                (outcome, value)
            })
            .collect();
        assert_eq!(
            outcomes,
            vec![(
                Some("rejected".to_owned()),
                metrics_util::debugging::DebugValue::Counter(1)
            )]
        );
        assert_eq!(
            service.repo.read_history_to_end(task.run_key, 0).await?,
            before
        );
        Ok(())
    }

    // v1.32.0 loads the run before the task and answers a missing run with
    // NotFound (service/history/api/respondworkflowtaskcompleted/api.go:132-150,
    // common/persistence/execution_manager.go:474-481 @ v1.32.0).
    #[tokio::test]
    async fn a_missing_run_answers_not_found_on_both_completion_paths() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let mut missing = task.token.clone();
        missing.run_key = RunKey::new();
        let token =
            crate::task_token::encode_workflow(missing.clone(), namespace_id, "wf\"1", "run-1")?;
        let full = "workflow execution not found for workflow ID \"wf\\\"1\" and run ID \"run-1\"";

        let status = grpc
            .respond_workflow_task_completed(wire_reply(&token, vec![wire_timer()]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
        assert_eq!(status.message(), full);

        let mut page = wire_reply(&token, vec![wire_timer()]);
        page.get_mut().intermediate_page = true;
        let status = grpc
            .respond_workflow_task_completed(page)
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
        assert_eq!(status.message(), full);

        // A token from before tokens named the run keeps the words before the IDs.
        let older = crate::task_token::encode(missing, namespace_id)?;
        let status = grpc
            .respond_workflow_task_completed(wire_reply(&older, vec![wire_timer()]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
        assert_eq!(status.message(), "workflow execution not found");
        Ok(())
    }

    // An invalid command sequence, or a NUL in a field Tokeira stores, answers
    // only once v1.32.0 would have loaded the run and matched the task, and
    // stores nothing (service/history/api/respondworkflowtaskcompleted/api.go:132-219,
    // workflow_task_completed_handler.go:168-175 @ v1.32.0).
    #[tokio::test]
    #[allow(deprecated)] // The binary checksum is deprecated on the wire.
    async fn refusals_on_receipt_answer_after_the_task_matches() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        let before = service.repo.read_history_to_end(task.run_key, 0).await?;
        let bad_sequence = || vec![wire_complete(), wire_timer()];
        let sequence_error = "invalid command sequence: [COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION, \
             COMMAND_TYPE_START_TIMER], command COMMAND_TYPE_COMPLETE_WORKFLOW_EXECUTION must be \
             the last command.";
        let with_checksum = |token: &[u8]| {
            let mut request = wire_reply(token, vec![wire_timer()]);
            request.get_mut().binary_checksum = "a\u{0000}".into();
            request
        };
        let with_deployment = |token: &[u8], mode: WorkerVersioningMode| {
            let mut request = wire_reply(token, vec![wire_timer()]);
            request.get_mut().deployment_options = Some(WorkerDeploymentOptions {
                deployment_name: "dep\0".into(),
                worker_versioning_mode: mode as i32,
                ..Default::default()
            });
            request
        };

        let mut missing = task.token.clone();
        missing.run_key = RunKey::new();
        let missing = crate::task_token::encode_workflow(missing, namespace_id, "wf", "run")?;
        for request in [
            wire_reply(&missing, bad_sequence()),
            with_checksum(&missing),
        ] {
            let status = grpc
                .respond_workflow_task_completed(request)
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
            assert_eq!(
                status.message(),
                "workflow execution not found for workflow ID \"wf\" and run ID \"run\""
            );
        }

        // A retry of a task that already moved on, as a worker sends it.
        let mut stale = task.token.clone();
        stale.attempt += 1;
        let stale = crate::task_token::encode(stale, namespace_id)?;
        for request in [
            wire_reply(&stale, bad_sequence()),
            with_checksum(&stale),
            with_deployment(&stale, WorkerVersioningMode::Unversioned),
        ] {
            let status = grpc
                .respond_workflow_task_completed(request)
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
            assert_eq!(status.message(), "Workflow task not found.");
        }
        let error = service
            .respond_workflow_task_completed(
                &HeaderMap::new(),
                RespondWorkflowTaskCompletedRequest {
                    namespace: "default".to_owned(),
                    ..scoped_workflow_completion(
                        stale.clone(),
                        vec![
                            WorkflowCommand::CompleteWorkflow {
                                result: Payloads::default(),
                            },
                            WorkflowCommand::StartTimer {
                                timer_id: "timer".to_owned(),
                                fire_at: OffsetDateTime::now_utc() + Duration::seconds(60),
                            },
                        ],
                    )
                },
            )
            .await
            .expect_err("a stale token answers first");
        assert!(
            matches!(&error, EdgeError::NotFound(message) if message == "Workflow task not found."),
            "{error:?}"
        );
        assert_eq!(
            service.repo.read_history_to_end(task.run_key, 0).await?,
            before
        );

        // Once the task matches, the sequence answers before the stored text.
        let mut both = with_deployment(&token, WorkerVersioningMode::Unversioned);
        both.get_mut().commands = bad_sequence();
        both.get_mut().binary_checksum = "a\u{0000}".into();
        let status = grpc
            .respond_workflow_task_completed(both)
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(status.message(), sequence_error);
        let mut unspecified = with_deployment(&token, WorkerVersioningMode::Unspecified);
        unspecified.get_mut().binary_checksum = "a\0".into();
        for request in [
            with_deployment(&token, WorkerVersioningMode::Unversioned),
            unspecified,
        ] {
            let status = grpc
                .respond_workflow_task_completed(request)
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
            assert_eq!(
                status.message(),
                "DeploymentName must not contain the NUL character (U+0000)."
            );
        }
        let status = grpc
            .respond_workflow_task_completed(with_checksum(&token))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(
            status.message(),
            "BinaryChecksum must not contain the NUL character (U+0000)."
        );
        assert_eq!(
            service.repo.read_history_to_end(task.run_key, 0).await?,
            before
        );
        // The same task can still complete after every refusal.
        grpc.respond_workflow_task_completed(wire_reply(&token, vec![wire_timer()]))
            .await?;
        Ok(())
    }

    // History dispatches on the declared command type and reads that type's
    // attributes (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:289-345,
    // service/history/api/command_attr_validator.go:56-470,637-680 @ v1.32.0).
    #[tokio::test]
    async fn the_declared_command_type_decides() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        let before = service.repo.read_history_to_end(task.run_key, 0).await?;

        let mut unspecified = wire_timer();
        unspecified.command_type = CommandType::Unspecified as i32;
        let status = grpc
            .respond_workflow_task_completed(wire_reply(&token, vec![unspecified]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(
            status.message(),
            "unknown command type: COMMAND_TYPE_UNSPECIFIED"
        );
        assert_eq!(
            service.repo.read_history_to_end(task.run_key, 0).await?,
            before
        );

        // A timer that carries complete attributes is no close command, so
        // the sequence passes and the timer fails the task.
        let mut timer = wire_complete();
        timer.command_type = CommandType::StartTimer as i32;
        let status = grpc
            .respond_workflow_task_completed(wire_reply(&token, vec![timer, wire_timer()]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
        assert_eq!(
            status.message(),
            "BadStartTimerAttributes: StartTimerCommandAttributes is not set on StartTimerCommand."
        );
        assert!(
            service
                .repo
                .read_history_to_end(task.run_key, 0)
                .await?
                .iter()
                .any(|event| matches!(
                    &event.kind,
                    tokeira_kernel::HistoryEventKind::WorkflowTaskFailed { failure_cause, .. }
                        if *failure_cause
                            == tokeira_kernel::WorkflowTaskFailedCause::BadStartTimerAttributes
                ))
        );

        // A declared type without attributes, even beside another type's
        // target, is that type's missing attributes.
        let retry = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(retry.token.clone(), namespace_id)?;
        let mut activity = wire_child("missing");
        activity.command_type = CommandType::ScheduleActivityTask as i32;
        let bare = wire_command::Command {
            command_type: CommandType::ScheduleActivityTask as i32,
            ..Default::default()
        };
        for command in [activity, bare] {
            let status = grpc
                .respond_workflow_task_completed(wire_reply(&token, vec![command]))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
            assert_eq!(
                status.message(),
                "BadScheduleActivityAttributes: ScheduleActivityTaskCommandAttributes is not \
                 set on ScheduleActivityTaskCommand."
            );
        }

        // Through the Rust API, a continue-as-new with a bad timeout is still
        // a close command.
        let error = service
            .respond_workflow_task_completed(
                &HeaderMap::new(),
                RespondWorkflowTaskCompletedRequest {
                    namespace: "default".to_owned(),
                    ..scoped_workflow_completion(
                        token,
                        vec![
                            WorkflowCommand::InvalidDuration {
                                cause:
                                    tokeira_kernel::WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                                message: "Invalid WorkflowRunTimeout.".to_owned(),
                                workflow_type: String::new(),
                                task_queue: String::new(),
                            },
                            WorkflowCommand::StartTimer {
                                timer_id: "timer".to_owned(),
                                fire_at: OffsetDateTime::now_utc() + Duration::seconds(60),
                            },
                        ],
                    )
                },
            )
            .await
            .expect_err("a close command must be last");
        assert!(
            matches!(&error, EdgeError::BadRequest(message) if message
                == "invalid command sequence: [COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION, \
                    COMMAND_TYPE_START_TIMER], command \
                    COMMAND_TYPE_CONTINUE_AS_NEW_WORKFLOW_EXECUTION must be the last command."),
            "{error:?}"
        );
        Ok(())
    }

    // A closed run has no task to complete
    // (service/history/api/respondworkflowtaskcompleted/api.go:201-210 @ v1.32.0).
    #[tokio::test]
    async fn a_closed_run_answers_workflow_task_not_found() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        grpc.respond_workflow_task_completed(wire_reply(&token, vec![wire_complete()]))
            .await?;
        let status = grpc
            .respond_workflow_task_completed(wire_reply(&token, vec![wire_timer()]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
        assert_eq!(status.message(), "Workflow task not found.");
        Ok(())
    }

    // A heartbeat past its limit is timed out with no completed event, so
    // v1.32.0 stores only its sticky queue, which Tokeira binds to the
    // identity. Only that text is refused; a NUL checksum lets the timeout
    // answer (service/history/api/respondworkflowtaskcompleted/api.go:304-365,768-774 @ v1.32.0).
    #[tokio::test]
    #[allow(deprecated)] // The binary checksum is deprecated on the wire.
    async fn an_expired_heartbeat_refuses_only_the_sticky_text() -> Result<()> {
        for sticky in [false, true] {
            let (mut service, runtime, namespace_id, _, _) = update_test_service().await?;
            let task = poll_default_task(&runtime, namespace_id).await?;
            let mut adapter = RuntimeAdapter::new(runtime.clone());
            adapter.completion_now = Some(task.scheduled_time + Duration::minutes(31));
            service.runtime = Arc::new(adapter);
            let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
            let before = service.repo.read_history_to_end(task.run_key, 0).await?;
            let mut request = wire_reply(
                &crate::task_token::encode(task.token.clone(), namespace_id)?,
                Vec::new(),
            );
            request.get_mut().force_create_new_workflow_task = true;
            request.get_mut().return_new_workflow_task = true;
            request.get_mut().binary_checksum = "a\u{0000}".into();
            request.get_mut().deployment_options = Some(WorkerDeploymentOptions {
                deployment_name: "dep\0".into(),
                worker_versioning_mode: WorkerVersioningMode::Unversioned as i32,
                ..Default::default()
            });
            if sticky {
                request.get_mut().sticky_attributes =
                    Some(tokeira_proto::taskqueue::StickyExecutionAttributes {
                        worker_task_queue: Some(TaskQueue {
                            name: "sticky\u{0000}".into(),
                            ..Default::default()
                        }),
                        ..Default::default()
                    });
            }
            let status = grpc
                .respond_workflow_task_completed(request)
                .await
                .unwrap_err();
            let history = service.repo.read_history_to_end(task.run_key, 0).await?;
            if sticky {
                assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
                assert_eq!(
                    status.message(),
                    "TaskQueue must not contain the NUL character (U+0000)."
                );
                assert_eq!(history, before);
            } else {
                assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
                assert_eq!(status.message(), "workflow task heartbeat timeout");
                let tail = &history[before.len()..];
                assert!(tail.iter().any(|event| matches!(
                    event.kind,
                    tokeira_kernel::HistoryEventKind::WorkflowTaskTimedOut { .. }
                )));
                assert!(!tail.iter().any(|event| matches!(
                    event.kind,
                    tokeira_kernel::HistoryEventKind::WorkflowTaskCompleted { .. }
                )));
            }
        }
        Ok(())
    }

    // The worker returns the bytes its poll node encoded. Nodes of two releases
    // encode one task with and without its IDs; either reply answers the query.
    #[tokio::test]
    async fn a_reply_answers_a_query_with_either_encoding_of_its_task() -> Result<()> {
        for with_ids in [true, false] {
            let (service, runtime, namespace_id, workflow_id, run_id) =
                update_test_service().await?;
            let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
            let task = poll_default_task(&runtime, namespace_id).await?;
            let replied = if with_ids {
                crate::task_token::encode_workflow(
                    task.token,
                    namespace_id,
                    &workflow_id.0,
                    &run_id.0.to_string(),
                )?
            } else {
                crate::task_token::encode(task.token, namespace_id)?
            };
            let mut rx = waiting_query(&service, task.run_key);
            let mut request = wire_reply(&replied, vec![wire_timer()]);
            request
                .get_mut()
                .query_results
                .insert("q".into(), Default::default());
            grpc.respond_workflow_task_completed(request).await?;
            assert!(rx.try_recv().is_ok(), "with IDs: {with_ids}");
        }
        Ok(())
    }

    // The client of a query hangs up, or its time runs out, while the worker
    // that took the query never answers. The caller takes its entry along
    // (service/matching/matching_engine.go:1139-1140 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn a_query_without_an_answer_leaves_nothing_in_the_store() -> Result<()> {
        for hangs_up in [true, false] {
            let (service, runtime, namespace_id, workflow_id, run_id) =
                update_test_service().await?;
            let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
            let task = poll_default_task(&runtime, namespace_id).await?;
            let token = crate::task_token::encode(task.token, namespace_id)?;
            grpc.respond_workflow_task_completed(wire_reply(&token, Vec::new()))
                .await?;
            let headers = HeaderMap::new();
            let mut query = Box::pin(service.query_workflow(
                &headers,
                crate::translate::QueryWorkflowRequest {
                    reject_condition: Default::default(),
                    namespace: "default".into(),
                    workflow_id: workflow_id.0,
                    run_id: Some(run_id.0.to_string()),
                    query_type: "read".into(),
                    query_args: Payloads::default(),
                    timeout: std::time::Duration::from_secs(10),
                },
            ));
            tokio::select! {
                answer = &mut query => panic!("answered: {answer:?}"),
                taken = grpc.poll_workflow_task_queue(wire_poll()) => {
                    assert!(taken?.into_inner().query.is_some());
                }
            }
            assert!(!service.pending_queries.is_empty());
            if !hangs_up {
                query.await.expect_err("no answer in time");
                assert!(service.pending_queries.is_empty(), "out of time");
                continue;
            }
            drop(query);
            assert!(service.pending_queries.is_empty(), "hung up");
        }
        Ok(())
    }

    // A worker that fails or loses its task leaves the task's queries unanswered. The
    // next attempt carries them again
    // (service/history/api/recordworkflowtaskstarted/api.go:439-450 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn the_next_attempt_of_a_task_carries_its_queries() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let first = poll_default_task(&runtime, namespace_id).await?;
        let mut rx = waiting_query(&service, first.run_key);
        let token = crate::task_token::encode(first.token, namespace_id)?;
        let mut reply = wire_reply(&token, Vec::new());
        reply.get_mut().force_create_new_workflow_task = true;
        grpc.respond_workflow_task_completed(reply).await?;
        let taken = grpc
            .poll_workflow_task_queue(wire_poll())
            .await?
            .into_inner();
        assert!(taken.queries.contains_key("q"));
        // The query still counts as waiting while the worker has it, so a second one is
        // refused (service/history/api/queryworkflow/api.go:190-194 @ v1.32.0).
        let second = service
            .query_workflow(
                &HeaderMap::new(),
                crate::translate::QueryWorkflowRequest {
                    reject_condition: Default::default(),
                    namespace: "default".into(),
                    workflow_id: workflow_id.0,
                    run_id: Some(run_id.0.to_string()),
                    query_type: "read".into(),
                    query_args: Payloads::default(),
                    timeout: std::time::Duration::from_secs(10),
                },
            )
            .await;
        assert!(matches!(
            second,
            Err(EdgeError::ConsistentQueryBufferExceeded)
        ));
        grpc.respond_workflow_task_failed(tonic::Request::new(
            workflowservice::RespondWorkflowTaskFailedRequest {
                namespace: "default".into(),
                task_token: taken.task_token,
                ..Default::default()
            },
        ))
        .await?;
        let retry = grpc
            .poll_workflow_task_queue(wire_poll())
            .await?
            .into_inner();
        assert_eq!(retry.attempt, 2);
        assert!(retry.queries.contains_key("q"));
        assert!(rx.try_recv().is_err());
        let mut reply = wire_reply(&retry.task_token, Vec::new());
        reply
            .get_mut()
            .query_results
            .insert("q".into(), Default::default());
        grpc.respond_workflow_task_completed(reply).await?;
        assert!(rx.try_recv().is_ok());
        Ok(())
    }

    // The task that a reply returns inline carries the waiting queries as a polled one
    // does. If the worker leaves one unanswered and no task follows, a worker gets it as
    // a query task
    // (service/history/api/respondworkflowtaskcompleted/api.go:768,1018-1112 @ v1.32.0).
    #[tokio::test(start_paused = true)]
    async fn a_query_that_an_inline_task_left_unanswered_goes_to_a_worker() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let mut rx = waiting_query(&service, task.run_key);
        let token = crate::task_token::encode(task.token, namespace_id)?;
        let mut reply = wire_reply(&token, Vec::new());
        reply.get_mut().force_create_new_workflow_task = true;
        reply.get_mut().return_new_workflow_task = true;
        let inline = grpc
            .respond_workflow_task_completed(reply)
            .await?
            .into_inner()
            .workflow_task
            .expect("the inline task");
        assert!(inline.queries.contains_key("q"));
        grpc.respond_workflow_task_completed(wire_reply(&inline.task_token, Vec::new()))
            .await?;
        assert!(rx.try_recv().is_err());
        let taken = grpc
            .poll_workflow_task_queue(wire_poll())
            .await?
            .into_inner();
        assert_eq!(taken.query.expect("the query").query_type, "read");
        grpc.respond_query_task_completed(tonic::Request::new(
            workflowservice::RespondQueryTaskCompletedRequest {
                namespace: "default".into(),
                task_token: taken.task_token,
                completed_type: tokeira_proto::enums::QueryResultType::Answered as i32,
                ..Default::default()
            },
        ))
        .await?;
        assert!(matches!(rx.await??, QueryResult::Completed { .. }));
        Ok(())
    }

    /// An open run with a second workflow task pending when a batch reaches it.
    struct QueriedRun {
        service: WorkflowService,
        grpc: crate::grpc::workflow_service::WorkflowServiceGrpc,
        completed_event_id: i64,
        run_key: RunKey,
        run_id: RunId,
        ctx: super::BatchDispatchContext,
        item: tokeira_runtime::WorkflowExecutionRef,
    }

    impl QueriedRun {
        async fn new() -> Result<Self> {
            let (service, runtime, namespace_id, workflow_id, run_id) =
                update_test_service().await?;
            let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
            let first = poll_default_task(&runtime, namespace_id).await?;
            let completed_event_id = first.token.started_event_id + 1;
            let token = crate::task_token::encode(first.token, namespace_id)?;
            let mut reply = wire_reply(&token, Vec::new());
            reply.get_mut().force_create_new_workflow_task = true;
            grpc.respond_workflow_task_completed(reply).await?;
            Ok(Self {
                run_key: first.run_key,
                run_id,
                service,
                grpc,
                completed_event_id,
                ctx: super::BatchDispatchContext {
                    namespace_id,
                    namespace_name: "default".into(),
                    identity: "batch".into(),
                    principal: None,
                    request_id: RequestId("item".into()),
                },
                item: tokeira_runtime::WorkflowExecutionRef {
                    workflow_id: workflow_id.0,
                    run_id: None,
                },
            })
        }
    }

    // A batch deletes an open run while a query waits for the run's task. No worker can
    // answer it any more, so its caller learns at once why.
    #[tokio::test(start_paused = true)]
    async fn a_batch_answers_the_query_of_a_run_that_it_deletes() -> Result<()> {
        let run = QueriedRun::new().await?;
        let headers = HeaderMap::new();
        let query = run.service.query_workflow(
            &headers,
            crate::translate::QueryWorkflowRequest {
                reject_condition: Default::default(),
                namespace: "default".into(),
                workflow_id: run.item.workflow_id.clone(),
                run_id: None,
                query_type: "read".into(),
                query_args: Payloads::default(),
                timeout: std::time::Duration::from_secs(10),
            },
        );
        tokio::pin!(query);
        tokio::select! {
            answer = &mut query => panic!("query ended before deletion: {answer:?}"),
            () = async {
                while !run.service.buffered_queries.has_buffered(run.run_key) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
        run.service
            .delete_workflow_batch_internal(&run.ctx, &run.item, "batch".into())
            .await?;
        let answer = tokio::time::timeout(std::time::Duration::from_secs(1), query).await?;
        let status = tonic::Status::from(answer.unwrap_err());
        assert_eq!(status.code(), tonic::Code::NotFound);
        assert_eq!(
            status.message(),
            format!(
                "workflow execution not found for workflow ID {:?} and run ID \"{}\"",
                run.item.workflow_id, run.run_id.0
            )
        );
        Ok(())
    }

    // A batch terminates or resets a run while a query waits for the run's task. A
    // worker then gets the query, as after a client's call.
    #[tokio::test(start_paused = true)]
    async fn a_batch_strands_no_query_of_a_run_that_it_ends() -> Result<()> {
        for reset in [false, true] {
            let QueriedRun {
                service,
                grpc,
                completed_event_id,
                run_key,
                run_id: _,
                ctx,
                item,
            } = QueriedRun::new().await?;
            let mut rx = waiting_query(&service, run_key);
            if reset {
                let reset = super::BatchResetItem {
                    fork_event_id: completed_event_id,
                    reason: "reason".into(),
                    reapply_exclusions: Default::default(),
                    post_reset_updates: &[],
                };
                service
                    .reset_workflow_batch_internal(&ctx, &item, reset)
                    .await?;
            } else {
                service
                    .terminate_workflow_batch_internal(
                        &ctx,
                        &item,
                        None,
                        "batch".into(),
                        "reason".into(),
                    )
                    .await?;
            }
            assert!(rx.try_recv().is_err(), "reset: {reset}");
            // The run that a reset makes has a workflow task of its own on the queue.
            let taken = loop {
                let taken = grpc
                    .poll_workflow_task_queue(wire_poll())
                    .await?
                    .into_inner();
                assert!(!taken.task_token.is_empty(), "reset: {reset}");
                if taken.query.is_some() {
                    break taken;
                }
            };
            grpc.respond_query_task_completed(tonic::Request::new(
                workflowservice::RespondQueryTaskCompletedRequest {
                    namespace: "default".into(),
                    task_token: taken.task_token,
                    completed_type: tokeira_proto::enums::QueryResultType::Answered as i32,
                    ..Default::default()
                },
            ))
            .await?;
            assert!(
                matches!(rx.await??, QueryResult::Completed { .. }),
                "reset: {reset}"
            );
        }
        Ok(())
    }

    // v1.32.0's validator fails the task for a target run ID google/uuid does
    // not validate, then for a missing signal name: after the task match and
    // the target's namespace. A NUL target ID is refused later, so these
    // answer first (service/history/api/command_attr_validator.go:285-293,334-345 @ v1.32.0).
    #[tokio::test]
    async fn an_invalid_target_run_id_or_signal_name_fails_the_task() -> Result<()> {
        let cancel = |workflow_id: &str, run_id: &str| wire_command::Command {
            command_type: CommandType::RequestCancelExternalWorkflowExecution as i32,
            attributes: Some(
                Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    wire_command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                        workflow_id: workflow_id.into(),
                        run_id: run_id.into(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let signal = |workflow_id: &str, run_id: &str, signal_name: &str| wire_command::Command {
            command_type: CommandType::SignalExternalWorkflowExecution as i32,
            attributes: Some(
                Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                    wire_command::SignalExternalWorkflowExecutionCommandAttributes {
                        execution: Some(tokeira_proto::common::WorkflowExecution {
                            workflow_id: workflow_id.into(),
                            run_id: run_id.into(),
                        }),
                        signal_name: signal_name.into(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        };
        let cancel_cause =
            tokeira_kernel::WorkflowTaskFailedCause::BadRequestCancelExternalWorkflowExecutionAttributes;
        let signal_cause =
            tokeira_kernel::WorkflowTaskFailedCause::BadSignalWorkflowExecutionAttributes;
        let cases = [
            (
                cancel("target\u{0}", "abc"),
                cancel_cause.clone(),
                "BadRequestCancelExternalWorkflowExecutionAttributes: Invalid RunId set on \
                 RequestCancelExternalWorkflowExecutionCommand. WorkflowId=target\u{0} RunId=abc \
                 Namespace=",
            ),
            // The run ID answers before the missing signal name.
            (
                signal("target", "abc", ""),
                signal_cause.clone(),
                "BadSignalWorkflowExecutionAttributes: Invalid RunId set on \
                 SignalExternalWorkflowExecutionCommand. WorkflowId=target Namespace= RunId=abc \
                 SignalName=",
            ),
            (
                signal("target", "", ""),
                signal_cause.clone(),
                "BadSignalWorkflowExecutionAttributes: SignalName is not set on \
                 SignalExternalWorkflowExecutionCommand. WorkflowId=target Namespace= RunId=",
            ),
            (
                signal("target", "12345678-ABCD-1234-ABCD-123456789ABC", ""),
                signal_cause.clone(),
                "BadSignalWorkflowExecutionAttributes: SignalName is not set on \
                 SignalExternalWorkflowExecutionCommand. WorkflowId=target Namespace= \
                 RunId=12345678-ABCD-1234-ABCD-123456789ABC",
            ),
            (
                signal("target\u{0}", "", ""),
                signal_cause.clone(),
                "BadSignalWorkflowExecutionAttributes: SignalName is not set on \
                 SignalExternalWorkflowExecutionCommand. WorkflowId=target\u{0} Namespace= RunId=",
            ),
            // With every validator check passed, the NUL target ID answers.
            (
                signal("target\u{0}", "", "go"),
                signal_cause,
                "BadSignalWorkflowExecutionAttributes: WorkflowId must not contain the NUL \
                 character (U+0000).",
            ),
            (
                cancel("target\u{0}", ""),
                cancel_cause,
                "BadRequestCancelExternalWorkflowExecutionAttributes: WorkflowId must not contain \
                 the NUL character (U+0000).",
            ),
        ];
        for (command, cause, message) in cases {
            let (service, runtime, namespace_id, _, _) = update_test_service().await?;
            let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
            let task = poll_default_task(&runtime, namespace_id).await?;
            let mut stale = task.token.clone();
            stale.attempt += 1;
            let stale = crate::task_token::encode(stale, namespace_id)?;
            let status = grpc
                .respond_workflow_task_completed(wire_reply(&stale, vec![command.clone()]))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
            assert_eq!(status.message(), "Workflow task not found.");

            let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
            let status = grpc
                .respond_workflow_task_completed(wire_reply(&token, vec![wire_timer(), command]))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
            assert_eq!(status.message(), message);
            assert!(
                service
                    .repo
                    .read_history_to_end(task.run_key, 0)
                    .await?
                    .iter()
                    .any(|event| matches!(
                        &event.kind,
                        tokeira_kernel::HistoryEventKind::WorkflowTaskFailed { failure_cause, .. }
                            if *failure_cause == cause
                    ))
            );
        }

        // google/uuid takes a `urn:uuid:` prefix in any case.
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        grpc.respond_workflow_task_completed(wire_reply(
            &token,
            vec![signal(
                "target",
                "URN:UUID:0A1B2C3D-4E5F-6071-8293-A4B5C6D7E8F9",
                "go",
            )],
        ))
        .await?;
        assert!(
            service
                .repo
                .read_history_to_end(task.run_key, 0)
                .await?
                .iter()
                .any(|event| matches!(
                    event.kind,
                    tokeira_kernel::HistoryEventKind::SignalExternalWorkflowExecutionInitiated { .. }
                ))
        );
        Ok(())
    }

    // Each of these fails the task, and the completion call answers
    // INVALID_ARGUMENT with the cause and its error, as v1.32.0's handler does
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:551-559,689-697,778-794;
    // components/nexusoperations/workflow/commands.go:262-270;
    // service/history/api/command_attr_validator.go:153-158,165-177,190-195;
    // service/history/api/respondworkflowtaskcompleted/api.go:487-515,776-780 @ v1.32.0).
    #[tokio::test]
    async fn refused_timer_activity_and_nexus_commands_fail_the_task() -> Result<()> {
        let command = |command_type: CommandType, attributes| wire_command::Command {
            command_type: command_type as i32,
            attributes: Some(attributes),
            ..Default::default()
        };
        let timer = |timer_id: &str| {
            command(
                CommandType::StartTimer,
                Attributes::StartTimerCommandAttributes(
                    wire_command::StartTimerCommandAttributes {
                        timer_id: timer_id.into(),
                        start_to_fire_timeout: Some(prost_types::Duration {
                            seconds: 1,
                            nanos: 0,
                        }),
                    },
                ),
            )
        };
        let activity = |activity_id: &str| {
            command(
                CommandType::ScheduleActivityTask,
                Attributes::ScheduleActivityTaskCommandAttributes(
                    wire_command::ScheduleActivityTaskCommandAttributes {
                        activity_id: activity_id.into(),
                        activity_type: Some(tokeira_proto::common::ActivityType {
                            name: "Activity".into(),
                        }),
                        task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                            name: "activities".into(),
                            ..Default::default()
                        }),
                        start_to_close_timeout: Some(prost_types::Duration {
                            seconds: 10,
                            nanos: 0,
                        }),
                        ..Default::default()
                    },
                ),
            )
        };
        let cancel_activity = |scheduled_event_id| {
            command(
                CommandType::RequestCancelActivityTask,
                Attributes::RequestCancelActivityTaskCommandAttributes(
                    wire_command::RequestCancelActivityTaskCommandAttributes { scheduled_event_id },
                ),
            )
        };
        let cases = [
            (
                vec![timer("t"), timer("t")],
                tokeira_kernel::WorkflowTaskFailedCause::Reported(12),
                "StartTimerDuplicateId: invalid history builder state for action: \
                 add-timer-started-event, TimerID: t",
            ),
            (
                vec![activity("a"), activity("a")],
                tokeira_kernel::WorkflowTaskFailedCause::Reported(22),
                "ScheduleActivityDuplicateId: invalid history builder state for action: \
                 add-activitytask-scheduled-event, ActivityID: a",
            ),
            (
                vec![command(
                    CommandType::RequestCancelNexusOperation,
                    Attributes::RequestCancelNexusOperationCommandAttributes(
                        wire_command::RequestCancelNexusOperationCommandAttributes {
                            scheduled_event_id: 99,
                        },
                    ),
                )],
                tokeira_kernel::WorkflowTaskFailedCause::Reported(34),
                "BadRequestCancelNexusOperationAttributes: requested cancelation for a \
                 non-existing or already completed operation with scheduled event ID of 99",
            ),
            (
                vec![timer("")],
                tokeira_kernel::WorkflowTaskFailedCause::BadStartTimerAttributes,
                "BadStartTimerAttributes: TimerId is not set on StartTimerCommand.",
            ),
            (
                vec![command(
                    CommandType::CancelTimer,
                    Attributes::CancelTimerCommandAttributes(
                        wire_command::CancelTimerCommandAttributes {
                            timer_id: String::new(),
                        },
                    ),
                )],
                tokeira_kernel::WorkflowTaskFailedCause::BadCancelTimerAttributes,
                "BadCancelTimerAttributes: TimerId is not set on CancelTimerCommand.",
            ),
            (
                vec![cancel_activity(99)],
                tokeira_kernel::WorkflowTaskFailedCause::BadRequestCancelActivityAttributes,
                "BadRequestCancelActivityAttributes: invalid history builder state for action: \
                 add-activitytask-cancel-requested-event, ScheduledEventID: 99",
            ),
            (
                vec![cancel_activity(0)],
                tokeira_kernel::WorkflowTaskFailedCause::BadRequestCancelActivityAttributes,
                "BadRequestCancelActivityAttributes: ScheduledEventId is not set on \
                 RequestCancelActivityTaskCommand.",
            ),
        ];
        for (commands, cause, message) in cases {
            let (service, runtime, namespace_id, _, _) = update_test_service().await?;
            let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
            let task = poll_default_task(&runtime, namespace_id).await?;
            let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
            let status = grpc
                .respond_workflow_task_completed(wire_reply(&token, commands))
                .await
                .unwrap_err();
            assert_eq!(status.code(), tonic::Code::InvalidArgument, "{status}");
            assert_eq!(status.message(), message);
            assert!(
                service
                    .repo
                    .read_history_to_end(task.run_key, 0)
                    .await?
                    .iter()
                    .any(|event| matches!(
                        &event.kind,
                        tokeira_kernel::HistoryEventKind::WorkflowTaskFailed { failure_cause, .. }
                            if *failure_cause == cause
                    )),
                "{message}"
            );
        }
        Ok(())
    }

    // Every answer the edge gives a completion is counted once, those from the
    // request's own checks included.
    #[tokio::test]
    #[allow(deprecated)] // The binary checksum is deprecated on the wire.
    async fn a_request_check_error_is_counted_once() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let grpc = crate::grpc::workflow_service::WorkflowServiceGrpc::new(service.clone());
        let task = poll_default_task(&runtime, namespace_id).await?;
        let token = crate::task_token::encode(task.token.clone(), namespace_id)?;
        let mut checksum = wire_reply(&token, Vec::new());
        checksum.get_mut().binary_checksum = "a\0".into();
        let mut identity = wire_reply(&token, Vec::new());
        identity.get_mut().identity = "w".repeat(2000);
        // Admission refuses these before the observed call begins.
        let undecodable = wire_reply(b"not a token", Vec::new());
        let rust_undecodable = RespondWorkflowTaskCompletedRequest {
            namespace: "default".to_owned(),
            ..scoped_workflow_completion(b"not a token".to_vec(), Vec::new())
        };

        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let metrics_guard = metrics::set_default_local_recorder(&recorder);
        let checksum = grpc
            .respond_workflow_task_completed(checksum)
            .await
            .unwrap_err();
        let identity = grpc
            .respond_workflow_task_completed(identity)
            .await
            .unwrap_err();
        let undecodable = grpc
            .respond_workflow_task_completed(undecodable)
            .await
            .unwrap_err();
        let rust_undecodable = service
            .respond_workflow_task_completed(&HeaderMap::new(), rust_undecodable)
            .await
            .expect_err("an undecodable token is refused at admission");
        drop(metrics_guard);
        assert_eq!(checksum.code(), tonic::Code::InvalidArgument, "{checksum}");
        assert_eq!(identity.code(), tonic::Code::InvalidArgument, "{identity}");
        assert_eq!(
            undecodable.code(),
            tonic::Code::InvalidArgument,
            "{undecodable}"
        );
        assert!(
            matches!(rust_undecodable, EdgeError::BadRequest(_)),
            "{rust_undecodable:?}"
        );

        // A snapshot drains histograms, so take one and read every metric from it.
        let snapshot = snapshotter.snapshot().into_vec();
        let recorded = |name: &str| -> Vec<&metrics_util::debugging::DebugValue> {
            snapshot
                .iter()
                .filter(|(key, ..)| {
                    key.key().name() == name
                        && key
                            .key()
                            .labels()
                            .any(|label| label.value() == "respond_workflow_task_completed")
                })
                .map(|(.., value)| value)
                .collect()
        };
        for name in [
            crate::metrics::GRPC_REQUEST_TOTAL,
            crate::metrics::GRPC_ERROR_TOTAL,
        ] {
            let total: u64 = recorded(name)
                .into_iter()
                .map(|value| match value {
                    metrics_util::debugging::DebugValue::Counter(count) => *count,
                    other => panic!("{name} is not a counter: {other:?}"),
                })
                .sum();
            assert_eq!(total, 4, "{name}");
        }
        let durations: usize = recorded(crate::metrics::GRPC_REQUEST_DURATION_SECONDS)
            .into_iter()
            .map(|value| match value {
                metrics_util::debugging::DebugValue::Histogram(samples) => samples.len(),
                other => panic!("the duration is not a histogram: {other:?}"),
            })
            .sum();
        assert_eq!(durations, 4);
        Ok(())
    }

    fn answer_query(request: &mut RespondWorkflowTaskCompletedRequest) {
        request.query_results.insert(
            "q".into(),
            QueryResultDto::Answered {
                result: Payloads::default(),
            },
        );
    }

    // The query that [`answer_query`] answers, held as the runtime holds one while the
    // run has a workflow task.
    fn waiting_query(
        service: &WorkflowService,
        run_key: RunKey,
    ) -> tokio::sync::oneshot::Receiver<anyhow::Result<QueryResult>> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        service
            .buffered_queries
            .buffer(
                run_key,
                tokeira_runtime::BufferedQuery {
                    query_id: "q".into(),
                    query_type: "read".into(),
                    query_args: Payloads::default(),
                    required_barrier: 0,
                    enqueued_at: std::time::Instant::now(),
                    deadline: OffsetDateTime::now_utc() + Duration::minutes(1),
                    response_tx: tx,
                },
            )
            .expect("buffer");
        rx
    }

    // A repeated failure whose cause is not UNHANDLED_COMMAND is dropped, so
    // the task stays started and its query waits for a later reply
    // (service/history/api/respondworkflowtaskcompleted/api.go:486-515,768-780 @ v1.32.0).
    #[tokio::test]
    async fn a_dropped_repeat_failure_answers_invalid_argument_and_no_query() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let invalid = || {
            vec![WorkflowCommand::InvalidSearchAttributes {
                message: "unknown key".into(),
            }]
        };
        let first = poll_default_task(&runtime, namespace_id).await?;
        let mut request = scoped_workflow_completion(
            crate::task_token::encode(first.token, namespace_id)?,
            invalid(),
        );
        request.namespace = "default".into();
        service
            .respond_workflow_task_completed(&HeaderMap::new(), request)
            .await
            .expect_err("the first failure is stored");
        let retry = poll_default_task(&runtime, namespace_id).await?;
        assert_eq!(retry.token.attempt, 2);
        let token = crate::task_token::encode(retry.token, namespace_id)?;
        let mut rx = waiting_query(&service, retry.run_key);
        let mut request = scoped_workflow_completion(token, invalid());
        request.namespace = "default".into();
        answer_query(&mut request);
        let history = service.repo.read_history_to_end(retry.run_key, 0).await?;
        let error = service
            .respond_workflow_task_completed(&HeaderMap::new(), request)
            .await
            .unwrap_err();
        assert_eq!(
            tonic::Status::from(error).code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            service.repo.read_history_to_end(retry.run_key, 0).await?,
            history
        );
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        Ok(())
    }

    // A query-only reply matches no started task, and history matches the
    // task before it reaches any command. The placeholder for its missing
    // target is never reached: the reply answers not found, commits nothing
    // and answers no query
    // (service/history/api/respondworkflowtaskcompleted/api.go:202-219,442-451,768 @ v1.32.0).
    #[tokio::test]
    async fn a_query_only_reply_with_a_missing_target_answers_not_found_and_no_query() -> Result<()>
    {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let task = poll_default_task(&runtime, namespace_id).await?;
        let mut idle = scoped_workflow_completion(
            crate::task_token::encode(task.token.clone(), namespace_id)?,
            Vec::new(),
        );
        idle.namespace = "default".into();
        service
            .respond_workflow_task_completed(&HeaderMap::new(), idle)
            .await?;
        let query_only = tokeira_types::WorkflowTaskToken {
            logical_seq: tokeira_types::LogicalTaskSeq(0),
            started_event_id: 0,
            attempt: 1,
            ..task.token
        };
        let token = crate::task_token::encode(query_only, namespace_id)?;
        let mut rx = waiting_query(&service, task.run_key);
        let mut request = scoped_workflow_completion(
            token,
            vec![WorkflowCommand::StartChildWorkflow {
                inherit_build_id: false,
                versioning_override: None,
                child_workflow_id: WorkflowId("child".into()),
                namespace_id,
                namespace: Some("missing".into()),
                workflow_type: WorkflowType("child-type".into()),
                task_queue: TaskQueueName("queue-a".into()),
                input: Payloads::default(),
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                cron_schedule: None,
                parent_close_policy: ParentClosePolicy::Terminate,
                reuse_policy: Default::default(),
                priority: None,
            }],
        );
        request.namespace = "default".into();
        answer_query(&mut request);
        let before = service.repo.load_run(task.run_key).await?;
        let history = service.repo.read_history_to_end(task.run_key, 0).await?;
        let error = service
            .respond_workflow_task_completed(&HeaderMap::new(), request)
            .await
            .unwrap_err();
        let status = tonic::Status::from(error);
        assert_eq!(status.code(), tonic::Code::NotFound, "{status}");
        assert_eq!(status.message(), "Workflow task not found.");
        assert_eq!(service.repo.load_run(task.run_key).await?, before);
        assert_eq!(
            service.repo.read_history_to_end(task.run_key, 0).await?,
            history
        );
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        Ok(())
    }

    fn scoped_activity_origin() -> WorkerTaskOrigin {
        WorkerTaskOrigin {
            namespace_id: payments_namespace().namespace_id,
            normal_task_queue: TaskQueueName("payments-worker".to_owned()),
            task_class: WorkerTaskClass::Activity,
            deployment: DeploymentId("payments".to_owned()),
            build_id: BuildId("build-a".to_owned()),
        }
    }

    fn payments_worker_scope() -> WorkerScope {
        WorkerScope::try_new(
            "payments".to_owned(),
            vec!["payments-worker".to_owned()],
            "payments".to_owned(),
            "build-a".to_owned(),
        )
        .expect("scope")
    }

    async fn start_scoped_test_workflow(
        runtime: &TokeiraRuntime<InMemoryStore>,
        workflow_id: &str,
        workflow_task_timeout: Duration,
    ) -> Result<(RunKey, RunId, tokeira_types::QueueKey)> {
        let namespace_id = payments_namespace().namespace_id;
        let run_id = RunId::new();
        let run_key = RunKey::new();
        let queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: TaskQueueName("payments-worker".to_owned()),
            task_kind: TaskKind::Workflow,
            deployment: Some(DeploymentId("payments".to_owned())),
            build_id: Some(BuildId("build-a".to_owned())),
        };
        let start = runtime
            .start_workflow(StartRequest {
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                initiator: None,
                run_key,
                namespace_id,
                workflow_id: WorkflowId(workflow_id.to_owned()),
                run_id,
                workflow_type: WorkflowType("workflow-type".to_owned()),
                task_queue: queue.task_queue.clone(),
                deployment: queue.deployment.clone(),
                build_id: queue.build_id.clone(),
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
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout,
                retry_policy: None,
                conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                continued_execution_run_id: None,
                attempt: 1,
                first_execution_run_id: Some(run_id),
                first_run_started_at: None,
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
                request: RequestContext {
                    request_id: RequestId(workflow_id.to_owned()),
                    caller_identity: None,
                    principal: None,
                    received_at: OffsetDateTime::now_utc(),
                },
                now: OffsetDateTime::now_utc(),
                cron_schedule: None,
                reserved_poller_identity: None,
                eager_execution_accepted: false,
                inherited_versioning_info: None,
            })
            .await?;
        assert!(matches!(start, CommitResult::Applied { .. }));
        Ok((run_key, run_id, queue))
    }

    fn configure_scoped_test_auth(service: &mut WorkflowService) {
        service.interceptors = Arc::new(EdgeInterceptors::configured(
            service.namespaces.clone(),
            Arc::new(PolicyAuthenticator::new(
                Arc::new(StaticScopedMapper),
                Arc::new(DefaultAuthorizer),
                false,
            )),
            false,
        ));
    }

    fn scoped_workflow_completion(
        task_token: Vec<u8>,
        commands: Vec<WorkflowCommand>,
    ) -> RespondWorkflowTaskCompletedRequest {
        RespondWorkflowTaskCompletedRequest {
            namespace: "payments".to_owned(),
            task_token,
            identity: "worker-a".to_owned(),
            client_discards_speculative_with_events: false,
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::state::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            resource_id: String::new(),
            worker_instance_key: "worker-instance-a".to_owned(),
            worker_control_task_queue: "worker-control-a".to_owned(),
            paginated: false,
            completion_deployment: Default::default(),
            wire_completion_empty: commands.is_empty(),
            commands,
            command_annotations: Default::default(),
            command_admission: Default::default(),
            command_sizes: Vec::new(),
            return_new_workflow_task: false,
            force_create_new_workflow_task: false,
            query_results: std::collections::HashMap::new(),
            messages: Vec::new(),
        }
    }

    fn enable_eager_override() -> Result<()> {
        tokeira_runtime::conformance::install(tokeira_runtime::conformance::OverrideReads {
            read_bool: |key| tokeira_conformance::overrides().get_bool(key),
            read_i64: |_| None,
            read_f64: |_| None,
            read_duration: |_| None,
            read_text: |key| tokeira_conformance::overrides().get_str(key),
            read_scope_generation: || tokeira_conformance::overrides().scope_generation(),
        });
        tokeira_conformance::overrides().set(
            "system.enableActivityEagerExecution",
            tokeira_conformance::OverrideValue::Bool(true),
        )?;
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        // Feature: v132-gated-surfaces, Property 4: paginated completions leave the run unchanged
        // Only a complete reply may consume the started task and its waiting query.
        #[test]
        fn completion_pages_preserve_started_task_and_query(
            page_number in prop_oneof![Just(0), Just(1), Just(-1), any::<i32>()],
            intermediate_page in any::<bool>(),
        ) {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
                .block_on(check_completion_page(page_number, intermediate_page)).unwrap();
        }
    }

    async fn check_completion_page(page_number: i32, intermediate_page: bool) -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let first = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .unwrap();
        let before = service.repo.load_run(first.run_key).await?;
        let history = service.repo.read_history_to_end(first.run_key, 0).await?;
        let paginated = intermediate_page || page_number > 0;
        let mut rx = waiting_query(&service, first.run_key);
        for stale in [true, false] {
            if stale && !paginated {
                continue;
            }
            let mut token = first.token.clone();
            if stale {
                token.attempt += 1;
            }
            let task_token = crate::task_token::encode(token, namespace_id)?;
            let mut wire = tokeira_proto::workflowservice::RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                task_token,
                page_number,
                intermediate_page,
                commands: vec![crate::grpc::translate::workflow_command_to_proto(
                    &WorkflowCommand::RecordMarker {
                        marker_name: "checkpoint".into(),
                        details: Default::default(),
                        header: None,
                        failure: None,
                    },
                )?],
                ..Default::default()
            };
            wire.query_results.insert("q".into(), Default::default());
            let request = crate::grpc::translate::respond_completed_request_to_edge(wire.clone())?;
            let result = service
                .respond_workflow_task_completed(&HeaderMap::new(), request)
                .await;
            if paginated {
                let status = tonic::Status::from(result.unwrap_err());
                if stale {
                    assert_eq!(status.code(), tonic::Code::NotFound);
                    assert_eq!(status.message(), "Workflow task not found.");
                } else {
                    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
                    assert_eq!(
                        status.message(),
                        "workflow task completion pagination is disabled for this namespace default"
                    );
                }
                assert_eq!(service.repo.load_run(first.run_key).await?, before);
                assert_eq!(
                    service.repo.read_history_to_end(first.run_key, 0).await?,
                    history
                );
                assert!(matches!(
                    rx.try_recv(),
                    Err(tokio::sync::oneshot::error::TryRecvError::Empty)
                ));
                if stale {
                    continue;
                }
                wire.page_number = 0;
                wire.intermediate_page = false;
                let retry = crate::grpc::translate::respond_completed_request_to_edge(wire)?;
                service
                    .respond_workflow_task_completed(&HeaderMap::new(), retry)
                    .await?;
            } else {
                result?;
            }
            assert!(rx.try_recv().is_ok());
            let events = service.repo.read_history_to_end(first.run_key, 0).await?;
            assert_eq!(events.len(), history.len() + 2);
            assert!(matches!(
                events.last().unwrap().kind,
                tokeira_kernel::HistoryEventKind::MarkerRecorded { .. }
            ));
        }
        Ok(())
    }

    #[tokio::test]
    async fn version_refusal_precedes_child_namespace_and_preserves_query_until_task_failure()
    -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let first = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .unwrap();
        let token = crate::task_token::encode(first.token, namespace_id)?;
        let mut rx = waiting_query(&service, first.run_key);
        let mut request = scoped_workflow_completion(
            token,
            vec![WorkflowCommand::StartChildWorkflow {
                inherit_build_id: false,
                versioning_override: None,
                child_workflow_id: WorkflowId("child".into()),
                namespace_id,
                namespace: Some("missing".into()),
                workflow_type: WorkflowType("child-type".into()),
                task_queue: TaskQueueName("queue-a".into()),
                input: Payloads::default(),
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                cron_schedule: None,
                parent_close_policy: ParentClosePolicy::Terminate,
                reuse_policy: Default::default(),
                priority: None,
            }],
        );
        request.namespace = "default".into();
        request.query_results.insert(
            "q".into(),
            QueryResultDto::Answered {
                result: Payloads::default(),
            },
        );
        request.versioning_behavior = tokeira_kernel::VersioningBehavior::Pinned;
        let before = service.repo.load_run(first.run_key).await?;
        let error = service
            .respond_workflow_task_completed(&HeaderMap::new(), request.clone())
            .await
            .unwrap_err();
        let status = tonic::Status::from(error);
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(
            status.message(),
            tokeira_runtime::WorkflowTaskPageError::MissingDeployment.to_string()
        );
        assert_eq!(service.repo.load_run(first.run_key).await?, before);
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        request.versioning_behavior = tokeira_kernel::VersioningBehavior::Unspecified;
        let error = service
            .respond_workflow_task_completed(&HeaderMap::new(), request.clone())
            .await
            .unwrap_err();
        assert!(
            matches!(error, EdgeError::NamespaceNotFound(_)),
            "{error:?}"
        );
        request.commands = vec![WorkflowCommand::InvalidSearchAttributes {
            message: "unknown key".into(),
        }];
        let error = service
            .respond_workflow_task_completed(&HeaderMap::new(), request)
            .await
            .unwrap_err();
        assert_eq!(
            tonic::Status::from(error).code(),
            tonic::Code::InvalidArgument
        );
        assert!(matches!(
            rx.try_recv(),
            Ok(Ok(tokeira_runtime::QueryResult::Completed { .. }))
        ));
        assert!(
            service
                .repo
                .read_history_to_end(first.run_key, 0)
                .await?
                .iter()
                .any(|event| matches!(
                    event.kind,
                    tokeira_kernel::HistoryEventKind::WorkflowTaskFailed { .. }
                ))
        );
        Ok(())
    }

    #[tokio::test]
    async fn heartbeat_paused_completion_is_refused_without_commit() -> Result<()> {
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        let first = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .unwrap();
        runtime
            .submit(
                first.run_key,
                tokeira_kernel::Command::PauseWorkflow(tokeira_kernel::PauseWorkflowRequest {
                    identity: "operator".into(),
                    reason: "pause".into(),
                    request: RequestContext::unattributed(first.started_time),
                    now: first.started_time,
                }),
            )
            .await?;
        let before = service.repo.load_run(first.run_key).await?;
        let history = service.repo.read_history_to_end(first.run_key, 0).await?;
        let mut request = scoped_workflow_completion(
            crate::task_token::encode(first.token, namespace_id)?,
            vec![WorkflowCommand::RequestCancelExternalWorkflowExecution {
                reason: String::new(),
                child_workflow_only: false,
                target_namespace_id: namespace_id,
                target_namespace: Some("missing\0".into()),
                target_workflow_id: WorkflowId("id".into()),
                target_run_id: None,
                control: String::new(),
            }],
        );
        request.namespace = "default".into();
        request.force_create_new_workflow_task = true;
        let status = tonic::Status::from(
            service
                .respond_workflow_task_completed(&HeaderMap::new(), request)
                .await
                .expect_err("paused"),
        );
        assert_eq!(status.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            status.message(),
            "Workflow is paused and force create new workflow task is not allowed."
        );
        assert_eq!(service.repo.load_run(first.run_key).await?, before);
        assert_eq!(
            service.repo.read_history_to_end(first.run_key, 0).await?,
            history
        );
        Ok(())
    }

    #[tokio::test]
    async fn heartbeat_timeout_keeps_queries_buffered_and_updates_unsent() -> Result<()> {
        let (mut service, runtime, namespace_id, workflow_id, run_id) =
            update_test_service().await?;
        let first = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .unwrap();
        runtime
            .update_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id,
                    run_id: Some(run_id),
                },
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "not-sent".to_string(),
                    "handler".to_string(),
                    Payloads::default(),
                ),
                RequestContext {
                    request_id: RequestId("admit-not-sent".into()),
                    ..RequestContext::unattributed(first.scheduled_time)
                },
                Duration::seconds(1),
                UpdateWaitPolicy::Admitted,
                0,
                false,
            )
            .await?;
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        service
            .buffered_queries
            .buffer(
                first.run_key,
                tokeira_runtime::BufferedQuery {
                    query_id: "waiting".into(),
                    query_type: "read".into(),
                    query_args: Payloads::default(),
                    required_barrier: 0,
                    enqueued_at: std::time::Instant::now(),
                    deadline: first.scheduled_time + Duration::hours(1),
                    response_tx: tx,
                },
            )
            .expect("buffer");
        let mut adapter = RuntimeAdapter::new(runtime.clone());
        adapter.completion_now = Some(first.scheduled_time + Duration::minutes(31));
        service.runtime = Arc::new(adapter);
        let mut request = scoped_workflow_completion(
            crate::task_token::encode(first.token, namespace_id)?,
            Vec::new(),
        );
        request.namespace = "default".into();
        request.return_new_workflow_task = true;
        request.force_create_new_workflow_task = true;
        let error = service
            .respond_workflow_task_completed(&HeaderMap::new(), request)
            .await
            .expect_err("heartbeat timeout");
        assert_eq!(
            tonic::Status::from(error).message(),
            "workflow task heartbeat timeout"
        );
        assert!(service.buffered_queries.has_buffered(first.run_key));
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert!(
            runtime
                .pending_update_transports(first.run_key, false)
                .is_empty()
        );
        assert_eq!(
            runtime
                .update_registry()
                .snapshot_pending_updates(first.run_key)
                .iter()
                .map(|update| update.update_id.as_str())
                .collect::<Vec<_>>(),
            ["not-sent"]
        );
        Ok(())
    }

    #[tokio::test]
    async fn heartbeat_limit_with_request_sticky() -> Result<()> {
        heartbeat_limit_chain(true).await
    }

    #[tokio::test]
    async fn heartbeat_limit_without_request_sticky() -> Result<()> {
        heartbeat_limit_chain(false).await
    }

    async fn heartbeat_limit_chain(request_sticky: bool) -> Result<()> {
        let (mut service, runtime, namespace_id, _, _) = update_test_service().await?;
        let queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: TaskQueueName("queue-a".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .unwrap();
        let original = first.scheduled_time;
        let mut token = crate::task_token::encode(first.token.clone(), namespace_id)?;
        for step in 1..=226 {
            let now = original + Duration::seconds(step * 8);
            let mut adapter = RuntimeAdapter::new(runtime.clone());
            adapter.completion_now = Some(now);
            service.runtime = Arc::new(adapter);
            let mut req = scoped_workflow_completion(token.clone(), Vec::new());
            req.namespace = "default".into();
            req.return_new_workflow_task = true;
            req.force_create_new_workflow_task = true;
            if step < 226 || request_sticky {
                req.sticky = Some(tokeira_kernel::StickySpec {
                    legacy_deployment: false,
                    queue: TaskQueueName("heartbeat-cache".into()),
                    schedule_to_start_timeout: Duration::seconds(5),
                });
            }
            let before = service.repo.read_history_to_end(first.run_key, 0).await?;
            let response = service
                .respond_workflow_task_completed(&HeaderMap::new(), req)
                .await;
            if step < 226 {
                token = response?
                    .workflow_task
                    .expect("heartbeat successor")
                    .task_token;
                continue;
            }
            let error = response.expect_err("heartbeat-only chain past 30 minutes must time out");
            let status = tonic::Status::from(error);
            assert_eq!(status.code(), tonic::Code::NotFound);
            assert_eq!(status.message(), "workflow task heartbeat timeout");
            let tokeira_kernel::LoadedRun::Existing(state) =
                service.repo.load_run(first.run_key).await?
            else {
                panic!("run")
            };
            let pending = state.pending_workflow_task.as_ref().unwrap();
            assert_eq!(state.sticky.is_some(), request_sticky);
            let history = service.repo.read_history_to_end(first.run_key, 0).await?;
            let tail = &history[before.len()..];
            assert_eq!(tail.len(), 3);
            assert!(matches!(
                tail[0].kind,
                tokeira_kernel::HistoryEventKind::WorkflowTaskTimedOut { .. }
            ));
            assert!(matches!(
                tail[1].kind,
                tokeira_kernel::HistoryEventKind::WorkflowTaskScheduled { .. }
            ));
            assert!(matches!(
                tail[2].kind,
                tokeira_kernel::HistoryEventKind::WorkflowTaskStarted { .. }
            ));
            runtime
                .submit(
                    first.run_key,
                    tokeira_kernel::Command::WorkflowTaskTimedOut(
                        tokeira_kernel::WorkflowTaskTimedOutRequest {
                            logical_seq: pending.logical_seq,
                            started_event_id: pending.started_event_id.unwrap(),
                            timeout_type: tokeira_kernel::WorkflowTaskTimeoutType::StartToClose,
                            now: now + state.workflow_task_timeout + Duration::nanoseconds(1),
                        },
                    ),
                )
                .await?;
            let history = service.repo.read_history_to_end(first.run_key, 0).await?;
            assert!(matches!(
                history[before.len() + 3].kind,
                tokeira_kernel::HistoryEventKind::WorkflowTaskTimedOut { .. }
            ));
            let next = runtime
                .poll_workflow_task(
                    queue.clone(),
                    WorkerIdentity("worker-b".into()),
                    std::time::Duration::from_secs(1),
                )
                .await?
                .expect("normal-queue retry");
            assert_eq!(next.token.attempt, if request_sticky { 1 } else { 2 });
        }
        Ok(())
    }

    #[tokio::test]
    async fn completion_eager_activity_excludes_waiting_poll() -> Result<()> {
        enable_eager_override()?;
        let (mut service, runtime, namespace_id, _, _) = update_test_service().await?;
        let mut queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: TaskQueueName("queue-a".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("first task");
        let tokeira_kernel::LoadedRun::Existing(before) =
            service.repo.load_run(first.run_key).await?
        else {
            panic!("run")
        };
        queue.task_kind = TaskKind::Activity;
        let committed = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut adapter = RuntimeAdapter::new(runtime.clone());
        adapter.completion_barrier = Some((committed.clone(), release.clone()));
        service.runtime = Arc::new(adapter);
        let poll_runtime = runtime.clone();
        let poll_queue = queue.clone();
        let poll = tokio::spawn(async move {
            poll_runtime
                .poll_activity_task(
                    poll_queue,
                    WorkerIdentity("worker-b".into()),
                    std::time::Duration::from_secs(60),
                )
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !runtime
                .activity_broker()
                .queues_with_waiters()
                .await
                .contains(&queue)
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let commands = [true, false]
            .into_iter()
            .map(|eager| WorkflowCommand::ScheduleActivity {
                activity_id: if eager { "eager" } else { "ordinary" }.into(),
                activity_type: "activity-type".into(),
                task_queue: queue.task_queue.clone(),
                input: Payloads::default(),
                header: None,
                request_eager_execution: eager,
                use_workflow_build_id: false,
                retry_policy: None,
                deployment: None,
                build_id: None,
                schedule_to_close_timeout: Some(Duration::minutes(5)),
                schedule_to_start_timeout: None,
                start_to_close_timeout: Some(Duration::minutes(1)),
                heartbeat_timeout: None,
                priority: None,
            })
            .collect();
        let mut request = scoped_workflow_completion(
            crate::task_token::encode(first.token.clone(), namespace_id)?,
            commands,
        );
        request.namespace = "default".into();
        let repo = service.repo.clone();
        let completing = tokio::spawn(async move {
            service
                .respond_workflow_task_completed(&HeaderMap::new(), request)
                .await
        });
        committed.notified().await;
        let polled = tokio::time::timeout(std::time::Duration::from_secs(5), poll)
            .await???
            .expect("ordinary control reaches poll");
        release.notify_one();
        let response = completing.await??;
        assert_eq!(
            response.activity_tasks.len(),
            1,
            "completion lost eager activity to poll: {}",
            polled.activity_id
        );
        assert_eq!(polled.activity_id, "ordinary");
        let tokeira_kernel::LoadedRun::Existing(after) = repo.load_run(first.run_key).await? else {
            panic!("run")
        };
        assert_eq!(
            after.transition_seq.0,
            before.transition_seq.0 + 2,
            "one completion commit and one ordinary start"
        );
        assert_eq!(
            after.activities["eager"].started_identity,
            Some(WorkerIdentity("worker-a".into()))
        );
        assert_eq!(after.activities["eager"].stamp, 1);
        Ok(())
    }

    #[tokio::test]
    async fn completion_inline_ordinary_excludes_waiting_normal_poll() -> Result<()> {
        completion_inline_race(false, true).await
    }

    #[tokio::test]
    async fn completion_inline_heartbeat_excludes_waiting_normal_poll() -> Result<()> {
        completion_inline_race(true, true).await
    }

    #[tokio::test]
    async fn completion_without_inline_delivers_to_waiting_normal_poll() -> Result<()> {
        completion_inline_race(true, false).await
    }

    async fn completion_inline_race(heartbeat: bool, return_new: bool) -> Result<()> {
        let (mut service, runtime, namespace_id, workflow_id, run_id) =
            update_test_service().await?;
        let queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: TaskQueueName("queue-a".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("first task");
        if !heartbeat {
            runtime
                .signal_workflow(
                    ExecutionRef {
                        namespace_id,
                        workflow_id,
                        run_id: Some(run_id),
                    },
                    tokeira_kernel::SignalRequest {
                        signal_name: "during-task".into(),
                        input: Payloads::default(),
                        header: None,
                        links: Vec::new(),
                        request: RequestContext::unattributed(OffsetDateTime::now_utc()),
                        now: OffsetDateTime::now_utc(),
                    },
                )
                .await?;
        }
        let tokeira_kernel::LoadedRun::Existing(before) =
            service.repo.load_run(first.run_key).await?
        else {
            panic!("run");
        };
        let committed = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut adapter = RuntimeAdapter::new(runtime.clone());
        adapter.completion_barrier = Some((committed.clone(), release.clone()));
        service.runtime = Arc::new(adapter);
        let poll_runtime = runtime.clone();
        let poll_queue = queue.clone();
        let poll = tokio::spawn(async move {
            poll_runtime
                .poll_workflow_task(
                    poll_queue,
                    WorkerIdentity("worker-b".into()),
                    std::time::Duration::from_secs(60),
                )
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while !runtime
                .broker()
                .queues_with_waiters()
                .await
                .contains(&queue)
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let mut request = scoped_workflow_completion(
            crate::task_token::encode(first.token.clone(), namespace_id)?,
            Vec::new(),
        );
        request.namespace = "default".into();
        request.return_new_workflow_task = return_new;
        request.force_create_new_workflow_task = heartbeat;
        request.sticky = Some(tokeira_kernel::StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName("sticky-a".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        let repo = service.repo.clone();
        let completing = tokio::spawn(async move {
            service
                .respond_workflow_task_completed(&HeaderMap::new(), request)
                .await
        });
        committed.notified().await;
        let tokeira_kernel::LoadedRun::Existing(after) = repo.load_run(first.run_key).await? else {
            panic!("run");
        };
        let atomic_start = after.transition_seq.0 == before.transition_seq.0 + 1
            && after
                .pending_workflow_task
                .as_ref()
                .is_some_and(|pending| pending.started_event_id.is_some());
        let competing_task = if atomic_start {
            assert!(!poll.is_finished(), "B received completion-owned work");
            poll.abort();
            None
        } else {
            tokio::time::timeout(std::time::Duration::from_secs(5), poll)
                .await???
                .map(|task| task.token)
        };
        release.notify_one();
        let response = completing.await??;
        assert_eq!(
            response.workflow_task.is_some(),
            return_new,
            "A must receive its inline task; B received {competing_task:?}"
        );
        assert_eq!(competing_task.is_none(), return_new);
        if return_new {
            assert!(atomic_start, "completion must be the only start commit");
        }
        Ok(())
    }

    #[tokio::test]
    async fn completion_inline_decorates_new_updates_without_releasing_buffered_queries()
    -> Result<()> {
        let (mut service, runtime, namespace_id, workflow_id, run_id) =
            update_test_service().await?;
        let queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: TaskQueueName("queue-a".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let execution = ExecutionRef {
            namespace_id,
            workflow_id,
            run_id: Some(run_id),
        };
        runtime
            .update_workflow(
                execution.clone(),
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "already-sent".to_string(),
                    "handler".to_string(),
                    Payloads::default(),
                ),
                RequestContext {
                    request_id: RequestId("admit-already-sent".into()),
                    ..RequestContext::unattributed(OffsetDateTime::now_utc())
                },
                Duration::seconds(1),
                UpdateWaitPolicy::Admitted,
                0,
                false,
            )
            .await?;
        let first = runtime
            .poll_workflow_task(
                queue,
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("first");
        assert_eq!(
            runtime
                .pending_update_transports(first.run_key, false)
                .len(),
            1
        );
        runtime
            .update_workflow(
                execution.clone(),
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "before-commit".to_string(),
                    "handler".to_string(),
                    Payloads::default(),
                ),
                RequestContext {
                    request_id: RequestId("admit-before-commit".into()),
                    ..RequestContext::unattributed(OffsetDateTime::now_utc())
                },
                Duration::seconds(1),
                UpdateWaitPolicy::Admitted,
                0,
                false,
            )
            .await?;
        let (tx, mut rx) = tokio::sync::oneshot::channel();
        service
            .buffered_queries
            .buffer(
                first.run_key,
                tokeira_runtime::BufferedQuery {
                    query_id: "waiting".into(),
                    query_type: "read".into(),
                    query_args: Payloads::default(),
                    required_barrier: i64::MAX,
                    enqueued_at: std::time::Instant::now(),
                    deadline: OffsetDateTime::now_utc() + Duration::minutes(1),
                    response_tx: tx,
                },
            )
            .expect("buffer");
        let mut request = scoped_workflow_completion(
            crate::task_token::encode(first.token.clone(), namespace_id)?,
            Vec::new(),
        );
        request.namespace = "default".into();
        request.return_new_workflow_task = true;
        request.force_create_new_workflow_task = true;
        let committed = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let mut adapter = RuntimeAdapter::new(runtime.clone());
        adapter.completion_barrier = Some((committed.clone(), release.clone()));
        service.runtime = Arc::new(adapter);
        let service = Arc::new(service);
        let completing = service.clone();
        let handle = tokio::spawn(async move {
            completing
                .respond_workflow_task_completed(&HeaderMap::new(), request)
                .await
        });
        committed.notified().await;
        runtime
            .update_workflow(
                execution,
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "new-admission".to_string(),
                    "handler".to_string(),
                    Payloads::default(),
                ),
                RequestContext {
                    request_id: RequestId("admit-new-admission".into()),
                    ..RequestContext::unattributed(OffsetDateTime::now_utc())
                },
                Duration::seconds(1),
                UpdateWaitPolicy::Admitted,
                0,
                false,
            )
            .await?;
        release.notify_one();
        let response = handle.await??;
        let inline = response.workflow_task.expect("inline");
        assert_eq!(
            inline
                .messages
                .iter()
                .map(|message| message.protocol_instance_id.as_str())
                .collect::<Vec<_>>(),
            ["before-commit"]
        );
        assert!(
            runtime
                .update_registry()
                .snapshot_pending_updates(first.run_key)
                .iter()
                .any(|update| update.update_id == "new-admission")
        );
        assert!(inline.queries.is_empty());
        assert!(service.buffered_queries.has_buffered(first.run_key));
        assert!(matches!(
            rx.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        assert!(
            inline
                .payload
                .history
                .iter()
                .all(|event| event.event_id > first.token.started_event_id)
        );
        Ok(())
    }

    #[tokio::test]
    async fn completion_inline_speculative_history_and_reset_pointer() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: TaskQueueName("queue-a".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let first = runtime
            .poll_workflow_task(
                queue,
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("first");
        let execution = ExecutionRef {
            namespace_id,
            workflow_id,
            run_id: Some(run_id),
        };
        runtime
            .update_workflow(
                execution,
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "update".to_string(),
                    "handler".to_string(),
                    Payloads::default(),
                ),
                RequestContext::unattributed(OffsetDateTime::now_utc()),
                Duration::seconds(1),
                UpdateWaitPolicy::Admitted,
                0,
                false,
            )
            .await?;
        let mut request = scoped_workflow_completion(
            crate::task_token::encode(first.token.clone(), namespace_id)?,
            Vec::new(),
        );
        request.namespace = "default".into();
        request.return_new_workflow_task = true;
        request.sticky = Some(tokeira_kernel::StickySpec {
            legacy_deployment: false,
            queue: TaskQueueName("inline-cache".into()),
            schedule_to_start_timeout: Duration::seconds(5),
        });
        let response = service
            .respond_workflow_task_completed(&HeaderMap::new(), request)
            .await?;
        let inline = response.workflow_task.expect("speculative");
        assert_eq!(inline.started_event_id, response.last_event_id + 2);
        let scheduled = inline
            .payload
            .history
            .iter()
            .find(|event| event.event_id == inline.started_event_id - 1)
            .expect("virtual schedule");
        let tokeira_kernel::HistoryEventKind::WorkflowTaskScheduled { task_queue, .. } =
            &scheduled.kind
        else {
            panic!("schedule");
        };
        assert_eq!(task_queue.0, "inline-cache");
        assert_eq!(
            inline
                .payload
                .history
                .last()
                .expect("virtual start")
                .event_id,
            inline.started_event_id
        );
        let mut reject = scoped_workflow_completion(
            inline.task_token,
            vec![WorkflowCommand::ProtocolMessage {
                message_id: "reject".into(),
                body: tokeira_kernel::UpdateProtocolBody::Rejected {
                    update_id: "update".into(),
                    failure: Payload::new(Vec::new()),
                    has_request: true,
                },
            }],
        );
        reject.namespace = "default".into();
        reject.return_new_workflow_task = true;
        let dropped = service
            .respond_workflow_task_completed(&HeaderMap::new(), reject)
            .await?;
        assert_eq!(dropped.reset_history_event_id, first.token.started_event_id);
        assert_eq!(dropped.last_event_id, response.last_event_id);
        assert!(dropped.workflow_task.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn completion_eager_bypasses_matching_pause_rule() -> Result<()> {
        enable_eager_override()?;
        let (service, runtime, namespace_id, _, _) = update_test_service().await?;
        runtime
            .repo()
            .create_workflow_rule(
                namespace_id,
                tokeira_types::WorkflowRuleRecord {
                    id: "pause".into(),
                    create_time: OffsetDateTime::now_utc(),
                    created_by_identity: "test".into(),
                    description: String::new(),
                    trigger: tokeira_types::WorkflowRuleTrigger::ActivityStart {
                        predicate: "ActivityType = 'work'".into(),
                    },
                    visibility_query: String::new(),
                    actions: vec![tokeira_types::WorkflowRuleAction::ActivityPause],
                    expiration_time: None,
                },
                10,
            )
            .await?;
        let queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: TaskQueueName("queue-a".into()),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("first");
        let command = WorkflowCommand::ScheduleActivity {
            activity_id: "a".into(),
            activity_type: "work".into(),
            task_queue: queue.task_queue,
            input: Payloads::default(),
            header: None,
            request_eager_execution: true,
            use_workflow_build_id: false,
            retry_policy: None,
            deployment: None,
            build_id: None,
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: Some(Duration::minutes(1)),
            heartbeat_timeout: None,
            priority: None,
        };
        let mut req = scoped_workflow_completion(
            crate::task_token::encode(first.token.clone(), namespace_id)?,
            vec![command],
        );
        req.namespace = "default".into();
        let response = service
            .respond_workflow_task_completed(&HeaderMap::new(), req)
            .await?;
        assert_eq!(
            response.activity_tasks.len(),
            1,
            "an eager first start bypasses the pause rule"
        );
        let tokeira_kernel::LoadedRun::Existing(state) =
            runtime.repo().load_run(first.run_key).await?
        else {
            panic!("run")
        };
        assert!(state.activities["a"].pause_info.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn completion_eager_provenance_failure_withholds_only_one_started_activity() -> Result<()>
    {
        enable_eager_override()?;
        let (mut service, runtime, _, _, _) = update_test_service().await?;
        configure_scoped_test_auth(&mut service);
        let (run_key, _, queue) =
            start_scoped_test_workflow(&runtime, "eager-provenance", Duration::seconds(10)).await?;
        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("first");
        let token = crate::task_token::encode(first.token.clone(), queue.namespace_id)?;
        service
            .register_scoped_task_provenance(
                &scoped_edge_context(payments_worker_scope()),
                Action::PollWorkflowTaskQueue,
                &token,
                &first.origin,
                first.started_time + first.workflow_task_timeout,
            )
            .await?;
        service.worker_task_provenance = Arc::new(RefuseFirstProvenanceStore(
            service.worker_task_provenance.clone(),
            std::sync::atomic::AtomicBool::new(true),
        ));
        let commands = ["withheld", "delivered"]
            .into_iter()
            .map(|id| WorkflowCommand::ScheduleActivity {
                activity_id: id.into(),
                activity_type: "work".into(),
                task_queue: queue.task_queue.clone(),
                input: Payloads::default(),
                header: None,
                request_eager_execution: true,
                use_workflow_build_id: true,
                retry_policy: None,
                deployment: queue.deployment.clone(),
                build_id: queue.build_id.clone(),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: Some(Duration::minutes(1)),
                heartbeat_timeout: None,
                priority: None,
            })
            .collect();
        let response = service
            .respond_workflow_task_completed(
                &HeaderMap::new(),
                scoped_workflow_completion(token, commands),
            )
            .await?;
        assert_eq!(response.activity_tasks.len(), 1);
        assert_eq!(response.activity_tasks[0].activity_id, "delivered");
        let tokeira_kernel::LoadedRun::Existing(state) = runtime.repo().load_run(run_key).await?
        else {
            panic!("run")
        };
        assert!(state.activities.values().all(|a| a.started_at.is_some()));
        Ok(())
    }

    #[tokio::test]
    async fn completion_inline_provenance_failure_withholds_started_task() -> Result<()> {
        let (mut service, runtime, _, _, _) = update_test_service().await?;
        configure_scoped_test_auth(&mut service);
        let (run_key, _, queue) =
            start_scoped_test_workflow(&runtime, "withheld-inline-token", Duration::seconds(10))
                .await?;
        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("worker-a".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("first task");
        let token = crate::task_token::encode(first.token.clone(), queue.namespace_id)?;
        service
            .register_scoped_task_provenance(
                &scoped_edge_context(payments_worker_scope()),
                Action::PollWorkflowTaskQueue,
                &token,
                &first.origin,
                first.started_time + first.workflow_task_timeout,
            )
            .await?;
        service.worker_task_provenance = Arc::new(RefuseNewProvenanceStore(
            service.worker_task_provenance.clone(),
        ));
        let mut request = scoped_workflow_completion(token, Vec::new());
        request.return_new_workflow_task = true;
        request.force_create_new_workflow_task = true;
        request.versioning_behavior = tokeira_kernel::VersioningBehavior::AutoUpgrade;
        request.completion_deployment = tokeira_runtime::CompletionDeployment::VersionedOptions;
        request.deployment_version = Some(tokeira_kernel::WorkerDeploymentVersionRef {
            deployment_name: "payments".into(),
            build_id: "build-a".into(),
        });
        let response = service
            .respond_workflow_task_completed(&HeaderMap::new(), request)
            .await?;
        assert!(response.workflow_task.is_none());
        let tokeira_kernel::LoadedRun::Existing(state) = runtime.repo().load_run(run_key).await?
        else {
            panic!("run");
        };
        let pending = state
            .pending_workflow_task
            .expect("withheld task stays pending");
        assert_ne!(pending.logical_seq, first.token.logical_seq);
        assert!(pending.started_event_id.is_some());
        assert!(
            runtime
                .broker()
                .try_claim_workflow_task(&queue, run_key)
                .await
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn scoped_provenance_failures_map_before_task_exposure_or_runtime_use() -> Result<()> {
        let (service, _runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let service = service.with_worker_task_provenance(Arc::new(UnavailableProvenanceStore));
        let context = scoped_edge_context(payments_worker_scope());
        let token = b"unexposed-task-token";
        let origin = scoped_activity_origin();

        let insert_error = service
            .register_scoped_task_provenance(
                &context,
                Action::PollActivityTaskQueue,
                token,
                &origin,
                OffsetDateTime::now_utc() + Duration::minutes(1),
            )
            .await
            .expect_err("unavailable insert must withhold");
        assert!(matches!(insert_error, EdgeError::ServiceUnavailable(_)));

        let lookup_error = service
            .authorize_scoped_task_token(&context, Action::RespondActivityTaskCompleted, token)
            .await
            .expect_err("unavailable lookup must deny before runtime");
        assert!(matches!(lookup_error, EdgeError::ServiceUnavailable(_)));
        Ok(())
    }

    #[tokio::test]
    async fn withheld_workflow_token_recovers_through_authoritative_task_timeout() -> Result<()> {
        let (service, runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let service = service.with_worker_task_provenance(Arc::new(UnavailableProvenanceStore));
        let (run_key, _run_id, queue) =
            start_scoped_test_workflow(&runtime, "withheld-token-recovery", Duration::ZERO).await?;
        let namespace_id = queue.namespace_id;

        let first = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("worker-a".to_owned()),
                tokio::time::Duration::from_secs(1),
            )
            .await?
            .expect("initial task");
        let token = crate::task_token::encode(first.token.clone(), namespace_id)?;
        let evidence_error = service
            .register_scoped_task_provenance(
                &scoped_edge_context(payments_worker_scope()),
                Action::PollWorkflowTaskQueue,
                &token,
                &first.origin,
                first.started_time + first.workflow_task_timeout,
            )
            .await
            .expect_err("failed evidence insertion must withhold the token");
        assert!(matches!(evidence_error, EdgeError::ServiceUnavailable(_)));

        let recovered = tokio::time::timeout(
            tokio::time::Duration::from_secs(3),
            runtime.poll_workflow_task(
                queue,
                WorkerIdentity("worker-b".to_owned()),
                tokio::time::Duration::from_secs(3),
            ),
        )
        .await
        .expect("the timeout scanner should redispatch the withheld task")?
        .expect("redispatched task");
        assert_eq!(recovered.run_key, run_key);
        assert!(recovered.token.attempt > first.token.attempt);
        Ok(())
    }

    pub(crate) async fn started_heartbeat_activity() -> Result<(
        WorkflowService,
        Arc<TokeiraRuntime<InMemoryStore>>,
        WorkflowId,
        RunId,
        tokeira_types::ActivityTaskToken,
    )> {
        started_workflow_activities(&[1]).await
    }

    pub(crate) async fn started_workflow_activities(
        initial_intervals: &[i64],
    ) -> Result<(
        WorkflowService,
        Arc<TokeiraRuntime<InMemoryStore>>,
        WorkflowId,
        RunId,
        tokeira_types::ActivityTaskToken,
    )> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let task = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".to_string()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-a".to_string()),
                tokio::time::Duration::from_secs(1),
            )
            .await?
            .expect("workflow task");
        runtime
            .complete_workflow_task(tokeira_kernel::WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: task.token,
                identity: WorkerIdentity("worker-a".to_string()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: initial_intervals
                    .iter()
                    .enumerate()
                    .map(|(index, &initial)| WorkflowCommand::ScheduleActivity {
                        activity_id: format!("activity-{}", index + 1),
                        activity_type: "activity-type".to_string(),
                        task_queue: TaskQueueName("activity-q".to_string()),
                        input: Payloads(vec![Payload::new(b"input")]),
                        header: None,
                        request_eager_execution: false,
                        use_workflow_build_id: false,
                        retry_policy: Some(tokeira_types::RetryPolicy {
                            initial_interval: Duration::seconds(initial),
                            backoff_coefficient: 2.0,
                            maximum_interval: None,
                            maximum_attempts: 0,
                            non_retryable_error_types: Vec::new(),
                        }),
                        deployment: None,
                        build_id: None,
                        schedule_to_close_timeout: Some(Duration::minutes(5)),
                        schedule_to_start_timeout: None,
                        start_to_close_timeout: Some(Duration::minutes(1)),
                        heartbeat_timeout: Some(Duration::seconds(20)),
                        priority: None,
                    })
                    .collect(),
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
                now: OffsetDateTime::now_utc(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
            .await?;
        let task = runtime
            .poll_activity_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("activity-q".to_string()),
                    task_kind: TaskKind::Activity,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-b".to_string()),
                tokio::time::Duration::from_secs(1),
            )
            .await?
            .expect("activity task");

        Ok((service, runtime, workflow_id, run_id, task.token))
    }

    #[tokio::test]
    async fn failed_by_id_records_the_heartbeat_details_it_carries() -> Result<()> {
        // v1.32.0's frontend forwards `last_heartbeat_details` on
        // RespondActivityTaskFailedById
        // (`service/frontend/workflow_handler.go:2028-2033 @ v1.32.0`) and history
        // saves it as the activity's progress
        // (`service/history/api/respondactivitytaskfailed/api.go:87-95 @ v1.32.0`),
        // so the retry carries the progress reported with the failure, not the
        // last heartbeat's.
        let (service, runtime, workflow_id, run_id, token) = started_heartbeat_activity().await?;
        let run_key = token.run_key;
        let payload = |data: &[u8]| Payload {
            metadata: Default::default(),
            data: data.to_vec(),
            external_payloads: Vec::new(),
        };
        let headers = HeaderMap::new();
        let run_id = Some(run_id.0.to_string());
        service
            .record_activity_task_heartbeat_by_id(
                &headers,
                crate::translate::RecordActivityTaskHeartbeatByIdRequest {
                    namespace: "default".to_string(),
                    workflow_id: workflow_id.0.clone(),
                    run_id: run_id.clone(),
                    activity_id: "activity-1".to_string(),
                    details: Some(Payloads(vec![payload(b"heartbeat")])),
                    identity: "worker-b".to_string(),
                },
            )
            .await?;
        let tokeira_kernel::LoadedRun::Existing(heartbeated) =
            runtime.repo().load_run(run_key).await?
        else {
            panic!("run exists");
        };
        let heartbeated = heartbeated.activities["activity-1"].clone();
        assert!(heartbeated.last_heartbeat_at.is_some());

        // The proto request carries details; its translation keeps them.
        let request = crate::grpc::translate::respond_activity_failed_by_id_to_edge(
            tokeira_proto::workflowservice::RespondActivityTaskFailedByIdRequest {
                namespace: "default".to_string(),
                workflow_id: workflow_id.0.clone(),
                run_id: run_id.clone().unwrap_or_default(),
                activity_id: "activity-1".to_string(),
                failure: Some(tokeira_proto::failure::Failure {
                    message: "retryable".to_string(),
                    ..Default::default()
                }),
                identity: "worker-b".to_string(),
                last_heartbeat_details: Some(
                    tokeira_proto::conversions::common::payloads_from_domain(&Payloads(vec![
                        payload(b"reported-with-failure"),
                    ])),
                ),
                ..Default::default()
            },
        )
        .expect("failure translates");
        service
            .respond_activity_task_failed_by_id(&headers, request)
            .await?;

        let tokeira_kernel::LoadedRun::Existing(after) = runtime.repo().load_run(run_key).await?
        else {
            panic!("run exists");
        };
        let retried = &after.activities["activity-1"];
        assert_eq!(retried.attempt, 2);
        assert_eq!(
            heartbeated.heartbeat_details,
            Some(Payloads(vec![payload(b"heartbeat")]))
        );
        assert_eq!(
            retried.heartbeat_details,
            Some(Payloads(vec![payload(b"reported-with-failure")]))
        );
        assert!(retried.last_heartbeat_at >= heartbeated.last_heartbeat_at);
        Ok(())
    }

    /// A database that doesn't answer: any call, or only the calls of one method.
    #[derive(Debug, Default)]
    pub(crate) struct Outage(std::sync::Mutex<Option<&'static str>>);

    impl Outage {
        pub(crate) fn only(&self, method: &'static str) {
            *self.0.lock().unwrap() = Some(method);
        }
    }

    #[async_trait]
    impl StoreHook for Outage {
        async fn before(&self, call: &StoreCall) -> StoreDecision {
            if self
                .0
                .lock()
                .unwrap()
                .is_none_or(|only| only == call.method)
            {
                StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
            } else {
                StoreDecision::Apply
            }
        }
        fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
        fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
    }

    // Both kinds of call only pass on what v1.32.0's store answers
    // (common/persistence/sql/execution.go:229 and
    // common/persistence/sql/metadata.go:106,269 @ v1.32.0).
    #[tokio::test]
    async fn by_id_calls_and_rule_calls_are_unavailable_while_the_store_is_away() -> Result<()> {
        let (mut service, _, _, workflow_id, run_id) = update_test_service().await?;
        let store = Arc::new(HookedRepository::new(
            Arc::new(InMemoryStore::default()),
            Arc::new(Outage::default()),
        ));
        // A new runtime asks the store whether it is ready.
        let runtime = in_task(TaskKey::root("new runtime"), async {
            TokeiraRuntime::new(
                store.clone(),
                1,
                LaneConfig::default(),
                TimerScannerConfig::default(),
                WorkflowTimeoutScannerConfig::default(),
            )
        })
        .await;
        service.runtime = Arc::new(RuntimeAdapter::new(Arc::new(runtime)));
        service.workflow_rules = super::WorkflowRuleStore::new(store);
        let headers = HeaderMap::new();
        let namespace = || "default".to_string();
        let rule = tokeira_proto::public::temporal::api::rules::v1::WorkflowRuleSpec {
            id: "rule".into(),
            ..Default::default()
        };
        let errors = in_task(TaskKey::root("away"), async {
            [
                service
                    .record_activity_task_heartbeat_by_id(
                        &headers,
                        crate::translate::RecordActivityTaskHeartbeatByIdRequest {
                            namespace: namespace(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: Some(run_id.0.to_string()),
                            activity_id: "activity".into(),
                            details: None,
                            identity: "worker".into(),
                        },
                    )
                    .await
                    .map(drop),
                service
                    .respond_activity_task_completed_by_id(
                        &headers,
                        crate::translate::RespondActivityTaskCompletedByIdRequest {
                            namespace: namespace(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: Some(run_id.0.to_string()),
                            activity_id: "activity".into(),
                            result: Payloads::default(),
                            identity: "worker".into(),
                        },
                    )
                    .await
                    .map(drop),
                service
                    .create_workflow_rule(&headers, namespace(), rule, "a".into(), "b".into())
                    .await
                    .map(drop),
                service
                    .describe_workflow_rule(&headers, namespace(), "rule".into())
                    .await
                    .map(drop),
                service
                    .delete_workflow_rule(&headers, namespace(), "rule".into())
                    .await,
                service
                    .list_workflow_rules(&headers, namespace())
                    .await
                    .map(drop),
            ]
        })
        .await;
        for (call, answer) in errors.into_iter().enumerate() {
            assert!(
                matches!(answer, Err(EdgeError::StoreUnavailable(_))),
                "call {call}: {answer:?}"
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn by_id_activity_calls_on_a_closed_run_answer_workflow_completed() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let task = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".to_string()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-a".to_string()),
                tokio::time::Duration::from_secs(1),
            )
            .await?
            .expect("workflow task");
        let payload = |data: &[u8]| Payload {
            metadata: Default::default(),
            data: data.to_vec(),
            external_payloads: Vec::new(),
        };
        // Scheduling the activity and completing in one task closes the run
        // with the activity still pending.
        runtime
            .complete_workflow_task(tokeira_kernel::WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: task.token,
                identity: WorkerIdentity("worker-a".to_string()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![
                    WorkflowCommand::ScheduleActivity {
                        activity_id: "activity-1".to_string(),
                        activity_type: "activity-type".to_string(),
                        task_queue: TaskQueueName("activity-q".to_string()),
                        input: Payloads(vec![payload(b"input")]),
                        header: None,
                        request_eager_execution: false,
                        use_workflow_build_id: false,
                        retry_policy: None,
                        deployment: None,
                        build_id: None,
                        schedule_to_close_timeout: Some(Duration::minutes(5)),
                        schedule_to_start_timeout: Some(Duration::seconds(30)),
                        start_to_close_timeout: Some(Duration::minutes(1)),
                        heartbeat_timeout: Some(Duration::seconds(20)),
                        priority: None,
                    },
                    WorkflowCommand::CompleteWorkflow {
                        result: Payloads(vec![payload(b"done")]),
                    },
                ],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
                now: OffsetDateTime::now_utc(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
            .await?;

        let headers = HeaderMap::new();
        let run_id = Some(run_id.0.to_string());
        for activity_id in ["activity-1", "missing-activity"] {
            let errors = [
                service
                    .record_activity_task_heartbeat_by_id(
                        &headers,
                        crate::translate::RecordActivityTaskHeartbeatByIdRequest {
                            namespace: "default".to_string(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: run_id.clone(),
                            activity_id: activity_id.to_string(),
                            details: None,
                            identity: "worker-b".to_string(),
                        },
                    )
                    .await
                    .map(|_| ())
                    .expect_err("heartbeat by id"),
                service
                    .respond_activity_task_completed_by_id(
                        &headers,
                        crate::translate::RespondActivityTaskCompletedByIdRequest {
                            namespace: "default".to_string(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: run_id.clone(),
                            activity_id: activity_id.to_string(),
                            result: Payloads(vec![payload(b"result")]),
                            identity: "worker-b".to_string(),
                        },
                    )
                    .await
                    .map(|_| ())
                    .expect_err("completed by id"),
                service
                    .respond_activity_task_failed_by_id(
                        &headers,
                        crate::translate::RespondActivityTaskFailedByIdRequest {
                            namespace: "default".to_string(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: run_id.clone(),
                            activity_id: activity_id.to_string(),
                            failure: payload(b"failure"),
                            failure_classification: tokeira_runtime::retry::ActivityFailure::Other,
                            last_heartbeat_details: None,
                            identity: "worker-b".to_string(),
                        },
                    )
                    .await
                    .map(|_| ())
                    .expect_err("failed by id"),
                service
                    .respond_activity_task_canceled_by_id(
                        &headers,
                        crate::translate::RespondActivityTaskCanceledByIdRequest {
                            namespace: "default".to_string(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: run_id.clone(),
                            activity_id: activity_id.to_string(),
                            details: None,
                            identity: "worker-b".to_string(),
                        },
                    )
                    .await
                    .map(|_| ())
                    .expect_err("canceled by id"),
            ];
            for error in errors {
                assert!(
                    matches!(
                        &error,
                        EdgeError::NotFound(message)
                            if message == "workflow execution already completed"
                    ),
                    "{activity_id}: {error:?}"
                );
            }
        }
        Ok(())
    }

    // A response by ID to an attempt no worker started is a missing task,
    // except a completion, which records the start itself
    // (service/history/api/activity_util.go:58-67,
    // service/history/api/respondactivitytaskcompleted/api.go:84-112 @ v1.32.0).
    #[tokio::test]
    async fn by_id_activity_calls_on_an_unstarted_attempt() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let task = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id,
                    task_queue: TaskQueueName("queue-a".to_string()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("worker-a".to_string()),
                tokio::time::Duration::from_secs(1),
            )
            .await?
            .expect("workflow task");
        let run_key = task.run_key;
        let payload = |data: &[u8]| Payload {
            metadata: Default::default(),
            data: data.to_vec(),
            external_payloads: Vec::new(),
        };
        runtime
            .complete_workflow_task(tokeira_kernel::WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: task.token,
                identity: WorkerIdentity("worker-a".to_string()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::ScheduleActivity {
                    activity_id: "activity-1".to_string(),
                    activity_type: "activity-type".to_string(),
                    task_queue: TaskQueueName("activity-q".to_string()),
                    input: Payloads(vec![payload(b"input")]),
                    header: None,
                    request_eager_execution: false,
                    use_workflow_build_id: false,
                    retry_policy: Some(tokeira_types::RetryPolicy {
                        initial_interval: Duration::seconds(1),
                        backoff_coefficient: 2.0,
                        maximum_interval: Some(Duration::seconds(10)),
                        maximum_attempts: 3,
                        non_retryable_error_types: Vec::new(),
                    }),
                    deployment: None,
                    build_id: None,
                    schedule_to_close_timeout: Some(Duration::minutes(5)),
                    schedule_to_start_timeout: Some(Duration::seconds(30)),
                    start_to_close_timeout: Some(Duration::minutes(1)),
                    heartbeat_timeout: Some(Duration::seconds(20)),
                    priority: None,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
                now: OffsetDateTime::now_utc(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
            .await?;
        let before = service.repo.load_run(run_key).await?;
        let history = service.repo.read_history_to_end(run_key, 0).await?;

        let headers = HeaderMap::new();
        let run_id = Some(run_id.0.to_string());
        let failed_by_id = |classification| {
            service.respond_activity_task_failed_by_id(
                &headers,
                crate::translate::RespondActivityTaskFailedByIdRequest {
                    namespace: "default".to_string(),
                    workflow_id: workflow_id.0.clone(),
                    run_id: run_id.clone(),
                    activity_id: "activity-1".to_string(),
                    failure: payload(b"failure"),
                    failure_classification: classification,
                    last_heartbeat_details: None,
                    identity: "worker-b".to_string(),
                },
            )
        };
        let errors = [
            (
                "heartbeat",
                service
                    .record_activity_task_heartbeat_by_id(
                        &headers,
                        crate::translate::RecordActivityTaskHeartbeatByIdRequest {
                            namespace: "default".to_string(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: run_id.clone(),
                            activity_id: "activity-1".to_string(),
                            details: None,
                            identity: "worker-b".to_string(),
                        },
                    )
                    .await
                    .map(|_| ())
                    .expect_err("heartbeat by id"),
            ),
            (
                "retrying failure",
                failed_by_id(tokeira_runtime::retry::ActivityFailure::Other)
                    .await
                    .map(|_| ())
                    .expect_err("retrying failure by id"),
            ),
            (
                "failure",
                failed_by_id(tokeira_runtime::retry::ActivityFailure::Application {
                    error_type: "fatal".to_string(),
                    non_retryable: true,
                    next_retry_delay: None,
                })
                .await
                .map(|_| ())
                .expect_err("terminal failure by id"),
            ),
            (
                "cancellation",
                service
                    .respond_activity_task_canceled_by_id(
                        &headers,
                        crate::translate::RespondActivityTaskCanceledByIdRequest {
                            namespace: "default".to_string(),
                            workflow_id: workflow_id.0.clone(),
                            run_id: run_id.clone(),
                            activity_id: "activity-1".to_string(),
                            details: None,
                            identity: "worker-b".to_string(),
                        },
                    )
                    .await
                    .map(|_| ())
                    .expect_err("canceled by id"),
            ),
        ];
        for (call, error) in errors {
            assert!(
                matches!(
                    &error,
                    EdgeError::NotFound(message)
                        if message == "invalid activityID or activity already timed out or \
                                       invoking workflow is completed"
                ),
                "{call}: {error:?}"
            );
        }
        assert_eq!(service.repo.load_run(run_key).await?, before);
        assert_eq!(service.repo.read_history_to_end(run_key, 0).await?, history);

        service
            .respond_activity_task_completed_by_id(
                &headers,
                crate::translate::RespondActivityTaskCompletedByIdRequest {
                    namespace: "default".to_string(),
                    workflow_id: workflow_id.0.clone(),
                    run_id: run_id.clone(),
                    activity_id: "activity-1".to_string(),
                    result: Payloads(vec![payload(b"result")]),
                    identity: "worker-b".to_string(),
                },
            )
            .await?;
        let completed = service.repo.read_history_to_end(run_key, 0).await?;
        let started_event_id = completed
            .iter()
            .find_map(|event| match &event.kind {
                tokeira_kernel::HistoryEventKind::ActivityTaskStarted { identity, .. } => {
                    assert_eq!(identity.0, "worker-b", "the completing caller starts it");
                    Some(event.event_id)
                }
                _ => None,
            })
            .expect("the completion records the start");
        assert!(completed.iter().any(|event| matches!(
            &event.kind,
            tokeira_kernel::HistoryEventKind::ActivityTaskCompleted {
                started_event_id: recorded,
                ..
            } if *recorded == started_event_id
        )));
        Ok(())
    }

    // Authorization comes before the task-queue check, as v1.32.0's interceptors come
    // before its handler: a scoped worker polling without a task queue is denied, not told
    // the queue is missing.
    #[tokio::test]
    async fn scoped_poll_without_a_task_queue_is_denied_before_validation() -> Result<()> {
        let (mut service, _runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        configure_scoped_test_auth(&mut service);
        let denied = service
            .poll_workflow_task_queue(
                &HeaderMap::new(),
                PollWorkflowTaskQueueRequest {
                    namespace: "payments".to_owned(),
                    task_queue: String::new(),
                    task_queue_present: false,
                    normal_task_queue: None,
                    is_sticky: false,
                    worker_identity: "worker-a".to_owned(),
                    worker_instance_key: "worker-instance-a".to_owned(),
                    worker_control_task_queue: "worker-control-a".to_owned(),
                    scoped_versioned: false,
                    versioning: Default::default(),
                    deployment: None,
                    build_id: None,
                    sticky_run: None,
                    timeout: std::time::Duration::from_secs(1),
                    caller_deadline: Some(
                        tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                    ),
                    sticky_ttl: std::time::Duration::from_secs(10),
                },
            )
            .await
            .expect_err("a scoped worker may not poll an unnamed queue");
        assert!(
            matches!(denied, EdgeError::PermissionDenied { .. }),
            "{denied:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn scoped_completion_rejects_cross_namespace_atomically_and_preserves_optional_work()
    -> Result<()> {
        let (mut service, runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        configure_scoped_test_auth(&mut service);
        let (run_key, _run_id, workflow_queue) = start_scoped_test_workflow(
            &runtime,
            "scoped-completion-boundaries",
            Duration::seconds(10),
        )
        .await?;
        let poll = service
            .poll_workflow_task_queue(
                &HeaderMap::new(),
                PollWorkflowTaskQueueRequest {
                    namespace: "payments".to_owned(),
                    task_queue: workflow_queue.task_queue.0.clone(),
                    task_queue_present: true,
                    normal_task_queue: None,
                    is_sticky: false,
                    worker_identity: "worker-a".to_owned(),
                    worker_instance_key: "worker-instance-a".to_owned(),
                    worker_control_task_queue: "worker-control-a".to_owned(),
                    scoped_versioned: true,
                    versioning: crate::translate::PollVersioning {
                        deployment_options: Some(Default::default()),
                        ..Default::default()
                    },
                    deployment: workflow_queue.deployment.clone(),
                    build_id: workflow_queue.build_id.clone(),
                    sticky_run: None,
                    timeout: std::time::Duration::from_secs(1),
                    caller_deadline: Some(
                        tokio::time::Instant::now() + std::time::Duration::from_secs(70),
                    ),
                    sticky_ttl: std::time::Duration::from_secs(10),
                },
            )
            .await?
            .expect("scoped Workflow Task");
        let tokeira_kernel::LoadedRun::Existing(before) = runtime.repo().load_run(run_key).await?
        else {
            anyhow::bail!("scoped Workflow run disappeared before completion");
        };

        let cross_namespace = WorkflowCommand::StartChildWorkflow {
            inherit_build_id: false,
            versioning_override: None,
            child_workflow_id: WorkflowId("cross-namespace-child".to_owned()),
            namespace_id: ResolvedNamespace::active("other").namespace_id,
            namespace: Some("other".to_owned()),
            workflow_type: WorkflowType("child-type".to_owned()),
            task_queue: TaskQueueName("other-queue".to_owned()),
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            cron_schedule: None,
            parent_close_policy: ParentClosePolicy::Terminate,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            priority: None,
        };
        let recorder = metrics_util::debugging::DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let metrics_guard = metrics::set_default_local_recorder(&recorder);
        let denied = service
            .respond_workflow_task_completed(
                &HeaderMap::new(),
                scoped_workflow_completion(poll.task_token.clone(), vec![cross_namespace.clone()]),
            )
            .await
            .expect_err("cross-namespace command must reject the whole completion");
        drop(metrics_guard);
        assert!(matches!(denied, EdgeError::PermissionDenied { .. }));
        // The scoped check answers before every history check: the command
        // sequence and the task match.
        let (mut stale, stale_namespace) =
            crate::task_token::decode::<tokeira_types::WorkflowTaskToken>(&poll.task_token)?;
        stale.attempt += 1;
        let stale = crate::task_token::encode(stale, stale_namespace.expect("a namespaced token"))?;
        for (token, commands) in [
            (
                poll.task_token.clone(),
                vec![
                    WorkflowCommand::CompleteWorkflow {
                        result: Payloads::default(),
                    },
                    cross_namespace.clone(),
                ],
            ),
            (stale, vec![cross_namespace.clone()]),
        ] {
            let denied = service
                .respond_workflow_task_completed(
                    &HeaderMap::new(),
                    scoped_workflow_completion(token, commands),
                )
                .await
                .expect_err("the scoped check answers first");
            assert!(
                matches!(denied, EdgeError::PermissionDenied { .. }),
                "{denied:?}"
            );
        }
        let counted = |name: &str, label: (&str, &str)| {
            snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter(|(key, ..)| {
                    key.key().name() == name
                        && key.key().labels().any(|l| (l.key(), l.value()) == label)
                })
                .map(|(.., value)| match value {
                    metrics_util::debugging::DebugValue::Counter(count) => count,
                    other => panic!("{name} is not a counter: {other:?}"),
                })
                .sum::<u64>()
        };
        assert_eq!(
            counted(
                crate::metrics::GRPC_REQUEST_TOTAL,
                ("method", "respond_workflow_task_completed")
            ),
            1
        );
        assert_eq!(
            counted(
                crate::metrics::GRPC_ERROR_TOTAL,
                ("error_code", "permission_denied")
            ),
            1
        );
        assert_eq!(
            counted(
                crate::metrics::SCOPED_WORKER_AUTHORIZATION_DENIED_TOTAL,
                ("api_name", Action::RespondWorkflowTaskCompleted.api_name())
            ),
            1
        );
        let tokeira_kernel::LoadedRun::Existing(after_denial) =
            runtime.repo().load_run(run_key).await?
        else {
            anyhow::bail!("scoped Workflow run disappeared after denied completion");
        };
        assert_eq!(after_denial.transition_seq, before.transition_seq);
        assert_eq!(after_denial.last_event_id, before.last_event_id);
        assert_eq!(
            after_denial.pending_workflow_task,
            before.pending_workflow_task
        );

        let activity_queue = tokeira_types::QueueKey {
            namespace_id: workflow_queue.namespace_id,
            task_queue: TaskQueueName("other-worker".to_owned()),
            task_kind: TaskKind::Activity,
            deployment: workflow_queue.deployment.clone(),
            build_id: workflow_queue.build_id.clone(),
        };
        let same_namespace = WorkflowCommand::ScheduleActivity {
            activity_id: "activity-a".to_owned(),
            activity_type: "activity-type".to_owned(),
            task_queue: activity_queue.task_queue.clone(),
            input: Payloads::default(),
            header: None,
            request_eager_execution: true,
            use_workflow_build_id: false,
            retry_policy: None,
            deployment: activity_queue.deployment.clone(),
            build_id: activity_queue.build_id.clone(),
            schedule_to_close_timeout: Some(Duration::seconds(30)),
            schedule_to_start_timeout: None,
            start_to_close_timeout: Some(Duration::seconds(10)),
            heartbeat_timeout: None,
            priority: None,
        };
        let completed = service
            .respond_workflow_task_completed(
                &HeaderMap::new(),
                scoped_workflow_completion(poll.task_token, vec![same_namespace]),
            )
            .await?;
        assert!(
            completed.activity_tasks.is_empty(),
            "an out-of-scope eager return must be withheld"
        );

        let tokeira_kernel::LoadedRun::Existing(after_completion) =
            runtime.repo().load_run(run_key).await?
        else {
            anyhow::bail!("scoped Workflow run disappeared after completion");
        };
        let activity = after_completion
            .activities
            .get("activity-a")
            .expect("same-namespace command must durably schedule the Activity");
        assert_eq!(activity.task_queue, activity_queue.task_queue);
        assert_eq!(activity.deployment, activity_queue.deployment);
        assert_eq!(activity.build_id, activity_queue.build_id);
        assert!(
            activity.started_at.is_none(),
            "withholding an optional return must not claim the durable Activity"
        );
        Ok(())
    }

    #[tokio::test]
    async fn scoped_provenance_requires_a_nonexpired_exact_record() -> Result<()> {
        let (service, _runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let store = Arc::new(InMemoryStore::default());
        let service = service.with_worker_task_provenance(store.clone());
        let context = scoped_edge_context(payments_worker_scope());
        let origin = scoped_activity_origin();

        let missing = service
            .authorize_scoped_task_token(&context, Action::RespondActivityTaskCompleted, b"missing")
            .await
            .expect_err("missing provenance");
        assert!(matches!(missing, EdgeError::PermissionDenied { .. }));

        let expired_token = b"expired";
        store
            .put(WorkerTaskProvenance {
                token_digest: worker_task_token_digest(expired_token),
                origin,
                expires_at: OffsetDateTime::now_utc() - Duration::seconds(1),
                created_at: OffsetDateTime::now_utc() - Duration::minutes(1),
            })
            .await
            .expect("insert expired fixture");
        let expired = service
            .authorize_scoped_task_token(
                &context,
                Action::RespondActivityTaskCompleted,
                expired_token,
            )
            .await
            .expect_err("expired provenance");
        assert!(matches!(expired, EdgeError::PermissionDenied { .. }));
        Ok(())
    }

    #[tokio::test]
    async fn scoped_provenance_survives_edge_reconstruction_and_deletes_only_at_terminal_use()
    -> Result<()> {
        let store = Arc::new(InMemoryStore::default());
        let (first, _runtime, _namespace_id, _workflow_id, _run_id) = update_test_service().await?;
        let first = first.with_worker_task_provenance(store.clone());
        let context = scoped_edge_context(payments_worker_scope());
        let token = b"reconstructed-edge-task";
        let origin = scoped_activity_origin();
        let expires_at = OffsetDateTime::now_utc() + Duration::minutes(1);

        first
            .register_scoped_task_provenance(
                &context,
                Action::PollActivityTaskQueue,
                token,
                &origin,
                expires_at,
            )
            .await?;
        let heartbeat_digest = first
            .authorize_scoped_task_token(&context, Action::RecordActivityTaskHeartbeat, token)
            .await?
            .expect("scoped heartbeat should resolve provenance");
        assert!(
            store
                .get(heartbeat_digest)
                .await
                .expect("retained heartbeat evidence")
                .is_some(),
            "a non-terminal heartbeat must retain task provenance"
        );

        let (reconstructed, _runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let reconstructed = reconstructed.with_worker_task_provenance(store.clone());
        let terminal_digest = reconstructed
            .authorize_scoped_task_token(&context, Action::RespondActivityTaskCompleted, token)
            .await?
            .expect("a reconstructed edge should use the shared durable evidence");
        reconstructed
            .delete_consumed_task_provenance(
                Some(terminal_digest),
                Action::RespondActivityTaskCompleted,
            )
            .await;
        assert!(
            store
                .get(terminal_digest)
                .await
                .expect("terminal deletion lookup")
                .is_none(),
            "terminal task use must remove authorization evidence"
        );
        Ok(())
    }

    #[tokio::test]
    async fn scoped_provenance_conflict_is_internal_and_ordinary_identity_never_writes()
    -> Result<()> {
        let (service, _runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let store = Arc::new(InMemoryStore::default());
        let service = service.with_worker_task_provenance(store.clone());
        let context = scoped_edge_context(payments_worker_scope());
        let token = b"conflicting-token";
        let expires_at = OffsetDateTime::now_utc() + Duration::minutes(1);
        let origin = scoped_activity_origin();
        service
            .register_scoped_task_provenance(
                &context,
                Action::PollActivityTaskQueue,
                token,
                &origin,
                expires_at,
            )
            .await?;
        let mut conflicting_origin = origin;
        conflicting_origin.build_id = BuildId("other-build".to_owned());
        let conflict = service
            .register_scoped_task_provenance(
                &context,
                Action::PollActivityTaskQueue,
                token,
                &conflicting_origin,
                expires_at,
            )
            .await
            .expect_err("digest conflict");
        assert!(matches!(conflict, EdgeError::Internal(_)));

        let (ordinary_service, _runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        ordinary_service
            .with_worker_task_provenance(Arc::new(UnavailableProvenanceStore))
            .register_scoped_task_provenance(
                &test_edge_context(),
                Action::PollActivityTaskQueue,
                b"ordinary-token",
                &scoped_activity_origin(),
                expires_at,
            )
            .await
            .expect("ordinary identity bypasses provenance");
        Ok(())
    }

    #[tokio::test]
    async fn admitted_worker_poll_records_deployment_liveness_in_the_shared_registry() -> Result<()>
    {
        let (service, _runtime, namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let deployment = DeploymentId("deployment-a".to_string());
        let build_id = BuildId("build-a".to_string());
        let observed_after = OffsetDateTime::now_utc();
        let polled = |task_class| {
            service
                .worker_registry()
                .has_recent_poller_for_deployment_version_on_task_queue(
                    namespace_id,
                    &deployment,
                    &build_id,
                    Some(&TaskQueueName("queue-a".to_string())),
                    Some(task_class),
                    observed_after,
                    Duration::ZERO,
                )
        };

        for task_class in [
            WorkerTaskClass::Workflow,
            WorkerTaskClass::Activity,
            WorkerTaskClass::Nexus,
        ] {
            assert!(!polled(task_class));
            service.record_worker_poll(
                namespace_id,
                "queue-a",
                task_class,
                "worker-a",
                Some(&deployment),
                Some(&build_id),
            );
            assert!(polled(task_class));
        }
        Ok(())
    }

    fn update_request(
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
        wait_policy: UpdateWaitPolicyDto,
        update_id: &str,
    ) -> UpdateWorkflowExecutionRequest {
        UpdateWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: workflow_id.0.clone(),
            run_id: run_id.map(|id| id.0.to_string()),
            first_execution_run_id: None,
            update_id: update_id.to_string(),
            request_id: String::new(),
            completion_callbacks: Vec::new(),
            links: Vec::new(),
            update_name: "update-handler".to_string(),
            input: Some(Payloads(vec![Payload {
                metadata: Default::default(),
                data: b"input".to_vec(),
                external_payloads: Vec::new(),
            }])),
            header: None,
            identity: None,
            wait_policy,
            timeout: std::time::Duration::from_millis(20),
            request_bytes: 0,
            callbacks_without_request_id: false,
        }
    }

    fn signal_request(
        workflow_id: &WorkflowId,
        run_id: Option<String>,
    ) -> SignalWorkflowExecutionRequest {
        signal_request_with_request_id(workflow_id, run_id, "signal-1")
    }

    fn signal_request_with_request_id(
        workflow_id: &WorkflowId,
        run_id: Option<String>,
        request_id: &str,
    ) -> SignalWorkflowExecutionRequest {
        SignalWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: workflow_id.0.clone(),
            run_id,
            signal_name: "poke".to_string(),
            input: Payloads::default(),
            header: None,
            links: Vec::new(),
            request_id: Some(request_id.to_string()),
            identity: Some("tester".to_string()),
            now: None,
        }
    }

    fn start_request_for(
        workflow_id: &WorkflowId,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy,
        request_id: &str,
    ) -> crate::translate::StartWorkflowExecutionRequest {
        crate::translate::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: workflow_id.0.clone(),
            workflow_type: "workflow-type".to_string(),
            task_queue: "queue-a".to_string(),
            input: Payloads::default(),
            request_id: Some(request_id.to_string()),
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            search_attribute_admission: None,
            identity: Some("tester".to_string()),
            request_eager_execution: false,
            workflow_start_delay: None,
            completion_callbacks: Vec::new(),
            completion_callback_limit: usize::MAX,
            user_metadata: None,
            links: Vec::new(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Some(Duration::seconds(10)),
            retry_policy: None,
            conflict_policy,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            header: None,
            versioning_override: None,
            on_conflict_options: None,
            priority: None,
            cron_schedule: None,
            continued_failure: None,
            last_completion_result: None,
            own_refusal: None,
            run_key: None,
            run_id: None,
            now: None,
        }
    }

    // Feature: edge-eager-dispatch, Properties 2/4/5. The v1.32.0 caller is
    // the intended eager worker; server-observed long-poll registration is not
    // an admission condition (service/history/api/startworkflow/api.go and
    // create_workflow_util.go @ v1.32.0).
    #[tokio::test]
    async fn eager_start_does_not_require_registered_poller() -> Result<()> {
        let (service, runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let workflow_id = WorkflowId("eager-without-poller".to_string());
        let mut request = start_request_for(
            &workflow_id,
            tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            "eager-start-request",
        );
        request.request_eager_execution = true;
        let retry = request.clone();

        let response = service
            .start_workflow_execution(&HeaderMap::new(), request)
            .await?;

        assert!(response.eager_workflow_task.is_some());
        let history = runtime
            .repo()
            .read_history_to_end(response.run_key, 0)
            .await?;
        assert_eq!(
            history[0].kind.eager_execution_accepted(),
            response.eager_workflow_task.is_some()
        );
        let retried = service
            .start_workflow_execution(&HeaderMap::new(), retry)
            .await?;
        assert_eq!(retried.run_id, response.run_id);
        assert!(retried.eager_workflow_task.is_some());

        let non_eager_workflow_id = WorkflowId("non-eager-history-agreement".to_string());
        let non_eager = service
            .start_workflow_execution(
                &HeaderMap::new(),
                start_request_for(
                    &non_eager_workflow_id,
                    tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                    "non-eager-start-request",
                ),
            )
            .await?;
        assert!(non_eager.eager_workflow_task.is_none());
        let non_eager_history = runtime
            .repo()
            .read_history_to_end(non_eager.run_key, 0)
            .await?;
        assert_eq!(
            non_eager_history[0].kind.eager_execution_accepted(),
            non_eager.eager_workflow_task.is_some()
        );
        Ok(())
    }

    // Conformance: a UseExisting start that attaches to a running incumbent
    // returns success (existing run id, started=false), NOT AlreadyStarted; only
    // the Fail policy errors (handleUseExistingWorkflowOnConflictOptions vs the
    // Fail arm, service/history/api/startworkflow/api.go @ v1.32.0). The Nexus
    // WorkflowRunOperation depends on this — with
    // WorkflowExecutionErrorWhenAlreadyStarted set, a UseExisting caller must see
    // success to count its operation as started (temporalnexus, sdk v1.41.1).
    #[tokio::test]
    async fn start_use_existing_attaches_without_already_started_error() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, existing_run_id) =
            update_test_service().await?;

        let resp = service
            .start_workflow_execution(
                &HeaderMap::new(),
                start_request_for(
                    &workflow_id,
                    tokeira_kernel::WorkflowIdConflictPolicy::UseExisting,
                    "use-existing-attach",
                ),
            )
            .await?;

        assert!(
            !resp.started,
            "attach must report started=false, not a fresh start"
        );
        assert_eq!(
            resp.run_id, existing_run_id,
            "attach must return the running incumbent's run id"
        );
        Ok(())
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(64))]

        // Feature: v132-nexus, Property 4: execution cap
        // Two individually admissible starts must respect the total on the existing run.
        #[test]
        fn callback_attachment_execution_cap(
            (cap, existing, attaching) in (0usize..16).prop_flat_map(|cap| (Just(cap), 0..=cap, 0..=cap)),
        ) {
            tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
                let (service, _runtime, _, _, _) = update_test_service().await.unwrap();
                let workflow_id = WorkflowId("callback-limit-workflow".into());
                let callback = crate::translate::CompletionCallback {
                    url: tokeira_runtime::SYSTEM_CALLBACK_URL.to_owned(),
                    header: Default::default(),
                    links: Vec::new(),
                };
                let mut first = start_request_for(
                    &workflow_id,
                    tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                    "callback-limit-first",
                );
                first.completion_callbacks = vec![callback.clone(); existing];
                first.completion_callback_limit = cap;
                let started = service.start_workflow_execution(&HeaderMap::new(), first).await.unwrap();

                let mut second = start_request_for(
                    &workflow_id,
                    tokeira_kernel::WorkflowIdConflictPolicy::UseExisting,
                    "callback-limit-second",
                );
                second.completion_callbacks = vec![callback; attaching];
                second.completion_callback_limit = cap;
                second.on_conflict_options = Some(crate::translate::OnConflictOptions {
                    attach_request_id: true,
                    attach_completion_callbacks: true,
                    attach_links: false,
                });
                let result = service.start_workflow_execution(&HeaderMap::new(), second).await;
                if existing + attaching > cap {
                    let EdgeError::FailedPrecondition(message) = result.unwrap_err() else {
                        panic!("callback limit must surface as failed precondition");
                    };
                    prop_assert_eq!(message, format!(
                        "cannot attach more than {cap} callbacks to a workflow ({existing} callbacks already attached)"
                    ));
                } else {
                    let attached = result.unwrap();
                    prop_assert!(!attached.started);
                    prop_assert_eq!(attached.run_id, started.run_id);
                }
                Ok(())
            })?;
        }
    }

    /// A start that reuses a request ID an earlier start attached to the
    /// running workflow is answered from that run: not started, the run's
    /// status, and the request ID for the response's link, whatever the
    /// conflict policy
    /// (`service/history/api/startworkflow/api.go:338-359, 877-885 @ v1.32.0`).
    #[tokio::test]
    async fn start_reusing_an_attached_request_id_is_answered_from_the_run() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, existing_run_id) =
            update_test_service().await?;
        let mut attach = start_request_for(
            &workflow_id,
            tokeira_kernel::WorkflowIdConflictPolicy::UseExisting,
            "attached-request",
        );
        attach.on_conflict_options = Some(crate::translate::OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: false,
            attach_links: false,
        });
        service
            .start_workflow_execution(&HeaderMap::new(), attach)
            .await?;

        let response = service
            .start_workflow_execution(
                &HeaderMap::new(),
                start_request_for(
                    &workflow_id,
                    tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                    "attached-request",
                ),
            )
            .await?;
        assert_eq!(response.run_id, existing_run_id);
        assert!(!response.started);
        assert_eq!(response.status, tokeira_types::ExecutionStatus::Running);
        assert_eq!(
            response.attached_request_id.as_deref(),
            Some("attached-request")
        );
        assert!(response.eager_workflow_task.is_none());
        Ok(())
    }

    // Negative control: the Fail policy against the same running incumbent must
    // still surface AlreadyStarted (the conflict-policy-fail Nexus losers).
    #[tokio::test]
    async fn start_fail_policy_rejects_running_incumbent() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, _existing_run_id) =
            update_test_service().await?;

        let err = service
            .start_workflow_execution(
                &HeaderMap::new(),
                start_request_for(
                    &workflow_id,
                    tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                    "fail-policy-reject",
                ),
            )
            .await
            .expect_err("Fail policy must reject a running incumbent");

        // The Fail-policy rejection renders v1.32.0's exact
        // WorkflowExecutionAlreadyStarted message (workflow_id_dedup.go:99-101).
        match err {
            EdgeError::WorkflowStartRejected { message, .. } => {
                assert!(
                    message.starts_with("Workflow execution is already running. WorkflowId:"),
                    "got message {message:?}"
                );
            }
            other => panic!("got {other:?}"),
        }
        Ok(())
    }

    #[tokio::test]
    async fn signal_path_rejects_malformed_run_id_before_lookup() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, _run_id) =
            update_test_service().await?;
        let error = service
            .signal_workflow_execution(
                &HeaderMap::new(),
                signal_request(&workflow_id, Some("not-a-uuid".to_string())),
            )
            .await
            .expect_err("malformed run_id must not be silently ignored");

        assert!(matches!(error, EdgeError::BadRequest(_)));
        assert_eq!(error.status_code(), http::StatusCode::BAD_REQUEST);
        Ok(())
    }

    #[tokio::test]
    async fn signal_response_names_the_run_for_fresh_and_repeated_requests() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, run_id) = update_test_service().await?;
        for (request_run_id, request_id) in [
            (None, "link-current"),
            (None, "link-current"),
            (Some(run_id.0.to_string()), "link-exact"),
            (Some(run_id.0.to_string()), "link-exact"),
        ] {
            let response = service
                .signal_workflow_execution(
                    &HeaderMap::new(),
                    signal_request_with_request_id(&workflow_id, request_run_id, request_id),
                )
                .await?;
            assert_eq!(response.run_id, Some(run_id));
            assert_eq!(response.request_id, request_id);
        }
        Ok(())
    }

    #[tokio::test]
    async fn signal_path_missing_execution_returns_not_found() -> Result<()> {
        let (service, _runtime, _namespace_id, _workflow_id, _run_id) =
            update_test_service().await?;
        let missing = WorkflowId("missing-workflow".to_string());
        let error = service
            .signal_workflow_execution(&HeaderMap::new(), signal_request(&missing, None))
            .await
            .expect_err("missing execution must map to NOT_FOUND");

        assert!(matches!(error, EdgeError::WorkflowNotFound { .. }));
        assert_eq!(error.status_code(), http::StatusCode::NOT_FOUND);
        Ok(())
    }

    #[tokio::test]
    async fn signal_path_targets_exact_or_current_run() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, run_id) = update_test_service().await?;

        let current_response = service
            .signal_workflow_execution(&HeaderMap::new(), signal_request(&workflow_id, None))
            .await?;
        assert!(current_response.accepted);

        let exact_response = service
            .signal_workflow_execution(
                &HeaderMap::new(),
                signal_request_with_request_id(
                    &workflow_id,
                    Some(run_id.0.to_string()),
                    "signal-2",
                ),
            )
            .await?;
        assert!(exact_response.accepted);

        let missing_run = RunId::new();
        let error = service
            .signal_workflow_execution(
                &HeaderMap::new(),
                signal_request(&workflow_id, Some(missing_run.0.to_string())),
            )
            .await
            .expect_err("valid but unknown run_id must not fall back to current");
        // History loads the named run and the execution manager names both
        // IDs (common/persistence/execution_manager.go:474-481 @ v1.32.0).
        assert!(matches!(
            &error,
            EdgeError::NotFound(message) if *message == format!(
                "workflow execution not found for workflow ID \"{}\" and run ID \"{}\"",
                workflow_id.0, missing_run.0
            )
        ));
        assert_eq!(error.status_code(), http::StatusCode::NOT_FOUND);
        Ok(())
    }

    // A signal to a run at its lane share is refused at once with v1.32.0's
    // busy-workflow shape, with or without a run id, and goes through once the
    // run has room.
    #[tokio::test]
    async fn signal_path_refuses_a_run_at_its_share_at_once() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let run_key = runtime
            .repo()
            .resolve_execution(&tokeira_types::ExecutionRef {
                namespace_id,
                workflow_id: workflow_id.clone(),
                run_id: Some(run_id),
            })
            .await?
            .expect("the started run resolves");
        let mut claims = Vec::new();
        while let Ok(claim) = runtime.reserve_submit(run_key) {
            claims.push(claim);
        }
        for run in [None, Some(run_id.0.to_string())] {
            let error = service
                .signal_workflow_execution(&HeaderMap::new(), signal_request(&workflow_id, run))
                .await
                .expect_err("a run at its share refuses the signal");
            assert!(matches!(error, EdgeError::WorkflowBusy), "{error:?}");
            assert_eq!(error.status_code(), http::StatusCode::TOO_MANY_REQUESTS);
        }
        drop(claims);
        let response = service
            .signal_workflow_execution(&HeaderMap::new(), signal_request(&workflow_id, None))
            .await?;
        assert!(response.accepted);
        Ok(())
    }

    #[tokio::test]
    async fn update_path_rejects_admitted_wait_policy() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, run_id) = update_test_service().await?;
        let error = service
            .update_workflow_execution(
                &HeaderMap::new(),
                update_request(
                    &workflow_id,
                    Some(run_id),
                    UpdateWaitPolicyDto::Admitted,
                    "update-1",
                ),
            )
            .await
            .expect_err("update path must reject ADMITTED wait policy");

        assert!(
            matches!(
                &error,
                EdgeError::PermissionDenied { message, reason: None }
                    if message == "UpdateWorkflowExecution issued asynchronously and waiting on \
                                   update admitted is not supported."
            ),
            "{error:?}"
        );
        assert_eq!(error.status_code(), http::StatusCode::FORBIDDEN);
        Ok(())
    }

    #[tokio::test]
    async fn poll_path_accepts_admitted_and_returns_current_stage() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let snapshot = runtime
            .update_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id: workflow_id.clone(),
                    run_id: Some(run_id),
                },
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "update-1".to_string(),
                    "update-handler".to_string(),
                    Payloads::default(),
                ),
                RequestContext {
                    request_id: RequestId("update-1".to_string()),
                    caller_identity: None,
                    principal: None,
                    received_at: OffsetDateTime::now_utc(),
                },
                Duration::milliseconds(20),
                UpdateWaitPolicy::Admitted,
                0,
                false,
            )
            .await?;
        assert_eq!(snapshot.stage, UpdateLifecycleStage::Admitted);

        let polled = service
            .poll_workflow_execution_update(
                &HeaderMap::new(),
                "default".to_string(),
                workflow_id.0.clone(),
                run_id.0.to_string(),
                "update-1".to_string(),
                UpdateWaitPolicy::Admitted,
            )
            .await?;

        assert_eq!(polled.stage, UpdateLifecycleStage::Admitted);
        assert_eq!(polled.workflow_execution.run_id, Some(run_id));
        Ok(())
    }

    #[tokio::test]
    async fn update_path_targets_exact_run_and_returns_stable_ref() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, run_id) = update_test_service().await?;
        let response = service
            .update_workflow_execution(
                &HeaderMap::new(),
                update_request(
                    &workflow_id,
                    Some(run_id),
                    UpdateWaitPolicyDto::Unspecified,
                    "update-1",
                ),
            )
            .await?;

        assert_eq!(response.update_ref.workflow_id, workflow_id.0);
        assert_eq!(response.update_ref.run_id, run_id.0.to_string());
        assert_eq!(response.update_ref.update_id, "update-1");
        assert_eq!(
            response.stage,
            crate::translate::UpdateLifecycleStageDto::Admitted
        );
        assert!(response.outcome.is_none());
        Ok(())
    }

    // The first-execution run ID is compared, as sent, with the stored one and
    // never validated, so another form of the right UUID and text that is no
    // UUID both find no execution
    // (service/history/api/updateworkflow/api.go:109-111 @ v1.32.0).
    #[tokio::test]
    async fn update_compares_the_first_execution_run_id_as_sent() -> Result<()> {
        let (service, _runtime, _namespace_id, workflow_id, run_id) = update_test_service().await?;
        let request = |first: &str| {
            let mut request = update_request(
                &workflow_id,
                None,
                UpdateWaitPolicyDto::Unspecified,
                "update-first",
            );
            request.first_execution_run_id = Some(first.to_owned());
            request
        };
        for first in [run_id.0.to_string().to_uppercase(), "not-a-uuid".to_owned()] {
            let error = service
                .update_workflow_execution(&HeaderMap::new(), request(&first))
                .await
                .unwrap_err();
            assert!(
                matches!(&error, EdgeError::NotFound(message) if message == "workflow execution not found"),
                "{first}: {error:?}"
            );
        }
        service
            .update_workflow_execution(&HeaderMap::new(), request(&run_id.0.to_string()))
            .await?;
        Ok(())
    }

    // The worker's update request is the request as first admitted, through
    // UpdateWorkflowExecution and through Update-with-Start, and the accepted
    // event records that request, so a replay rebuilds the request the worker
    // received. A second caller that names a held update with another header
    // attaches to it and changes nothing (`Update.Admit`, `Update.Send` and
    // `onAcceptanceMsg`,
    // service/history/workflow/update/update.go:320-352, 563-591, 625-647
    // @ v1.32.0; v132-lifecycle-fidelity Requirements 19 and 20).
    #[tokio::test]
    async fn the_workers_update_request_is_the_request_the_accepted_event_records() -> Result<()> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let header = tokeira_types::Headers(BTreeMap::from([(
            "trace".to_string(),
            Payload {
                data: b"span".to_vec(),
                metadata: BTreeMap::from([("encoding".to_string(), b"binary/plain".to_vec())]),
                external_payloads: Vec::new(),
            },
        )]));
        let mut update = update_request(
            &workflow_id,
            Some(run_id),
            UpdateWaitPolicyDto::Unspecified,
            "plain-update",
        );
        let callback = tokeira_proto::public::temporal::api::common::v1::Callback {
            variant: Some(
                tokeira_proto::public::temporal::api::common::v1::callback::Variant::Nexus(
                    tokeira_proto::public::temporal::api::common::v1::callback::Nexus {
                        url: "http://callback.test/done".to_string(),
                        header: [("Callback-Token".to_string(), "t".to_string())].into(),
                    },
                ),
            ),
            links: vec![tokeira_proto::public::temporal::api::common::v1::Link {
                variant: Some(
                    tokeira_proto::public::temporal::api::common::v1::link::Variant::Workflow(
                        tokeira_proto::public::temporal::api::common::v1::link::Workflow {
                            namespace: "default".to_string(),
                            workflow_id: "caller".to_string(),
                            run_id: String::new(),
                            reason: "callback".to_string(),
                        },
                    ),
                ),
            }],
        };
        update.header = Some(header.clone());
        update.identity = Some("client-a".to_string());
        update.request_id = "request-a".to_string();
        update.completion_callbacks = vec![callback.encode_to_vec()];
        update.links = callback
            .links
            .iter()
            .map(|link| link.encode_to_vec())
            .collect();
        let mut attaching = update.clone();
        service
            .update_workflow_execution(&HeaderMap::new(), update)
            .await?;
        attaching.header = Some(tokeira_types::Headers(BTreeMap::from([(
            "other".to_string(),
            Payload::new(b"other".to_vec()),
        )])));
        attaching.identity = Some("client-c".to_string());
        attaching.request_id = "request-c".to_string();
        attaching.completion_callbacks = Vec::new();
        attaching.links = Vec::new();
        service
            .update_workflow_execution(&HeaderMap::new(), attaching)
            .await?;

        let started_workflow = WorkflowId("update-with-start-request".to_string());
        let mut update = update_request(
            &started_workflow,
            None,
            UpdateWaitPolicyDto::Unspecified,
            "update-with-start",
        );
        update.header = Some(header.clone());
        update.identity = Some("client-b".to_string());
        let outcome = service
            .execute_multi_operation(
                &HeaderMap::new(),
                ExecuteMultiOperationRequest {
                    namespace: "default".to_string(),
                    start: start_request_for(
                        &started_workflow,
                        tokeira_kernel::WorkflowIdConflictPolicy::Fail,
                        "update-with-start-request",
                    ),
                    update,
                    start_new_run_refusal: None,
                },
            )
            .await?;
        let ExecuteMultiOperationOutcome::Completed(response) = outcome else {
            panic!("the start and its update are taken: {outcome:?}");
        };
        assert!(response.started);

        let mut sent = BTreeMap::new();
        let mut tokens = Vec::new();
        for _ in 0..2 {
            let task = service
                .poll_workflow_task_queue(
                    &HeaderMap::new(),
                    PollWorkflowTaskQueueRequest {
                        namespace: "default".to_owned(),
                        task_queue: "queue-a".to_owned(),
                        task_queue_present: true,
                        normal_task_queue: None,
                        is_sticky: false,
                        worker_identity: "worker-a".to_owned(),
                        worker_instance_key: "worker-instance-a".to_owned(),
                        worker_control_task_queue: "worker-control-a".to_owned(),
                        scoped_versioned: false,
                        versioning: Default::default(),
                        deployment: None,
                        build_id: None,
                        sticky_run: None,
                        timeout: std::time::Duration::from_secs(1),
                        caller_deadline: Some(
                            tokio::time::Instant::now() + std::time::Duration::from_secs(5),
                        ),
                        sticky_ttl: std::time::Duration::from_secs(10),
                    },
                )
                .await?
                .expect("a workflow task");
            for message in task.messages {
                let body = prost_types::Any::decode(message.body.as_slice())?;
                assert_eq!(
                    body.type_url,
                    "type.googleapis.com/temporal.api.update.v1.Request"
                );
                let request = tokeira_proto::public::temporal::api::update::v1::Request::decode(
                    body.value.as_slice(),
                )?;
                tokens.push((
                    task.task_token.clone(),
                    message.protocol_instance_id.clone(),
                    message.sequencing_event_id.unwrap_or(1),
                ));
                sent.insert(message.protocol_instance_id, request);
            }
        }
        let expected = |update_id: &str, identity: &str, request_id: &str, callbacks: bool| {
            tokeira_proto::public::temporal::api::update::v1::Request {
                request_id: request_id.to_string(),
                completion_callbacks: if callbacks {
                    vec![callback.clone()]
                } else {
                    Vec::new()
                },
                links: if callbacks {
                    callback.links.clone()
                } else {
                    Vec::new()
                },
                meta: Some(tokeira_proto::public::temporal::api::update::v1::Meta {
                    update_id: update_id.to_string(),
                    identity: identity.to_string(),
                }),
                input: Some(tokeira_proto::public::temporal::api::update::v1::Input {
                    header: Some(tokeira_proto::conversions::common::headers_from_domain(
                        &header,
                    )),
                    name: "update-handler".to_string(),
                    args: Some(tokeira_proto::conversions::common::payloads_from_domain(
                        &Payloads(vec![Payload {
                            metadata: Default::default(),
                            data: b"input".to_vec(),
                            external_payloads: Vec::new(),
                        }]),
                    )),
                }),
            }
        };
        assert_eq!(
            sent,
            BTreeMap::from([
                (
                    "plain-update".to_string(),
                    expected("plain-update", "client-a", "request-a", true)
                ),
                (
                    "update-with-start".to_string(),
                    expected("update-with-start", "client-b", "", false)
                ),
            ])
        );

        // The worker accepts each update without echoing its request, and the
        // accepted event carries the request the worker received.
        for (task_token, update_id, sequencing_event_id) in tokens {
            let (token, _) =
                crate::task_token::decode::<tokeira_types::WorkflowTaskToken>(&task_token)?;
            let reads = tokeira_storage::read_probe::ReadProbe::start(token.run_key, &update_id);
            tokeira_storage::read_probe::scope(
                "accept-update",
                service.respond_workflow_task_completed(
                    &HeaderMap::new(),
                    RespondWorkflowTaskCompletedRequest {
                        namespace: "default".to_owned(),
                        ..scoped_workflow_completion(
                            task_token,
                            vec![WorkflowCommand::ProtocolMessage {
                                message_id: format!("{update_id}/accept"),
                                body: tokeira_kernel::UpdateProtocolBody::Accepted {
                                    update_id,
                                    accepted_request: None,
                                    sequencing_event_id,
                                },
                            }],
                        )
                    },
                ),
            )
            .await?;
            let report = reads.report();
            assert_eq!(
                report
                    .counts
                    .get(&("accept-update", "logical"))
                    .copied()
                    .unwrap_or_default(),
                0,
                "{report:?}"
            );
        }
        for (workflow_id, update_id) in [
            (workflow_id, "plain-update"),
            (started_workflow, "update-with-start"),
        ] {
            let run_key = runtime
                .repo()
                .resolve_execution(&ExecutionRef {
                    namespace_id,
                    workflow_id,
                    run_id: None,
                })
                .await?
                .expect("the run");
            let history = runtime.repo().read_history_to_end(run_key, 0).await?;
            let history = tokeira_proto::history::History::decode(
                crate::translate::history_serializer::serialize_history(&history).as_slice(),
            )?;
            let accepted: Vec<_> = history
                .events
                .iter()
                .filter_map(|event| match &event.attributes {
                    Some(
                        tokeira_proto::history::history_event::Attributes::WorkflowExecutionUpdateAcceptedEventAttributes(
                            attributes,
                        ),
                    ) => Some((attributes.accepted_request.clone(), event.links.clone())),
                    _ => None,
                })
                .collect();
            assert_eq!(accepted.len(), 1, "one accepted event for {update_id}");
            assert_eq!(accepted[0].0.as_ref(), sent.get(update_id));
            // The event's own links are those of the request's Nexus callbacks.
            let callback_links = if update_id == "plain-update" {
                callback.links.clone()
            } else {
                Vec::new()
            };
            assert_eq!(accepted[0].1, callback_links);
        }
        Ok(())
    }

    #[test]
    fn empty_worker_identity_is_not_propagated_to_runtime() {
        assert_eq!(worker_identity_from_request(String::new()), None);
        assert_eq!(
            worker_identity_from_request("worker-a".to_string()),
            Some(tokeira_types::WorkerIdentity("worker-a".to_string()))
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        #[test]
        // Feature: workflow-rules, Property 6: poll-admission independence
        fn property_activity_offer_policy_ignores_crud_gate_at_poll_admission(
            crud_gate_at_poll_admission in any::<bool>(),
        ) {
            prop_assert!(activity_offer_requires_rule_evaluation(
                crud_gate_at_poll_admission
            ));
        }

        #[test]
        // Feature: workflow-rules, Property 2: gate-before-validation precedence
        fn property_workflow_rule_crud_admission_depends_only_on_gate(
            enabled in any::<bool>(),
            _request_body_is_valid in any::<bool>(),
        ) {
            prop_assert_eq!(workflow_rule_crud_admitted(enabled), enabled);
        }

        #[test]
        fn property_update_activity_options_command_respects_update_mask(
            mask_bits in 1u8..32u8,
        ) {
            let mut update_mask = Vec::new();
            if mask_bits & 0b00001 != 0 {
                update_mask.push("task_queue".to_string());
            }
            if mask_bits & 0b00010 != 0 {
                update_mask.push("activity_options.schedule_to_close_timeout".to_string());
            }
            if mask_bits & 0b00100 != 0 {
                update_mask.push("schedule_to_start_timeout".to_string());
            }
            if mask_bits & 0b01000 != 0 {
                update_mask.push("start_to_close_timeout".to_string());
            }
            if mask_bits & 0b10000 != 0 {
                update_mask.push("heartbeat_timeout".to_string());
            }

            let req = UpdateActivityOptionsRequest {
                namespace: "default".to_string(),
                workflow_id: "workflow".to_string(),
                run_id: None,
                identity: "operator".to_string(),
                target: crate::translate::ActivityTarget::Id("activity-1".to_string()),
                activity_options: Some(ActivityOptions {
                    task_queue: Some("queue-b".to_string()),
                    schedule_to_close_timeout: Some(time::Duration::seconds(10)),
                    schedule_to_start_timeout: Some(time::Duration::seconds(20)),
                    start_to_close_timeout: Some(time::Duration::seconds(30)),
                    heartbeat_timeout: None,
                    retry_policy: None,
                    priority: None,
                }),
                update_mask: update_mask.clone(),
                restore_original: false,
                retry_interval_checks: None,
                activity_type: None,
            };

            let command = build_update_activity_options_command(&test_edge_context(), &req, time::OffsetDateTime::now_utc())
            .expect("non-empty mask should select at least one field");

            prop_assert_eq!(
                matches!(command.task_queue, FieldChange::Set(TaskQueueName(ref name)) if name == "queue-b"),
                mask_bits & 0b00001 != 0
            );
            prop_assert_eq!(
                matches!(command.schedule_to_close_timeout, FieldChange::Set(Some(value)) if value == time::Duration::seconds(10)),
                mask_bits & 0b00010 != 0
            );
            prop_assert_eq!(
                matches!(command.schedule_to_start_timeout, FieldChange::Set(Some(value)) if value == time::Duration::seconds(20)),
                mask_bits & 0b00100 != 0
            );
            prop_assert_eq!(
                matches!(command.start_to_close_timeout, FieldChange::Set(Some(value)) if value == time::Duration::seconds(30)),
                mask_bits & 0b01000 != 0
            );
            prop_assert_eq!(
                matches!(command.heartbeat_timeout, FieldChange::Set(None)),
                mask_bits & 0b10000 != 0
            );
        }

        // Feature: task-queue-priority-fairness, Property 12
        #[test]
        fn activity_priority_nested_mask_retains_field_intent(mask_bits in 1u8..8u8) {
            let mut update_mask = Vec::new();
            if mask_bits & 0b001 != 0 {
                update_mask.push("priority.priority_key".to_string());
            }
            if mask_bits & 0b010 != 0 {
                update_mask.push("priority.fairnessKey".to_string());
            }
            if mask_bits & 0b100 != 0 {
                update_mask.push("activity_options.priority.fairness_weight".to_string());
            }
            let req = UpdateActivityOptionsRequest {
                namespace: "default".to_string(),
                workflow_id: "workflow".to_string(),
                run_id: None,
                identity: "operator".to_string(),
                target: crate::translate::ActivityTarget::Id("activity-1".to_string()),
                activity_options: Some(ActivityOptions {
                    priority: Some(Priority {
                        priority_key: 1,
                        fairness_key: "tenant".to_string(),
                        fairness_weight: 2.0,
                    }),
                    ..ActivityOptions::default()
                }),
                update_mask,
                restore_original: false,
                retry_interval_checks: None,
                activity_type: None,
            };

            let command = build_update_activity_options_command(&test_edge_context(), &req, time::OffsetDateTime::now_utc())
                .expect("nested Priority source is present");
            prop_assert_eq!(
                command.priority,
                ActivityPriorityPatch::Patch {
                    priority_key: (mask_bits & 0b001 != 0).then_some(1),
                    fairness_key: (mask_bits & 0b010 != 0).then(|| "tenant".to_string()),
                    fairness_weight: (mask_bits & 0b100 != 0).then_some(2.0),
                }
            );
        }
    }

    #[test]
    fn activity_priority_whole_mask_replaces_and_nested_requires_source() {
        let request =
            |activity_options: Option<Priority>, update_mask: &str| UpdateActivityOptionsRequest {
                namespace: "default".to_string(),
                workflow_id: "workflow".to_string(),
                run_id: None,
                identity: "operator".to_string(),
                target: crate::translate::ActivityTarget::Id("activity-1".to_string()),
                activity_options: Some(ActivityOptions {
                    priority: activity_options,
                    ..ActivityOptions::default()
                }),
                update_mask: vec![update_mask.to_string()],
                restore_original: false,
                retry_interval_checks: None,
                activity_type: None,
            };
        let whole = build_update_activity_options_command(
            &test_edge_context(),
            &request(
                Some(Priority {
                    priority_key: 5,
                    fairness_key: "tenant".to_string(),
                    fairness_weight: 3.0,
                }),
                "priority",
            ),
            time::OffsetDateTime::now_utc(),
        )
        .expect("whole Priority replacement");
        assert!(matches!(
            whole.priority,
            ActivityPriorityPatch::Replace(Some(tokeira_kernel::Priority {
                priority_key: 5,
                ..
            }))
        ));

        let error = build_update_activity_options_command(
            &test_edge_context(),
            &request(None, "priority.priority_key"),
            time::OffsetDateTime::now_utc(),
        )
        .expect_err("nested Priority masks require a source message");
        assert!(matches!(
            error,
            EdgeError::BadRequest(message) if message == "Priority is not provided"
        ));
    }

    // ── history-pagination ──

    /// A started run with `signals` signals appended after its first two events,
    /// and its whole history.
    async fn run_with_signals(
        signals: usize,
    ) -> Result<(
        WorkflowService,
        Arc<TokeiraRuntime<InMemoryStore>>,
        ExecutionRef,
        RunKey,
        Vec<tokeira_kernel::HistoryEvent>,
    )> {
        let (service, runtime, namespace_id, workflow_id, run_id) = update_test_service().await?;
        let execution = ExecutionRef {
            namespace_id,
            workflow_id,
            run_id: Some(run_id),
        };
        for index in 0..signals {
            runtime
                .signal_workflow(
                    execution.clone(),
                    tokeira_kernel::SignalRequest {
                        signal_name: "tick".to_string(),
                        input: Payloads::default(),
                        header: None,
                        links: Vec::new(),
                        request: RequestContext {
                            request_id: RequestId(format!("history-signal-{index}")),
                            caller_identity: None,
                            principal: None,
                            received_at: OffsetDateTime::now_utc(),
                        },
                        now: OffsetDateTime::now_utc(),
                    },
                )
                .await?;
        }
        let run_key = service
            .repo
            .resolve_execution(&execution)
            .await?
            .expect("the run exists");
        let history = service.repo.read_history_to_end(run_key, 0).await?;
        Ok((service, runtime, execution, run_key, history))
    }

    fn history_request(
        execution: &ExecutionRef,
        maximum_page_size: usize,
        next_page_token: Vec<u8>,
    ) -> crate::translate::GetWorkflowExecutionHistoryRequest {
        crate::translate::GetWorkflowExecutionHistoryRequest {
            namespace: "default".to_string(),
            workflow_id: execution.workflow_id.0.clone(),
            run_id: execution.run_id.map(|run_id| run_id.0.to_string()),
            maximum_page_size,
            wait_new_event: false,
            history_event_filter_type: 1,
            next_page_token,
            caller_deadline: None,
        }
    }

    #[test]
    fn history_page_size_follows_v1_31() {
        assert_eq!(super::effective_history_page_size(0), 256);
        assert_eq!(super::effective_history_page_size(1), 1);
        assert_eq!(super::effective_history_page_size(256), 256);
        assert_eq!(super::effective_history_page_size(257), 256);
        assert_eq!(super::effective_history_page_size(usize::MAX), 256);
    }

    proptest! {
        #[test]
        fn reverse_window_reads_the_events_before_the_cursor(
            before in 0i64..5_000,
            page_size in 1usize..600,
        ) {
            let (after, count) = super::reverse_history_window(before, page_size);
            let expected = usize::try_from((before - 1).max(0)).unwrap_or(0).min(page_size);
            prop_assert_eq!(count, expected);
            if count > 0 {
                // the window ends at `before - 1`
                prop_assert_eq!(after + i64::try_from(count).unwrap_or(0), before - 1);
            }
        }
    }

    /// Signals for a run of `signals + 2` events, weighted towards histories of
    /// exactly one and two full pages of 256.
    fn history_signals() -> impl Strategy<Value = usize> {
        prop_oneof![0usize..700, Just(254usize), Just(510usize)]
    }

    /// v1.32.0's page size for a history call, the reference for Properties 2
    /// and 3 (`service/frontend/workflow_handler.go:963-981 @ v1.32.0`).
    fn v1_31_page_size(requested: usize) -> usize {
        if requested == 0 || requested > 256 {
            256
        } else {
            requested
        }
    }

    /// Requested page sizes, weighted towards v1.32.0's bounds.
    fn requested_history_page_size() -> impl Strategy<Value = usize> {
        prop_oneof![
            Just(0usize),
            1usize..300,
            Just(256usize),
            Just(257usize),
            257usize..100_000,
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: history-pagination, Property 2: Forward pages follow v1.32.0's page size
        #[test]
        fn forward_history_pages_follow_the_v1_31_page_size(
            signals in history_signals(),
            requested in requested_history_page_size(),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("test runtime");
            runtime.block_on(async {
                let (service, _runtime, execution, _run_key, history) =
                    run_with_signals(signals).await.expect("run");
                prop_assert_eq!(history.len(), signals + 2);
                let size = v1_31_page_size(requested);
                let mut token = Vec::new();
                let mut read = Vec::new();
                loop {
                    let page = service
                        .get_workflow_execution_history(
                            &HeaderMap::new(),
                            history_request(&execution, requested, token),
                        )
                        .await
                        .expect("page");
                    prop_assert!(page.history.len() <= size);
                    // A token follows every full page and no short one.
                    prop_assert_eq!(page.next_page_token.is_empty(), page.history.len() < size);
                    read.extend(page.history);
                    if page.next_page_token.is_empty() {
                        break;
                    }
                    token = page.next_page_token;
                }
                prop_assert_eq!(read, history);
                Ok(())
            })?;
        }

        // Feature: history-pagination, Property 3: Reverse pages start at the last event
        #[test]
        fn reverse_history_pages_start_at_the_last_event(
            signals in history_signals(),
            requested in requested_history_page_size(),
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("test runtime");
            runtime.block_on(async {
                let (service, _runtime, execution, _run_key, history) =
                    run_with_signals(signals).await.expect("run");
                prop_assert_eq!(history.len(), signals + 2);
                let newest_first: Vec<_> = history.iter().rev().cloned().collect();
                let size = v1_31_page_size(requested);
                let mut token = Vec::new();
                let mut read = Vec::new();
                loop {
                    let page = service
                        .get_workflow_execution_history_reverse(
                            &HeaderMap::new(),
                            crate::translate::GetWorkflowExecutionHistoryReverseRequest {
                                namespace: "default".to_string(),
                                workflow_id: execution.workflow_id.0.clone(),
                                run_id: execution.run_id.map(|run_id| run_id.0.to_string()),
                                maximum_page_size: requested,
                                next_page_token: token,
                            },
                        )
                        .await
                        .expect("page");
                    let reaches_first =
                        page.history.last().is_some_and(|event| event.event_id == 1);
                    // Every page is full except the one that reaches event 1,
                    // and only that page leaves the token empty.
                    if reaches_first {
                        prop_assert!(page.history.len() <= size);
                    } else {
                        prop_assert_eq!(page.history.len(), size);
                    }
                    prop_assert_eq!(page.next_page_token.is_empty(), reaches_first);
                    read.extend(page.history);
                    if page.next_page_token.is_empty() {
                        break;
                    }
                    token = page.next_page_token;
                }
                prop_assert_eq!(read, newest_first);
                Ok(())
            })?;
        }
    }

    pub(super) async fn terminate_run(
        runtime: &TokeiraRuntime<InMemoryStore>,
        execution: &ExecutionRef,
    ) -> Result<()> {
        runtime
            .terminate_workflow(
                execution.clone(),
                tokeira_kernel::TerminateRequest {
                    first_execution_run_id: None,
                    reason: "done".to_string(),
                    details: None,
                    identity: "history-test".to_string(),
                    links: Vec::new(),
                    request: RequestContext {
                        request_id: RequestId("history-terminate".to_string()),
                        caller_identity: None,
                        principal: None,
                        received_at: OffsetDateTime::now_utc(),
                    },
                    now: OffsetDateTime::now_utc(),
                },
            )
            .await?;
        Ok(())
    }

    #[tokio::test]
    async fn a_full_page_ending_at_the_close_event_carries_no_token() -> Result<()> {
        // 253 signals and the termination make 256 events, so the close event
        // ends the first full page.
        let (service, runtime, execution, run_key, _history) = run_with_signals(253).await?;
        terminate_run(&runtime, &execution).await?;
        assert_eq!(
            service.repo.read_history_to_end(run_key, 0).await?.len(),
            256
        );
        for (filter_type, events) in [(1, 256), (2, 1)] {
            for wait_new_event in [false, true] {
                let mut request = history_request(&execution, 0, Vec::new());
                request.history_event_filter_type = filter_type;
                request.wait_new_event = wait_new_event;
                let page = service
                    .get_workflow_execution_history(&HeaderMap::new(), request)
                    .await?;
                let case = format!("filter {filter_type}, wait_new_event {wait_new_event}");
                assert_eq!(page.history.len(), events, "{case}");
                assert!(
                    page.history
                        .last()
                        .is_some_and(|event| super::is_close_history_event(&event.kind)),
                    "{case}"
                );
                assert!(page.next_page_token.is_empty(), "{case}");
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn close_event_poll_finds_the_close_event_past_the_first_page() -> Result<()> {
        let (service, runtime, execution, _run_key, _history) = run_with_signals(300).await?;
        terminate_run(&runtime, &execution).await?;
        let mut request = history_request(&execution, 0, Vec::new());
        request.wait_new_event = true;
        request.history_event_filter_type = 2;
        // Without skipping full pages, the poll would wait out its 20 s expiry
        // once per page before it reached the close event.
        let page = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            service.get_workflow_execution_history(&HeaderMap::new(), request),
        )
        .await
        .expect("the close-event poll returns without waiting")?;
        assert_eq!(page.history.len(), 1);
        assert!(super::is_close_history_event(&page.history[0].kind));
        assert!(page.next_page_token.is_empty());
        Ok(())
    }

    // Feature: history-pagination, Property 4: Single facts come from state or by id
    #[tokio::test]
    async fn last_event_id_comes_from_run_state() -> Result<()> {
        let (service, _runtime, _execution, run_key, history) = run_with_signals(300).await?;
        let last = history.last().expect("history").event_id;
        assert_eq!(
            super::read_last_event_id(service.repo.as_ref(), run_key).await?,
            last
        );
        Ok(())
    }

    /// Continue the open run of `execution` as new, so its workflow ID names a
    /// successor run, and return the successor's run ID.
    async fn continue_as_new(
        runtime: &TokeiraRuntime<InMemoryStore>,
        execution: &ExecutionRef,
    ) -> Result<RunId> {
        let task = runtime
            .poll_workflow_task(
                tokeira_types::QueueKey {
                    namespace_id: execution.namespace_id,
                    task_queue: TaskQueueName("queue-a".into()),
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: None,
                },
                WorkerIdentity("history-worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await?
            .expect("the run has a workflow task");
        let successor = RunId::new();
        let now = OffsetDateTime::now_utc();
        runtime
            .complete_workflow_task(tokeira_kernel::WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: task.token,
                identity: WorkerIdentity("history-worker".into()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: None,
                versioning_behavior: Default::default(),
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: vec![WorkflowCommand::ContinueAsNew {
                    inherit_build_id: false,
                    new_run_id: successor,
                    workflow_type: WorkflowType("workflow-type".into()),
                    task_queue: TaskQueueName("queue-a".into()),
                    input: Payloads::default(),
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                    workflow_execution_timeout: None,
                    workflow_run_timeout: None,
                    workflow_task_timeout: Duration::seconds(10),
                    retry_policy: None,
                    header: None,
                    initial_versioning_behavior: Default::default(),
                    successor_versioning_info: None,
                }],
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: RequestContext::unattributed(now),
                now,
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
            .await?;
        Ok(successor)
    }

    fn reverse_history_request(
        execution: &ExecutionRef,
        maximum_page_size: usize,
        next_page_token: Vec<u8>,
    ) -> crate::translate::GetWorkflowExecutionHistoryReverseRequest {
        crate::translate::GetWorkflowExecutionHistoryReverseRequest {
            namespace: "default".to_string(),
            workflow_id: execution.workflow_id.0.clone(),
            run_id: execution.run_id.map(|run_id| run_id.0.to_string()),
            maximum_page_size,
            next_page_token,
        }
    }

    fn event_ids(history: &[tokeira_kernel::HistoryEvent]) -> Vec<i64> {
        history.iter().map(|event| event.event_id).collect()
    }

    fn bad_request_message(error: EdgeError) -> String {
        match error {
            EdgeError::BadRequest(message) => message,
            other => panic!("expected an invalid argument, got {other:?}"),
        }
    }

    // A reader that names only the workflow ID keeps reading the run its first
    // page came from: the token carries that run
    // (service/history/api/getworkflowexecutionhistory/api.go:230-289 @ v1.32.0).
    #[tokio::test]
    async fn forward_pages_by_workflow_id_stay_on_the_first_run_across_continue_as_new()
    -> Result<()> {
        let (service, runtime, execution, run_key, _history) = run_with_signals(10).await?;
        let first_run = execution.run_id.expect("run id");
        let by_workflow_id = ExecutionRef {
            run_id: None,
            ..execution.clone()
        };
        let first = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&by_workflow_id, 4, Vec::new()),
            )
            .await?;
        assert_eq!(event_ids(&first.history), vec![1, 2, 3, 4]);

        let successor = continue_as_new(&runtime, &execution).await?;
        assert_ne!(successor, first_run);
        let current = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&by_workflow_id, 4, Vec::new()),
            )
            .await?;
        assert_ne!(
            current.history.first(),
            first.history.first(),
            "the workflow ID now names the successor"
        );

        let second = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&by_workflow_id, 4, first.next_page_token.clone()),
            )
            .await?;
        let first_run_history = service.repo.read_history_to_end(run_key, 0).await?;
        assert_eq!(event_ids(&second.history), vec![5, 6, 7, 8]);
        assert_eq!(second.history, first_run_history[4..8]);
        // The same token with the first run named reads the same page.
        let named = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&execution, 4, first.next_page_token),
            )
            .await?;
        assert_eq!(named.history, second.history);
        Ok(())
    }

    // The reverse call reads the token's run as well
    // (service/history/api/getworkflowexecutionhistoryreverse/api.go:83-123 @ v1.32.0).
    #[tokio::test]
    async fn reverse_pages_by_workflow_id_stay_on_the_first_run_across_continue_as_new()
    -> Result<()> {
        let (service, runtime, execution, run_key, _history) = run_with_signals(10).await?;
        let by_workflow_id = ExecutionRef {
            run_id: None,
            ..execution.clone()
        };
        let first = service
            .get_workflow_execution_history_reverse(
                &HeaderMap::new(),
                reverse_history_request(&by_workflow_id, 4, Vec::new()),
            )
            .await?;
        assert_eq!(event_ids(&first.history), vec![12, 11, 10, 9]);

        continue_as_new(&runtime, &execution).await?;
        let current = service
            .get_workflow_execution_history_reverse(
                &HeaderMap::new(),
                reverse_history_request(&by_workflow_id, 4, Vec::new()),
            )
            .await?;
        assert!(
            current.history.len() < 4
                && current.history.last().map(|event| event.event_id) == Some(1),
            "the workflow ID now names the successor, a run shorter than one page"
        );

        let second = service
            .get_workflow_execution_history_reverse(
                &HeaderMap::new(),
                reverse_history_request(&by_workflow_id, 4, first.next_page_token),
            )
            .await?;
        let first_run_history = service.repo.read_history_to_end(run_key, 0).await?;
        assert_eq!(event_ids(&second.history), vec![8, 7, 6, 5]);
        let expected: Vec<_> = first_run_history[4..8].iter().rev().cloned().collect();
        assert_eq!(second.history, expected);
        Ok(())
    }

    #[tokio::test]
    async fn a_run_id_that_is_not_the_page_tokens_is_refused() -> Result<()> {
        let (service, _runtime, execution, _run_key, _history) = run_with_signals(10).await?;
        let other = ExecutionRef {
            run_id: Some(RunId::new()),
            ..execution.clone()
        };
        let forward = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&execution, 4, Vec::new()),
            )
            .await?;
        let error = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&other, 4, forward.next_page_token),
            )
            .await
            .expect_err("the run ID is not the token's");
        assert_eq!(
            bad_request_message(error),
            "RunId in the request does not match the NextPageToken."
        );
        let reverse = service
            .get_workflow_execution_history_reverse(
                &HeaderMap::new(),
                reverse_history_request(&execution, 4, Vec::new()),
            )
            .await?;
        let error = service
            .get_workflow_execution_history_reverse(
                &HeaderMap::new(),
                reverse_history_request(&other, 4, reverse.next_page_token),
            )
            .await
            .expect_err("the run ID is not the token's");
        assert_eq!(
            bad_request_message(error),
            "RunId in the request does not match the NextPageToken."
        );
        Ok(())
    }

    // The token is decoded before the execution is looked up, so a token that
    // does not decode is the error even when the workflow does not exist.
    #[tokio::test]
    async fn an_undecodable_page_token_is_refused_before_the_workflow_is_looked_up() -> Result<()> {
        let (service, _runtime, execution, _run_key, _history) = run_with_signals(0).await?;
        let missing = ExecutionRef {
            workflow_id: WorkflowId("no-such-workflow".into()),
            run_id: None,
            ..execution
        };
        let error = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&missing, 4, vec![0xff, 0x00, 0x7f]),
            )
            .await
            .expect_err("undecodable token");
        assert_eq!(bad_request_message(error), "Invalid NextPageToken.");
        let error = service
            .get_workflow_execution_history_reverse(
                &HeaderMap::new(),
                reverse_history_request(&missing, 4, vec![0xff, 0x00, 0x7f]),
            )
            .await
            .expect_err("undecodable token");
        assert_eq!(bad_request_message(error), "Invalid NextPageToken.");
        // Without a token the missing workflow is the error.
        let error = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&missing, 4, Vec::new()),
            )
            .await
            .expect_err("missing workflow");
        assert!(matches!(error, EdgeError::WorkflowNotFound { .. }));
        Ok(())
    }

    // Tokens written before tokens carried a run were the cursor alone, eight
    // big-endian bytes. They are invalid now; the reader starts again.
    #[tokio::test]
    async fn an_earlier_releases_page_token_is_invalid() -> Result<()> {
        let (service, _runtime, execution, _run_key, _history) = run_with_signals(10).await?;
        let earlier = 4i64.to_be_bytes().to_vec();
        let error = service
            .get_workflow_execution_history(
                &HeaderMap::new(),
                history_request(&execution, 4, earlier.clone()),
            )
            .await
            .expect_err("an earlier release's token");
        assert_eq!(bad_request_message(error), "Invalid NextPageToken.");
        let error = service
            .get_workflow_execution_history_reverse(
                &HeaderMap::new(),
                reverse_history_request(&execution, 4, earlier),
            )
            .await
            .expect_err("an earlier release's token");
        assert_eq!(bad_request_message(error), "Invalid NextPageToken.");
        Ok(())
    }

    #[test]
    fn history_page_tokens_round_trip_and_are_bound_to_their_call() {
        let run_id = RunId::new();
        for (direction, other) in [
            (
                super::HistoryPageDirection::Forward,
                super::HistoryPageDirection::Reverse,
            ),
            (
                super::HistoryPageDirection::Reverse,
                super::HistoryPageDirection::Forward,
            ),
        ] {
            let token = super::encode_history_page_token(direction, run_id, 7);
            assert_eq!(token.len(), 26);
            let decoded = super::decode_history_page_token(direction, &token)
                .expect("decodes")
                .expect("a token");
            assert_eq!((decoded.run_id, decoded.event_id), (run_id, 7));
            assert!(super::decode_history_page_token(other, &token).is_err());
            let mut longer = token.clone();
            longer.push(0);
            assert!(super::decode_history_page_token(direction, &longer).is_err());
            assert!(super::decode_history_page_token(direction, &token[..25]).is_err());
            let mut version = token.clone();
            version[0] = 2;
            assert!(super::decode_history_page_token(direction, &version).is_err());
            let negative = super::encode_history_page_token(direction, run_id, -1);
            assert!(super::decode_history_page_token(direction, &negative).is_err());
            assert!(
                super::decode_history_page_token(direction, &[])
                    .expect("the empty token")
                    .is_none()
            );
        }
    }
}
