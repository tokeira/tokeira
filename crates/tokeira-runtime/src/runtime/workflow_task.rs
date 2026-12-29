//! Workflow-task poll and start path, including Worker Deployment routing.
//!
//! This `impl TokeiraRuntime` continuation owns the workflow-task half of
//! delivery: long-polling the broker, resolving the deployment version a polled
//! task should target, starting the version transition when a differing poller
//! arrives, and driving the kernel `WorkflowTaskStarted`/`Completed`
//! transitions. Routing decisions are derived effects of the durable deployment
//! registry plus per-run versioning state — no correctness weight rests on the
//! transient broker (per "history is authority").
//!
//! A pin may dispatch to a different version from the one matching reports
//! for notification (service/matching/task_queue_partition_manager.go:2198-2209 @ v1.32.0).

use tokeira_kernel::deadline_after;

use super::*;
use crate::{
    buffered_queries::QueryAnswers,
    deployment_registry::RoutingSnapshot,
    retry::compute_retry_backoff,
    runtime::routing_change::settle_workflow_tasks,
    successor::{
        LegacyInheritance, SuccessorCause, SuccessorPlan, SuccessorStartedEvent, SuccessorTiming,
        load_started_event_inputs,
    },
    workflow_delivery::{normal_queue, routed_queue, workflow_task_build_id, workflow_task_source},
};
use prost::Message as _;
use tokeira_kernel::{
    ContinueAsNewVersioningBehavior, RetryContinuation, RetryState, VersionTarget,
    VersioningBehavior, VersioningOverride, WorkerDeploymentVersionRef,
    WorkflowTaskCompletionLimits, WorkflowVersioningInfo,
};
use tokeira_observability::OutcomeLabel;
use tokeira_proto::failure::{Failure, TimeoutFailureInfo, failure::FailureInfo};
use tokeira_storage::{StoredRoutingConfig, WorkerDeploymentVersionKey};
use tokeira_types::{LogicalTaskSeq, WorkerTaskClass, WorkerTaskOrigin, WorkflowId};
use tracing::Instrument as _;

/// Workflow-task routing target computed from durable run state plus registry config.
///
/// The value is shared with activity-start transition checks because Temporal
/// decides whether an activity poller should transition the workflow by asking
/// where the workflow task would route now
/// (`service/history/api/recordactivitytaskstarted/api.go:306 @ v1.32.0`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedWorkflowTaskTarget {
    /// Deployment version selected for the workflow task, or `None` for unversioned routing.
    pub deployment_version: Option<WorkerDeploymentVersionRef>,
    /// Registry/run revision that produced `deployment_version`.
    pub revision_number: i64,
    /// Whether the target is pinned and therefore cannot initiate a transition.
    pub pinned: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PolledWorkflowTaskTarget {
    home: ShardId,
    resolved: ResolvedWorkflowTaskTarget,
    deployment_transition: Option<VersionTarget>,
    /// Current/Ramping target offered for SDK notification, distinct from a
    /// pinned effective dispatch destination.
    routing_target: Option<WorkerDeploymentVersionRef>,
    target_revision_number: i64,
    /// Persisted History Size read with the run in the same round trip, the
    /// operand the kernel records on the started event.
    history_size_bytes: i64,
}

/// The versioning decisions of a workflow task's start, from one reading of its
/// queue's routing.
struct StartVersions {
    resolved: ResolvedWorkflowTaskTarget,
    deployment_transition: Option<VersionTarget>,
    routing_target: Option<WorkerDeploymentVersionRef>,
    target_revision_number: i64,
}

/// The revision a move to `target` records. The default queue dispatches at
/// revision zero even when the notification target carries a routing revision.
/// service/matching/task_queue_partition_manager.go:2139,2214-2230,2263-2267 @ v1.32.0
fn transition_revision(target: &VersionTarget, resolved: &ResolvedWorkflowTaskTarget) -> i64 {
    match target {
        VersionTarget::Unversioned => 0,
        VersionTarget::Deployment(_) => resolved.revision_number,
    }
}

/// Where a start's first workflow task goes under `routing`: the queue whose
/// waiting poll may take it, and what the start records for that poll.
///
/// `state` is the run as the start commits it. Publication would route that same
/// state, so a waiting poll changes how soon the task arrives and not where.
pub(crate) fn reserved_start_target(
    state: &WorkflowState,
    routing: Option<&StoredRoutingConfig>,
) -> Option<(QueueKey, tokeira_kernel::ReservedStartTarget)> {
    let pending = state.pending_workflow_task.as_ref()?;
    let queue = routed_queue(routing, state, normal_queue(state));
    let versions = resolve_start_versions(state, &queue, pending.logical_seq, routing);
    let target = tokeira_kernel::ReservedStartTarget {
        deployment_transition: versions.deployment_transition.map(|target| {
            let revision = transition_revision(&target, &versions.resolved);
            (target, revision)
        }),
        target_deployment_version: versions.routing_target,
        target_revision_number: versions.target_revision_number,
    };
    Some((queue, target))
}

/// The queue that a waiting task now belongs on, when `routing` has moved it
/// since it was offered on `offered`'s queue. `None` leaves it where it is, as
/// does a task that isn't the run's waiting one: its start is refused anyway.
///
/// Matching picks a waiting task's version again whenever the queue's routing
/// changes, so no poll of the old version receives it
/// (service/matching/task_queue_partition_manager.go:889-950,2460-2487 @ v1.32.0).
pub(super) fn moved_queue(
    state: &WorkflowState,
    offered: &DispatchableWorkflowTask,
    routing: &StoredRoutingConfig,
) -> Option<QueueKey> {
    let pending = state.pending_workflow_task.as_ref()?;
    if pending.logical_seq != offered.logical_seq || pending.started_event_id.is_some() {
        return None;
    }
    let routed = routed_queue(Some(routing), state, normal_queue(state));
    if routed.deployment == offered.queue.deployment && routed.build_id == offered.queue.build_id {
        return None;
    }
    // A worker that caches the run keeps it unless the queue routes it to
    // another named version. A pin and a move to unversioned workers don't
    // take the task from the cache
    // (service/matching/task_queue_partition_manager.go:2168-2172,2214-2224,2277-2281 @ v1.32.0).
    let cached = offered.queue.task_queue != state.task_queue;
    if cached
        && (routed.deployment.is_none() || state.effective_behavior() == VersioningBehavior::Pinned)
    {
        return None;
    }
    Some(routed)
}

/// One owner-local state/statistics read used by remote-start policy and sizing.
/// It cannot be deserialized or constructed by a caller. The lane never installs
/// this image: its own state and the commit fence remain authoritative.
#[derive(Debug)]
pub struct PreparedWorkflowStart {
    updates: Vec<AdmittedUpdateRequest>,
    state: WorkflowState,
    history_size_bytes: i64,
}

impl PreparedWorkflowStart {
    /// The largest selection this prepared start may send. An admission
    /// after envelope sizing must not enlarge the forwarded response.
    pub fn updates(&self) -> &[AdmittedUpdateRequest] {
        &self.updates
    }

    /// Authoritative image for namespace, normal/sticky policy and envelope binding.
    pub fn state(&self) -> &WorkflowState {
        &self.state
    }
}

/// Re-derive prepared decisions from the lane's state on every OCC attempt.
/// Unrelated transitions can advance the image without invalidating the start.
#[derive(Clone)]
pub(crate) struct WorkflowStartCheck {
    pub(crate) updates: Vec<AdmittedUpdateRequest>,
    run_id: RunId,
    normal_queue: TaskQueueName,
    offered: DispatchableWorkflowTask,
    target: PolledWorkflowTaskTarget,
    routing: Option<StoredRoutingConfig>,
}

impl WorkflowStartCheck {
    /// Refuse stale preparation before the kernel can apply it to the lane image.
    pub(crate) fn validate(&self, loaded: &LoadedRun) -> Result<()> {
        let LoadedRun::Existing(state) = loaded else {
            return Err(crate::WorkflowOfferRejected.into());
        };
        if state.run_id != self.run_id
            || state.run_key != self.offered.run_key
            || state.task_queue != self.normal_queue
        {
            return Err(crate::WorkflowOfferRejected.into());
        }
        // Signals, activity completions and update admissions do not by
        // themselves stale an offer. The kernel fences the scheduled task's
        // incarnation; only changed binding/routing decisions stale preparation.
        // RecordWorkflowTaskStarted checks scheduled event/stamp and started
        // state, not a mutable-state sequence (service/history/api/
        // recordworkflowtaskstarted/api.go @ v1.32.0).
        // History size stays the pre-submit operand, as on the ordinary path.
        let current = resolve_start_target(
            state,
            self.target.history_size_bytes,
            self.target.home,
            &self.offered,
            true,
            self.routing.as_ref(),
        )?;
        if current != self.target {
            return Err(crate::WorkflowOfferRejected.into());
        }
        Ok(())
    }
}

#[cfg(feature = "conformance")]
fn target_version_changed_enabled() -> bool {
    crate::conformance::reads()
        .get_bool("system.enableSendTargetVersionChanged")
        .unwrap_or(true)
}

/// `history.maxTotalUpdates` default (`constants.go:2561-2565 @ v1.32.0`); only
/// its product with the ratio below is consulted, never the hard limit. Off
/// the `conformance` feature the product is already folded into
/// `ContinueAsNewAdvicePolicy::V1_31_0`.
#[cfg(feature = "conformance")]
const WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES: i64 = 2_000;

/// `history.maxTotalUpdates.suggestContinueAsNewThreshold` default
/// (`constants.go:2566-2570 @ v1.32.0`).
#[cfg(feature = "conformance")]
const MAX_TOTAL_UPDATES_SUGGEST_CONTINUE_AS_NEW_THRESHOLD: f64 = 0.9;

/// The thresholds handed to the kernel with every workflow-task start.
///
/// Off the `conformance` feature these are the v1.32.0 defaults pinned in the
/// release with no production configuration field (continue-as-new-advice,
/// Requirements 3.1, 3.6). The update threshold is ceil(max_total × ratio) and
/// `0` when either operand is `0`, which disables that reason
/// (`update/registry.go:182-184, 497-500 @ v1.32.0`).
#[cfg(not(feature = "conformance"))]
pub fn continue_as_new_advice_policy() -> tokeira_kernel::ContinueAsNewAdvicePolicy {
    tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0
}

/// The thresholds handed to the kernel with every workflow-task start, read
/// through the override bridge with a per-key fallback to the pinned defaults
/// (continue-as-new-advice, Requirement 3.2).
#[cfg(feature = "conformance")]
pub fn continue_as_new_advice_policy() -> tokeira_kernel::ContinueAsNewAdvicePolicy {
    let reads = crate::conformance::reads();
    let defaults = tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0;
    let max_total_updates = reads
        .get_i64("history.maxTotalUpdates")
        .unwrap_or(WORKFLOW_EXECUTION_MAX_TOTAL_UPDATES);
    let ratio = reads
        .get_f64("history.maxTotalUpdates.suggestContinueAsNewThreshold")
        .unwrap_or(MAX_TOTAL_UPDATES_SUGGEST_CONTINUE_AS_NEW_THRESHOLD);
    tokeira_kernel::ContinueAsNewAdvicePolicy {
        history_size_threshold_bytes: reads
            .get_i64("limit.historySize.suggestContinueAsNew")
            .unwrap_or(defaults.history_size_threshold_bytes),
        history_count_threshold: reads
            .get_i64("limit.historyCount.suggestContinueAsNew")
            .unwrap_or(defaults.history_count_threshold),
        total_updates_suggest_threshold: total_updates_suggest_threshold(max_total_updates, ratio),
        target_version_changed_enabled: target_version_changed_enabled(),
    }
}

/// ceil(max_total × ratio), or `0` when either operand is non-positive
/// (`update/registry.go:182-184 @ v1.32.0`).
#[cfg_attr(not(feature = "conformance"), allow(dead_code))]
fn total_updates_suggest_threshold(max_total_updates: i64, ratio: f64) -> u32 {
    // A NaN ratio disables the reason like a non-positive one: `max × NaN`
    // could never clear a threshold, and `ceil` of it would be meaningless.
    if max_total_updates <= 0 || ratio.is_nan() || ratio <= 0.0 {
        return 0;
    }
    let product = (max_total_updates as f64 * ratio).ceil();
    if product >= f64::from(u32::MAX) {
        u32::MAX
    } else {
        product as u32
    }
}

const DEFAULT_PENDING_COMMAND_LIMIT: usize = 2_000;

fn normalize_pending_command_limit(configured: Option<i64>) -> Option<usize> {
    let configured = configured.unwrap_or(DEFAULT_PENDING_COMMAND_LIMIT as i64);
    usize::try_from(configured).ok().filter(|limit| *limit > 0)
}

#[cfg(not(feature = "conformance"))]
fn pending_command_limit(_key: &str) -> Option<usize> {
    normalize_pending_command_limit(None)
}

#[cfg(feature = "conformance")]
fn pending_command_limit(key: &str) -> Option<usize> {
    normalize_pending_command_limit(crate::conformance::reads().get_i64(key))
}

/// A size or count limit for a workflow task's commands: v1.32.0's value,
/// which only the Temporal functional harness's build overrides
/// (`workflow-task-command-limits` criterion 2.13; `conformance-config-override`).
#[cfg(not(feature = "conformance"))]
fn command_limit(_key: &str, default: usize) -> usize {
    default
}

#[cfg(feature = "conformance")]
fn command_limit(key: &str, default: usize) -> usize {
    crate::conformance::reads()
        .get_i64(key)
        .and_then(|value| usize::try_from(value).ok())
        .unwrap_or(default)
}

// Capture the fault from the same pre-completion image the kernel will
// validate. A completion would replace the worker stamp and sticky queue
// (service/history/api/respondworkflowtaskcompleted/api.go:221-243,261-272 @ v1.32.0).
fn completion_version_error(
    state: &WorkflowState,
    req: &WorkflowTaskCompletedRequest,
    deployment: CompletionDeployment,
) -> Option<crate::WorkflowTaskPageError> {
    if deployment == CompletionDeployment::UnknownBehaviorWithoutDeployment
        || (req.versioning_behavior != VersioningBehavior::Unspecified
            && deployment == CompletionDeployment::None)
    {
        return Some(crate::WorkflowTaskPageError::MissingDeployment);
    }
    let stamp = req
        .worker_version
        .as_ref()
        .and_then(|worker| worker.stamp.as_ref());
    let build = stamp.map_or("", |stamp| stamp.build_id.as_str());
    // Assignment enables the check. A redirect can put this attempt on
    // another build (service/history/workflow/workflow_task_state_machine.go:224-243
    // and service/history/api/respondworkflowtaskcompleted/api.go:231-242 @ v1.32.0).
    let started_build = state
        .pending_workflow_task
        .as_ref()
        .and_then(|task| task.target_deployment_version.as_ref())
        .map_or("", |version| version.build_id.as_str());
    if state.assigned_build_id().is_some()
        && state
            .sticky
            .as_ref()
            .is_none_or(|sticky| sticky.sticky_queue.0.is_empty())
        && build != started_build
    {
        return Some(crate::WorkflowTaskPageError::WrongBuild {
            expected: started_build.to_owned(),
            actual: build.to_owned(),
        });
    }
    let previously_versioned = state
        .versioning_info
        .as_ref()
        .and_then(|info| info.most_recent_worker_version_stamp.as_ref())
        .is_some_and(|stamp| stamp.use_versioning);
    (previously_versioned
        && !stamp.is_some_and(|stamp| stamp.use_versioning)
        && deployment != CompletionDeployment::VersionedOptions
        && state.effective_behavior() == VersioningBehavior::Unspecified)
        .then_some(crate::WorkflowTaskPageError::VersioningRequired)
}

/// Only a refusal needs a dry run. Let the kernel's task match and pause
/// checks take precedence over a version fault without running commands
/// (service/history/api/respondworkflowtaskcompleted/api.go:202-283 @ v1.32.0).
pub fn validate_completion_version(
    loaded: &LoadedRun,
    req: &WorkflowTaskCompletedRequest,
    deployment: CompletionDeployment,
) -> Result<()> {
    if let LoadedRun::Existing(state) = loaded
        && let Some(error) = completion_version_error(state, req, deployment)
    {
        validate_completion_task(loaded.clone(), req.clone())?;
        return Err(error.into());
    }
    Ok(())
}

/// Guard the reset on every attempt so a late refusal cannot clear a
/// successor's sticky affinity.
pub(crate) fn speculative_sticky_matches(loaded: &LoadedRun, token: &WorkflowTaskToken) -> bool {
    matches!(loaded, LoadedRun::Existing(state)
        if state.sticky.as_ref().is_some_and(|sticky| !sticky.sticky_queue.0.is_empty())
        && state.pending_workflow_task.as_ref().is_some_and(|task|
            task.task_type == tokeira_kernel::WorkflowTaskType::Speculative
            && task.logical_seq == token.logical_seq
            && task.started_event_id == Some(token.started_event_id)
            && task.attempt == token.attempt))
}

/// Whether the failure recorded in the place of a refused completion released
/// the task.
///
/// A repeated failure may commit only the release of held callbacks
/// or return an applied no-op. In both cases the task stays started
/// and buffered queries must wait for a later reply
/// (service/history/api/respondworkflowtaskcompleted/api.go:486-515,768-780 @ v1.32.0).
///
/// A home lost to another node is the one failure that answers the call itself:
/// the worker's commands were judged by a node that can no longer record the
/// verdict, so the new owner has to judge them. v1.32.0 too answers a failed
/// update with that error, not with the command's
/// (service/history/api/respondworkflowtaskcompleted/api.go:701-710 @ v1.32.0).
fn committed_task_failure(
    submitted: Result<CommitResult>,
    run_key: RunKey,
    refused: &str,
) -> Result<bool> {
    match submitted {
        Ok(result) => Ok(matches!(result, CommitResult::Applied { new_state }
            if new_state
                .pending_workflow_task
                .as_ref()
                .and_then(|task| task.started_event_id)
                .is_none())),
        Err(error) if error.is::<crate::NotShardOwner>() => Err(error),
        Err(error) => {
            tracing::warn!(?error, ?run_key, refused, "failed to persist WFT failure");
            Ok(false)
        }
    }
}

/// Whether the kernel found the completion's task and refused what the completion
/// asks for.
pub fn refuses_the_commands(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<crate::KernelRejected>(),
        Some(crate::KernelRejected(
            tokeira_kernel::Reject::InvalidCommandAttributes { .. }
                | tokeira_kernel::Reject::CommandExceedsLimit { .. }
                | tokeira_kernel::Reject::BadUpdateMessage { .. }
                | tokeira_kernel::Reject::UpdateLimitExceeded(_)
        ))
    )
}

/// The `outcome` label of one completion call, decided here for every path
/// (see [`runtime_metrics::WORKFLOW_TASK_COMPLETED_TOTAL`]).
///
/// `rejected`: the call was refused and its own transition committed nothing.
/// The token, the task match, a version or page check, a command, or a
/// heartbeat timeout refused it; a failed or timed-out task may be recorded in
/// its place. `failure`: storage failed or the commit lost a conflict, so
/// the call's effect is unknown and a retry may succeed.
fn completion_outcome(result: std::result::Result<&CommitResult, &anyhow::Error>) -> OutcomeLabel {
    match result {
        Ok(CommitResult::Applied { .. } | CommitResult::Duplicate) => OutcomeLabel::Success,
        Ok(CommitResult::Conflict { .. } | CommitResult::CurrentExecutionConflict { .. }) => {
            OutcomeLabel::Failure
        }
        Err(error)
            if error.is::<crate::KernelRejected>()
                || error.is::<crate::WorkflowTaskPageError>()
                || error.is::<crate::NotShardOwner>()
                || error.is::<crate::errors::InvalidWorkflowCommand>()
                || error.is::<crate::errors::UpdateMessageNotFound>()
                || error.is::<crate::errors::WorkflowTaskHeartbeatTimedOut>() =>
        {
            OutcomeLabel::Rejected
        }
        Err(_) => OutcomeLabel::Failure,
    }
}

/// Whether the completion's token still names the run's started task and the run
/// may complete it, judged without the completion's commands. A refusal that rests
/// on the request itself asks this first, so that a completion which comes too late
/// is told that its task is gone.
pub fn validate_completion_task(
    loaded: LoadedRun,
    mut req: WorkflowTaskCompletedRequest,
) -> Result<()> {
    req.commands.clear();
    req.command_sizes.clear();
    req.command_annotations.clear();
    req.inline_workflow_task = None;
    tokeira_kernel::Kernel::apply(&BasicKernel, loaded, Command::WorkflowTaskCompleted(req))
        .map_err(|reject| {
            crate::KernelRejected(match reject {
                tokeira_kernel::Reject::RunClosed(_) => {
                    tokeira_kernel::Reject::NoPendingWorkflowTask
                }
                other => other,
            })
        })?;
    Ok(())
}

/// Prepare the refusal of a completion whose close command, at `index`, is a
/// continue-as-new with a fault: one that the edge found (`successor_error`), or a
/// workflow type that is too long. `None` if there is no fault, or the close is not
/// a continue-as-new; the request is then unchanged.
///
/// The request keeps the commands up to the close, so the kernel still judges what
/// comes before it. The returned plan makes [`crate::decisions::successor_start_after`]
/// refuse the tentative close with the fault.
///
/// # Panics
///
/// If `req` has no command at `index`. The caller has found the close command there.
pub fn refuse_continue_as_new(
    req: &mut WorkflowTaskCompletedRequest,
    index: usize,
    inherited_type: &str,
    successor_error: Option<ContinueAsNewError>,
) -> Option<SuccessorPlan> {
    let command = &mut req.commands[index];
    let WorkflowCommand::ContinueAsNew {
        workflow_type,
        task_queue,
        search_attributes,
        inherit_build_id,
        ..
    } = command.semantic_command_mut()
    else {
        return None;
    };
    let error = continue_as_new_error(&workflow_type.0, inherited_type, successor_error)?;
    // Keep the close in command order so an earlier timer cancellation can
    // consume the last buffered event. A preflight read could miss
    // both that cancellation and a signal racing the completion
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:934-944,1047-1078 @ v1.32.0).
    // Build ID and size checks follow all attribute failures
    // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1081-1112 @ v1.32.0).
    *inherit_build_id = false;
    match &error {
        ContinueAsNewError::Mapping(_) | ContinueAsNewError::WorkflowType(_) => {
            // Both refusals already carry their full text. Inherit safe
            // names and omit search values so neither queue validation
            // nor a NUL storage check can mask the earlier refusal
            // (service/history/api/command_attr_validator.go:402-453 @ v1.32.0).
            workflow_type.0.clear();
            *task_queue = Default::default();
            *search_attributes = Default::default();
        }
        ContinueAsNewError::Timing(message)
            if !tokeira_kernel::is_internal_per_ns_task_queue(&task_queue.0) =>
        {
            // Only a reserved queue still needs the parent's exemption
            // check. Otherwise the kernel's duration refusal checks the
            // buffer, inherits names and quotes the queue before any
            // storage check (service/history/api/command_attr_validator.go:402-448 @ v1.32.0).
            *command = WorkflowCommand::InvalidDuration {
                cause: tokeira_kernel::WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                // The kernel replaces the separator before the context.
                // Preserve any punctuation in the retry error itself.
                message: format!("{message}."),
                workflow_type: std::mem::take(&mut workflow_type.0),
                task_queue: std::mem::take(&mut task_queue.0),
            };
        }
        ContinueAsNewError::Timing(_) | ContinueAsNewError::Validation(_) => {}
    }
    req.command_sizes.truncate(index);
    req.commands.truncate(index + 1);
    Some(SuccessorPlan::RefusedContinueAsNew(error))
}

// A run's workflow type is immutable, so the same effective name applies on
// every lane retry. Mapping comes first, then the byte limit, then queue and
// timing checks (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1053-1078
// and service/history/api/command_attr_validator.go:402-425 @ v1.32.0).
fn continue_as_new_error(
    requested: &str,
    inherited: &str,
    error: Option<ContinueAsNewError>,
) -> Option<ContinueAsNewError> {
    let name = if requested.is_empty() {
        inherited
    } else {
        requested
    };
    if !matches!(error, Some(ContinueAsNewError::Mapping(_))) && name.len() > MAX_ID_LENGTH_LIMIT {
        return Some(ContinueAsNewError::WorkflowType(format!(
            "WorkflowType on ContinueAsNewWorkflowExecutionCommand exceeds length limit. WorkflowType={name} Length={} Limit={MAX_ID_LENGTH_LIMIT}",
            name.len()
        )));
    }
    error
}

/// The size and count limits on the commands of one completion, which the kernel
/// applies. A conformance run may change them, so ask for each completion.
pub fn workflow_task_completion_limits() -> WorkflowTaskCompletionLimits {
    use tokeira_kernel::limits;
    WorkflowTaskCompletionLimits {
        pending_child_workflows: pending_command_limit("limit.numPendingChildExecutions.error"),
        pending_activities: pending_command_limit("limit.numPendingActivities.error"),
        pending_signals: pending_command_limit("limit.numPendingSignals.error"),
        pending_cancel_requests: pending_command_limit("limit.numPendingCancelRequests.error"),
        blob_size_limit: limits::effective_limit(
            command_limit("limit.blobSize.warn", limits::BLOB_SIZE_LIMIT_WARN),
            command_limit("limit.blobSize.error", limits::BLOB_SIZE_LIMIT_ERROR),
        ),
        memo_size_limit: limits::effective_limit(
            command_limit("limit.memoSize.warn", limits::MEMO_SIZE_LIMIT_WARN),
            command_limit("limit.memoSize.error", limits::MEMO_SIZE_LIMIT_ERROR),
        ),
        search_attributes_keys_limit: command_limit(
            "frontend.searchAttributesNumberOfKeysLimit",
            limits::SEARCH_ATTRIBUTES_NUMBER_OF_KEYS_LIMIT,
        ),
        search_attribute_value_size_limit: command_limit(
            "frontend.searchAttributesSizeOfValueLimit",
            limits::SEARCH_ATTRIBUTES_SIZE_OF_VALUE_LIMIT,
        ),
        search_attributes_total_size_limit: command_limit(
            "frontend.searchAttributesTotalSizeLimit",
            limits::SEARCH_ATTRIBUTES_TOTAL_SIZE_LIMIT,
        ),
        pending_nexus_operations: command_limit(
            "component.nexusoperations.limit.operation.concurrency",
            limits::PENDING_NEXUS_OPERATIONS_LIMIT,
        ),
        // Checked when the worker accepts, rejects or completes an update the
        // run doesn't hold (`signal-update-limits` criterion 2.13).
        total_updates: crate::update::update_limits().total,
    }
}

/// Resolve the deployment version a polled workflow task should target.
///
/// A transition wins over an override. Pinned runs use their effective
/// version and retain their own revision. Other runs follow current or
/// ramping traffic (service/history/workflow/util.go:180-225 @ v1.32.0).
pub(crate) fn resolve_workflow_task_target_version(
    routing_config: &StoredRoutingConfig,
    state: &WorkflowState,
) -> ResolvedWorkflowTaskTarget {
    let Some(info) = state.versioning_info.as_ref() else {
        let (deployment_version, revision_number) =
            routing_config_target_with_revision(routing_config, &state.workflow_id);
        return ResolvedWorkflowTaskTarget {
            deployment_version,
            revision_number,
            pinned: false,
        };
    };

    // A transition takes precedence over any override, but its directive
    // is still auto-upgrade. Matching can therefore redirect the next
    // task again, including when the current version is unset.
    // service/history/workflow/util.go:180-189,216-225 and
    // service/matching/task_queue_partition_manager.go:2214-2230,2263-2267,2355-2374 @ v1.32.0
    if info.version_transition.is_some()
        || (info.versioning_override.is_none()
            && state.previous_started_event_id == 0
            && info.behavior == VersioningBehavior::AutoUpgrade)
    {
        return auto_upgrade_target(routing_config, state, info.revision_number);
    }

    // An unknown pin has pinned behavior but no override target. In that
    // case dispatch stays on the reported version, when present
    // (service/history/workflow/util.go:191-206,216-225 @ v1.32.0).
    if state.effective_behavior() == VersioningBehavior::Pinned {
        return ResolvedWorkflowTaskTarget {
            deployment_version: state.effective_deployment().cloned(),
            revision_number: info.revision_number,
            pinned: true,
        };
    }
    let (deployment_version, revision_number) =
        routing_config_target_with_revision(routing_config, &state.workflow_id);
    ResolvedWorkflowTaskTarget {
        deployment_version,
        revision_number,
        pinned: false,
    }
}

/// Pick the routing target for AUTO_UPGRADE / unversioned traffic from a
/// deployment's routing config, splitting by ramp percentage.
///
/// A nil current version means the deployment routes this traffic to
/// unversioned workers (returns None). A configured ramp can likewise target
/// unversioned workers. The split is keyed on workflow ID so sending, receiving,
/// and task-start nodes agree for the same routing config.
///
/// Selection follows `common/worker_versioning/worker_versioning.go:844-870 @ v1.32.0`:
/// nonpositive percentages select current, exactly 100 selects ramping, and
/// otherwise the f64 threshold `100 * (Fingerprint32(id) / 2^32)` selects ramping
/// when it is <= the f32 percentage widened to f64 (divide before multiplying).
/// Fingerprint32 is go-farm v0.0.0-20240924180020-3414d57e47da's portable Hash32;
/// [`super::ramp`] computes the threshold without storing it.
#[cfg(test)]
pub(crate) fn routing_config_target(
    routing_config: &StoredRoutingConfig,
    workflow_id: &WorkflowId,
) -> Option<WorkerDeploymentVersionRef> {
    routing_config_target_with_revision(routing_config, workflow_id).0
}

/// Return the selected routing target and the revision belonging to that target.
///
/// The selected config supplies its own revision. An absent answer has
/// revision zero even if another target advanced the aggregate.
/// Borrowing that revision could clear a newer decline on a stale match.
/// common/worker_versioning/worker_versioning.go:899-907,917-934,1039-1066 @ v1.32.0
fn routing_config_target_with_revision(
    routing_config: &StoredRoutingConfig,
    workflow_id: &WorkflowId,
) -> (Option<WorkerDeploymentVersionRef>, i64) {
    directive_target_with_revision(routing_config, workflow_id, false)
}

/// Only a named ramp can bypass the split. Forcing an unversioned ramp
/// still gives current its usual share, including for sticky checks and
/// the start's notification target.
/// common/worker_versioning/worker_versioning.go:844-870 @ v1.32.0
pub(crate) fn directive_target_with_revision(
    routing_config: &StoredRoutingConfig,
    workflow_id: &WorkflowId,
    use_ramping_version: bool,
) -> (Option<WorkerDeploymentVersionRef>, i64) {
    let named_ramp = routing_config.ramping_version.is_some();
    if (use_ramping_version && named_ramp)
        || ((named_ramp || routing_config.ramping_to_unversioned)
            && super::ramp::selects_ramping(
                &workflow_id.0,
                routing_config.ramping_version_percentage,
            ))
    {
        return (
            routing_config
                .ramping_version
                .as_ref()
                .map(version_key_to_ref),
            routing_config.ramping_version_revision_number,
        );
    }
    (
        routing_config
            .current_version
            .as_ref()
            .map(version_key_to_ref),
        routing_config.current_version_revision_number,
    )
}

/// The run timeout and the workflow task timeout of the run that a continue-as-new
/// command asks for.
///
/// For a new command only. The close event that is recorded for it holds both values, and
/// having no run timeout is one of them. A caller that starts the next run from a recorded
/// close takes them from there and must not apply these defaults again
/// (`service/history/api/command_attr_validator.go:435-445`,
/// `service/history/historybuilder/event_factory.go:489-490 @ v1.32.0`).
pub fn resolve_continue_as_new_timeouts(
    predecessor: &WorkflowState,
    requested_run: Option<Duration>,
    requested_task: Duration,
) -> (Option<Duration>, Duration) {
    // The chain duration bounds the run even when neither run sets a limit.
    // The timeout scanner separately enforces the chain's absolute deadline
    // (service/history/api/create_workflow_util.go:362-374 and
    // service/history/workflow/mutable_state_impl.go:3070-3084 @ v1.32.0).
    let run = requested_run
        .filter(|timeout| timeout.is_positive())
        .or(predecessor.workflow_run_timeout);
    let run = [run, predecessor.workflow_execution_timeout]
        .into_iter()
        .flatten()
        .filter(|timeout| timeout.is_positive())
        .min();

    // The stock default is a fallback only if the run has none. The server's
    // task maximum applies even on an unlimited run (common/primitives/constants.go:15-16,
    // service/history/api/create_workflow_util.go:28-29,376-395 @ v1.32.0).
    let task = if requested_task.is_positive() {
        requested_task
    } else if predecessor.workflow_task_timeout.is_positive() {
        predecessor.workflow_task_timeout
    } else {
        Duration::seconds(10)
    };
    let task = task.min(Duration::seconds(120));
    (run, run.map_or(task, |limit| task.min(limit)))
}

/// Resolve the versioning state committed with a Continue-as-New successor.
///
/// All mutable membership observations are Boolean inputs supplied by runtime;
/// this function is pure and therefore suitable for reference-model testing.
/// Inheritance depends on the successor queue and the requested initial
/// behavior (service/history/workflow/mutable_state_impl.go:2660-2735 @ v1.32.0).
pub(crate) fn resolve_continue_as_new_versioning(
    predecessor: &WorkflowState,
    successor_task_queue: &TaskQueueName,
    initial_behavior: ContinueAsNewVersioningBehavior,
    source_version_has_successor_queue: bool,
    pinned_override_has_successor_queue: bool,
) -> Option<WorkflowVersioningInfo> {
    let same_task_queue = predecessor.task_queue == *successor_task_queue;
    let source_compatible = same_task_queue || source_version_has_successor_queue;
    let override_compatible = same_task_queue || pinned_override_has_successor_queue;
    let effective_behavior = predecessor.effective_behavior();
    let effective_version = predecessor.effective_deployment().cloned();
    let revision_number = predecessor
        .versioning_info
        .as_ref()
        .map(|info| info.revision_number)
        .unwrap_or_default();
    let pinned_override = predecessor
        .versioning_override()
        .and_then(|override_| match override_ {
            VersioningOverride::Pinned { .. } if override_compatible => Some(override_.clone()),
            _ => None,
        });

    let inherited_pinned = (effective_behavior == VersioningBehavior::Pinned
        && initial_behavior == ContinueAsNewVersioningBehavior::Unspecified
        && source_compatible)
        .then_some(effective_version.clone())
        .flatten();
    let requests_auto_upgrade = initial_behavior != ContinueAsNewVersioningBehavior::Unspecified;
    let inherited_auto_upgrade = ((effective_behavior == VersioningBehavior::AutoUpgrade
        || (effective_behavior == VersioningBehavior::Pinned && requests_auto_upgrade))
        && source_compatible
        && revision_number != 0)
        .then_some(effective_version)
        .flatten();

    if inherited_pinned.is_none() && inherited_auto_upgrade.is_none() && pinned_override.is_none() {
        return None;
    }

    let mut info = WorkflowVersioningInfo {
        versioning_override: pinned_override,
        ..WorkflowVersioningInfo::default()
    };
    if let Some(version) = inherited_pinned {
        // Only a successor inheriting the pin can decline. Copy the target
        // and revision from the same observation, preferring the notification
        // even when its target is unversioned (service/history/workflow/mutable_state_impl.go:2670-2683,2735,2852-2865 @ v1.32.0).
        if let Some(previous) = &predecessor.versioning_info {
            if let Some(target) = &previous.last_notified_target_version {
                info.declined_target_version_upgrade = Some(target.clone());
                info.declined_revision = previous.last_notified_revision;
            } else {
                info.declined_target_version_upgrade =
                    previous.declined_target_version_upgrade.clone();
                info.declined_revision = previous.declined_revision;
            }
        }
        info.behavior = VersioningBehavior::Pinned;
        info.deployment_version = Some(version);
        info.revision_number = revision_number;
    } else if let Some(version) = inherited_auto_upgrade {
        info.behavior = VersioningBehavior::AutoUpgrade;
        info.deployment_version = Some(version);
        info.revision_number = revision_number;
        info.continue_as_new_initial_versioning_behavior = initial_behavior;
    }
    Some(info)
}

/// Resolve versioning state inherited by a child workflow start.
///
/// Child workflows inherit the parent's effective pinned Version or AutoUpgrade
/// source only when the child remains in the same namespace and its workflow task
/// queue belongs to that Version. A pinned override follows the same compatibility
/// rule. Unlike Continue-as-New, a child never inherits the parent's one-run
/// `USE_RAMPING_VERSION` instruction; its AutoUpgrade source always starts with an
/// unspecified initial behavior (`transfer_queue_active_task_executor.go:960-1042 @
/// v1.32.0`). Mutable membership observations are supplied by the runtime caller so
/// this decision remains pure.
pub(crate) fn resolve_child_versioning(
    parent: &WorkflowState,
    child_task_queue: &TaskQueueName,
    same_namespace: bool,
    source_version_has_child_queue: bool,
    pinned_override_has_child_queue: bool,
) -> Option<WorkflowVersioningInfo> {
    if !same_namespace {
        return None;
    }

    let same_task_queue = parent.task_queue == *child_task_queue;
    let source_compatible = same_task_queue || source_version_has_child_queue;
    let override_compatible = same_task_queue || pinned_override_has_child_queue;
    let effective_behavior = parent.effective_behavior();
    let effective_version = parent.effective_deployment().cloned();
    let revision_number = parent
        .versioning_info
        .as_ref()
        .map(|info| info.revision_number)
        .unwrap_or_default();
    // Children inherit a compatible target, including a pending one-time
    // move (service/history/transfer_queue_active_task_executor.go:1003-1011 @ v1.32.0).
    let pinned_override = parent
        .versioning_override()
        .filter(|value| override_compatible && value.target().is_some())
        .cloned();
    let inherited_pinned = (effective_behavior == VersioningBehavior::Pinned && source_compatible)
        .then_some(effective_version.clone())
        .flatten();
    let inherited_auto_upgrade = (effective_behavior == VersioningBehavior::AutoUpgrade
        && source_compatible
        && revision_number != 0)
        .then_some(effective_version)
        .flatten();

    if inherited_pinned.is_none() && inherited_auto_upgrade.is_none() && pinned_override.is_none() {
        return None;
    }

    let mut info = WorkflowVersioningInfo {
        versioning_override: pinned_override,
        ..WorkflowVersioningInfo::default()
    };
    if let Some(version) = inherited_pinned {
        info.behavior = VersioningBehavior::Pinned;
        info.deployment_version = Some(version);
        info.revision_number = revision_number;
    } else if let Some(version) = inherited_auto_upgrade {
        info.behavior = VersioningBehavior::AutoUpgrade;
        info.deployment_version = Some(version);
        info.revision_number = revision_number;
        info.continue_as_new_initial_versioning_behavior =
            ContinueAsNewVersioningBehavior::Unspecified;
    }
    Some(info)
}

/// Project the versioning state that command handling observes on this completion.
///
/// The clone is only a runtime decision operand; the kernel still performs the
/// authoritative mutation. v1.32.0 applies the completing worker's behavior and
/// Version in `afterAddWorkflowTaskCompletedEvent` before it evaluates a
/// Continue-as-New command, so resolving from the loaded pre-completion state would
/// lose a first-task `PINNED` report (`workflow_task_state_machine.go` and
/// `mutable_state_impl.go:2660-2816 @ v1.32.0`).
fn state_after_wft_completion_versioning(
    predecessor: &WorkflowState,
    behavior: VersioningBehavior,
    deployment_version: Option<WorkerDeploymentVersionRef>,
    worker_deployment_name: Option<String>,
) -> WorkflowState {
    let mut projected = predecessor.clone();
    projected.apply_wft_versioning(behavior, deployment_version, worker_deployment_name);
    projected
}

/// A failed first attempt retains the directive. Both offer and start use
/// the last successfully completed task as the boundary.
/// service/history/workflow/mutable_state_impl.go:9805-9820 @ v1.32.0
pub(crate) fn use_ramping_version(state: &WorkflowState) -> bool {
    state.previous_started_event_id == 0
        && state.versioning_info.as_ref().is_some_and(|info| {
            info.continue_as_new_initial_versioning_behavior
                == ContinueAsNewVersioningBehavior::UseRampingVersion
        })
}

/// A newer directive within the same deployment keeps a pending move
/// or inherited first task from bouncing back while queue routing catches up.
/// An unversioned queue always uses the default worker pool. The first
/// task's ramp directive survives retries until a successful completion.
/// service/matching/task_queue_partition_manager.go:2156-2166,2214-2230,2355-2374
/// and service/history/workflow/mutable_state_impl.go:9805-9820 @ v1.32.0
fn auto_upgrade_target(
    routing_config: &StoredRoutingConfig,
    state: &WorkflowState,
    directive_revision: i64,
) -> ResolvedWorkflowTaskTarget {
    let force_ramp = use_ramping_version(state);
    let (target, revision_number) =
        directive_target_with_revision(routing_config, &state.workflow_id, force_ramp);
    if !force_ramp
        && let (Some(source), Some(destination)) = (state.effective_deployment(), &target)
        && source.deployment_name == destination.deployment_name
        && revision_number < directive_revision
    {
        return ResolvedWorkflowTaskTarget {
            deployment_version: Some(source.clone()),
            revision_number: directive_revision,
            pinned: false,
        };
    }
    ResolvedWorkflowTaskTarget {
        deployment_version: target,
        revision_number,
        pinned: false,
    }
}

/// Re-derive an activity task's disposable queue and dispatch revision from
/// authoritative run and Worker Deployment state, as matching does when it adds a
/// task. That includes the task that an activity's retry timer adds, so durable
/// run state decides and not a stored broker target.
pub(crate) async fn route_activity_task_queue(
    registry: Option<&DeploymentRegistry>,
    state: &WorkflowState,
    queue: QueueKey,
    fallback_revision: i64,
) -> Result<(QueueKey, i64)> {
    if has_legacy_build(state, &queue) {
        return Ok((queue, 0));
    }
    let Some(registry) = registry else {
        return Ok((queue, fallback_revision));
    };
    let listing = registry.routing_snapshot(state.namespace_id).await?;
    Ok(routed_activity_queue(&listing, state, queue))
}

/// A legacy build directive bypasses deployment selection even on a queue with a
/// current version. Independent activities still follow the queue's rules
/// (service/matching/task_queue_partition_manager.go:2214-2229,2278-2305 @ v1.32.0).
fn has_legacy_build(state: &WorkflowState, queue: &QueueKey) -> bool {
    state.effective_behavior() == VersioningBehavior::Unspecified
        && queue.deployment.is_none()
        && queue.build_id.as_ref().is_some_and(|id| !id.0.is_empty())
}

/// Where one listing sends an activity of `state` that is dispatched to `queue`,
/// and the revision of that decision.
///
/// A pinned run's activity stays on the pin if that version serves the queue.
/// Otherwise it is independent and follows the queue's own split, as an
/// auto-upgrade run's activity does. A run whose own revision is ahead of the
/// queue's keeps its version within the same deployment, so an activity can't
/// take its run back to a version that the run has just left. The default queue
/// has no revision.
/// (service/matching/task_queue_partition_manager.go:2139,2156-2209,2214-2240,2355-2374
/// and service/history/worker_versioning_util.go:213-225 @ v1.32.0)
pub(crate) fn routed_activity_queue(
    listing: &RoutingSnapshot,
    state: &WorkflowState,
    mut queue: QueueKey,
) -> (QueueKey, i64) {
    if has_legacy_build(state, &queue) {
        return (queue, 0);
    }
    let behavior = state.effective_behavior();
    let pin = state.effective_deployment().filter(|version| {
        behavior == VersioningBehavior::Pinned
            && listing.serves_activities(&queue.task_queue.0, version)
    });
    let (target, revision) = match pin {
        Some(version) => (Some(version.clone()), 0),
        None => {
            // An unversioned run's directive carries no revision.
            let directive_revision = state
                .versioning_info
                .as_ref()
                .filter(|_| behavior != VersioningBehavior::Unspecified)
                .map_or(0, |info| info.revision_number);
            let routing = listing.activity_routing(&queue.task_queue.0);
            let target = auto_upgrade_target(&routing, state, directive_revision);
            (target.deployment_version, target.revision_number)
        }
    };
    let revision = if target.is_some() { revision } else { 0 };
    let (deployment, build) = target
        .map(|version| {
            (
                DeploymentId(version.deployment_name),
                BuildId(version.build_id),
            )
        })
        .unzip();
    queue.deployment = deployment;
    queue.build_id = build;
    (queue, revision)
}

fn version_key_to_ref(version: &WorkerDeploymentVersionKey) -> WorkerDeploymentVersionRef {
    WorkerDeploymentVersionRef {
        deployment_name: version.deployment_name.0.clone(),
        build_id: version.build_id.0.clone(),
    }
}

/// Reconstruct the worker deployment version from the Matching queue key.
///
/// A missing deployment participates in comparisons, including a move
/// away from a named version (common/worker_versioning/worker_versioning.go:192-218 @ v1.32.0).
pub(super) fn poller_deployment_version(queue: &QueueKey) -> Option<WorkerDeploymentVersionRef> {
    Some(WorkerDeploymentVersionRef {
        deployment_name: queue.deployment.as_ref()?.0.clone(),
        build_id: queue.build_id.as_ref()?.0.clone(),
    })
}

/// Decide whether a polled workflow task should start a deployment-version
/// transition toward the poller's version.
///
/// Matching already chose the poller. Comparing it to a fresh routing
/// target could miss a move when routing changed between dispatch and
/// start. Compare the poller to the workflow's effective deployment,
/// including when either side is unversioned.
/// service/history/api/recordworkflowtaskstarted/api.go:151-205 @ v1.32.0
fn transition_for_polled_workflow_task(
    state: &WorkflowState,
    target: &ResolvedWorkflowTaskTarget,
    queue: &QueueKey,
    speculative: bool,
) -> Option<VersionTarget> {
    // A speculative start persists no transition. Its completion can still
    // change deployment (service/history/api/recordworkflowtaskstarted/api.go:180-191 @ v1.32.0).
    if speculative || target.pinned {
        return None;
    }
    let poller_version = poller_deployment_version(queue);
    (state.effective_deployment() != poller_version.as_ref())
        .then(|| VersionTarget::from_deployment(poller_version))
}

impl<R> TokeiraRuntime<R>
where
    R: RunRepository + 'static,
{
    /// Poll `queue` for a workflow task only, waiting up to `timeout_after`.
    ///
    /// A queued copy that the run's owner refuses as stale (its task already
    /// started or superseded, its run paused, closed or gone) is discarded and
    /// the poll waits on, as [`Self::poll_workflow_activation_within`] does.
    /// Copies are expected: offers are disposable hints, and a discovery page
    /// read before a start can admit its task once that start has released the
    /// offer. Only the owner's fenced start decides. Temporal's matching likewise
    /// drops a task that history refuses to start and keeps polling
    /// (`PollWorkflowTaskQueue`, `service/matching/matching_engine.go @ v1.32.0`).
    pub async fn poll_workflow_task(
        &self,
        queue: QueueKey,
        worker_identity: WorkerIdentity,
        timeout_after: tokio::time::Duration,
    ) -> Result<Option<StartedWorkflowTask>> {
        self.ready().await?;
        let mut demand = self.register_workflow_poll(&queue);
        let deadline = tokio::time::Instant::now() + timeout_after;
        loop {
            // After a stale copy the poll needs another task, and discovery is told.
            if let Some(demand) = &mut demand {
                demand.waits();
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let polled = match self
                .broker
                .poll_workflow_task(&queue, &worker_identity, remaining)
                .await?
            {
                Some(polled) => {
                    self.delivery_metrics.record_poll_success(&queue);
                    polled
                }
                None => {
                    self.delivery_metrics.record_poll_timeout(&queue);
                    return Ok(None);
                }
            };
            if let Some(demand) = &mut demand {
                demand.has_task();
            }

            match polled {
                WorkflowPollResult::Queued(offered, entered_at) => {
                    match self
                        .start_polled_workflow_task(offered, entered_at, worker_identity.clone())
                        .await
                    {
                        Ok(started) => return Ok(Some(started)),
                        // The failed start has already finished the copy's offer.
                        Err(error)
                            if is_stale_workflow_task_start(&error)
                                || is_withdrawn_workflow_task_start(&error) =>
                        {
                            tracing::debug!(
                                ?error,
                                "discarded superseded workflow task from broker; re-polling"
                            );
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
                WorkflowPollResult::Started(started) => return Ok(Some(started)),
                // The workflow-task-only API calls the WFT-only broker method, so
                // this arm is defensive. If a future refactor routes it through
                // the unified poll, do not consume direct query work here: callers
                // of this method are not prepared to register a query waiter.
                WorkflowPollResult::Query(_) => return Ok(None),
            }
        }
    }

    /// Poll the workflow task queue for either a workflow task or a direct query.
    ///
    /// This is the public-api path used by `PollWorkflowTaskQueue`: Temporal
    /// delivers legacy direct queries as matched workflow poll tasks rather
    /// than through a separate query-poll RPC
    /// (`service/matching/matching_engine.go:1116 @ v1.32.0`). The older
    /// [`Self::poll_workflow_task`] method remains workflow-task-only for
    /// internal eager-claim paths that cannot safely consume query work.
    pub async fn poll_workflow_activation(
        &self,
        queue: QueueKey,
        normal_queue: Option<QueueKey>,
        worker_identity: WorkerIdentity,
        timeout_after: tokio::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        let is_sticky = normal_queue.is_some();
        self.poll_workflow_activation_with_kind(
            queue,
            normal_queue,
            is_sticky,
            worker_identity,
            timeout_after,
        )
        .await
    }

    /// Preserve the wire queue kind even when a sticky poll omits its normal
    /// queue name. Only normal polling registers periodic durable discovery;
    /// sticky delivery continues through notifications and recovered deadlines.
    pub async fn poll_workflow_activation_with_kind(
        &self,
        queue: QueueKey,
        normal_queue: Option<QueueKey>,
        is_sticky: bool,
        worker_identity: WorkerIdentity,
        timeout_after: tokio::time::Duration,
    ) -> Result<Option<WorkflowActivation>> {
        self.poll_workflow_activation_within(
            queue,
            normal_queue,
            is_sticky,
            worker_identity,
            timeout_after,
            None,
            &super::fixed_poll_wait(timeout_after),
            std::future::pending(),
        )
        .await
    }

    /// [`Self::poll_workflow_activation_with_kind`] for a caller with a deadline.
    ///
    /// The wait and the start have separate budgets, as in v1.32.0: the wait ends
    /// at `timeout_after`, and a task matched before then gets
    /// `POLLED_TASK_START_BUDGET` to start, capped at `caller_deadline`. When a
    /// matched task turns out stale and is discarded, the poll waits again for
    /// `rewait()`, which the caller computes afresh each time, as v1.32.0's
    /// matching computes each `pollTask`'s wait and jitter anew
    /// (`service/matching/matching_engine.go:3036-3050 @ v1.32.0`). No wait
    /// runs past `caller_deadline`, or without one, past the end of the first.
    ///
    /// `moved` ends the wait when another node has taken the queue over. It never
    /// ends a start: a task that was matched before is answered.
    #[allow(clippy::too_many_arguments)]
    pub async fn poll_workflow_activation_within(
        &self,
        queue: QueueKey,
        normal_queue: Option<QueueKey>,
        is_sticky: bool,
        worker_identity: WorkerIdentity,
        timeout_after: tokio::time::Duration,
        caller_deadline: Option<tokio::time::Instant>,
        rewait: &(dyn Fn() -> tokio::time::Duration + Send + Sync),
        moved: impl std::future::Future<Output = ()> + Send,
    ) -> Result<Option<WorkflowActivation>> {
        tokio::pin!(moved);
        let mut queue_moved = false;
        // Polls create demand before the first take, even if no publication ever
        // reached matching. Sticky polls retain their notification/timer path.
        self.ready().await?;
        let mut demand = (!is_sticky)
            .then(|| self.register_workflow_poll(&queue))
            .flatten();
        let mut deadline = tokio::time::Instant::now() + timeout_after;
        // v1.32.0 refuses a poll without a deadline, and every fresh wait ends
        // by the caller's (service/frontend/workflow_handler.go:1071-1077,
        // common/util.go:663-677 and
        // service/matching/matching_engine.go:691-696,3049 @ v1.32.0). The first
        // wait stands in for a caller that gave none, so discarded tasks that
        // keep coming back cannot hold the poll open for ever.
        let last_deadline = caller_deadline.unwrap_or(deadline);
        loop {
            // The queue left as this poll took its last task, and the task turned out
            // stale. No other task comes here, and `moved` can't be awaited twice.
            if queue_moved {
                return Ok(None);
            }
            // After a task that didn't start here the poll needs another one, and
            // discovery is told.
            if let Some(demand) = &mut demand {
                demand.waits();
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let left = async {
                moved.as_mut().await;
                queue_moved = true;
            };
            let polled = self
                .broker
                .poll_workflow_activation_until_moved(
                    &queue,
                    normal_queue.as_ref(),
                    is_sticky,
                    &worker_identity,
                    remaining,
                    left,
                )
                .await?;
            let Some(polled) = polled else {
                // A poll that ended because its queue left says nothing about how
                // often polls here find work.
                if !queue_moved {
                    self.delivery_metrics.record_poll_timeout(&queue);
                }
                return Ok(None);
            };
            self.delivery_metrics.record_poll_success(&queue);
            if let Some(demand) = &mut demand {
                demand.has_task();
            }

            match polled {
                WorkflowPollResult::Queued(offered, entered_at) => {
                    let start = self.start_polled_workflow_task(
                        offered,
                        entered_at,
                        worker_identity.clone(),
                    );
                    // A zero-duration poll forbids waiting for new queue work;
                    // it still starts a task already matched by the broker.
                    // Applying an expired timer here races that start's first
                    // lane yield and can consume a ready task without returning it.
                    // Otherwise the start has its own budget, not what remains of the
                    // wait (`newRecordTaskStartedContext` in
                    // `service/matching/matching_engine.go @ v1.32.0`), so a task
                    // matched as the wait ends still starts.
                    let start = if timeout_after.is_zero() {
                        start.await
                    } else {
                        let start_deadline = super::polled_task_start_deadline(
                            tokio::time::Instant::now(),
                            caller_deadline,
                        );
                        let Ok(result) = tokio::time::timeout_at(start_deadline, start).await
                        else {
                            return Ok(None);
                        };
                        result
                    };
                    match start {
                        Ok(started) => {
                            return Ok(Some(WorkflowActivation::WorkflowTask(started)));
                        }
                        // A broker entry that no longer matches the run's current
                        // pending task — superseded by a schedule-to-start /
                        // start-to-close timeout that reclaimed and rescheduled
                        // it, or already started — is discarded (the poll already
                        // removed it from the broker) and we re-poll for the fresh
                        // task rather than surfacing a stale error to the worker.
                        // This is the poll-side of Invariant I.1's "clear broker
                        // in-flight" for a superseded speculative task (spec
                        // speculative-wft R.2). A non-stale error propagates.
                        Err(error)
                            if is_stale_workflow_task_start(&error)
                                || is_withdrawn_workflow_task_start(&error) =>
                        {
                            tracing::debug!(
                                ?error,
                                "discarded superseded workflow task from broker; re-polling"
                            );
                            deadline = (tokio::time::Instant::now() + rewait()).min(last_deadline);
                            continue;
                        }
                        Err(error) if error.is::<crate::RetryableWorkflowTaskStart>() => {
                            // An immediate poll may finish a matched start, but
                            // it must not begin another owner attempt after its
                            // queue-wait budget is exhausted.
                            if tokio::time::Instant::now() >= deadline {
                                return Ok(None);
                            }
                            tracing::debug!(
                                ?error,
                                "workflow owner unavailable; re-polling within caller deadline"
                            );
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
                WorkflowPollResult::Started(started) => {
                    return Ok(Some(WorkflowActivation::WorkflowTask(started)));
                }
                WorkflowPollResult::Query(query) => {
                    return Ok(Some(WorkflowActivation::QueryTask(query)));
                }
            }
        }
    }

    fn register_workflow_poll(
        &self,
        queue: &QueueKey,
    ) -> Option<crate::discovery::PollDemandGuard> {
        crate::discovery::QueueHomeProvider::local_home(self.discovery.1.as_ref(), queue).map(
            |home| {
                self.discovery
                    .0
                    .register_poll(queue.clone(), home, tokio::time::Instant::now())
            },
        )
    }

    /// Load owner-local authority once; callers must authenticate before preparing.
    pub async fn prepare_workflow_start(&self, run_key: RunKey) -> Result<PreparedWorkflowStart> {
        let mut prepared = self
            .prepare_workflow_start_scoped(run_key, "execution-owner/preparation")
            .await?;
        prepared.updates = self.update_registry.snapshot_pending_updates(run_key);
        Ok(prepared)
    }

    pub(super) async fn prepare_workflow_start_scoped(
        &self,
        run_key: RunKey,
        purpose: &'static str,
    ) -> Result<PreparedWorkflowStart> {
        let (loaded, stats) =
            tokeira_storage::read_probe::scope(purpose, self.repo.load_run_with_stats(run_key))
                .await?;
        let LoadedRun::Existing(state) = loaded else {
            return Err(crate::lane::KernelRejected(tokeira_kernel::Reject::MissingRun).into());
        };
        Ok(PreparedWorkflowStart {
            updates: Vec::new(),
            state,
            history_size_bytes: stats.history_size_bytes,
        })
    }

    async fn resolve_prepared_start(
        &self,
        prepared: &PreparedWorkflowStart,
        offered: &DispatchableWorkflowTask,
        forwarded: bool,
    ) -> Result<(PolledWorkflowTaskTarget, Option<StoredRoutingConfig>)> {
        // A pin can be in neither winning deployment. Capture both choices
        // from the same listing before entering the lane so offer validation,
        // transition and notification agree across retries.
        // service/matching/task_queue_partition_manager.go:2156-2172,2198-2209 @ v1.32.0
        //
        // A forwarded offer was routed by the queue's home, and v1.32.0's history
        // takes matching's word for that. If the two nodes disagree, one of them
        // hasn't heard of a change yet. This one reads the routing again before it
        // refuses, so a refusal means that the task has moved on since.
        let state = &prepared.state;
        let moved = |routing: &StoredRoutingConfig| {
            forwarded && moved_queue(state, offered, routing).is_some()
        };
        let routing = self.workflow_routing_unless(state, moved).await?;
        if routing.as_ref().is_some_and(moved) {
            return Err(crate::WorkflowOfferMoved.into());
        }
        let target = resolve_start_target(
            &prepared.state,
            prepared.history_size_bytes,
            self.execution_home(&prepared.state),
            offered,
            forwarded,
            routing.as_ref(),
        )?;
        Ok((target, routing))
    }

    async fn prepare_continue_as_new(
        &self,
        predecessor: &WorkflowState,
        completion_behavior: VersioningBehavior,
        completion_deployment_version: Option<WorkerDeploymentVersionRef>,
        completion_worker_deployment_name: Option<String>,
        commands: &mut [WorkflowCommand],
    ) -> Result<()> {
        let Some((command_index, requested_task_queue, initial_behavior)) =
            commands.iter().enumerate().find_map(|(index, command)| {
                let WorkflowCommand::ContinueAsNew {
                    task_queue,
                    initial_versioning_behavior,
                    ..
                } = command.semantic_command()
                else {
                    return None;
                };
                Some((index, task_queue.clone(), *initial_versioning_behavior))
            })
        else {
            return Ok(());
        };
        // The kernel applies these same concrete fields before processing the
        // command batch. Use an ephemeral clone for runtime-only membership
        // resolution so the pre-resolved successor decision observes that exact
        // ordering without giving this clone any authoritative role.
        let predecessor = state_after_wft_completion_versioning(
            predecessor,
            completion_behavior,
            completion_deployment_version,
            completion_worker_deployment_name,
        );
        let successor_task_queue = if requested_task_queue.0.is_empty() {
            predecessor.task_queue.clone()
        } else {
            requested_task_queue
        };
        let cross_task_queue = successor_task_queue != predecessor.task_queue;
        let source_version = predecessor.effective_deployment().cloned();
        let pinned_override_version = predecessor.versioning_override().and_then(|override_| {
            let VersioningOverride::Pinned { version } = override_ else {
                return None;
            };
            Some(version.clone())
        });
        let registry = self.deployment_registry();
        let source_version_has_successor_queue = if !cross_task_queue {
            true
        } else if let (Some(registry), Some(version)) = (registry.as_ref(), source_version.as_ref())
        {
            registry
                .version_has_workflow_task_queue(
                    predecessor.namespace_id,
                    &successor_task_queue.0,
                    &version.deployment_name,
                    &version.build_id,
                )
                .await?
        } else {
            false
        };
        let pinned_override_has_successor_queue = if !cross_task_queue {
            true
        } else if pinned_override_version.as_ref() == source_version.as_ref() {
            source_version_has_successor_queue
        } else if let (Some(registry), Some(version)) =
            (registry.as_ref(), pinned_override_version.as_ref())
        {
            registry
                .version_has_workflow_task_queue(
                    predecessor.namespace_id,
                    &successor_task_queue.0,
                    &version.deployment_name,
                    &version.build_id,
                )
                .await?
        } else {
            false
        };
        let successor_versioning_info = resolve_continue_as_new_versioning(
            &predecessor,
            &successor_task_queue,
            initial_behavior,
            source_version_has_successor_queue,
            pinned_override_has_successor_queue,
        );
        if let WorkflowCommand::ContinueAsNew {
            successor_versioning_info: slot,
            workflow_run_timeout,
            workflow_task_timeout,
            ..
        } = commands[command_index].semantic_command_mut()
        {
            *slot = successor_versioning_info;
            // These defaults are fixed by this run's start, so a fenced retry
            // for the same run key can reuse the prepared command.
            let (run, task) = resolve_continue_as_new_timeouts(
                &predecessor,
                *workflow_run_timeout,
                *workflow_task_timeout,
            );
            // Validation always produces a run duration. Persist the zero so
            // retries and cron can copy it even after the initiator changes
            // (service/history/api/command_attr_validator.go:435-445 and
            // service/history/workflow/retry.go:189,251-253 @ v1.32.0).
            *workflow_run_timeout = Some(run.unwrap_or_default());
            *workflow_task_timeout = task;
        }
        Ok(())
    }

    /// Check version refusals before the edge reads a registry for a
    /// command's inputs. The lane repeats this check because the read cannot
    /// fence a later commit.
    pub async fn preflight_workflow_task_completion(
        &self,
        req: &WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
    ) -> Result<()> {
        let result = async {
            self.ensure_reply_home_held(&req.token).await?;
            self.load_completion_for_commands(req, deployment).await
        }
        .await;
        // A preflight that passes is followed by the completion, which counts
        // the call; one that refuses ends it here.
        if let Err(error) = &result {
            runtime_metrics::record_workflow_task_completed(completion_outcome(Err(error)));
        }
        result.map(drop)
    }

    async fn load_completion_for_commands(
        &self,
        req: &WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
    ) -> Result<LoadedRun> {
        let loaded = self.repo.load_run(req.token.run_key).await?;
        if let Err(error) = validate_completion_version(&loaded, req, deployment) {
            if speculative_sticky_matches(&loaded, &req.token) {
                self.clear_speculative_sticky(&req.token).await;
            }
            return Err(error);
        }
        Ok(loaded)
    }

    /// A worker discards its cache on error. A speculative task's virtual
    /// events are absent from full history, so drop affinity even on refusal
    /// (service/history/api/respondworkflowtaskcompleted/api.go:166-197,1159-1173
    /// @ v1.32.0). The reset is best effort and cannot replace the refusal.
    pub(super) async fn clear_speculative_sticky(&self, token: &WorkflowTaskToken) {
        if let Err(error) = self
            .submit_admitted(
                token.run_key,
                Command::ResetSticky(tokeira_kernel::ResetStickyRequest {
                    now: self.clock.now(),
                }),
                false,
                None,
                Some(crate::lane::WorkflowCheck::ResetSpeculativeSticky(
                    token.clone(),
                )),
                None,
                None,
            )
            .await
        {
            tracing::warn!(?error, run_key = ?token.run_key, "failed to clear speculative task stickiness");
        }
    }

    /// Drop the started task that `token` names, without a record, if it is a
    /// speculative one ([`Command::ForgetLostWorkflowTask`]). `false` means that the
    /// run keeps the task, because v1.32.0 would have stored it by now, or that the
    /// task is over.
    async fn forget_lost_workflow_task(&self, token: &WorkflowTaskToken) -> Result<bool> {
        let command = Command::ForgetLostWorkflowTask {
            token: token.clone(),
            now: self.clock.now(),
        };
        match self.submit_for_owned_shard(token.run_key, command).await {
            Ok(CommitResult::Applied { .. }) => Ok(true),
            Ok(_) => Ok(false),
            Err(error) if error.is::<crate::KernelRejected>() => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Validate a completion page against the stored started task. A valid page
    /// always returns [`crate::WorkflowTaskPageError::Disabled`], leaving the
    /// token usable for a complete, unpaginated reply.
    pub async fn reject_paginated_workflow_task(
        &self,
        req: WorkflowTaskCompletedRequest,
        namespace: &str,
        deployment: CompletionDeployment,
    ) -> Result<std::convert::Infallible> {
        let result = async {
            self.ensure_reply_home_held(&req.token).await?;
            // This refusal has no commit fence. Read the authoritative image once
            // so a cached task cannot mask a concurrent completion or timeout.
            let loaded = self.load_completion_for_commands(&req, deployment).await?;
            if speculative_sticky_matches(&loaded, &req.token) {
                self.clear_speculative_sticky(&req.token).await;
            }
            validate_completion_task(loaded, req)?;
            Err(crate::WorkflowTaskPageError::Disabled(namespace.to_owned()).into())
        }
        .await;
        if let Err(error) = &result {
            runtime_metrics::record_workflow_task_completed(completion_outcome(Err(error)));
        }
        result
    }

    /// Record the completion of a workflow task and
    /// apply any resulting commands.
    ///
    /// After the kernel commits the completion, it checks whether events
    /// arrived between WFT-Started and now (buffered events, e.g. signals).
    /// If so, a new WFT is scheduled immediately so the worker replays those
    /// events. The lane also settles the queries that waited for this task.
    pub async fn complete_workflow_task(
        &self,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<CommitResult> {
        Ok(self.complete_workflow_task_with_result(req).await?.commit)
    }

    /// Complete and return the successor started in that same fenced commit.
    /// Update rejection/acceptance processing finishes before exposing the result.
    pub async fn complete_workflow_task_with_result(
        &self,
        req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowTaskCompletionOutcome> {
        let deployment = if req.deployment_version.is_some() {
            CompletionDeployment::VersionedOptions
        } else {
            CompletionDeployment::None
        };
        self.complete_workflow_task_with_deployment(req, deployment)
            .await
    }

    /// Preserve the wire distinction between legacy deployment presence
    /// and versioned options through the same fenced completion.
    pub async fn complete_workflow_task_with_deployment(
        &self,
        req: WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
    ) -> Result<WorkflowTaskCompletionOutcome> {
        self.complete_workflow_task_with_validation(req, deployment, None, QueryAnswers::new())
            .await
    }

    /// Carry a refusal on the first continue-as-new through normal task
    /// matching and failure handling. A refused close cannot start a run.
    ///
    /// `answers` reach their callers when the commit ends the task, also when this
    /// call is dropped before. If the task doesn't end, its queries keep waiting.
    pub async fn complete_workflow_task_with_validation(
        &self,
        req: WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
        successor_error: Option<ContinueAsNewError>,
        answers: QueryAnswers,
    ) -> Result<WorkflowTaskCompletionOutcome> {
        let inline_requested = req.inline_workflow_task.is_some();
        let inline_identity = req.identity.clone();
        let completed_seq = req.token.logical_seq;
        let run_key = req.token.run_key;
        let result = self
            .commit_workflow_task_completion(req, deployment, successor_error, Arc::new(answers))
            .await;
        // Counted at the commit, once per call. Later reads that build the
        // inline or eager responses cannot change what was committed.
        runtime_metrics::record_workflow_task_completed(completion_outcome(
            result.as_ref().map(|(commit, _)| commit),
        ));
        let (commit, eager_commands) = result?;
        let workflow_task = match &commit {
            CommitResult::Applied { new_state }
                if inline_requested
                    && new_state
                        .pending_workflow_task
                        .as_ref()
                        .is_some_and(|pending| {
                            pending.logical_seq != completed_seq
                                && pending.started_event_id.is_some()
                        }) =>
            {
                let mut started = self
                    .started_workflow_task_from_state(new_state, true, inline_identity)
                    .await?;
                if let Some(version) = new_state.effective_deployment() {
                    started.origin.deployment =
                        tokeira_types::DeploymentId(version.deployment_name.clone());
                    started.origin.build_id = tokeira_types::BuildId(version.build_id.clone());
                }
                Some(started)
            }
            _ => None,
        };
        let mut activity_tasks = Vec::new();
        if let CommitResult::Applied { new_state } = &commit
            && !eager_commands.is_empty()
        {
            let epoch = self.current_shard_epoch(new_state).await?;
            for (command, request_id) in eager_commands {
                if let WorkflowCommand::ScheduleActivity {
                    activity_id,
                    input,
                    header,
                    ..
                } = command
                    && let Some(receipt) = new_state.activity_start_receipts.get(&activity_id)
                    && receipt.request_id == request_id
                    && let Some(activity) = new_state.activities.get(&activity_id)
                {
                    let mut task =
                        super::activity::activity_dispatch_task(run_key, new_state, activity);
                    task.queue = receipt.selected_queue.clone();
                    task.dispatch_revision = receipt.dispatch_revision;
                    let scheduled = super::activity::ActivitySchedule {
                        input,
                        header,
                        scheduled_time: activity.scheduled_at,
                        // v1.32.0 normalizes command attributes before its eager
                        // response reads them (command_attr_validator.go:117-136;
                        // workflow_task_completed_handler.go:649-652 @ v1.32.0).
                        schedule_to_close_timeout: activity.schedule_to_close_timeout,
                        start_to_close_timeout: activity.start_to_close_timeout,
                        heartbeat_timeout: activity.heartbeat_timeout,
                    };
                    let mut response = super::activity::activity_start_response(
                        new_state, activity, &task, &scheduled, epoch, false,
                    );
                    // Eager dispatch sends the activity's own priority; ordinary
                    // starts inherit workflow fields (workflow_task_completed_handler.go:658;
                    // recordactivitytaskstarted/api.go:147 @ v1.32.0).
                    response.priority = activity.priority.clone();
                    activity_tasks.push(response);
                }
            }
        }
        Ok(WorkflowTaskCompletionOutcome {
            commit,
            workflow_task,
            activity_tasks,
        })
    }

    /// Everything up to and including the completion's commit. Each refusal
    /// returns as an error, which the caller classifies once.
    async fn commit_workflow_task_completion(
        &self,
        req: WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
        successor_error: Option<ContinueAsNewError>,
        answers: Arc<QueryAnswers>,
    ) -> Result<(CommitResult, Vec<(WorkflowCommand, uuid::Uuid)>)> {
        self.ensure_reply_home_held(&req.token).await?;
        let run_key = req.token.run_key;
        let completion_token = req.token.clone();
        let completion_identity = req.identity.clone();
        // Stamp the set of updates DELIVERED on this task (Sent, not yet
        // accepted) so the kernel can reject-unprocessed the ones the worker
        // ignored within the same completion transition, distinguishing them
        // from updates admitted while the task ran (which ride the follow-up
        // task — K7). Read now, before the commit processes the worker's
        // accept/reject commands (spec speculative-wft Req 9).
        let mut req = req;
        // Resolve once outside the lane; OCC retries reuse this policy operand.
        #[cfg(feature = "conformance")]
        {
            req.heartbeat.timeout = crate::conformance::workflow_task_heartbeat_timeout();
        }
        #[cfg(not(feature = "conformance"))]
        {
            req.heartbeat.timeout = tokeira_kernel::WORKFLOW_TASK_HEARTBEAT_TIMEOUT;
        }

        #[cfg(feature = "conformance")]
        let eager_enabled =
            crate::conformance::activity_eager_execution(self.enable_activity_eager_execution);
        #[cfg(not(feature = "conformance"))]
        let eager_enabled = self.enable_activity_eager_execution;
        req.eager_activities.enabled = eager_enabled;
        // Generate randomness before submission, never in the pure kernel or
        // an OCC retry. Command payloads build the exact committed response
        // without a scheduled-event read (workflow_task_completed_handler.go:638-666 @ v1.32.0).
        let eager_commands: Vec<_> = req
            .commands
            .iter()
            .filter_map(|command| match command.semantic_command() {
                WorkflowCommand::ScheduleActivity {
                    activity_id,
                    request_eager_execution: true,
                    ..
                } => {
                    let request_id = self.identities.next_uuid();
                    req.eager_activities
                        .request_ids
                        .insert(activity_id.clone(), request_id);
                    Some((command.semantic_command().clone(), request_id))
                }
                _ => None,
            })
            .collect();

        // Preparation can fail on storage reads. Leave update waiters registered
        // until every required successor input is ready, so a retry can resolve them.
        let (retry_continuation, cron_continuation, successor_plan) = self
            .prepare_completion_successor(run_key, &mut req, deployment, successor_error)
            .await?;
        if let Some(inline) = &mut req.inline_workflow_task {
            // Like a poll start, read advice before submission and reuse it on
            // OCC retries. Scope still uses the lane's authoritative run image.
            let (_, stats) = self.repo.load_run_with_stats(run_key).await?;
            inline.history_size_bytes = stats.history_size_bytes;
        }
        req.delivered_update_ids = self.update_registry.sent_update_ids(run_key);
        let sent_none = req.delivered_update_ids.is_empty();
        // A server-decided failure of this completion is authored on behalf of
        // the same authenticated worker call. Preserve its edge-derived
        // principal before moving the request into the first kernel attempt.
        let failure_request = req.request.clone();
        // Mutable policy is resolved exactly once at the runtime boundary.
        // The pure kernel receives concrete transition input and never reads
        // the conformance registry or retains configuration.
        req.limits = workflow_task_completion_limits();
        if let Some(inline) = &mut req.inline_workflow_task {
            inline.advice_policy = continue_as_new_advice_policy();
        }
        let command = match (retry_continuation, cron_continuation) {
            (Some(retry_continuation), _) => Command::WorkflowTaskCompletedWithRetry {
                request: req,
                retry_continuation,
            },
            (None, Some(cron_continuation)) => Command::WorkflowTaskCompletedWithCron {
                request: req,
                cron_continuation,
            },
            (None, None) => Command::WorkflowTaskCompleted(req),
        };
        let result = self
            .submit_for_owned_shard_with_successor(
                run_key,
                command,
                successor_plan,
                Some(crate::lane::WorkflowCheck::Completion {
                    deployment,
                    answers: answers.clone(),
                }),
            )
            .await;
        // Version refusals precede the task outcome counters and failed-task
        // handling (service/history/api/respondworkflowtaskcompleted/api.go:221-272,348-355,487-501 @ v1.32.0).
        let result = match result {
            Err(error) if error.is::<crate::WorkflowTaskPageError>() => {
                if let Ok(loaded) = self.repo.load_run(run_key).await
                    && speculative_sticky_matches(&loaded, &completion_token)
                {
                    self.clear_speculative_sticky(&completion_token).await;
                }
                return Err(error);
            }
            result => result,
        };
        // The refusals below fail the task, and so record it, or leave it to time
        // out. v1.32.0 looks for the task before it reads any command, and finds no
        // speculative task that another owner of the run handed out
        // (service/history/api/respondworkflowtaskcompleted/api.go:201-212 @ v1.32.0).
        // A speculative task always carries an update, so this owner didn't hand
        // the task out if it has sent none.
        if sent_none
            && result.as_ref().is_err_and(refuses_the_commands)
            && self.forget_lost_workflow_task(&completion_token).await?
        {
            return Err(
                crate::KernelRejected(tokeira_kernel::Reject::NoPendingWorkflowTask).into(),
            );
        }
        // v1.32.0's invalid-command contract: the completion is discarded, the
        // WORKFLOW TASK is failed with the command's cause (persisted — unless
        // a transient attempt keeps failing on a non-UnhandledCommand cause,
        // which is dropped to time out instead), and the completion call
        // errors with INVALID_ARGUMENT carrying the cause message
        // (respondworkflowtaskcompleted/api.go:487-515,776-779).
        // A command over a size limit takes the same path and also terminates
        // the workflow (`terminateWorkflow`, workflow_task_completed_handler.go:
        // 1589-1603; api.go:519-539 @ v1.32.0; `workflow-task-command-limits`
        // criterion 2.8).
        let rejected_command = match result.as_ref().err().and_then(|error| error.downcast_ref()) {
            Some(crate::lane::KernelRejected(
                tokeira_kernel::Reject::InvalidCommandAttributes { cause, message },
            )) => Some((cause.clone(), message.clone(), false)),
            Some(crate::lane::KernelRejected(tokeira_kernel::Reject::CommandExceedsLimit {
                cause,
                message,
            })) => Some((cause.clone(), Some(message.clone()), true)),
            _ => None,
        };
        if let Some((cause, message, terminates)) = rejected_command {
            // The wire message mirrors `workflowTaskFailedCause.Message()`:
            // `"{cause}: {causeErr}"` when a cause error exists, the bare
            // cause name otherwise (workflow_task_completed_handler.go:
            // 1614-1622 @ v1.32.0). The same rendering is persisted as the
            // WFT-failed event's server failure
            // (`failure.NewServerFailure(wtFailedCause.Message(), false)`,
            // respondworkflowtaskcompleted/api.go:1131-1141 @ v1.32.0), and as
            // the termination's reason.
            let wire_message = match message {
                Some(cause_err) => format!("{}: {}", cause.as_str(), cause_err),
                None => cause.as_str().to_string(),
            };
            let task_failed = self
                .submit_for_owned_shard_with_successor(
                    run_key,
                    Command::WorkflowTaskCompletionFailed(
                        tokeira_kernel::WorkflowTaskFailedRequest {
                            worker_version: None,
                            logical_seq: completion_token.logical_seq,
                            started_event_id: completion_token.started_event_id,
                            failure_cause: cause,
                            failure_details: Some(server_failure_payload(&wire_message)),
                            worker_identity: completion_identity,
                            request: failure_request.clone(),
                            now: self.clock.now(),
                            reset_reapply: Vec::new(),
                            // Consulted only when a reset synthesizes a started
                            // event; a worker-reported failure never does.
                            history_size_bytes: 0,
                            advice_policy: continue_as_new_advice_policy(),
                            terminate_reason: terminates.then(|| wire_message.clone()),
                        },
                    ),
                    None,
                    Some(crate::lane::WorkflowCheck::RefusedCompletion(answers)),
                )
                .await;
            let task_failed = committed_task_failure(task_failed, run_key, "invalid command")?;
            return Err(crate::errors::InvalidWorkflowCommand {
                task_failed,
                message: wire_message,
            }
            .into());
        }
        // Sibling of the invalid-command seam for bad update protocol
        // messages (spec speculative-wft K5, Req 6.1/6.2): v1.32.0 routes
        // every such message through `failWorkflowTask(
        // BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE, causeErr)` — the WFT-failed
        // event persists (dropped on a still-failing transient attempt,
        // respondworkflowtaskcompleted/api.go:510-513) with the composed
        // `wtFailedCause.Message()` server failure
        // (`failure.NewServerFailure(wtFailedCause.Message(), false)`,
        // api.go:1131-1141 @ v1.32.0), and the completion call errors with
        // the causeErr: NotFound for the unknown-update case, InvalidArgument
        // for the wrong-state / bad-sequencing cases (Req 6.2).
        if let Err(error) = &result
            && let Some(crate::lane::KernelRejected(tokeira_kernel::Reject::BadUpdateMessage {
                message,
                not_found,
            })) = error.downcast_ref()
        {
            let message = message.clone();
            let not_found = *not_found;
            let cause = tokeira_kernel::WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage;
            // Persisted rendering mirrors `workflowTaskFailedCause.Message()`
            // ("{cause}: {causeErr}",
            // workflow_task_completed_handler.go:1614-1622 @ v1.32.0).
            let persisted_message = format!("{}: {}", cause.as_str(), message);
            let task_failed = self
                .submit_for_owned_shard_with_successor(
                    run_key,
                    Command::WorkflowTaskCompletionFailed(
                        tokeira_kernel::WorkflowTaskFailedRequest {
                            worker_version: None,
                            logical_seq: completion_token.logical_seq,
                            started_event_id: completion_token.started_event_id,
                            failure_cause: cause,
                            failure_details: Some(server_failure_payload(&persisted_message)),
                            worker_identity: completion_identity,
                            request: failure_request,
                            now: self.clock.now(),
                            reset_reapply: Vec::new(),
                            // Consulted only when a reset synthesizes a started
                            // event; a worker-reported failure never does.
                            history_size_bytes: 0,
                            advice_policy: continue_as_new_advice_policy(),
                            terminate_reason: None,
                        },
                    ),
                    None,
                    Some(crate::lane::WorkflowCheck::RefusedCompletion(answers)),
                )
                .await;
            let task_failed = committed_task_failure(task_failed, run_key, "bad update message")?;
            if not_found {
                return Err(crate::errors::UpdateMessageNotFound {
                    message,
                    task_failed,
                }
                .into());
            }
            return Err(crate::errors::InvalidWorkflowCommand {
                message,
                task_failed,
            }
            .into());
        }
        Ok((result?, eager_commands))
    }

    /// `RespondWorkflowTaskFailed`: route on the reported cause.
    /// `GrpcMessageTooLarge` terminates the run through the kernel's
    /// force-close-then-terminate command instead of retrying the task
    /// (`respondworkflowtaskfailed/api.go:88 @ v1.32.0`); every other cause
    /// takes the WFT-failed retry path. The terminate reason is the cause's
    /// v1.32.0 `String()` rendering and the identity is the internal
    /// history-service identity (`consts.IdentityHistoryService`).
    pub async fn fail_workflow_task(
        &self,
        token: WorkflowTaskToken,
        failure_cause: tokeira_kernel::WorkflowTaskFailedCause,
        failure_details: Option<Payload>,
        worker_identity: WorkerIdentity,
        request: RequestContext,
        now: OffsetDateTime,
    ) -> Result<CommitResult> {
        self.ensure_reply_home_held(&token).await?;
        let run_key = token.run_key;
        let command = if matches!(
            failure_cause,
            tokeira_kernel::WorkflowTaskFailedCause::GrpcMessageTooLarge
        ) {
            Command::TerminateOnWorkflowTaskFailed(
                tokeira_kernel::TerminateOnWorkflowTaskFailedRequest {
                    logical_seq: token.logical_seq,
                    started_event_id: token.started_event_id,
                    reason: "GrpcMessageTooLarge".to_string(),
                    identity: "history-service".to_string(),
                    request,
                    now,
                },
            )
        } else {
            Command::WorkflowTaskFailed(tokeira_kernel::WorkflowTaskFailedRequest {
                worker_version: crate::worker_stamp(),
                logical_seq: token.logical_seq,
                started_event_id: token.started_event_id,
                failure_cause,
                failure_details,
                worker_identity,
                request,
                now,
                reset_reapply: Vec::new(),
                // Consulted only when a reset synthesizes a started event; a
                // worker-reported failure never does.
                history_size_bytes: 0,
                advice_policy: continue_as_new_advice_policy(),
                terminate_reason: None,
            })
        };
        // The consecutive-problem accumulator advances inside the kernel's
        // failed/timed-out transitions themselves — RPC-level failures,
        // transient retries, and timeout-driven retries all count at the
        // transition that records them, mirroring v1.32.0's single
        // `failWorkflowTask` funnel
        // (`workflow_task_state_machine.go:1048-1065 @ v1.32.0`).
        let check = crate::lane::WorkflowCheck::FailedAttempt(token.attempt);
        self.submit_for_owned_shard_with_successor(run_key, command, None, Some(check))
            .await
    }

    /// Select once before submission; original history and the clock survive lane OCC retries.
    async fn prepare_completion_successor(
        &self,
        run_key: RunKey,
        req: &mut WorkflowTaskCompletedRequest,
        deployment: CompletionDeployment,
        successor_error: Option<ContinueAsNewError>,
    ) -> Result<(
        Option<RetryContinuation>,
        Option<CronContinuation>,
        Option<SuccessorPlan>,
    )> {
        let close_index = req
            .commands
            .iter()
            .map(WorkflowCommand::semantic_command)
            .position(|command| {
                matches!(
                    command,
                    WorkflowCommand::CompleteWorkflow { .. }
                        | WorkflowCommand::FailWorkflow { .. }
                        | WorkflowCommand::ContinueAsNew { .. }
                        | WorkflowCommand::CancelWorkflow { .. }
                )
            });
        if successor_error.is_some()
            && !close_index.is_some_and(|index| {
                matches!(
                    req.commands[index].semantic_command(),
                    WorkflowCommand::ContinueAsNew { .. }
                )
            })
        {
            anyhow::bail!("successor validation requires a continue-as-new command");
        }
        let Some(index) = close_index else {
            return Ok((None, None, None));
        };
        if matches!(
            req.commands[index].semantic_command(),
            WorkflowCommand::CancelWorkflow { .. }
        ) {
            return Ok((None, None, None));
        }
        // A failed registry or history read for a command cannot mask a
        // version refusal (service/history/api/respondworkflowtaskcompleted/api.go:221-286 @ v1.32.0).
        let LoadedRun::Existing(state) = self.load_completion_for_commands(req, deployment).await?
        else {
            return Ok((None, None, None));
        };
        if let Some(refused) =
            refuse_continue_as_new(req, index, &state.workflow_type.0, successor_error)
        {
            return Ok((None, None, Some(refused)));
        }
        let close = req.commands[index].semantic_command_mut();
        let started = Box::new(load_started_event_inputs(&*self.repo, run_key).await?);
        if matches!(close, WorkflowCommand::ContinueAsNew { .. }) {
            // Resolve queue membership and timeouts before the pure transition.
            // The close event must suffice to start the successor after a crash
            // without consulting a registry that may have changed in the meantime
            // (service/history/workflow/mutable_state_impl.go:2641-2746 @ v1.32.0).
            self.prepare_continue_as_new(
                &state,
                req.versioning_behavior,
                req.deployment_version.clone(),
                req.worker_deployment_name.clone(),
                &mut req.commands,
            )
            .await?;
            return Ok((
                None,
                None,
                Some(SuccessorPlan::ContinueAsNew {
                    links: started.links,
                    recorded_expiration: started.recorded_expiration,
                    zero_execution_timeout: started.workflow_execution_timeout
                        == Some(Duration::ZERO),
                }),
            ));
        }
        // Retry precedes cron even when a policy exists. A declined retry is
        // still the failed event's RetryState, not proof that the chain ends
        // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:
        // 887-919 @ v1.32.0).
        let declined = match close {
            WorkflowCommand::FailWorkflow { failure } => {
                match workflow_retry(&state, failure, started.recorded_expiration, req.now) {
                    Ok(backoff) => {
                        let new_run_id = RunId(self.identities.next_uuid());
                        let timing = SuccessorTiming {
                            now: req.now,
                            backoff,
                        };
                        return Ok((
                            Some(RetryContinuation::Retry { new_run_id }),
                            None,
                            Some(SuccessorPlan::Retry {
                                started,
                                timing,
                                cause: SuccessorCause::WorkflowTask,
                            }),
                        ));
                    }
                    Err(retry_state) => Some(retry_state),
                }
            }
            _ => None,
        };
        let terminal = |declined: Option<RetryState>| {
            declined.map(|retry_state| RetryContinuation::Terminal { retry_state })
        };
        if let Some(schedule) = started.cron_schedule.as_deref().filter(|s| !s.is_empty()) {
            let scheduled_time = deadline_after(
                state.started_at,
                state.workflow_start_delay.unwrap_or(Duration::ZERO),
            );
            // No next time is a terminal close. Preserve the retry decision
            // on failure and leave the successor ID empty on both outcomes
            // (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:
            // 832-849, 887-919 @ v1.32.0).
            let Some(backoff) =
                crate::schedule::cron_backoff_for_next_schedule(schedule, scheduled_time, req.now)
            else {
                return Ok((terminal(declined), None, None));
            };
            let cron = CronContinuation {
                // A completed run doesn't record it.
                failure_retry_state: declined.unwrap_or(RetryState::RetryPolicyNotSet),
                new_run_id: RunId(self.identities.next_uuid()),
                first_workflow_task_backoff: backoff,
                input: started.input.clone(),
                cron_schedule: schedule.to_owned(),
            };
            let timing = SuccessorTiming {
                now: req.now,
                backoff,
            };
            return Ok((
                None,
                Some(cron),
                Some(SuccessorPlan::Cron {
                    started,
                    timing,
                    cause: SuccessorCause::WorkflowTask,
                }),
            ));
        }
        Ok((terminal(declined), None, None))
    }

    /// Atomically transition a polled workflow task into the Started state.
    pub(super) async fn start_polled_workflow_task(
        &self,
        offered: DispatchableWorkflowTask,
        stamp: crate::broker::WorkflowOfferStamp,
        worker_identity: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        let span = tracing::info_span!(
            "workflow_task.process",
            tokeira.run_key = %offered.run_key.0,
            tokeira.workflow_id = tracing::field::Empty,
            tokeira.run_id = tracing::field::Empty,
            tokeira.task_queue = %offered.queue.task_queue.0,
            tokeira.workflow_task_sequence = offered.logical_seq.0,
            tokeira.attempt = tracing::field::Empty,
        );
        let offer_key = (offered.run_key, offered.logical_seq);
        let offered_queue = offered.queue.clone();
        let entered_at = stamp.entered_at;
        let result = if stamp
            .cancel
            .as_ref()
            .is_some_and(|cancel| cancel.is_cancelled())
        {
            // Retirement is not an authoritative stale result: preserve the poll's
            // retry budget, including zero-wait polls, before handing off the start.
            Err(crate::RetryableWorkflowTaskStart(
                "queue-home offer retired before its start was handed over".into(),
            )
            .into())
        } else {
            // Once invoked, the start belongs to the poll's context, not the queue
            // acquisition. Racing retirement here can discard a committed start
            // and strand the task until its timeout (service/matching/matching_engine.go
            // @ v1.32.0, recordWorkflowTaskStarted).
            let start = |offered| {
                self.route_polled_workflow_task(
                    offered,
                    stamp.execution_home,
                    entered_at,
                    worker_identity,
                )
                .instrument(span.clone())
            };
            self.broker.start_taken(offered, &stamp, start).await
        };
        if result.as_ref().is_err_and(|error| {
            error
                .downcast_ref::<crate::lane::KernelRejected>()
                .is_some_and(|rejected| {
                    rejected.0 == tokeira_kernel::Reject::ObsoleteDispatchBuildId
                })
        }) {
            self.broker.refuse_offer(offer_key, offered_queue).await;
        }
        // Ambiguous failures keep only the bounded lease. The task isn't given to the next
        // poll at once, or polls would try it again without a pause. A late outcome cannot
        // remove a replacement admitted after that lease.
        if result.is_ok()
            || result.as_ref().is_err_and(|error| {
                is_stale_workflow_task_start(error) || is_withdrawn_workflow_task_start(error)
            })
        {
            self.broker.finish_offer(offer_key, entered_at).await;
        }
        if let Ok(started) = &result {
            span.record("tokeira.workflow_id", started.workflow_id.0.as_str());
            span.record("tokeira.run_id", started.run_id.0.to_string());
            span.record("tokeira.attempt", i64::from(started.token.attempt));
        }
        result
    }

    async fn route_polled_workflow_task(
        &self,
        offered: DispatchableWorkflowTask,
        execution_home: Option<ShardId>,
        entered_at: tokio::time::Instant,
        worker: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        // Normal offers carry a volatile home from committed publication or the
        // dispatch row. Legacy/speculative callers retain their existing resolver.
        if let Some(home) = execution_home {
            let local = self
                .shard_owner
                .read()
                .expect("shard owner lock poisoned")
                .is_active(home);
            if !local {
                let starter = self
                    .task_starter
                    .read()
                    .expect("workflow starter lock poisoned")
                    .clone();
                if let Some(starter) = starter {
                    return self.start_on_owner(&*starter, home, offered, worker).await;
                }
            }
        }
        let prepared = self
            .prepare_workflow_start_scoped(
                offered.run_key,
                if execution_home.is_some() {
                    "execution-owner/preparation"
                } else {
                    "queue-home/resolve"
                },
            )
            .await?;
        let (target, routing) = self
            .resolve_prepared_start(&prepared, &offered, false)
            .await?;
        if execution_home.is_some_and(|home| home != target.home) {
            return Err(crate::WorkflowOfferRejected.into());
        }
        if let Some(queue) = routing
            .as_ref()
            .and_then(|routing| moved_queue(&prepared.state, &offered, routing))
        {
            self.offer_on_moved_queue(&prepared.state, offered, queue, execution_home)
                .await;
            return Err(crate::WorkflowOfferRejected.into());
        }
        let local = self
            .shard_owner
            .read()
            .expect("shard owner lock poisoned")
            .is_active(target.home);
        if !local {
            let starter = self
                .task_starter
                .read()
                .expect("workflow starter lock poisoned")
                .clone();
            if let Some(starter) = starter {
                return self
                    .start_on_owner(&*starter, target.home, offered, worker)
                    .await;
            }
        }
        self.start_polled_workflow_task_inner(offered, entered_at, worker, target, None)
            .await
    }

    /// Offer a task that a poll took on `queue` instead, the queue its routing
    /// now names. The poll is then told that the task was withdrawn and waits on.
    ///
    /// Every version of a task queue has the same home, which is here. The normal
    /// queue of a cached run can have its home on another node. This node's broker
    /// then refuses the offer, and the run's owner delivers it: its sweep of
    /// cached tasks makes the same decision every second. Discovery likewise
    /// repeats an offer that is refused because the queue is full.
    pub(super) async fn offer_on_moved_queue(
        &self,
        state: &WorkflowState,
        offered: DispatchableWorkflowTask,
        queue: QueueKey,
        execution_home: Option<ShardId>,
    ) {
        tracing::debug!(
            run_key = %offered.run_key.0,
            task_queue = %offered.queue.task_queue.0,
            from_build = offered.queue.build_id.as_ref().map(|build| build.0.as_str()),
            to_build = queue.build_id.as_ref().map(|build| build.0.as_str()),
            "routing moved a waiting workflow task to another version"
        );
        let mut task = DispatchableWorkflowTask {
            queue,
            sticky_preferred: None,
            normal_queue: None,
            ..offered
        };
        let task_source = workflow_task_source(state);
        let pending = state.pending_workflow_task.as_ref();
        if pending
            .is_some_and(|task| task.task_type == tokeira_kernel::WorkflowTaskType::Speculative)
        {
            // The run's owner times this task out by its own timer, wherever it
            // waits, and schedules an ordinary one. The offer's copy of the
            // sticky deadline means nothing on a normal queue, so it goes, as it
            // does when the caching worker is away.
            task.sticky_deadline = None;
            self.broker
                .publish_speculative_workflow_task(task, task_source, None)
                .await;
            return;
        }
        // The task was counted as added when it was first offered.
        self.broker
            .admit_workflow_offer_at_home(
                task,
                task_source,
                crate::workflow_offers::OfferSource::Discovered,
                pending.map(|task| task.scheduled_at),
                None,
                true,
                execution_home,
            )
            .await;
    }

    /// Move the workflow tasks that wait on `queue`'s task queue to the versions
    /// that its routing names now, if that routing has changed.
    ///
    /// v1.32.0 spools unpinned tasks in the task queue's one default backlog and
    /// picks each one's version again whenever routing changes
    /// (service/matching/task_queue_partition_manager.go:889-950,2214-2240,2460-2487
    /// @ v1.32.0). Tokeira parks a task under the version it routed to, so a
    /// change has to look at what waits under every version. Each task goes where
    /// its own workflow ID routes: a ramp takes only its share.
    ///
    /// Every versioned poll asks. The broker answers an unchanged routing with
    /// one comparison, so each waiting run is read once per change and not once
    /// per poll. The reads run in the background, without the broker's lock, and
    /// each move wakes the polls it concerns. A later change lists the tasks
    /// afresh and ends this work after at most one more read, so no task is left
    /// where an overtaken routing sent it. A task that arrives from a node that
    /// still held the old routing is looked at when it arrives. One that is missed
    /// is caught when a poll takes it, and discovery offers it again from its
    /// dispatch row.
    pub async fn reroute_waiting_workflow_tasks(&self, queue: &QueueKey) -> Result<()> {
        let Some(registry) = self.deployment_registry() else {
            return Ok(());
        };
        let listing = registry
            .routing_after_local_writes(queue.namespace_id)
            .await?;
        let routing = || listing.workflow_routing(&queue.task_queue.0);
        let waiting = self
            .broker
            .waiting_under_old_routing(queue, listing.sequence(), routing)
            .await;
        if !waiting.is_empty() {
            self.until_shutdown(settle_workflow_tasks(
                self.repo.clone(),
                self.broker.clone(),
                waiting,
                routing(),
                listing.sequence(),
            ));
        }
        Ok(())
    }

    /// Run `work` in the background and drop it when this runtime stops.
    pub(super) fn until_shutdown(&self, work: impl Future<Output = ()> + Send + 'static) {
        let cancel = self.runtime_shutdown.cancellation_token();
        let _task = self.runtime_shutdown.spawn(async move {
            tokio::select! {
                biased;
                () = cancel.cancelled() => {}
                () = work => {}
            }
        });
    }

    /// Start an offer received from another queue home. The receiver authorizes
    /// the poll first; this method validates run identity and admits only a local
    /// serving home. It never forwards, even when its placement route is stale.
    pub async fn start_forwarded_workflow_task(
        &self,
        offered: DispatchableWorkflowTask,
        worker: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        let prepared = self.prepare_workflow_start(offered.run_key).await?;
        self.start_prepared_workflow_task(prepared, offered, worker)
            .await
    }

    /// Consume the owner-local image after edge authorization and envelope checks.
    /// The serving gate checks the state-derived home; the lane revalidates queue
    /// and version decisions using routing inputs captured before submission.
    pub async fn start_prepared_workflow_task(
        &self,
        prepared: PreparedWorkflowStart,
        offered: DispatchableWorkflowTask,
        worker: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        self.ready().await?;
        if prepared.state.run_key != offered.run_key {
            return Err(crate::WorkflowOfferRejected.into());
        }
        let (target, routing) = self
            .resolve_prepared_start(&prepared, &offered, true)
            .await?;
        let check = WorkflowStartCheck {
            updates: prepared.updates,
            run_id: prepared.state.run_id,
            normal_queue: prepared.state.task_queue,
            offered: offered.clone(),
            target: target.clone(),
            routing,
        };
        self.start_polled_workflow_task_inner(
            offered,
            tokio::time::Instant::now(),
            worker,
            target,
            Some(check),
        )
        .await
    }

    async fn start_polled_workflow_task_inner(
        &self,
        offered: DispatchableWorkflowTask,
        entered_at: tokio::time::Instant,
        worker_identity: WorkerIdentity,
        target: PolledWorkflowTaskTarget,
        check: Option<WorkflowStartCheck>,
    ) -> Result<StartedWorkflowTask> {
        tracing::debug!(
            run_key = %offered.run_key.0,
            task_queue = %offered.queue.task_queue.0,
            target_deployment = target
                .resolved
                .deployment_version
                .as_ref()
                .map(|version| version.deployment_name.as_str()),
            target_build_id = target
                .resolved
                .deployment_version
                .as_ref()
                .map(|version| version.build_id.as_str()),
            transition_deployment = target
                .deployment_transition
                .as_ref()
                .and_then(VersionTarget::deployment)
                .map(|version| version.deployment_name.as_str()),
            transition_build_id = target
                .deployment_transition
                .as_ref()
                .and_then(VersionTarget::deployment)
                .map(|version| version.build_id.as_str()),
            revision_number = target.resolved.revision_number,
            pinned = target.resolved.pinned,
            "resolved worker deployment target for polled workflow task"
        );
        let now = self.clock.now();
        let advice_policy = continue_as_new_advice_policy();
        let request = StartWorkflowTaskRequest {
            worker_version: crate::worker_stamp::poll_stamp(&offered.queue),
            logical_seq: offered.logical_seq,
            worker_identity: worker_identity.clone(),
            request_id: self.identities.next_uuid().to_string(),
            history_size_bytes: target.history_size_bytes,
            advice_policy,
            deployment_transition: target.deployment_transition.clone(),
            deployment_transition_revision_number: target
                .deployment_transition
                .as_ref()
                .map(|version| transition_revision(version, &target.resolved)),
            target_version_changed_enabled: advice_policy.target_version_changed_enabled,
            target_revision_number: target.target_revision_number,
            target_deployment_version: target.routing_target,
            polled_task_queue: offered.queue.task_queue.clone(),
            now,
        };
        let result = match self
            .submit_workflow_task_start(
                offered.run_key,
                Command::WorkflowTaskStarted(request),
                check,
            )
            .await
        {
            Ok(result) => result,
            Err(error) => {
                runtime_metrics::record_workflow_task_started(OutcomeLabel::Failure);
                return Err(error);
            }
        };

        let new_state = match result {
            CommitResult::Applied { new_state } => {
                runtime_metrics::record_workflow_task_started(OutcomeLabel::Success);
                new_state
            }
            CommitResult::Conflict { reason } => {
                runtime_metrics::record_workflow_task_started(OutcomeLabel::Failure);
                return Err(anyhow!(
                    "failed to start workflow task due to conflict: {reason}"
                ));
            }
            CommitResult::CurrentExecutionConflict { .. } => {
                // Unreachable for a workflow-task start (not a zero-seq start).
                runtime_metrics::record_workflow_task_started(OutcomeLabel::Failure);
                return Err(anyhow!(
                    "unexpected current-execution conflict while starting workflow task"
                ));
            }
            CommitResult::Duplicate => {
                runtime_metrics::record_workflow_task_started(OutcomeLabel::Failure);
                return Err(anyhow!("unexpected duplicate while starting workflow task"));
            }
        };

        let pending = new_state
            .pending_workflow_task
            .clone()
            .ok_or_else(|| anyhow!("workflow task missing after start"))?;
        let started_event_id = pending
            .started_event_id
            .ok_or_else(|| anyhow!("workflow task started without started_event_id"))?;
        if pending.advice.suggest_continue_as_new {
            for reason in &pending.advice.suggest_continue_as_new_reasons {
                runtime_metrics::record_workflow_suggest_continue_as_new(reason.metric_label());
            }
        }

        let token = WorkflowTaskToken {
            run_key: new_state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id,
            attempt: pending.attempt,
            shard_epoch: self.current_shard_epoch(&new_state).await?,
        };
        self.delivery_metrics
            .record_latency(&offered.queue, entered_at.elapsed());

        // Partial-history attach is licensed by STICKY-QUEUE dispatch, not by
        // worker-identity affinity: v1.32.0 trims history to
        // previous_started+1 only when the run's sticky queue is set
        // (`setHistoryForRecordWfTaskStartedResp`,
        // recordworkflowtaskstarted/api.go:273-279; `IsStickyTaskQueueSet`,
        // api.go:419 @ v1.32.0). Tokeira's degraded identity-only hint (empty
        // sticky queue, e.g. a transient retry preferring the failing worker)
        // dispatches on the NORMAL queue and must attach full history — the
        // dispatch queue differing from the run's queue is the sticky-dispatch
        // marker (`schedule_workflow_task` dispatches on the sticky queue
        // name; broker redirects rewrite only build ids, never queue names).
        let is_sticky_match = offered.queue.task_queue != new_state.task_queue
            && offered.sticky_preferred.as_ref() == Some(&worker_identity);
        let origin = WorkerTaskOrigin::from_queue_key(
            &offered.queue,
            new_state.task_queue.clone(),
            WorkerTaskClass::Workflow,
        );
        Ok(StartedWorkflowTask {
            scheduled_task_queue: new_state.current_workflow_task_queue().clone(),
            advice: pending.advice.clone(),
            run_key: new_state.run_key,
            run_id: new_state.run_id,
            workflow_id: new_state.workflow_id,
            task_queue: new_state.task_queue,
            previous_started_event_id: new_state.previous_started_event_id,
            last_event_id_at_start: new_state.last_event_id,
            is_sticky_match,
            scheduled_time: pending.scheduled_at,
            started_time: pending.started_at.unwrap_or(now),
            workflow_task_timeout: new_state.workflow_task_timeout,
            worker_identity,
            target_worker_deployment_version_changed: pending
                .target_worker_deployment_version_changed,
            token,
            origin,
        })
    }

    pub(super) async fn started_workflow_task_from_state(
        &self,
        state: &WorkflowState,
        is_sticky_match: bool,
        worker_identity: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        let shard_epoch = self.current_shard_epoch(state).await?;
        started_workflow_task(state, is_sticky_match, worker_identity, shard_epoch)
    }
}

// Pure revalidation uses the same captured routing inputs on every OCC attempt.
fn resolve_start_target(
    state: &WorkflowState,
    history_size_bytes: i64,
    home: ShardId,
    offered: &DispatchableWorkflowTask,
    forwarded: bool,
    routing: Option<&StoredRoutingConfig>,
) -> Result<PolledWorkflowTaskTarget> {
    anyhow::ensure!(
        state.namespace_id == offered.queue.namespace_id,
        "offered workflow namespace differs from run identity"
    );
    if forwarded {
        // The internal endpoint is reachable by authenticated workers too.
        // An asserted offer cannot authorize another run's queue or version.
        // Queue identity is immutable within a run; the start command fences
        // a concurrent pending-task replacement by its incarnation.
        let sticky_match = state.sticky.as_ref().is_some_and(|sticky| {
            sticky.sticky_queue == offered.queue.task_queue
                && offered.sticky_preferred.as_ref() == Some(&sticky.worker_identity)
        });
        if offered.queue.task_kind != TaskKind::Workflow
            || (state.task_queue != offered.queue.task_queue && !sticky_match)
        {
            return Err(crate::WorkflowOfferRejected.into());
        }
        let mut routed = routed_queue(routing, state, normal_queue(state));
        // The worker that caches the run keeps its task when the queue's routing
        // names no version. Its poll carries the version that the run is on.
        if state.task_queue != offered.queue.task_queue
            && routed.deployment.is_none()
            && let Some(version) = state.effective_deployment()
        {
            routed.deployment = Some(DeploymentId(version.deployment_name.clone()));
            routed.build_id = Some(BuildId(version.build_id.clone()));
        }
        if offered.queue.deployment != routed.deployment
            || offered.queue.build_id != routed.build_id
        {
            return Err(crate::WorkflowOfferRejected.into());
        }
    }
    let versions = resolve_start_versions(state, &offered.queue, offered.logical_seq, routing);
    Ok(PolledWorkflowTaskTarget {
        home,
        resolved: versions.resolved,
        deployment_transition: versions.deployment_transition,
        routing_target: versions.routing_target,
        target_revision_number: versions.target_revision_number,
        history_size_bytes,
    })
}

/// Decide the versions that a start on `queue` records. A reserved start and a
/// published one share this, so their events and versioning state agree.
fn resolve_start_versions(
    state: &WorkflowState,
    queue: &QueueKey,
    logical_seq: LogicalTaskSeq,
    routing: Option<&StoredRoutingConfig>,
) -> StartVersions {
    let legacy_build = workflow_task_build_id(state);
    let default = StoredRoutingConfig::default();
    let routing = routing.unwrap_or(&default);
    let resolved = resolve_workflow_task_target_version(routing, state);
    // A legacy build has no deployment name. Its start target is the
    // matched queue's build, independent of the registry's current
    // version (service/history/workflow/workflow_task_state_machine.go:224-243 @ v1.32.0).
    // A pin picks the dispatch queue, but notification follows the current
    // or ramping answer and that answer's own revision, from the same read.
    // service/matching/task_queue_partition_manager.go:2156-2166,2198-2209 and
    // service/history/api/recordworkflowtaskstarted/api.go:163-174 @ v1.32.0
    // A modern directive takes precedence over a retained legacy assignment.
    // Assigned-build dispatch never selects a deployment routing revision.
    // common/worker_versioning/worker_versioning.go:268-295 and
    // service/matching/task_queue_partition_manager.go:2214-2229,2246-2266,2325-2349 @ v1.32.0
    let (routing_target, target_revision_number) = if legacy_build.is_some()
        || (state.effective_behavior() == VersioningBehavior::Unspecified
            && state.assigned_build_id().is_some())
    {
        let build = queue
            .build_id
            .as_ref()
            .map(|build| WorkerDeploymentVersionRef {
                deployment_name: queue
                    .deployment
                    .as_ref()
                    .map_or_else(String::new, |d| d.0.clone()),
                build_id: build.0.clone(),
            });
        (build, 0)
    } else {
        directive_target_with_revision(routing, &state.workflow_id, use_ramping_version(state))
    };
    let speculative = state.pending_workflow_task.as_ref().is_some_and(|pending| {
        pending.logical_seq == logical_seq
            && pending.task_type == tokeira_kernel::WorkflowTaskType::Speculative
    });
    let deployment_transition =
        transition_for_polled_workflow_task(state, &resolved, queue, speculative);
    StartVersions {
        resolved,
        deployment_transition,
        routing_target,
        target_revision_number,
    }
}

/// The workflow task `state` holds, started for `worker_identity`, as the poll it was started for
/// receives it. `shard_epoch` is the epoch of the run's execution home: a start's first task handed to
/// the poll its lane reserved, and an eager start's task returned inline, both carry it in their token.
pub(crate) fn started_workflow_task(
    state: &WorkflowState,
    is_sticky_match: bool,
    worker_identity: WorkerIdentity,
    shard_epoch: ShardEpoch,
) -> Result<StartedWorkflowTask> {
    let pending = state
        .pending_workflow_task
        .clone()
        .ok_or_else(|| anyhow!("workflow task missing after direct start"))?;
    let started_event_id = pending
        .started_event_id
        .ok_or_else(|| anyhow!("direct-start workflow task missing started_event_id"))?;
    let started_at = pending
        .started_at
        .ok_or_else(|| anyhow!("direct-start workflow task missing started_at"))?;
    let token = WorkflowTaskToken {
        run_key: state.run_key,
        logical_seq: pending.logical_seq,
        started_event_id,
        attempt: pending.attempt,
        shard_epoch,
    };
    let mut queue = QueueKey {
        namespace_id: state.namespace_id,
        task_queue: state.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
    };
    if let Some(version) = state.effective_deployment() {
        queue.deployment = Some(DeploymentId(version.deployment_name.clone()));
        queue.build_id = Some(BuildId(version.build_id.clone()));
    }
    Ok(StartedWorkflowTask {
        scheduled_task_queue: state.current_workflow_task_queue().clone(),
        advice: pending.advice.clone(),
        run_key: state.run_key,
        run_id: state.run_id,
        workflow_id: state.workflow_id.clone(),
        task_queue: state.task_queue.clone(),
        previous_started_event_id: state.previous_started_event_id,
        last_event_id_at_start: state.last_event_id,
        is_sticky_match,
        scheduled_time: pending.scheduled_at,
        started_time: started_at,
        workflow_task_timeout: state.workflow_task_timeout,
        worker_identity: worker_identity.clone(),
        target_worker_deployment_version_changed: pending.target_worker_deployment_version_changed,
        token,
        origin: WorkerTaskOrigin::from_queue_key(
            &queue,
            state.task_queue.clone(),
            WorkerTaskClass::Workflow,
        ),
    })
}

/// Workflow-retry failure classification, mirroring `IsRetryableFailure`
/// (`common/retrypolicy/retry_policy.go:27-64 @ v1.32.0`) exactly:
///
/// - no / undecodable / info-less failure → **retryable** (nil → true and the
///   trailing default → true);
/// - Terminated / Canceled info → not retryable;
/// - Timeout info → retryable only for StartToClose / Heartbeat, and then only
///   when `"TemporalTimeout:" + type` is absent from the policy's
///   non-retryable types (`retrypolicy.TimeoutFailureTypePrefix`,
///   retry_policy.go:21);
/// - Server info → `!non_retryable` (the corpus drives workflow retry with
///   `failure.NewServerFailure`, tests/workflow_test.go:1640);
/// - Application info → `!non_retryable` and `type` not excluded.
///
/// Decoding the proto failure lives here because the retry decision is a
/// runtime concern (the kernel stays proto-free).
fn workflow_failure_is_retryable(failure: &Payload, non_retryable_types: &[String]) -> bool {
    use tokeira_proto::enums::TimeoutType;
    let Ok(decoded) = Failure::decode(failure.data.as_slice()) else {
        return true;
    };
    match decoded.failure_info {
        Some(FailureInfo::TerminatedFailureInfo(_)) | Some(FailureInfo::CanceledFailureInfo(_)) => {
            false
        }
        Some(FailureInfo::TimeoutFailureInfo(timeout)) => {
            let (retryable_kind, type_name) = match TimeoutType::try_from(timeout.timeout_type) {
                Ok(TimeoutType::StartToClose) => (true, "StartToClose"),
                Ok(TimeoutType::Heartbeat) => (true, "Heartbeat"),
                _ => (false, ""),
            };
            retryable_kind
                && !non_retryable_types
                    .iter()
                    .any(|excluded| excluded == &format!("TemporalTimeout:{type_name}"))
        }
        Some(FailureInfo::ServerFailureInfo(server)) => !server.non_retryable,
        Some(FailureInfo::ApplicationFailureInfo(app)) => {
            !app.non_retryable
                && !non_retryable_types
                    .iter()
                    .any(|excluded| excluded == &app.r#type)
        }
        _ => true,
    }
}

/// How long the successor of `attempt` waits, or `None` if there is no interval and the
/// chain ends as timed out.
///
/// A workflow waits the same interval as an activity with its policy
/// ([`compute_retry_backoff`]), unless its failure asks for another delay. The policy's
/// maximum bounds a workflow's requested delay too, where an activity's replaces the
/// maximum as well (service/history/workflow/retry.go:46-51 and
/// service/history/workflow/mutable_state_impl.go:6823-6841 @ v1.32.0).
///
/// From the second retry on, a coefficient that is not a number gives no interval, and a
/// requested delay can be zero or negative. The maximum stands in for each of these.
/// Without a maximum the retries end instead of going on with no interval between them
/// (service/history/workflow/retry.go:99-107 @ v1.32.0).
pub(crate) fn retry_backoff(
    policy: &RetryPolicy,
    attempt: u32,
    requested: Option<Duration>,
) -> Option<Duration> {
    let maximum = policy.maximum_interval.unwrap_or_default();
    let backoff = match requested {
        Some(delay) if !maximum.is_zero() && (!delay.is_positive() || delay > maximum) => maximum,
        Some(delay) => delay,
        None => compute_retry_backoff(policy, attempt),
    };
    Some(backoff).filter(|backoff| backoff.is_positive())
}

/// The delay that a failure asks for before the next attempt. Only an application failure
/// can ask for one, and only the outer failure counts, not its causes
/// (service/history/workflow/retry.go:55-68 @ v1.32.0).
fn requested_retry_delay(failure: &Payload) -> Option<Duration> {
    match Failure::decode(failure.data.as_slice()).ok()?.failure_info {
        Some(FailureInfo::ApplicationFailureInfo(app)) => app
            .next_retry_delay
            .as_ref()
            .map(tokeira_proto::conversions::common::duration_value),
        _ => None,
    }
}

/// Whether a retry follows a run that failed or ran out of its run timeout: how long the
/// new run waits, or why there is none, which the close event records.
///
/// Both closes ask here, so a policy means the same for both: the failure types it
/// excludes, its attempts, its intervals and the chain's deadline, in this order
/// (service/history/workflow/mutable_state_impl.go:1763-1784,
/// service/history/workflow/retry.go:30-113 and
/// service/history/timer_queue_active_task_executor.go:685-695 @ v1.32.0).
///
/// The answer depends on the clock, so it is given once, before the close commits. The
/// kernel records the outcome and the new run's start carries the delay; neither replay
/// nor recovery asks again.
pub fn workflow_retry(
    state: &WorkflowState,
    failure: &Payload,
    recorded_expiration: Option<time::OffsetDateTime>,
    now: time::OffsetDateTime,
) -> Result<Duration, RetryState> {
    let Some(policy) = &state.retry_policy else {
        return Err(RetryState::RetryPolicyNotSet);
    };
    if !workflow_failure_is_retryable(failure, &policy.non_retryable_error_types) {
        return Err(RetryState::NonRetryableFailure);
    }
    // A maximum of zero attempts means that there is no limit.
    if policy.maximum_attempts > 0 && state.attempt.max(1) >= policy.maximum_attempts {
        return Err(RetryState::MaximumAttemptsReached);
    }
    let backoff = retry_backoff(policy, state.attempt, requested_retry_delay(failure))
        .ok_or(RetryState::Timeout)?;
    // A retry may start exactly at the deadline. Checked addition keeps a start past the
    // last date that can be written after any deadline (service/history/workflow/
    // mutable_state_impl.go:1773-1782 and service/history/workflow/retry.go:108-111 @ v1.32.0).
    if let Some(deadline) = state.execution_expiration(recorded_expiration)
        && now.checked_add(backoff).is_none_or(|next| next > deadline)
    {
        return Err(RetryState::Timeout);
    }
    Ok(backoff)
}

/// The server failure persisted on an invalid-command `WorkflowTaskFailed`
/// event: message = the rendered cause message, `ServerFailureInfo`,
/// non-retryable false (`failure.NewServerFailure(wtFailedCause.Message(),
/// false)` in `failWorkflowTask`, respondworkflowtaskcompleted/api.go:1131-1141
/// @ v1.32.0).
pub fn server_failure_payload(message: &str) -> Payload {
    tokeira_proto::conversions::common::failure_to_payload(&Failure {
        message: message.to_string(),
        failure_info: Some(FailureInfo::ServerFailureInfo(
            tokeira_proto::failure::ServerFailureInfo {
                non_retryable: false,
            },
        )),
        ..Default::default()
    })
}

/// Whether a failed workflow-task START means the polled broker entry is stale —
/// the run's current pending task is a different one (superseded by a timeout
/// reschedule), already started, gone, or paused. Such a task is discarded and
/// the poll retries rather than surfacing the error to the worker (Invariant I.1).
/// Pause invalidates pending offers in Temporal v1.31.0 too: see
/// `ApplyWorkflowExecutionPausedEvent` in `service/history/workflow/mutable_state_impl.go`,
/// the stamp check in `service/history/api/recordworkflowtaskstarted/api.go`, and
/// `ObsoleteMatchingTask` handling in `service/matching/matching_engine.go`.
fn is_stale_workflow_task_start(error: &anyhow::Error) -> bool {
    error.is::<crate::WorkflowOfferRejected>()
        || error.is::<crate::WorkflowOfferMoved>()
        || error
            .downcast_ref::<crate::lane::KernelRejected>()
            .is_some_and(|rejected| {
                matches!(
                    rejected.0,
                    tokeira_kernel::Reject::WorkflowTaskSeqMismatch { .. }
                        | tokeira_kernel::Reject::WorkflowTaskAlreadyStarted { .. }
                        | tokeira_kernel::Reject::NoPendingWorkflowTask
                        | tokeira_kernel::Reject::WorkflowPaused
                        // Matching drops a task on an obsolete build and keeps
                        // polling (service/matching/matching_engine.go:809-819 @ v1.32.0).
                        | tokeira_kernel::Reject::ObsoleteDispatchBuildId
                )
            })
}

fn is_withdrawn_workflow_task_start(error: &anyhow::Error) -> bool {
    // Read-only discovery can race closure or retention. Matching discards
    // NotFound and keeps polling (matching_engine.go:794-805 @ v1.32.0).
    error
        .downcast_ref::<crate::lane::KernelRejected>()
        .is_some_and(|rejected| {
            matches!(
                rejected.0,
                tokeira_kernel::Reject::MissingRun | tokeira_kernel::Reject::RunClosed(_)
            )
        })
}

/// Build the attempt-N+1 retry successor start from the CLOSED predecessor's
/// state — shared by the WFT-completion failure path and the workflow-timeout
/// scanner (a RUN timeout with attempts remaining also continues the retry
/// chain, timer_queue_active_task_executor.go:718-804 @ v1.32.0). The
/// successor inherits type/queue/input/policy/timeouts, chains its lineage
/// (`continued_execution_run_id`, first-run identity), and delays its first
/// workflow task by the selected backoff, raised to the shared minimum interval.
/// Immutable metadata and the delay-evaluation clock were captured before lane submission.
pub(crate) fn build_retry_successor_start(
    state: &tokeira_kernel::WorkflowState,
    started: &SuccessorStartedEvent,
    policy: &tokeira_types::RetryPolicy,
    new_run_id: RunId,
    timing: SuccessorTiming,
    continued_failure: Option<Payload>,
    last_completion_result: Option<Payloads>,
) -> StartRequest {
    let successor_run_key = RunKey::derive(state.namespace_id, &state.workflow_id, new_run_id);
    // Chain origin propagates so execution-level timeouts and lineage queries
    // span the whole retry chain, not just this hop.
    let first_execution_run_id = Some(state.first_run());
    let first_run_started_at = Some(state.first_run_started_at.unwrap_or(state.started_at));
    // Root identity only propagates within a child lineage.
    let (root_workflow_id, root_run_id) = if state.parent_run_key.is_some() {
        (state.root_workflow_id.clone(), state.root_run_id)
    } else {
        (None, None)
    };
    let inherited_versioning_info =
        retry_successor_versioning_info(state, started.versioning_info.as_ref());
    StartRequest {
        run_key: successor_run_key,
        advice_policy: continue_as_new_advice_policy(),
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: new_run_id,
        workflow_type: state.workflow_type.clone(),
        task_queue: state.task_queue.clone(),
        deployment: state
            .deployment
            .clone()
            .filter(|_| started.inherited_build_id.is_none()),
        build_id: started.inherited_build_id.clone().or_else(|| {
            state
                .build_id
                .clone()
                .filter(|_| state.deployment.is_some())
        }),
        versioning_override: inherited_override(state),
        workflow_start_delay: timing.minimum_backoff(state),
        // A close with a retry to come fires none of them, so the attempt that
        // ends the chain still owes them (service/history/workflow/retry.go:191-197
        // @ v1.32.0).
        completion_callbacks: state.completion_callbacks.clone(),
        // The summary and details describe the start that set them, so no later
        // run gets them (SetupNewWorkflowForRetryOrCron in
        // service/history/workflow/retry.go @ v1.32.0).
        user_metadata: None,
        links: started.links.clone(),
        on_conflict_options: None,
        priority: started.priority.clone(),
        input: started.input.clone(),
        header: started.header.clone(),
        memo: started.memo.clone(),
        search_attributes: started.search_attributes.clone(),
        workflow_execution_timeout: started.workflow_execution_timeout,
        workflow_run_timeout: started.workflow_run_timeout,
        workflow_task_timeout: state.workflow_task_timeout,
        retry_policy: Some(policy.clone()),
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        // The attempt-N+1 run was created by the workflow-retry chain, so its
        // WorkflowExecutionStarted.Initiator is RETRY.
        initiator: Some(tokeira_kernel::ContinueAsNewInitiator::Retry),
        attempt: state.attempt + 1,
        continued_execution_run_id: Some(state.run_id),
        first_execution_run_id,
        // A retrying child stays a child of the same parent, so the attempt-N+1
        // run authors the parent linkage on its own WorkflowExecutionStarted
        // event. A top-level run carries None and stays parentless.
        parent_run_key: state.parent_run_key,
        parent_workflow_id: state.parent_workflow_id.clone(),
        parent_run_id: state.parent_run_id,
        parent_namespace_id: state.parent_namespace_id,
        parent_namespace_name: state.parent_namespace_name.clone(),
        parent_initiated_event_id: state.parent_initiated_event_id,
        root_workflow_id,
        root_run_id,
        // The new run is its own original run, which the kernel records
        // (service/history/workflow/mutable_state_impl.go:2929-2936 @ v1.32.0).
        original_execution_run_id: None,
        continued_failure,
        last_completion_result,
        first_run_started_at,
        request: RequestContext {
            // Deterministic request id keyed on (predecessor, successor) so a
            // replayed close dedupes to the same successor start instead of
            // forking a duplicate run (mirrors the continue-as-new key).
            request_id: tokeira_types::RequestId(format!(
                "workflow-retry:{}:{}",
                state.run_id.0, new_run_id.0
            )),
            caller_identity: None,
            principal: None,
            received_at: timing.now,
        },
        now: timing.now,
        client_cron_schedule: None,
        cron_schedule: started.cron_schedule.clone(),
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info,
    }
}

/// The override that a retry or cron run takes over: a pin, and no other. The rest
/// apply to the run that they were set on, and a pin whose behavior this release
/// doesn't know has no version to go on with (OverrideIsPinned in
/// common/worker_versioning/worker_versioning.go:654-658, read by
/// service/history/workflow/retry.go:199-203 @ v1.32.0).
fn inherited_override(state: &WorkflowState) -> Option<VersioningOverride> {
    state
        .versioning_override()
        .filter(|set| matches!(set, VersioningOverride::Pinned { .. }))
        .cloned()
}

fn retry_successor_versioning_info(
    state: &WorkflowState,
    started_versioning_info: Option<&WorkflowVersioningInfo>,
) -> Option<WorkflowVersioningInfo> {
    let started_decline =
        started_versioning_info.and_then(|info| info.declined_target_version_upgrade.clone());
    let pinned_override = inherited_override(state);
    let effective_behavior = state.effective_behavior();
    let effective_version = state.effective_deployment().cloned();
    let revision_number = state
        .versioning_info
        .as_ref()
        .map(|info| info.revision_number)
        .unwrap_or_default();
    let began_inherited_pinned = started_versioning_info.is_some_and(|info| {
        info.behavior == VersioningBehavior::Pinned && info.deployment_version.is_some()
    });

    let mut inherited = WorkflowVersioningInfo {
        versioning_override: pinned_override,
        most_recent_worker_version_stamp: LegacyInheritance::source_stamp(state),
        // Retry copies the original started event, even if newer matching
        // answers arrived on this run (service/history/workflow/retry.go:301 @ v1.32.0).
        declined_target_version_upgrade: started_decline,
        declined_revision: started_versioning_info.map_or(0, |info| info.declined_revision),
        ..WorkflowVersioningInfo::default()
    };
    if effective_behavior == VersioningBehavior::Pinned && began_inherited_pinned {
        inherited.behavior = VersioningBehavior::Pinned;
        inherited.deployment_version = effective_version;
        inherited.revision_number = revision_number;
    } else if effective_behavior == VersioningBehavior::AutoUpgrade
        && effective_version.is_some()
        && revision_number != 0
    {
        inherited.behavior = VersioningBehavior::AutoUpgrade;
        inherited.deployment_version = effective_version;
        inherited.revision_number = revision_number;
        inherited.continue_as_new_initial_versioning_behavior = state
            .versioning_info
            .as_ref()
            .map(|info| info.continue_as_new_initial_versioning_behavior)
            .unwrap_or_default();
    }

    (inherited.has_execution_versioning_info()
        || inherited.most_recent_worker_version_stamp.is_some()
        || inherited.declined_target_version_upgrade.is_some())
    .then_some(inherited)
}

/// The `Failure` payload a cron run's timeout hands to its successor, so the
/// SDK's `GetLastError` renders `"workflow timeout (type: StartToClose)"`. A
/// workflow run timeout surfaces to the workflow-failure layer as
/// `TIMEOUT_TYPE_START_TO_CLOSE` (retry.go / mutable_state_impl.go @ v1.32.0).
pub fn workflow_run_timeout_failure() -> tokeira_types::Payload {
    tokeira_proto::conversions::common::failure_to_payload(&Failure {
        message: "workflow timeout".to_string(),
        // Retry and cron successors receive NewTimeoutFailure's server origin
        // (service/history/timer_queue_active_task_executor.go:685,750-760;
        // common/failure/failure.go:36-46 @ v1.32.0).
        source: "Server".into(),
        failure_info: Some(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
            timeout_type: tokeira_proto::enums::TimeoutType::StartToClose as i32,
            ..Default::default()
        })),
        ..Default::default()
    })
}

/// Build the cron successor start after a cron run closes (complete / fail /
/// run-timeout). The successor is a SEPARATE run — v1.32.0 records the real
/// outcome event on the predecessor with `NewExecutionRunId` and starts the
/// successor via `handleCron` (workflow_task_completed_handler.go:838-846 +
/// SetupNewWorkflowForRetryOrCron @ v1.32.0), NOT a ContinueAsNew. Its first WFT
/// is delayed to the next cron trigger, its `Initiator` is `CRON_SCHEDULE`, it
/// inherits the chain deadline + parent linkage, and it carries the caller-
/// supplied `continued_failure` (the run's failure / timeout, so `GetLastError`
/// reports it) and `last_completion_result` (the last SUCCESSFUL result).
pub(crate) fn build_cron_successor_start(
    state: &tokeira_kernel::WorkflowState,
    cron_schedule: &str,
    started: &SuccessorStartedEvent,
    new_run_id: RunId,
    timing: SuccessorTiming,
    continued_failure: Option<tokeira_types::Payload>,
    last_completion_result: Option<Payloads>,
) -> StartRequest {
    let successor_run_key = RunKey::derive(state.namespace_id, &state.workflow_id, new_run_id);
    let first_execution_run_id = Some(state.first_run());
    let first_run_started_at = Some(state.first_run_started_at.unwrap_or(state.started_at));
    let (root_workflow_id, root_run_id) = if state.parent_run_key.is_some() {
        (state.root_workflow_id.clone(), state.root_run_id)
    } else {
        (None, None)
    };
    StartRequest {
        run_key: successor_run_key,
        advice_policy: continue_as_new_advice_policy(),
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: new_run_id,
        workflow_type: state.workflow_type.clone(),
        task_queue: state.task_queue.clone(),
        deployment: state
            .deployment
            .clone()
            .filter(|_| started.inherited_build_id.is_none()),
        build_id: started.inherited_build_id.clone().or_else(|| {
            state
                .build_id
                .clone()
                .filter(|_| state.deployment.is_some())
        }),
        versioning_override: inherited_override(state),
        workflow_start_delay: timing.minimum_backoff(state),
        // The close of this run has just fired its callbacks, and each completes one
        // operation of its caller. A copy would complete it a second time
        // (service/history/workflow/retry.go:191-197 @ v1.32.0).
        completion_callbacks: Vec::new(),
        // The summary and details describe the start that set them, so no later
        // run gets them (SetupNewWorkflowForRetryOrCron in
        // service/history/workflow/retry.go @ v1.32.0).
        user_metadata: None,
        links: started.links.clone(),
        on_conflict_options: None,
        priority: started.priority.clone(),
        input: started.input.clone(),
        header: started.header.clone(),
        memo: started.memo.clone(),
        search_attributes: started.search_attributes.clone(),
        workflow_execution_timeout: started.workflow_execution_timeout,
        workflow_run_timeout: started.workflow_run_timeout,
        workflow_task_timeout: state.workflow_task_timeout,
        retry_policy: state.retry_policy.clone(),
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        initiator: Some(tokeira_kernel::ContinueAsNewInitiator::CronSchedule),
        attempt: 1,
        continued_execution_run_id: Some(state.run_id),
        first_execution_run_id,
        parent_run_key: state.parent_run_key,
        parent_workflow_id: state.parent_workflow_id.clone(),
        parent_run_id: state.parent_run_id,
        parent_namespace_id: state.parent_namespace_id,
        parent_namespace_name: state.parent_namespace_name.clone(),
        parent_initiated_event_id: state.parent_initiated_event_id,
        root_workflow_id,
        root_run_id,
        // As for a retry, the new run is its own original run.
        original_execution_run_id: None,
        continued_failure,
        last_completion_result,
        first_run_started_at,
        request: RequestContext {
            request_id: tokeira_types::RequestId(format!(
                "cron-successor:{}:{}",
                state.run_id.0, new_run_id.0
            )),
            caller_identity: None,
            principal: None,
            received_at: timing.now,
        },
        now: timing.now,
        client_cron_schedule: None,
        cron_schedule: Some(cron_schedule.to_owned()),
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        // Cron copies the original decline into public history even though
        // only retries can inherit the pin (service/history/workflow/retry.go:215-243,298-301
        // and service/history/historybuilder/event_factory.go:82-86 @ v1.32.0).
        inherited_versioning_info: started.versioning_info.as_ref().and_then(|info| {
            Some(WorkflowVersioningInfo {
                declined_target_version_upgrade: Some(
                    info.declined_target_version_upgrade.clone()?,
                ),
                declined_revision: info.declined_revision,
                ..Default::default()
            })
        }),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::{BTreeMap, HashSet};

    use proptest::prelude::*;
    use tokeira_kernel::{
        BasicKernel, CallbackSpec, CallbackState, CallbackTrigger, Command, CompletionCallback,
        ContinueAsNewVersioningBehavior, Kernel, LoadedRun, StartWorkflowTaskRequest,
        VersionTarget, WorkflowVersioningInfo,
    };
    use tokeira_proto::{conversions::common::failure_to_payload, failure::ApplicationFailureInfo};
    use tokeira_storage::{
        BuildId as StorageBuildId, DeploymentKey, DeploymentName, DeploymentTaskQueueType,
        InMemoryStore, VersionTaskQueue,
    };
    use tokeira_types::{
        BuildId as RuntimeBuildId, DeploymentId, LogicalTaskSeq, Memo, SearchAttributes, TaskKind,
        WorkerIdentity, WorkflowType,
    };

    use super::*;
    use crate::deployment_registry::{RegisterPolledDeployment, SetCurrent, SetRamping};

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: temporal-v1.32-compatibility, Property 14
        // Only the effective name counts, between mapping and timing errors.
        #[test]
        fn continue_as_new_type_limit_uses_effective_utf8_bytes(
            current in 998usize..=1002, supplied in prop::option::of(998usize..=1002),
        ) {
            let name = |length: usize| "é".repeat(length / 2) + &"a".repeat(length % 2);
            let inherited = name(current);
            let requested = supplied.map(name).unwrap_or_default();
            let check = |error| continue_as_new_error(&requested, &inherited, error);
            prop_assert!(matches!(check(Some(ContinueAsNewError::Mapping("missing".into()))),
                Some(ContinueAsNewError::Mapping(_))));
            let actual = check(Some(ContinueAsNewError::Timing("bad timeout".into())));
            if supplied.unwrap_or(current) > 1000 {
                prop_assert!(matches!(actual, Some(ContinueAsNewError::WorkflowType(_))));
            } else {
                prop_assert!(matches!(actual, Some(ContinueAsNewError::Timing(_))));
            }
        }

        #[test]
        fn completion_limit_resolution_matches_v1_31_policy(
            configured in prop::option::of(any::<i64>()),
        ) {
            // Feature: api-conformance-client-misc, Property 1: live completion-limit resolution
            let expected = match configured {
                None => Some(DEFAULT_PENDING_COMMAND_LIMIT),
                Some(value) if value <= 0 => None,
                Some(value) => usize::try_from(value).ok(),
            };

            prop_assert_eq!(normalize_pending_command_limit(configured), expected);
        }
    }

    // Feature: continue-as-new-advice, Property 6: policy accessors equal the pinned constants off-feature
    #[cfg(not(feature = "conformance"))]
    #[test]
    fn advice_policy_is_the_pinned_v1_31_0_profile_off_feature() {
        assert_eq!(
            continue_as_new_advice_policy(),
            tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(500))]

        // Feature: continue-as-new-advice, Property 6: policy accessors equal the pinned constants off-feature
        // (update-threshold derivation: ceil(max_total × ratio), `0` disables).
        #[test]
        fn update_threshold_is_the_ceiling_of_the_product_or_disabled(
            max_total_updates in -10i64..100_000,
            ratio in prop_oneof![Just(0.0f64), Just(-1.0f64), 0.0f64..=1.5f64],
        ) {
            let threshold = total_updates_suggest_threshold(max_total_updates, ratio);
            if max_total_updates <= 0 || ratio <= 0.0 {
                prop_assert_eq!(threshold, 0);
            } else {
                let expected = (max_total_updates as f64 * ratio).ceil() as u32;
                prop_assert_eq!(threshold, expected);
                prop_assert!(threshold >= 1);
            }
        }
    }

    #[test]
    fn update_threshold_of_the_v1_31_0_defaults_matches_the_pinned_policy() {
        assert_eq!(total_updates_suggest_threshold(2_000, 0.9), 1_800);
        assert_eq!(
            total_updates_suggest_threshold(2_000, 0.9),
            tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0.total_updates_suggest_threshold
        );
    }

    // A run closing before its delayed first task has lived since its start, not zero
    // (service/history/workflow/mutable_state_impl.go:2872-2879 @ v1.32.0).
    #[test]
    fn successor_minimum_counts_from_start_while_the_first_task_is_delayed() {
        let mut state = open_state("delayed".into(), None);
        state.workflow_start_delay = Some(Duration::seconds(5));
        let policy = RetryPolicy {
            initial_interval: Duration::milliseconds(100),
            backoff_coefficient: 1.0,
            maximum_interval: None,
            maximum_attempts: 3,
            non_retryable_error_types: Vec::new(),
        };
        let timing = SuccessorTiming {
            now: state.started_at + Duration::milliseconds(300),
            backoff: Duration::milliseconds(100),
        };
        let started = SuccessorStartedEvent::default();
        let retry = build_retry_successor_start(
            &state,
            &started,
            &policy,
            RunId::new(),
            timing,
            None,
            None,
        );
        let cron = build_cron_successor_start(
            &state,
            "* * * * *",
            &started,
            RunId::new(),
            timing,
            None,
            None,
        );
        assert_eq!(
            retry.workflow_start_delay,
            Some(Duration::milliseconds(700))
        );
        assert_eq!(cron.workflow_start_delay, Some(Duration::milliseconds(700)));
    }

    // Feature: continue-as-new-advice, Property 6 (on-feature leg): an override moves
    // only its own operand and a cleared key falls back to the pinned default.
    #[cfg(feature = "conformance")]
    #[test]
    fn advice_policy_reads_each_key_with_per_key_fallback() {
        use tokeira_conformance::OverrideValue;

        const KEYS: [&str; 4] = [
            "limit.historySize.suggestContinueAsNew",
            "limit.historyCount.suggestContinueAsNew",
            "history.maxTotalUpdates",
            "history.maxTotalUpdates.suggestContinueAsNewThreshold",
        ];
        crate::conformance::install_registry_reads();
        let overrides = tokeira_conformance::overrides();
        let defaults = tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0;
        for key in KEYS {
            overrides.clear(key);
        }
        assert_eq!(continue_as_new_advice_policy(), defaults);

        overrides
            .set(
                "limit.historySize.suggestContinueAsNew",
                OverrideValue::Int(1_024),
            )
            .unwrap();
        let policy = continue_as_new_advice_policy();
        assert_eq!(policy.history_size_threshold_bytes, 1_024);
        assert_eq!(
            policy.history_count_threshold,
            defaults.history_count_threshold
        );
        assert_eq!(
            policy.total_updates_suggest_threshold,
            defaults.total_updates_suggest_threshold
        );

        overrides
            .set("history.maxTotalUpdates", OverrideValue::Int(10))
            .unwrap();
        overrides
            .set(
                "history.maxTotalUpdates.suggestContinueAsNewThreshold",
                OverrideValue::Double(0.25),
            )
            .unwrap();
        assert_eq!(
            continue_as_new_advice_policy().total_updates_suggest_threshold,
            3
        );

        overrides
            .set("history.maxTotalUpdates", OverrideValue::Int(0))
            .unwrap();
        assert_eq!(
            continue_as_new_advice_policy().total_updates_suggest_threshold,
            0
        );

        overrides
            .set(
                "limit.historyCount.suggestContinueAsNew",
                OverrideValue::Int(7),
            )
            .unwrap();
        assert_eq!(continue_as_new_advice_policy().history_count_threshold, 7);

        for key in KEYS {
            overrides.clear(key);
        }
        assert_eq!(continue_as_new_advice_policy(), defaults);
    }

    fn app_failure(error_type: &str, non_retryable: bool) -> Payload {
        use prost::Message as _;
        use tokeira_proto::failure::{ApplicationFailureInfo, Failure, failure::FailureInfo};
        let failure = Failure {
            message: "boom".to_string(),
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    r#type: error_type.to_string(),
                    non_retryable,
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        Payload::new(failure.encode_to_vec())
    }

    #[test]
    fn workflow_failure_retryable_classification() {
        // Feature: workflow-retry-chain — classification mirrors `IsRetryableFailure`
        // (common/retrypolicy/retry_policy.go:27-64 @ v1.32.0) across every
        // failure-info class, not just ApplicationFailureInfo.
        use prost::Message as _;
        use tokeira_proto::failure::{
            CanceledFailureInfo, Failure, ServerFailureInfo, TerminatedFailureInfo,
            TimeoutFailureInfo, failure::FailureInfo,
        };
        let encoded = |info: FailureInfo| {
            Payload::new(
                Failure {
                    message: "boom".to_string(),
                    failure_info: Some(info),
                    ..Default::default()
                }
                .encode_to_vec(),
            )
        };

        // Application failures: flag, then excluded-type check.
        assert!(workflow_failure_is_retryable(
            &app_failure("Boom", false),
            &[]
        ));
        assert!(!workflow_failure_is_retryable(
            &app_failure("Boom", true),
            &[]
        ));
        assert!(!workflow_failure_is_retryable(
            &app_failure("Fatal", false),
            &["Fatal".to_string()],
        ));

        // Server failures use only their non_retryable flag — the corpus drives
        // workflow retry with failure.NewServerFailure
        // (tests/workflow_test.go:1640 @ v1.32.0), and the excluded-type list
        // does NOT apply to them (retry_policy.go:49-51).
        assert!(workflow_failure_is_retryable(
            &encoded(FailureInfo::ServerFailureInfo(ServerFailureInfo {
                non_retryable: false,
            })),
            &["boom".to_string()],
        ));
        assert!(!workflow_failure_is_retryable(
            &encoded(FailureInfo::ServerFailureInfo(ServerFailureInfo {
                non_retryable: true,
            })),
            &[],
        ));

        // Terminated / Canceled → never retryable (retry_policy.go:32-34).
        assert!(!workflow_failure_is_retryable(
            &encoded(FailureInfo::TerminatedFailureInfo(
                TerminatedFailureInfo::default()
            )),
            &[],
        ));
        assert!(!workflow_failure_is_retryable(
            &encoded(FailureInfo::CanceledFailureInfo(
                CanceledFailureInfo::default()
            )),
            &[],
        ));

        // Timeouts: StartToClose/Heartbeat retry unless excluded via the
        // "TemporalTimeout:" prefix; other timeout kinds never retry
        // (retry_policy.go:36-47; TimeoutFailureTypePrefix, :21).
        let timeout = |timeout_type: tokeira_proto::enums::TimeoutType| {
            encoded(FailureInfo::TimeoutFailureInfo(TimeoutFailureInfo {
                timeout_type: timeout_type as i32,
                ..Default::default()
            }))
        };
        assert!(workflow_failure_is_retryable(
            &timeout(tokeira_proto::enums::TimeoutType::StartToClose),
            &[],
        ));
        assert!(!workflow_failure_is_retryable(
            &timeout(tokeira_proto::enums::TimeoutType::StartToClose),
            &["TemporalTimeout:StartToClose".to_string()],
        ));
        assert!(!workflow_failure_is_retryable(
            &timeout(tokeira_proto::enums::TimeoutType::ScheduleToClose),
            &[],
        ));

        // No failure info / undecodable → retryable (nil → true and the
        // trailing default → true, retry_policy.go:28-30,63).
        assert!(workflow_failure_is_retryable(
            &Payload::new(Vec::new()),
            &[]
        ));
        assert!(workflow_failure_is_retryable(
            &encoded(FailureInfo::ApplicationFailureInfo(Default::default())),
            &[]
        ));
    }

    #[test]
    fn retry_backoff_matches_exponential_formula() {
        // Feature: workflow-retry-chain — backoff = initial × coeff^(attempt-1),
        // capped by maximum_interval.
        let policy = RetryPolicy {
            initial_interval: Duration::seconds(1),
            backoff_coefficient: 2.0,
            maximum_interval: Some(Duration::seconds(10)),
            maximum_attempts: 0,
            non_retryable_error_types: Vec::new(),
        };
        for (attempt, seconds) in [(1, 1), (2, 2), (3, 4), (6, 10)] {
            assert_eq!(
                retry_backoff(&policy, attempt, None),
                Some(Duration::seconds(seconds))
            );
        }

        // TestWorkflowRetry uses coefficient 1.0 → a constant 1s backoff per attempt.
        let flat = RetryPolicy {
            initial_interval: Duration::seconds(1),
            backoff_coefficient: 1.0,
            maximum_interval: None,
            maximum_attempts: 3,
            non_retryable_error_types: Vec::new(),
        };
        assert_eq!(retry_backoff(&flat, 1, None), Some(Duration::seconds(1)));
        assert_eq!(retry_backoff(&flat, 3, None), Some(Duration::seconds(1)));
    }

    // service/history/workflow/retry.go:46-68,99-107 @ v1.32.0
    #[test]
    fn a_failures_requested_delay_replaces_the_interval_but_not_the_maximum() {
        let asking = |(seconds, nanos)| Failure {
            failure_info: Some(FailureInfo::ApplicationFailureInfo(
                ApplicationFailureInfo {
                    next_retry_delay: Some(prost_types::Duration { seconds, nanos }),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        let seconds = |seconds| Some(Duration::seconds(seconds));
        let longest = Some(Duration::nanoseconds(i64::MAX));
        for (requested, maximum_interval, expected) in [
            ((30, 0), seconds(100), seconds(30)),
            ((100, 0), seconds(100), seconds(100)),
            ((100, 1), seconds(100), seconds(100)),
            ((0, 0), seconds(100), seconds(100)),
            ((-30, 0), seconds(100), seconds(100)),
            ((i64::MAX, 0), seconds(100), seconds(100)),
            ((30, 0), None, seconds(30)),
            ((i64::MAX, 0), None, longest),
            ((0, 0), None, None),
            ((0, 0), seconds(0), None),
            ((-30, 0), None, None),
            ((i64::MIN, 0), None, None),
        ] {
            let failure = failure_to_payload(&asking(requested));
            let policy = RetryPolicy {
                initial_interval: Duration::seconds(1),
                backoff_coefficient: 2.0,
                maximum_interval,
                maximum_attempts: 0,
                non_retryable_error_types: Vec::new(),
            };
            for attempt in [1, 2, 9] {
                assert_eq!(
                    retry_backoff(&policy, attempt, requested_retry_delay(&failure)),
                    expected,
                    "{requested:?} up to {maximum_interval:?}, attempt {attempt}"
                );
            }
        }
        // A failure of another kind, a cause, and bytes that aren't a failure ask for nothing.
        let wrapped = Failure {
            cause: Some(Box::new(asking((30, 0)))),
            ..Default::default()
        };
        for failure in [
            server_failure_payload("no delay"),
            failure_to_payload(&wrapped),
            Payload::new(vec![0xff]),
        ] {
            assert_eq!(requested_retry_delay(&failure), None);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: nexus-async-completion, Property 10: retry successors inherit
        // every completion callback without changing Standby lifecycle state.
        #[test]
        fn retry_successor_preserves_standby_completion_callbacks(callback_count in 0usize..6) {
            let mut state = open_state("retry-callbacks".to_string(), None);
            state.completion_callbacks = (0..callback_count)
                .map(|index| CompletionCallback {
                    spec: CallbackSpec::Nexus {
                        url: format!("https://callback.example/{index}"),
                        header: BTreeMap::new(),
                    },
                    links: Vec::new(),
                    trigger: CallbackTrigger::WorkflowClosed,
                    registration_time: Some(now()),
                    state: CallbackState::Standby,
                    attempt: 0,
                    last_attempt_failure: None,
                    last_attempt_complete_time: None,
                    next_attempt_at: None,
                })
                .collect();
            let policy = RetryPolicy {
                initial_interval: Duration::seconds(1),
                backoff_coefficient: 2.0,
                maximum_interval: Some(Duration::seconds(10)),
                maximum_attempts: 5,
                non_retryable_error_types: Vec::new(),
            };

            let successor = build_retry_successor_start(
                &state,
                &SuccessorStartedEvent::default(),
                &policy,
                RunId::new(),
                SuccessorTiming { now: state.started_at, backoff: Duration::seconds(1) },
                None,
                None,
            );
            prop_assert_eq!(&successor.completion_callbacks, &state.completion_callbacks);
            prop_assert!(successor
                .completion_callbacks
                .iter()
                .all(|callback| callback.state == CallbackState::Standby));
        }
    }

    #[derive(Clone, Debug)]
    enum VersioningCase {
        Transition,
        OverridePinned,
        OverrideAutoUpgrade,
        BehaviorPinned,
        BehaviorAutoUpgrade,
        Unversioned,
    }

    fn arb_versioning_case() -> impl Strategy<Value = VersioningCase> {
        prop_oneof![
            Just(VersioningCase::Transition),
            Just(VersioningCase::OverridePinned),
            Just(VersioningCase::OverrideAutoUpgrade),
            Just(VersioningCase::BehaviorPinned),
            Just(VersioningCase::BehaviorAutoUpgrade),
            Just(VersioningCase::Unversioned),
        ]
    }

    #[derive(Clone, Copy, Debug)]
    enum ContinueAsNewSourceCase {
        Unversioned,
        Pinned,
        AutoUpgrade,
        PinnedOverride,
        AutoUpgradeOverride,
    }

    fn arb_continue_as_new_source_case() -> impl Strategy<Value = ContinueAsNewSourceCase> {
        prop_oneof![
            Just(ContinueAsNewSourceCase::Unversioned),
            Just(ContinueAsNewSourceCase::Pinned),
            Just(ContinueAsNewSourceCase::AutoUpgrade),
            Just(ContinueAsNewSourceCase::PinnedOverride),
            Just(ContinueAsNewSourceCase::AutoUpgradeOverride),
        ]
    }

    fn arb_continue_as_new_initial_behavior()
    -> impl Strategy<Value = ContinueAsNewVersioningBehavior> {
        prop_oneof![
            Just(ContinueAsNewVersioningBehavior::Unspecified),
            Just(ContinueAsNewVersioningBehavior::AutoUpgrade),
            Just(ContinueAsNewVersioningBehavior::UseRampingVersion),
            (3i32..32).prop_map(ContinueAsNewVersioningBehavior::Unknown),
        ]
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Feature: projection-accumulator, Property 3: new run boundaries
        // Actual successor routing helpers inherit routing only, never another run's accumulation.
        #[test]
        fn projection_accumulator_successor_routing_starts_ready_empty(
            values in prop::collection::vec("[ab]{0,12}", 0..32),
            case in arb_continue_as_new_source_case(),
            initial in arb_continue_as_new_initial_behavior(),
        ) {
            let mut parent = open_state("accumulator-parent".into(), continue_as_new_source_info(case, 3, None, None));
            parent.used_worker_deployment_versions = Some(values.clone());
            let policy = RetryPolicy { initial_interval: Duration::seconds(1), backoff_coefficient: 1.0, maximum_interval: None, maximum_attempts: 3, non_retryable_error_types: Vec::new() };
            let started = SuccessorStartedEvent { versioning_info: parent.versioning_info.clone(), ..Default::default() };
            let timing = SuccessorTiming { now: now(), backoff: Duration::seconds(1) };
            let retry = build_retry_successor_start(&parent, &started, &policy, RunId::new(), timing, None, None);
            let cron = build_cron_successor_start(&parent, "* * * * *", &started, RunId::new(), timing, None, None);
            let mut continued = retry.clone();
            continued.inherited_versioning_info = resolve_continue_as_new_versioning(&parent, &parent.task_queue, initial, true, true);
            let mut child = retry.clone();
            child.parent_run_key = Some(parent.run_key);
            child.parent_workflow_id = Some(parent.workflow_id.clone());
            child.parent_run_id = Some(parent.run_id);
            child.inherited_versioning_info = resolve_child_versioning(&parent, &parent.task_queue, true, true, true);
            for start in [retry, cron, continued, child] {
                let transition = BasicKernel.apply(LoadedRun::Absent, Command::Start(start)).unwrap();
                prop_assert_eq!(transition.next_state.used_worker_deployment_versions, Some(Vec::new()));
            }
            prop_assert_eq!(parent.used_worker_deployment_versions, Some(values));
        }
    }

    fn arb_versioning_behavior() -> impl Strategy<Value = VersioningBehavior> {
        prop_oneof![
            Just(VersioningBehavior::Unspecified),
            Just(VersioningBehavior::Pinned),
            Just(VersioningBehavior::AutoUpgrade),
        ]
    }

    fn arb_version_target_lineage() -> impl Strategy<Value = Option<VersionTarget>> {
        prop_oneof![
            Just(None),
            Just(Some(VersionTarget::Unversioned)),
            Just(Some(VersionTarget::Deployment(version_ref(
                "deployment",
                "lineage"
            )))),
        ]
    }

    fn now() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp")
    }

    fn version_ref(deployment_name: &str, build_id: &str) -> WorkerDeploymentVersionRef {
        WorkerDeploymentVersionRef {
            deployment_name: deployment_name.into(),
            build_id: build_id.into(),
        }
    }

    fn continue_as_new_source_info(
        case: ContinueAsNewSourceCase,
        revision_number: i64,
        last_notified: Option<VersionTarget>,
        declined: Option<VersionTarget>,
    ) -> Option<WorkflowVersioningInfo> {
        let source = version_ref("deployment", "source");
        let override_version = version_ref("deployment", "override");
        let (behavior, versioning_override) = match case {
            ContinueAsNewSourceCase::Unversioned => {
                if last_notified.is_none() && declined.is_none() {
                    return None;
                }
                return Some(WorkflowVersioningInfo {
                    last_notified_target_version: last_notified,
                    declined_target_version_upgrade: declined,
                    ..WorkflowVersioningInfo::default()
                });
            }
            ContinueAsNewSourceCase::Pinned => (VersioningBehavior::Pinned, None),
            ContinueAsNewSourceCase::AutoUpgrade => (VersioningBehavior::AutoUpgrade, None),
            ContinueAsNewSourceCase::PinnedOverride => (
                VersioningBehavior::AutoUpgrade,
                Some(VersioningOverride::Pinned {
                    version: override_version,
                }),
            ),
            ContinueAsNewSourceCase::AutoUpgradeOverride => (
                VersioningBehavior::Pinned,
                Some(VersioningOverride::AutoUpgrade),
            ),
        };
        Some(WorkflowVersioningInfo {
            behavior,
            deployment_version: Some(source),
            versioning_override,
            revision_number,
            last_notified_target_version: last_notified,
            declined_target_version_upgrade: declined,
            ..WorkflowVersioningInfo::default()
        })
    }

    fn reference_continue_as_new_versioning(
        predecessor: &WorkflowState,
        same_task_queue: bool,
        source_member: bool,
        override_member: bool,
        initial_behavior: ContinueAsNewVersioningBehavior,
    ) -> Option<WorkflowVersioningInfo> {
        let source_compatible = same_task_queue || source_member;
        let override_compatible = same_task_queue || override_member;
        let info = predecessor.versioning_info.as_ref();
        let (effective_behavior, effective_version) =
            match info.and_then(|info| info.versioning_override.as_ref()) {
                Some(VersioningOverride::PinnedUnrecognised { .. }) => (
                    VersioningBehavior::Pinned,
                    info.and_then(|info| info.deployment_version.clone()),
                ),
                Some(
                    VersioningOverride::Pinned { version }
                    | VersioningOverride::OneTime { target: version },
                ) => (VersioningBehavior::Pinned, Some(version.clone())),
                Some(VersioningOverride::AutoUpgrade) => (
                    VersioningBehavior::AutoUpgrade,
                    info.and_then(|info| info.deployment_version.clone()),
                ),
                None => (
                    info.map(|info| info.behavior).unwrap_or_default(),
                    info.and_then(|info| info.deployment_version.clone()),
                ),
            };
        let revision_number = info.map(|info| info.revision_number).unwrap_or_default();
        let pinned_override = info
            .and_then(|info| info.versioning_override.as_ref())
            .and_then(|override_| match override_ {
                VersioningOverride::Pinned { version } if override_compatible => {
                    Some(VersioningOverride::Pinned {
                        version: version.clone(),
                    })
                }
                _ => None,
            });
        let inherited_pinned = (effective_behavior == VersioningBehavior::Pinned
            && initial_behavior == ContinueAsNewVersioningBehavior::Unspecified
            && source_compatible)
            .then(|| effective_version.clone())
            .flatten();
        let inherited_auto_upgrade = ((effective_behavior == VersioningBehavior::AutoUpgrade
            || (effective_behavior == VersioningBehavior::Pinned
                && initial_behavior != ContinueAsNewVersioningBehavior::Unspecified))
            && source_compatible
            && revision_number != 0)
            .then_some(effective_version)
            .flatten();
        let declined_target_version_upgrade =
            inherited_pinned.as_ref().and(info).and_then(|info| {
                info.last_notified_target_version
                    .clone()
                    .or_else(|| info.declined_target_version_upgrade.clone())
            });

        if inherited_pinned.is_none()
            && inherited_auto_upgrade.is_none()
            && pinned_override.is_none()
            && declined_target_version_upgrade.is_none()
        {
            return None;
        }

        let mut info = WorkflowVersioningInfo {
            versioning_override: pinned_override,
            declined_target_version_upgrade,
            ..WorkflowVersioningInfo::default()
        };
        if let Some(version) = inherited_pinned {
            info.behavior = VersioningBehavior::Pinned;
            info.deployment_version = Some(version);
            info.revision_number = revision_number;
        } else if let Some(version) = inherited_auto_upgrade {
            info.behavior = VersioningBehavior::AutoUpgrade;
            info.deployment_version = Some(version);
            info.revision_number = revision_number;
            info.continue_as_new_initial_versioning_behavior = initial_behavior;
        }
        Some(info)
    }

    #[test]
    fn continue_as_new_observes_behavior_reported_by_same_completion() {
        let mut loaded = open_state(
            "same-completion-source".into(),
            continue_as_new_source_info(ContinueAsNewSourceCase::AutoUpgrade, 1, None, None),
        );
        loaded.task_queue = TaskQueueName("source-queue".into());
        let reported_version = version_ref("deployment", "source");
        let projected = state_after_wft_completion_versioning(
            &loaded,
            VersioningBehavior::Pinned,
            Some(reported_version.clone()),
            Some("deployment".into()),
        );

        let successor = resolve_continue_as_new_versioning(
            &projected,
            &TaskQueueName("successor-queue".into()),
            ContinueAsNewVersioningBehavior::Unspecified,
            true,
            false,
        )
        .expect("the reported pinned version belongs to the successor queue");

        assert_eq!(successor.behavior, VersioningBehavior::Pinned);
        assert_eq!(successor.deployment_version, Some(reported_version));
        assert_eq!(
            successor.continue_as_new_initial_versioning_behavior,
            ContinueAsNewVersioningBehavior::Unspecified
        );
    }

    proptest! {
        // Feature: v132-worker-deployments, Property 2: override inheritance table
        // Only children can inherit a pending move. No successor inherits an unknown pin.
        #[test]
        fn override_inheritance_table(
            same_queue in any::<bool>(), same_namespace in any::<bool>(), member in any::<bool>(),
            behavior in 2..i32::MAX,
        ) {
            let version = version_ref("d", "b");
            for value in [
                VersioningOverride::Pinned { version: version.clone() },
                VersioningOverride::OneTime { target: version.clone() },
                VersioningOverride::PinnedUnrecognised { version: version.clone(), behavior },
                VersioningOverride::AutoUpgrade,
            ] {
                let mut parent = open_state("parent".into(), None);
                parent.set_versioning_override(Some(value.clone()));
                let queue = if same_queue {
                    parent.task_queue.clone()
                } else {
                    TaskQueueName("other".into())
                };
                let compatible = same_queue || member;
                let pin = matches!(value, VersioningOverride::Pinned { .. });
                let movement = matches!(value, VersioningOverride::OneTime { .. });
                let inherited = |info: Option<WorkflowVersioningInfo>| info.and_then(|i| i.versioning_override);
                let child = resolve_child_versioning(&parent, &queue, same_namespace, member, member);
                prop_assert_eq!(
                    inherited(child),
                    (same_namespace && compatible && (pin || movement)).then(|| value.clone())
                );
                let next = resolve_continue_as_new_versioning(
                    &parent, &queue, ContinueAsNewVersioningBehavior::Unspecified, member, member,
                );
                prop_assert_eq!(inherited(next), (pin && compatible).then(|| value.clone()));
                prop_assert_eq!(inherited(retry_successor_versioning_info(&parent, None)), pin.then_some(value));
            }
        }
    }

    #[test]
    fn child_inherits_auto_upgrade_source_without_use_ramping_instruction() {
        let source = version_ref("deployment", "ramping");
        let mut parent = open_state(
            "child-parent".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(source.clone()),
                revision_number: 7,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::UseRampingVersion,
                ..WorkflowVersioningInfo::default()
            }),
        );
        parent.task_queue = TaskQueueName("shared-queue".into());

        let inherited = resolve_child_versioning(
            &parent,
            &TaskQueueName("shared-queue".into()),
            true,
            true,
            true,
        )
        .expect("same-namespace child inherits the parent's AutoUpgrade source");

        assert_eq!(inherited.behavior, VersioningBehavior::AutoUpgrade);
        assert_eq!(inherited.deployment_version, Some(source));
        assert_eq!(inherited.revision_number, 7);
        assert_eq!(
            inherited.continue_as_new_initial_versioning_behavior,
            ContinueAsNewVersioningBehavior::Unspecified
        );
    }

    #[test]
    fn child_versioning_inheritance_requires_namespace_and_queue_compatibility() {
        let mut parent = open_state(
            "child-compatibility-parent".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(version_ref("deployment", "source")),
                revision_number: 4,
                ..WorkflowVersioningInfo::default()
            }),
        );
        parent.task_queue = TaskQueueName("parent-queue".into());
        let child_queue = TaskQueueName("child-queue".into());

        assert_eq!(
            resolve_child_versioning(&parent, &child_queue, true, false, false),
            None
        );
        assert_eq!(
            resolve_child_versioning(&parent, &child_queue, false, true, true),
            None
        );
        assert!(resolve_child_versioning(&parent, &child_queue, true, true, false).is_some());
    }

    #[test]
    fn child_inherits_compatible_pinned_override() {
        let override_version = version_ref("deployment", "override");
        let mut parent = open_state(
            "child-override-parent".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(version_ref("deployment", "reported")),
                versioning_override: Some(VersioningOverride::Pinned {
                    version: override_version.clone(),
                }),
                revision_number: 9,
                ..WorkflowVersioningInfo::default()
            }),
        );
        parent.task_queue = TaskQueueName("parent-queue".into());

        let inherited = resolve_child_versioning(
            &parent,
            &TaskQueueName("child-queue".into()),
            true,
            true,
            true,
        )
        .expect("compatible pinned override is inherited");

        assert_eq!(inherited.behavior, VersioningBehavior::Pinned);
        assert_eq!(inherited.deployment_version, Some(override_version.clone()));
        assert_eq!(
            inherited.versioning_override,
            Some(VersioningOverride::Pinned {
                version: override_version
            })
        );
    }

    #[test]
    fn inherited_auto_upgrade_first_task_uses_revision_no_bounce_rule() {
        let source = version_ref("deployment", "source");
        let mut successor = open_state(
            "auto-upgrade-successor".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(source.clone()),
                revision_number: 5,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::AutoUpgrade,
                ..WorkflowVersioningInfo::default()
            }),
        );
        successor.previous_started_event_id = 0;
        let mut routing = routing_config(Some(version_key("deployment", "current")), None, 0.0);

        routing.revision_number = 6;
        routing.current_version_revision_number = 6;
        assert_eq!(
            resolve_workflow_task_target_version(&routing, &successor),
            ResolvedWorkflowTaskTarget {
                deployment_version: Some(version_ref("deployment", "current")),
                revision_number: 6,
                pinned: false,
            }
        );

        // A later ramp update advances the aggregate config revision, but the
        // selected Current target still carries its older field revision. The
        // inherited source must not bounce backward merely because an unrelated
        // routing field changed.
        routing.revision_number = 7;
        routing.current_version_revision_number = 4;
        assert_eq!(
            resolve_workflow_task_target_version(&routing, &successor),
            ResolvedWorkflowTaskTarget {
                deployment_version: Some(source),
                revision_number: 5,
                pinned: false,
            }
        );
    }

    #[test]
    fn pinned_dispatch_observes_the_selected_routing_revision() {
        let state = open_state(
            "pin".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::Pinned,
                deployment_version: Some(version_ref("d", "pin")),
                revision_number: 3,
                ..Default::default()
            }),
        );
        let mut queue = workflow_queue(Some("d"), Some("pin"));
        queue.namespace_id = state.namespace_id;
        let offer = DispatchableWorkflowTask {
            run_key: state.run_key,
            logical_seq: LogicalTaskSeq(1),
            queue,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        for (percent, expected, revision) in [(0.0, "current", 7), (100.0, "ramp", 11)] {
            let mut stored = routing_config(
                Some(version_key("d", "current")),
                Some(version_key("d", "ramp")),
                percent,
            );
            stored.current_version_revision_number = 7;
            stored.ramping_version_revision_number = 11;
            let result =
                resolve_start_target(&state, 0, ShardId(0), &offer, false, Some(&stored)).unwrap();
            assert_eq!(
                result.resolved.deployment_version,
                Some(version_ref("d", "pin"))
            );
            assert_eq!(result.resolved.revision_number, 3);
            assert_eq!(result.routing_target, Some(version_ref("d", expected)));
            assert_eq!(result.target_revision_number, revision);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn exact_current_repeat_preserves_the_decline() {
        assert_unchanged_route(None, "operator").await;
    }

    #[tokio::test(start_paused = true)]
    async fn current_modifier_only_preserves_the_decline() {
        assert_unchanged_route(None, "other").await;
    }

    #[tokio::test(start_paused = true)]
    async fn exact_ramping_repeat_preserves_the_decline() {
        assert_unchanged_route(Some("R"), "operator").await;
        assert_unchanged_route(Some(""), "operator").await;
    }

    #[tokio::test(start_paused = true)]
    async fn ramping_modifier_only_preserves_the_decline() {
        assert_unchanged_route(Some("R"), "other").await;
        assert_unchanged_route(Some(""), "").await;
    }

    async fn assert_unchanged_route(ramp: Option<&str>, identity: &str) {
        let store = Arc::new(InMemoryStore::default());
        let registry = DeploymentRegistry::with_clock(
            store.clone(),
            WorkerRegistry::default(),
            Arc::new(crate::test_clock::TestClock::new()),
        );
        let mut state = open_state("wf".into(), None);
        let namespace_id = state.namespace_id;
        let deployment_name = DeploymentName("d".into());
        let key = DeploymentKey {
            namespace_id,
            deployment_name: deployment_name.clone(),
        };
        for build in ["W", "C", "R"] {
            registry
                .register_polled_deployment(RegisterPolledDeployment {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    build_id: StorageBuildId(build.into()),
                    task_queue: state.task_queue.0.clone(),
                    task_queue_type: DeploymentTaskQueueType::Workflow,
                    identity: "worker".into(),
                })
                .await
                .unwrap();
        }
        let current = SetCurrent {
            namespace_id,
            deployment_name: deployment_name.clone(),
            build_id: Some(StorageBuildId("C".into())),
            identity: "operator".into(),
            conflict_token: Some(
                registry
                    .describe_deployment(key.clone())
                    .await
                    .unwrap()
                    .conflict_token,
            ),
            allow_no_pollers: false,
            ignore_missing_task_queues: false,
        };
        let first = registry.set_current_version(current.clone()).await.unwrap();
        let ramping = SetRamping {
            namespace_id,
            deployment_name,
            build_id: ramp
                .filter(|id| !id.is_empty())
                .map(|id| StorageBuildId(id.into())),
            ramping_percentage: 100.0,
            identity: "operator".into(),
            conflict_token: Some(first.conflict_token),
            allow_no_pollers: false,
            ignore_missing_task_queues: false,
        };
        if ramp.is_some() {
            registry.set_ramping_version(ramping.clone()).await.unwrap();
        }
        let before = store.load_deployment(&key).await.unwrap().unwrap();
        let (target, revision) =
            routing_config_target_with_revision(&before.routing_config, &state.workflow_id);
        assert_eq!(revision, if ramp.is_some() { 2 } else { 1 });
        state.versioning_info = Some(WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(version_ref("d", "W")),
            declined_target_version_upgrade: Some(VersionTarget::from_deployment(target.clone())),
            declined_revision: revision,
            ..Default::default()
        });

        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let token = Some(before.conflict_token);
        let result = if ramp.is_some() {
            let result = registry
                .set_ramping_version(SetRamping {
                    identity: identity.into(),
                    conflict_token: token,
                    ..ramping.clone()
                })
                .await
                .unwrap();
            assert_eq!(result.previous_ramping_version, ramping.build_id);
            assert_eq!(result.previous_ramping_percentage, 100.0);
            result.conflict_token
        } else {
            let result = registry
                .set_current_version(SetCurrent {
                    identity: identity.into(),
                    conflict_token: token,
                    ..current.clone()
                })
                .await
                .unwrap();
            assert_eq!(result.previous_current_version, current.build_id);
            result.conflict_token
        };
        let config = registry
            .workflow_task_routing_config(namespace_id, &state.task_queue.0)
            .await
            .unwrap();
        let (answer, observed) = routing_config_target_with_revision(&config, &state.workflow_id);
        assert_eq!(answer, target);
        assert!(!state.apply_target_version_observation(true, answer, observed));
        assert_eq!(observed, revision);
        let mut expected = before;
        if identity == "operator" {
            assert_eq!(result, expected.conflict_token);
            let retry = if ramp.is_some() {
                registry
                    .set_ramping_version(ramping)
                    .await
                    .unwrap()
                    .conflict_token
            } else {
                registry
                    .set_current_version(current)
                    .await
                    .unwrap()
                    .conflict_token
            };
            assert_eq!(retry, result);
        } else {
            assert_ne!(result, expected.conflict_token);
            expected.last_modifier_identity = identity.into();
            expected.conflict_token = result;
        }
        assert_eq!(
            store.load_deployment(&key).await.unwrap().unwrap(),
            expected
        );
    }

    async fn pinned_workflow_at_revision_five() -> (
        Arc<InMemoryStore>,
        DeploymentRegistry,
        WorkflowState,
        QueueKey,
    ) {
        let store = Arc::new(InMemoryStore::default());
        let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
        let mut state = open_state(
            "wf-1".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::Pinned,
                deployment_version: Some(version_ref("d", "W")),
                ..Default::default()
            }),
        );
        let namespace_id = state.namespace_id;
        let deployment_name = DeploymentName("d".into());
        state.task_queue = TaskQueueName("P".into());
        for (build, queue) in [
            ("W", "P"),
            ("C", "P"),
            ("R", "P"),
            ("C", "current-only"),
            ("R", "ramp-only"),
        ] {
            registry
                .register_polled_deployment(RegisterPolledDeployment {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    build_id: StorageBuildId(build.into()),
                    task_queue: queue.into(),
                    task_queue_type: DeploymentTaskQueueType::Workflow,
                    identity: "worker".into(),
                })
                .await
                .unwrap();
        }
        for build in ["C", "W", "C", "W", "C"] {
            registry
                .set_current_version(SetCurrent {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    build_id: Some(StorageBuildId(build.into())),
                    identity: "operator".into(),
                    conflict_token: None,
                    allow_no_pollers: false,
                    ignore_missing_task_queues: true,
                })
                .await
                .unwrap();
        }
        let mut queue = workflow_queue(Some("d"), Some("W"));
        queue.namespace_id = namespace_id;
        queue.task_queue = state.task_queue.clone();
        (store, registry, state, queue)
    }

    async fn decline_current(
        registry: &DeploymentRegistry,
        mut state: WorkflowState,
        queue: &QueueKey,
        expected_revision: i64,
    ) -> WorkflowState {
        let before = registry
            .workflow_task_routing_config(state.namespace_id, &queue.task_queue.0)
            .await
            .unwrap();
        let (target, revision) = routing_config_target_with_revision(&before, &state.workflow_id);
        assert_eq!(target, Some(version_ref("d", "C")));
        assert_eq!(revision, expected_revision);
        assert!(state.apply_target_version_observation(true, target, revision));
        let mut start = crate::runtime::tests::sample_start_request(None, None);
        start.namespace_id = state.namespace_id;
        start.workflow_id = state.workflow_id.clone();
        start.task_queue = state.task_queue.clone();
        start.continued_execution_run_id = Some(state.run_id);
        start.inherited_versioning_info = resolve_continue_as_new_versioning(
            &state,
            &state.task_queue,
            ContinueAsNewVersioningBehavior::Unspecified,
            false,
            false,
        );
        let state = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap()
            .next_state;
        assert_eq!(
            state.versioning_info.as_ref().unwrap().declined_revision,
            expected_revision
        );
        state
    }

    #[tokio::test]
    async fn unsetting_an_unversioned_ramp_renotifies_a_pin_that_declined_current() {
        let (_, registry, state, queue) = pinned_workflow_at_revision_five().await;
        let mut ramp = SetRamping {
            namespace_id: state.namespace_id,
            deployment_name: DeploymentName("d".into()),
            build_id: None,
            ramping_percentage: 10.0,
            identity: "operator".into(),
            conflict_token: None,
            allow_no_pollers: false,
            ignore_missing_task_queues: false,
        };
        registry.set_ramping_version(ramp.clone()).await.unwrap();
        let state = decline_current(&registry, state, &queue, 6).await;
        ramp.ramping_percentage = 0.0;
        registry.set_ramping_version(ramp).await.unwrap();
        assert_current_notification(&registry, state, &queue, 7).await;
    }

    #[tokio::test]
    async fn moving_an_unversioned_ramp_keeps_the_split_and_decline_on_a_skipped_queue() {
        let (_, registry, mut state, mut queue) = pinned_workflow_at_revision_five().await;
        state.task_queue = TaskQueueName("current-only".into());
        queue.task_queue = state.task_queue.clone();
        let namespace_id = state.namespace_id;
        let deployment_name = DeploymentName("d".into());
        registry
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id,
                deployment_name: deployment_name.clone(),
                build_id: StorageBuildId("W".into()),
                task_queue: state.task_queue.0.clone(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
                identity: "worker".into(),
            })
            .await
            .unwrap();
        let mut ramp = SetRamping {
            namespace_id,
            deployment_name,
            build_id: None,
            ramping_percentage: 10.0,
            identity: "operator".into(),
            conflict_token: None,
            allow_no_pollers: false,
            ignore_missing_task_queues: true,
        };
        registry.set_ramping_version(ramp.clone()).await.unwrap();
        let mut state = decline_current(&registry, state, &queue, 6).await;
        ramp.build_id = Some(StorageBuildId("R".into()));
        ramp.ramping_percentage = 100.0;
        registry.set_ramping_version(ramp).await.unwrap();

        let config = registry
            .workflow_task_routing_config(namespace_id, "current-only")
            .await
            .unwrap();
        let view = registry
            .task_queue_versioning(
                namespace_id,
                "current-only",
                DeploymentTaskQueueType::Workflow,
            )
            .await
            .unwrap()
            .unwrap();
        assert!(view.ramping_to_unversioned);
        assert_eq!(view.ramping_percentage, 10.0);
        let new_run = open_state("wf-3".into(), None);
        let selected = resolve_workflow_task_target_version(&config, &new_run);
        assert_eq!(
            (selected.deployment_version, selected.revision_number),
            (None, 6)
        );
        let start = registry
            .workflow_task_routing_config(state.namespace_id, &queue.task_queue.0)
            .await
            .unwrap();
        assert_eq!(start, config);
        let (target, revision) = routing_config_target_with_revision(&start, &state.workflow_id);
        assert_eq!(target, Some(version_ref("d", "C")));
        assert_eq!(revision, 6);
        assert!(!state.apply_target_version_observation(true, target, revision));
        let shared = registry
            .workflow_task_routing_config(namespace_id, "P")
            .await
            .unwrap();
        assert_eq!(
            routing_config_target_with_revision(&shared, &state.workflow_id),
            (Some(version_ref("d", "R")), 7)
        );
    }

    #[tokio::test]
    async fn forced_unversioned_ramp_splits_successors_and_carries_the_notification_target() {
        let (_, registry, mut parent, mut queue) = pinned_workflow_at_revision_five().await;
        let namespace_id = parent.namespace_id;
        queue.task_queue = TaskQueueName("current-only".into());
        parent.task_queue = queue.task_queue.clone();
        let mut ramp = SetRamping {
            namespace_id,
            deployment_name: DeploymentName("d".into()),
            build_id: None,
            ramping_percentage: 10.0,
            identity: "operator".into(),
            conflict_token: None,
            allow_no_pollers: false,
            ignore_missing_task_queues: true,
        };
        registry.set_ramping_version(ramp.clone()).await.unwrap();
        ramp.build_id = Some(StorageBuildId("R".into()));
        ramp.ramping_percentage = 0.0;
        registry.set_ramping_version(ramp).await.unwrap();
        for (name, id, expected, revision) in [
            ("current-only", "wf-1", Some(version_ref("d", "C")), 6),
            ("current-only", "wf-3", None, 6),
            ("P", "wf-1", Some(version_ref("d", "R")), 7),
        ] {
            parent.task_queue = TaskQueueName(name.into());
            parent.workflow_id = WorkflowId(id.into());
            parent.versioning_info.as_mut().unwrap().revision_number = 5;
            let inherited = resolve_continue_as_new_versioning(
                &parent,
                &parent.task_queue,
                ContinueAsNewVersioningBehavior::UseRampingVersion,
                false,
                false,
            )
            .unwrap();
            let mut successor = open_state(id.into(), Some(inherited));
            successor.namespace_id = namespace_id;
            successor.task_queue = parent.task_queue.clone();
            successor.previous_started_event_id = 0;
            queue.task_queue = parent.task_queue.clone();
            let offer = DispatchableWorkflowTask {
                run_key: successor.run_key,
                logical_seq: LogicalTaskSeq(1),
                queue: queue.clone(),
                sticky_preferred: None,
                normal_queue: None,
                sticky_deadline: None,
                priority: None,
                order: None,
            };
            let stored = registry
                .workflow_task_routing_config(successor.namespace_id, &successor.task_queue.0)
                .await
                .unwrap();
            let result =
                resolve_start_target(&successor, 0, ShardId(0), &offer, false, Some(&stored))
                    .unwrap();
            assert_eq!(result.resolved.deployment_version, expected);
            assert_eq!(result.resolved.revision_number, revision);
            assert_eq!(result.routing_target, expected);
            assert_eq!(result.target_revision_number, revision);
            assert!(!successor.apply_target_version_observation(
                true,
                result.routing_target,
                revision
            ));
            if name == "current-only" {
                let mut pin = parent.clone();
                assert!(pin.apply_target_version_observation(true, expected.clone(), revision));
                let info = pin.versioning_info.unwrap();
                assert_eq!(
                    info.last_notified_target_version,
                    Some(VersionTarget::from_deployment(expected))
                );
                assert_eq!(info.last_notified_revision, revision);
            }
        }
    }

    #[tokio::test]
    async fn ramp_advances_the_declined_current_revision_on_shared_queues() {
        let (store, registry, state, queue) = pinned_workflow_at_revision_five().await;
        let state = decline_current(&registry, state, &queue, 5).await;
        let namespace_id = state.namespace_id;
        let deployment_name = DeploymentName("d".into());
        registry
            .set_ramping_version(SetRamping {
                namespace_id,
                deployment_name: deployment_name.clone(),
                build_id: Some(StorageBuildId("R".into())),
                ramping_percentage: 10.0,
                identity: "operator".into(),
                conflict_token: None,
                allow_no_pollers: false,
                ignore_missing_task_queues: true,
            })
            .await
            .unwrap();

        let key = DeploymentKey {
            namespace_id,
            deployment_name,
        };
        let described = registry.describe_deployment(key.clone()).await.unwrap();
        assert_eq!(described.routing_config.revision_number, 6);
        let ramp_id = WorkflowId("wf-3".into());
        let current = Some(version_ref("d", "C"));
        let ramp = Some(version_ref("d", "R"));
        let mut synchronous = store.load_deployment(&key).await.unwrap().unwrap();
        synchronous.queue_routing.clear();
        synchronous.routing_config.revision_number = 0;
        synchronous.routing_config.current_version_revision_number = 0;
        synchronous.routing_config.ramping_version_revision_number = 0;
        for (name, expected_current, expected_ramp) in [
            ("P", (current.clone(), 6), (ramp.clone(), 6)),
            ("current-only", (current.clone(), 5), (current.clone(), 5)),
            ("ramp-only", (None, 0), (ramp, 6)),
        ] {
            let config = registry
                .workflow_task_routing_config(namespace_id, name)
                .await
                .unwrap();
            let legacy = crate::deployment_registry::queue_routing(
                std::slice::from_ref(&synchronous),
                &VersionTaskQueue {
                    name: name.to_owned(),
                    task_queue_type: DeploymentTaskQueueType::Workflow,
                },
            )
            .unwrap();
            for (id, expected) in [
                (&state.workflow_id, expected_current),
                (&ramp_id, expected_ramp),
            ] {
                assert_eq!(
                    routing_config_target_with_revision(&config, id),
                    expected,
                    "{name}"
                );
                assert_eq!(
                    routing_config_target_with_revision(&legacy, id),
                    (expected.0, 0),
                    "{name}"
                );
            }
        }
        assert_current_notification(&registry, state, &queue, 6).await;
    }

    async fn assert_current_notification(
        registry: &DeploymentRegistry,
        state: WorkflowState,
        queue: &QueueKey,
        expected_revision: i64,
    ) {
        let after = registry
            .workflow_task_routing_config(state.namespace_id, &queue.task_queue.0)
            .await
            .unwrap();
        let (target, revision) = routing_config_target_with_revision(&after, &state.workflow_id);
        assert_eq!(target, Some(version_ref("d", "C")));
        assert_eq!(revision, expected_revision);
        let request = StartWorkflowTaskRequest {
            worker_version: None,
            logical_seq: state.pending_workflow_task.as_ref().unwrap().logical_seq,
            worker_identity: WorkerIdentity("worker".into()),
            request_id: "start".into(),
            history_size_bytes: 0,
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            deployment_transition: None,
            deployment_transition_revision_number: None,
            target_version_changed_enabled: true,
            target_revision_number: revision,
            target_deployment_version: target,
            polled_task_queue: state.task_queue.clone(),
            now: state.started_at,
        };
        let task = BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskStarted(request),
            )
            .unwrap();
        assert!(task.history_events.iter().any(|event| matches!(
            event.kind,
            HistoryEventKind::WorkflowTaskStarted {
                target_worker_deployment_version_changed: true,
                target_revision_number,
                ..
            } if target_revision_number == expected_revision
        )));
        let info = task.next_state.versioning_info.unwrap();
        assert_eq!(info.last_notified_revision, expected_revision);
        assert_eq!(info.declined_target_version_upgrade, None);
    }

    #[test]
    fn legacy_assignment_uses_zero_unless_a_modern_directive_takes_precedence() {
        let mut state = open_state("legacy".into(), None);
        state.build_id = Some(RuntimeBuildId("old".into()));
        let mut queue = workflow_queue(None, Some("redirected"));
        queue.namespace_id = state.namespace_id;
        let offer = DispatchableWorkflowTask {
            run_key: state.run_key,
            logical_seq: LogicalTaskSeq(1),
            queue,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        let routing = routing_config(Some(version_key("d", "current")), None, 0.0);
        let resolve = |state: &WorkflowState| {
            resolve_start_target(state, 0, ShardId(0), &offer, false, Some(&routing)).unwrap()
        };
        let legacy = resolve(&state);
        assert_eq!(legacy.routing_target, Some(version_ref("", "redirected")));
        assert_eq!(legacy.target_revision_number, 0);
        state.apply_wft_versioning(
            VersioningBehavior::Pinned,
            Some(version_ref("d", "pin")),
            Some("d".into()),
        );
        let pinned = resolve(&state);
        assert_eq!(pinned.routing_target, Some(version_ref("d", "current")));
        assert_eq!(pinned.target_revision_number, 100);
    }

    #[test]
    fn a_missing_or_legacy_target_revision_never_borrows_another_targets_revision() {
        let id = WorkflowId("zero".into());
        let mut config = routing_config(None, Some(version_key("d", "ramp")), 0.0);
        config.current_version_revision_number = 0;
        assert_eq!(routing_config_target_with_revision(&config, &id), (None, 0));
        config.current_version = Some(version_key("d", "current"));
        assert_eq!(
            routing_config_target_with_revision(&config, &id),
            (Some(version_ref("d", "current")), 0)
        );
        config.ramping_version_percentage = 100.0;
        config.ramping_version_revision_number = 0;
        assert_eq!(
            routing_config_target_with_revision(&config, &id),
            (Some(version_ref("d", "ramp")), 0)
        );
    }

    #[test]
    fn retry_and_cron_publish_the_started_decline_but_only_an_inherited_pin_retains_it() {
        let original = WorkflowVersioningInfo {
            behavior: VersioningBehavior::Pinned,
            deployment_version: Some(version_ref("d", "pin")),
            declined_target_version_upgrade: Some(VersionTarget::Unversioned),
            declined_revision: 7,
            ..Default::default()
        };
        let started = SuccessorStartedEvent {
            versioning_info: Some(original.clone()),
            ..Default::default()
        };
        let mut parent = open_state("chain".into(), Some(original));
        let policy = RetryPolicy {
            initial_interval: Duration::seconds(1),
            backoff_coefficient: 1.0,
            maximum_interval: None,
            maximum_attempts: 3,
            non_retryable_error_types: Vec::new(),
        };
        let timing = SuccessorTiming {
            now: now(),
            backoff: Duration::seconds(1),
        };
        let retry = |state: &WorkflowState| {
            build_retry_successor_start(state, &started, &policy, RunId::new(), timing, None, None)
        };
        let pinned = retry(&parent);
        let cron = build_cron_successor_start(
            &parent,
            "* * * * *",
            &started,
            RunId::new(),
            timing,
            None,
            None,
        );
        parent.apply_wft_versioning(
            VersioningBehavior::AutoUpgrade,
            Some(version_ref("d", "pin")),
            Some("d".into()),
        );
        for (start, inherits) in [(pinned, true), (retry(&parent), false), (cron, false)] {
            let ctx = tokeira_kernel::ReplayContext {
                run_key: start.run_key,
                namespace_id: start.namespace_id,
                workflow_id: start.workflow_id.clone(),
                run_id: start.run_id,
                deployment: None,
                build_id: None,
                parent_run_key: None,
                parent_workflow_id: None,
                first_run_started_at: start.first_run_started_at,
            };
            let transition = BasicKernel
                .apply(LoadedRun::Absent, Command::Start(start))
                .unwrap();
            let HistoryEventKind::WorkflowExecutionStartedV2 {
                versioning_info: Some(event),
                ..
            } = &transition.history_events[0].kind
            else {
                panic!("missing started decline")
            };
            assert_eq!(
                event.declined_target_version_upgrade,
                Some(VersionTarget::Unversioned)
            );
            assert_eq!(event.declined_revision, 7);
            let replay = BasicKernel
                .replay_history_prefix(ctx, &transition.history_events)
                .unwrap();
            let mut live = transition.next_state;
            assert_eq!(replay.versioning_info, live.versioning_info);
            let info = live.versioning_info.clone().unwrap_or_default();
            assert_eq!(
                info.declined_target_version_upgrade,
                inherits.then_some(VersionTarget::Unversioned)
            );
            assert_eq!(info.declined_revision, if inherits { 7 } else { 0 });
            live.apply_wft_versioning(
                VersioningBehavior::Pinned,
                Some(version_ref("d", "pin")),
                Some("d".into()),
            );
            assert_eq!(
                live.apply_target_version_observation(true, None, 7),
                !inherits
            );
        }
    }

    #[test]
    fn pinned_successors_carry_the_observed_revision_through_decline_and_retry() {
        let mut state = open_state(
            "pinned".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::Pinned,
                deployment_version: Some(version_ref("d", "pin")),
                revision_number: 100,
                declined_target_version_upgrade: Some(VersionTarget::Deployment(version_ref(
                    "d", "b",
                ))),
                declined_revision: 5,
                last_notified_target_version: Some(VersionTarget::Unversioned),
                last_notified_revision: 8,
                ..Default::default()
            }),
        );
        let successor = |state: &WorkflowState| {
            resolve_continue_as_new_versioning(
                state,
                &state.task_queue,
                ContinueAsNewVersioningBehavior::Unspecified,
                false,
                false,
            )
            .unwrap()
        };
        let first = successor(&state);
        assert_eq!(
            first.declined_target_version_upgrade,
            Some(VersionTarget::Unversioned)
        );
        assert_eq!(first.declined_revision, 8);
        assert_eq!(first.last_notified_revision, 0);
        state.versioning_info = Some(first.clone());
        assert!(!state.apply_target_version_observation(true, Some(version_ref("d", "c")), 8));
        assert_eq!(successor(&state), first);
        assert!(state.apply_target_version_observation(true, None, 9));
        assert_eq!(successor(&state).declined_revision, 9);
        assert_eq!(
            retry_successor_versioning_info(&state, Some(&first))
                .unwrap()
                .declined_revision,
            8
        );
        let auto = resolve_continue_as_new_versioning(
            &state,
            &state.task_queue,
            ContinueAsNewVersioningBehavior::AutoUpgrade,
            false,
            false,
        )
        .unwrap();
        assert_eq!(auto.declined_target_version_upgrade, None);
        assert_eq!(auto.declined_revision, 0);
    }

    fn version_key(deployment_name: &str, build_id: &str) -> WorkerDeploymentVersionKey {
        WorkerDeploymentVersionKey {
            deployment_name: DeploymentName(deployment_name.into()),
            build_id: StorageBuildId(build_id.into()),
        }
    }

    fn routing_config(
        current: Option<WorkerDeploymentVersionKey>,
        ramping: Option<WorkerDeploymentVersionKey>,
        ramping_percentage: f32,
    ) -> StoredRoutingConfig {
        StoredRoutingConfig {
            current_version: current,
            ramping_version: ramping,
            ramping_version_percentage: ramping_percentage,
            ramping_to_unversioned: false,
            current_version_changed_time: None,
            ramping_version_changed_time: None,
            ramping_version_percentage_changed_time: None,
            revision_number: 100,
            current_version_revision_number: 100,
            ramping_version_revision_number: 100,
        }
    }

    /// Whether the run's owner refuses the task that another queue home offers
    /// from `queue`. An error of any other kind doesn't count as a refusal.
    pub(crate) fn owner_refuses_offer(
        state: &WorkflowState,
        queue: QueueKey,
        routing: &StoredRoutingConfig,
    ) -> bool {
        let offer = DispatchableWorkflowTask {
            run_key: state.run_key,
            logical_seq: LogicalTaskSeq(1),
            queue,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        resolve_start_target(state, 0, ShardId(0), &offer, true, Some(routing))
            .is_err_and(|error| error.is::<crate::WorkflowOfferRejected>())
    }

    pub(crate) fn open_state(
        workflow_id: String,
        info: Option<WorkflowVersioningInfo>,
    ) -> WorkflowState {
        WorkflowState {
            activity_start_receipts: std::collections::BTreeMap::new(),
            inherited_build_id: None,
            used_worker_deployment_versions: Some(Vec::new()),
            completed_update_count: 0,
            signal_count: 0,
            outbound: Some(Default::default()),
            run_key: RunKey::new(),
            namespace_id: NamespaceId::new(),
            workflow_id: WorkflowId(workflow_id),
            run_id: RunId::new(),
            workflow_type: WorkflowType("workflow-type".into()),
            task_queue: TaskQueueName("workflow-task-queue".into()),
            deployment: None,
            build_id: None,
            versioning_info: info,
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
            history_admitted_updates: Default::default(),
            held_update_callbacks: Default::default(),
            completed_updates: Default::default(),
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

    fn info_for_case(case: &VersioningCase) -> Option<WorkflowVersioningInfo> {
        let behavior_version = version_ref("deployment", "behavior");
        let override_version = version_ref("deployment", "override");
        let transition_version = version_ref("deployment", "transition");
        match case {
            VersioningCase::Transition => Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(behavior_version),
                versioning_override: Some(VersioningOverride::Pinned {
                    version: override_version,
                }),
                version_transition: Some(VersionTarget::Deployment(transition_version)),
                revision_number: 7,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::Unspecified,
                ..WorkflowVersioningInfo::default()
            }),
            VersioningCase::OverridePinned => Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(behavior_version),
                versioning_override: Some(VersioningOverride::Pinned {
                    version: override_version,
                }),
                version_transition: None,
                revision_number: 8,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::Unspecified,
                ..WorkflowVersioningInfo::default()
            }),
            VersioningCase::OverrideAutoUpgrade => Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::Pinned,
                deployment_version: Some(behavior_version),
                versioning_override: Some(VersioningOverride::AutoUpgrade),
                version_transition: None,
                revision_number: 9,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::Unspecified,
                ..WorkflowVersioningInfo::default()
            }),
            VersioningCase::BehaviorPinned => Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::Pinned,
                deployment_version: Some(behavior_version),
                versioning_override: None,
                version_transition: None,
                revision_number: 10,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::Unspecified,
                ..WorkflowVersioningInfo::default()
            }),
            VersioningCase::BehaviorAutoUpgrade => Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(behavior_version),
                versioning_override: None,
                version_transition: None,
                revision_number: 11,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::Unspecified,
                ..WorkflowVersioningInfo::default()
            }),
            VersioningCase::Unversioned => None,
        }
    }

    fn workflow_queue(deployment_name: Option<&str>, build_id: Option<&str>) -> QueueKey {
        QueueKey {
            namespace_id: NamespaceId::new(),
            task_queue: TaskQueueName("workflow-task-queue".into()),
            task_kind: TaskKind::Workflow,
            deployment: deployment_name.map(|name| DeploymentId(name.to_string())),
            build_id: build_id.map(|id| RuntimeBuildId(id.to_string())),
        }
    }

    fn expected_for_case(
        case: &VersioningCase,
        routing_config: &StoredRoutingConfig,
        workflow_id: &WorkflowId,
    ) -> ResolvedWorkflowTaskTarget {
        match case {
            VersioningCase::OverridePinned => ResolvedWorkflowTaskTarget {
                deployment_version: Some(version_ref("deployment", "override")),
                revision_number: 8,
                pinned: true,
            },
            VersioningCase::BehaviorPinned => ResolvedWorkflowTaskTarget {
                deployment_version: Some(version_ref("deployment", "behavior")),
                revision_number: 10,
                pinned: true,
            },
            VersioningCase::Transition
            | VersioningCase::OverrideAutoUpgrade
            | VersioningCase::BehaviorAutoUpgrade
            | VersioningCase::Unversioned => {
                let (deployment_version, revision_number) =
                    routing_config_target_with_revision(routing_config, workflow_id);
                ResolvedWorkflowTaskTarget {
                    deployment_version,
                    revision_number,
                    pinned: false,
                }
            }
        }
    }

    #[test]
    fn transition_for_polled_workflow_task_starts_when_poller_differs_from_effective() {
        let routing = routing_config(Some(version_key("deployment", "current")), None, 0.0);
        let state = open_state("workflow".into(), None);
        let target = resolve_workflow_task_target_version(&routing, &state);

        // Routing may have changed since dispatch. History compares the
        // actual poller with the effective deployment even for a stale offer
        // (service/history/api/recordworkflowtaskstarted/api.go:180-195 @ v1.32.0).
        assert_eq!(
            transition_for_polled_workflow_task(
                &state,
                &target,
                &workflow_queue(Some("deployment"), Some("current")),
                false,
            ),
            Some(VersionTarget::Deployment(version_ref(
                "deployment",
                "current"
            )))
        );
        assert_eq!(
            transition_for_polled_workflow_task(
                &state,
                &target,
                &workflow_queue(Some("deployment"), Some("stale")),
                false,
            ),
            Some(VersionTarget::Deployment(version_ref(
                "deployment",
                "stale"
            )))
        );
        assert_eq!(
            transition_for_polled_workflow_task(
                &state,
                &target,
                &workflow_queue(None, None),
                false,
            ),
            None
        );
        assert_eq!(
            transition_for_polled_workflow_task(
                &state,
                &target,
                &workflow_queue(Some("deployment"), Some("current")),
                true,
            ),
            None,
            "a speculative start must not persist its computed transition"
        );

        let already_effective = open_state(
            "workflow".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::AutoUpgrade,
                deployment_version: Some(version_ref("deployment", "current")),
                versioning_override: None,
                version_transition: None,
                revision_number: 100,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::Unspecified,
                ..WorkflowVersioningInfo::default()
            }),
        );
        let target = resolve_workflow_task_target_version(&routing, &already_effective);
        assert_eq!(
            transition_for_polled_workflow_task(
                &already_effective,
                &target,
                &workflow_queue(None, None),
                false
            ),
            Some(VersionTarget::Unversioned)
        );
        // Poller already equals the run's effective deployment: no transition.
        assert_eq!(
            transition_for_polled_workflow_task(
                &already_effective,
                &target,
                &workflow_queue(Some("deployment"), Some("current")),
                false,
            ),
            None
        );

        let pinned = open_state(
            "workflow".into(),
            Some(WorkflowVersioningInfo {
                behavior: VersioningBehavior::Pinned,
                deployment_version: Some(version_ref("deployment", "current")),
                versioning_override: None,
                version_transition: None,
                revision_number: 100,
                continue_as_new_initial_versioning_behavior:
                    ContinueAsNewVersioningBehavior::Unspecified,
                ..WorkflowVersioningInfo::default()
            }),
        );
        let target = resolve_workflow_task_target_version(&routing, &pinned);
        // Pinned runs never transition, even when a differing poller arrives.
        assert_eq!(
            transition_for_polled_workflow_task(
                &pinned,
                &target,
                &workflow_queue(None, None),
                false,
            ),
            None
        );
    }

    #[test]
    fn a_new_queue_target_can_replace_a_pending_unversioned_transition_or_the_reverse() {
        let mut state = open_state(
            "workflow".into(),
            info_for_case(&VersioningCase::Transition),
        );
        let current = version_ref("deployment", "current");
        let mut routing = routing_config(Some(version_key("deployment", "current")), None, 0.0);
        routing.current_version_revision_number = 6;
        assert_eq!(
            resolve_workflow_task_target_version(&routing, &state).deployment_version,
            Some(version_ref("deployment", "transition"))
        );
        for (config, queue, expected) in [
            (
                StoredRoutingConfig::default(),
                workflow_queue(None, None),
                VersionTarget::Unversioned,
            ),
            (
                routing,
                workflow_queue(Some("deployment"), Some("current")),
                VersionTarget::Deployment(current),
            ),
        ] {
            let resolved = resolve_workflow_task_target_version(&config, &state);
            assert_eq!(resolved.deployment_version.as_ref(), expected.deployment());
            let target =
                transition_for_polled_workflow_task(&state, &resolved, &queue, false).unwrap();
            assert_eq!(target, expected);
            state
                .start_version_transition(target, resolved.revision_number)
                .unwrap();
            assert_eq!(state.effective_deployment(), expected.deployment());
            assert!(
                transition_for_polled_workflow_task(&state, &resolved, &queue, false).is_none()
            );
        }
    }

    #[tokio::test]
    async fn named_transition_redispatch_and_forwarded_start_follow_the_new_current_build() {
        let (_, registry, registered, _) = pinned_workflow_at_revision_five().await;
        let mut start = crate::runtime::tests::sample_start_request(None, None);
        start.namespace_id = registered.namespace_id;
        start.task_queue = registered.task_queue;
        let state = BasicKernel
            .apply(LoadedRun::Absent, Command::Start(start))
            .unwrap()
            .next_state;
        let before = registry
            .workflow_task_routing_config(state.namespace_id, &state.task_queue.0)
            .await
            .unwrap();
        let target = resolve_workflow_task_target_version(&before, &state);
        assert_eq!(target.deployment_version, Some(version_ref("d", "C")));
        let command =
            Command::StartDeploymentTransition(tokeira_kernel::StartDeploymentTransitionRequest {
                target: VersionTarget::from_deployment(target.deployment_version),
                revision_number: target.revision_number,
                now: state.started_at,
            });
        let transition = BasicKernel
            .apply(LoadedRun::Existing(state), command)
            .unwrap();
        let state = transition.next_state;
        let [
            tokeira_kernel::DispatchOp::EnqueueWorkflowTask {
                queue, logical_seq, ..
            },
        ] = transition.dispatch_ops.as_slice()
        else {
            panic!("expected one replacement workflow task");
        };
        registry
            .set_current_version(SetCurrent {
                namespace_id: state.namespace_id,
                deployment_name: DeploymentName("d".into()),
                build_id: Some(StorageBuildId("R".into())),
                identity: "operator".into(),
                conflict_token: None,
                allow_no_pollers: false,
                ignore_missing_task_queues: true,
            })
            .await
            .unwrap();
        let queue =
            crate::workflow_delivery::fallback_target(Some(&registry), &state, queue.clone())
                .await
                .unwrap();
        assert_eq!(
            poller_deployment_version(&queue),
            Some(version_ref("d", "R"))
        );
        let offer = DispatchableWorkflowTask {
            run_key: state.run_key,
            logical_seq: *logical_seq,
            queue,
            sticky_preferred: None,
            normal_queue: None,
            sticky_deadline: None,
            priority: None,
            order: None,
        };
        let after = registry
            .workflow_task_routing_config(state.namespace_id, &state.task_queue.0)
            .await
            .unwrap();
        let accepted =
            resolve_start_target(&state, 0, ShardId(0), &offer, true, Some(&after)).unwrap();
        assert_eq!(
            accepted.resolved.deployment_version,
            Some(version_ref("d", "R"))
        );
        assert_eq!(
            accepted.deployment_transition,
            Some(VersionTarget::Deployment(version_ref("d", "R")))
        );
        assert_eq!(accepted.resolved.revision_number, 6);
        assert_eq!(state.effective_deployment(), Some(&version_ref("d", "C")));
    }

    #[test]
    fn partial_ramp_from_unversioned_can_select_the_ramping_version() {
        let routing = routing_config(None, Some(version_key("deployment", "ramping")), 25.0);
        // go-farm v0.0.0-20240924180020-3414d57e47da fingerprints "a" as
        // 0x3c973d4d, whose threshold is <25 under calcRampThreshold
        // (`common/worker_versioning/worker_versioning.go @ v1.32.0`).
        let state = open_state("a".into(), None);

        // A nil Current target is the unversioned side of a ramp, not a reason
        // to bypass the ramp. v1.32.0 explicitly covers partial ramping from
        // unversioned to a Deployment Version
        // (`TestFindDeploymentVersionForWorkflowID_PartialRamp`,
        // `common/worker_versioning/worker_versioning_test.go @ v1.32.0`).
        assert_eq!(
            resolve_workflow_task_target_version(&routing, &state),
            ResolvedWorkflowTaskTarget {
                deployment_version: Some(version_ref("deployment", "ramping")),
                revision_number: 100,
                pinned: false,
            }
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn property_routing_determinism_and_effective_version_precedence(
            case in arb_versioning_case(),
            workflow_suffix in 0u32..10_000,
            current_present in any::<bool>(),
            ramping_present in any::<bool>(),
            ramping_percentage in prop_oneof![Just(0.0f32), Just(1.0), Just(25.0), Just(50.0), Just(75.0), Just(100.0)],
        ) {
            let routing = routing_config(
                current_present.then(|| version_key("deployment", "current")),
                ramping_present.then(|| version_key("deployment", "ramping")),
                ramping_percentage,
            );
            let mut state = open_state(format!("workflow-{workflow_suffix}"), info_for_case(&case));
            if matches!(case, VersioningCase::BehaviorAutoUpgrade) {
                // This older property models ordinary routing after an SDK has
                // completed a WFT as AUTO_UPGRADE. A source-bearing run with no
                // successful WFT instead means inherited first-task placement,
                // which Property 23 exercises independently.
                state.previous_started_event_id = 1;
            }

            let resolved = resolve_workflow_task_target_version(&routing, &state);
            let resolved_again = resolve_workflow_task_target_version(&routing, &state);
            let expected = expected_for_case(&case, &routing, &state.workflow_id);

            prop_assert_eq!(&resolved, &resolved_again);
            prop_assert_eq!(&resolved, &expected);
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: v132-lifecycle-fidelity, Property 30
        // A command overrides the corresponding run default before either timeout is capped.
        #[test]
        fn continue_as_new_timeout_limits(
            execution in prop::option::of(0i64..400),
            current_run in prop::option::of(0i64..400),
            current_task in prop_oneof![Just(0i64), 1i64..200],
            requested_run in prop_oneof![Just(None), Just(Some(0i64)), (1i64..400).prop_map(Some)],
            requested_task in prop_oneof![Just(0i64), 1i64..200],
        ) {
            let mut state = open_state("continue-timeouts".into(), None);
            state.workflow_execution_timeout = execution.map(Duration::seconds);
            state.workflow_run_timeout = current_run.map(Duration::seconds);
            state.workflow_task_timeout = Duration::seconds(current_task);
            let actual = resolve_continue_as_new_timeouts(
                &state, requested_run.map(Duration::seconds), Duration::seconds(requested_task),
            );
            let run = match requested_run {
                None | Some(0) => current_run.unwrap_or_default(),
                Some(explicit) => explicit,
            };
            let expected_run = match execution {
                Some(limit) if limit > 0 && (run == 0 || run > limit) => Some(limit),
                _ if run > 0 => Some(run),
                _ => None,
            };
            let task = [requested_task, current_task, 10].into_iter().find(|t| *t > 0).unwrap();
            let expected_task = task.min(120).min(expected_run.unwrap_or(i64::MAX));
            prop_assert_eq!(actual, (expected_run.map(Duration::seconds), Duration::seconds(expected_task)));
        }

        // Feature: worker-deployments, Property 23: Continue-as-New versioning decision
        #[test]
        fn continue_as_new_versioning_matches_v1_32_reference(
            case in arb_continue_as_new_source_case(),
            same_task_queue in any::<bool>(),
            source_member in any::<bool>(),
            override_member in any::<bool>(),
            revision_number in 0i64..4,
            initial_behavior in arb_continue_as_new_initial_behavior(),
            last_notified in arb_version_target_lineage(),
            declined in arb_version_target_lineage(),
            completion_behavior in arb_versioning_behavior(),
            completion_version_present in any::<bool>(),
            current_present in any::<bool>(),
            ramping_present in any::<bool>(),
            routing_revision in 0i64..4,
            routing_same_deployment in any::<bool>(),
        ) {
            let mut predecessor = open_state(
                "continue-as-new-source".into(),
                continue_as_new_source_info(
                    case,
                    revision_number,
                    last_notified.clone(),
                    declined.clone(),
                ),
            );
            predecessor.task_queue = TaskQueueName("source-queue".into());
            let completion_deployment_version = (completion_behavior
                != VersioningBehavior::Unspecified
                && completion_version_present)
                .then(|| version_ref("deployment", "completion"));
            let projected_predecessor = state_after_wft_completion_versioning(
                &predecessor,
                completion_behavior,
                completion_deployment_version,
                (completion_behavior != VersioningBehavior::Unspecified)
                    .then(|| "deployment".to_string()),
            );
            let successor_task_queue = if same_task_queue {
                projected_predecessor.task_queue.clone()
            } else {
                TaskQueueName("successor-queue".into())
            };
            let expected = reference_continue_as_new_versioning(
                &projected_predecessor,
                same_task_queue,
                source_member,
                override_member,
                initial_behavior,
            );

            let actual = resolve_continue_as_new_versioning(
                &projected_predecessor,
                &successor_task_queue,
                initial_behavior,
                source_member,
                override_member,
            );
            let repeated = resolve_continue_as_new_versioning(
                &projected_predecessor,
                &successor_task_queue,
                initial_behavior,
                source_member,
                override_member,
            );
            prop_assert_eq!(&actual, &expected);
            prop_assert_eq!(&actual, &repeated);

            if let Some(successor_info) = actual.clone() {
                let routing_deployment = if routing_same_deployment {
                    "deployment"
                } else {
                    "other-deployment"
                };
                let mut routing = routing_config(
                    current_present.then(|| version_key(routing_deployment, "current")),
                    ramping_present.then(|| version_key(routing_deployment, "ramping")),
                    50.0,
                );
                routing.revision_number = routing_revision;
                routing.current_version_revision_number = routing_revision;
                routing.ramping_version_revision_number = routing_revision;
                let mut successor = open_state("continue-as-new-successor".into(), Some(successor_info.clone()));
                successor.task_queue = successor_task_queue.clone();
                if successor_info.versioning_override.is_none()
                    && successor_info.behavior == VersioningBehavior::AutoUpgrade
                {
                    let initial_target = resolve_workflow_task_target_version(&routing, &successor);
                    if initial_behavior == ContinueAsNewVersioningBehavior::UseRampingVersion {
                        let expected_target = routing
                            .ramping_version
                            .as_ref()
                            .map(version_key_to_ref)
                            .or_else(|| routing.current_version.as_ref().map(version_key_to_ref));
                        prop_assert_eq!(initial_target.deployment_version, expected_target);
                        prop_assert_eq!(initial_target.revision_number, routing.revision_number);
                    } else {
                        let routing_target = routing_config_target(&routing, &successor.workflow_id);
                        let routing_target_wins = routing_target.as_ref().is_none_or(|target| {
                            successor_info.deployment_version.as_ref().is_none_or(|source| {
                                target.deployment_name != source.deployment_name
                                    || routing.revision_number >= successor_info.revision_number
                            })
                        });
                        let (expected_target, expected_revision) = if routing_target_wins {
                            (routing_target, routing.revision_number)
                        } else {
                            (
                                successor_info.deployment_version.clone(),
                                successor_info.revision_number,
                            )
                        };
                        prop_assert_eq!(
                            initial_target.deployment_version,
                            expected_target
                        );
                        prop_assert_eq!(initial_target.revision_number, expected_revision);
                    }

                    successor.previous_started_event_id = 1;
                    let later_target = resolve_workflow_task_target_version(&routing, &successor);
                    prop_assert_eq!(
                        later_target.deployment_version,
                        routing_config_target(&routing, &successor.workflow_id)
                    );
                }

                let next_hop = resolve_continue_as_new_versioning(
                    &successor,
                    &successor_task_queue,
                    ContinueAsNewVersioningBehavior::Unspecified,
                    true,
                    true,
                );
                if let Some(next_hop) = next_hop
                    && next_hop.behavior == VersioningBehavior::AutoUpgrade
                {
                    prop_assert_eq!(
                        next_hop.continue_as_new_initial_versioning_behavior,
                        ContinueAsNewVersioningBehavior::Unspecified
                    );
                }
            }

            let started_decline = declined.or(last_notified);
            let started_info = WorkflowVersioningInfo {
                behavior: if matches!(case, ContinueAsNewSourceCase::Pinned | ContinueAsNewSourceCase::PinnedOverride) {
                    VersioningBehavior::Pinned
                } else {
                    VersioningBehavior::Unspecified
                },
                declined_target_version_upgrade: started_decline.clone(),
                ..WorkflowVersioningInfo::default()
            };
            let retry = retry_successor_versioning_info(&predecessor, Some(&started_info));
            if predecessor.effective_behavior() == VersioningBehavior::Pinned
                && started_info.behavior != VersioningBehavior::Pinned
            {
                prop_assert!(retry.as_ref().is_none_or(|info| info.behavior != VersioningBehavior::Pinned));
            }
            if let Some(retry) = retry {
                prop_assert_eq!(retry.declined_target_version_upgrade, started_decline);
                if retry.behavior == VersioningBehavior::AutoUpgrade {
                    prop_assert_eq!(
                        retry.continue_as_new_initial_versioning_behavior,
                        predecessor
                            .versioning_info
                            .as_ref()
                            .map(|info| info.continue_as_new_initial_versioning_behavior)
                            .unwrap_or_default()
                    );
                }
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: worker-deployments, Property 25: runtime-resolved boundary determinism
        #[test]
        fn runtime_resolves_mutable_inputs_before_pure_kernel_evaluation(
            case in arb_continue_as_new_source_case(),
            same_task_queue in any::<bool>(),
            source_member in any::<bool>(),
            override_member in any::<bool>(),
            revision_number in 0i64..4,
            initial_behavior in arb_continue_as_new_initial_behavior(),
            notification_enabled in any::<bool>(),
            current_present in any::<bool>(),
            ramping_present in any::<bool>(),
            ramping_percentage in prop_oneof![Just(0.0f32), Just(50.0), Just(100.0)],
        ) {
            let now = now();
            let mut predecessor = open_state(
                "boundary-source".into(),
                continue_as_new_source_info(case, revision_number, None, None),
            );
            predecessor.task_queue = TaskQueueName("source-queue".into());
            let successor_task_queue = if same_task_queue {
                predecessor.task_queue.clone()
            } else {
                TaskQueueName("successor-queue".into())
            };
            let routing = routing_config(
                current_present.then(|| version_key("deployment", "current")),
                ramping_present.then(|| version_key("deployment", "ramping")),
                ramping_percentage,
            );

            let successor_info = resolve_continue_as_new_versioning(
                &predecessor,
                &successor_task_queue,
                initial_behavior,
                source_member,
                override_member,
            );
            let dispatch_target = resolve_workflow_task_target_version(&routing, &predecessor);
            let repeated_dispatch_target =
                resolve_workflow_task_target_version(&routing, &predecessor);
            let (notification_target, target_revision_number) = routing_config_target_with_revision(&routing, &predecessor.workflow_id);
            prop_assert_eq!(dispatch_target, repeated_dispatch_target);

            let policy = RetryPolicy {
                initial_interval: Duration::seconds(1),
                backoff_coefficient: 1.0,
                maximum_interval: None,
                maximum_attempts: 2,
                non_retryable_error_types: Vec::new(),
            };
            let mut start = build_retry_successor_start(
                &predecessor,
                &SuccessorStartedEvent::default(),
                &policy,
                RunId::new(),
                SuccessorTiming { now: predecessor.started_at, backoff: Duration::seconds(1) },
                None,
                None,
            );
            start.task_queue = successor_task_queue;
            start.versioning_override = None;
            start.workflow_start_delay = None;
            start.inherited_versioning_info = successor_info;
            start.now = now;
            start.request.received_at = now;

            let first_start = BasicKernel
                .apply(LoadedRun::Absent, Command::Start(start.clone()))
                .unwrap();
            let second_start = BasicKernel
                .apply(LoadedRun::Absent, Command::Start(start))
                .unwrap();
            prop_assert_eq!(&first_start, &second_start);

            let pending = first_start
                .next_state
                .pending_workflow_task
                .as_ref()
                .expect("a non-delayed successor schedules its first workflow task");
            let start_wft = Command::WorkflowTaskStarted(StartWorkflowTaskRequest {
                worker_version: None,
                advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
                logical_seq: pending.logical_seq,
                worker_identity: WorkerIdentity("boundary-worker".into()),
                request_id: "boundary-wft-start".into(),
                history_size_bytes: 0,
                deployment_transition: None,
                deployment_transition_revision_number: None,
                target_version_changed_enabled: notification_enabled,
                target_revision_number,
                target_deployment_version: notification_target,
                polled_task_queue: TaskQueueName("queue".into()),
                now,
            });
            let first_wft = BasicKernel
                .apply(
                    LoadedRun::Existing(first_start.next_state.clone()),
                    start_wft.clone(),
                )
                .unwrap();
            let second_wft = BasicKernel
                .apply(LoadedRun::Existing(first_start.next_state), start_wft)
                .unwrap();
            prop_assert_eq!(first_wft, second_wft);
        }
    }
}

#[cfg(test)]
#[path = "workflow_start_prepared_tests.rs"]
pub(super) mod prepared_tests;
