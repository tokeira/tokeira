//! Immutable successor inputs prepared before a close enters its execution lane.
//! Original metadata comes from start history; the closing transition supplies
//! the actual outcome. Frozen evaluation and start clocks survive OCC and fallback.

use anyhow::{Context as _, Result, anyhow, ensure};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    HistoryEvent, HistoryEventKind, Link, Priority, StartRequest, Transition, VersioningBehavior,
    WorkerVersionStamp, WorkflowState, WorkflowTaskFailedCause, WorkflowVersioningInfo,
    continue_as_new_successor_backoff,
};
use tokeira_storage::RunRepository;
use tokeira_types::{BuildId, Headers, Memo, Payloads, RunKey, SearchAttributes};

use crate::runtime::workflow_task::{
    build_cron_successor_start, build_retry_successor_start, workflow_run_timeout_failure,
};

/// History-owned inputs, never substituted with later mutable state.
/// `SetupNewWorkflowForRetryOrCron` copies these from the started event
/// (`service/history/workflow/retry.go:274-301 @ v1.32.0`).
#[derive(Clone, Debug)]
#[cfg_attr(test, derive(Default))]
pub struct SuccessorStartedEvent {
    /// The exact timestamp survives successive hops after a reset.
    pub recorded_expiration: Option<OffsetDateTime>,
    /// The timer projection drops zeros. Retry and cron copy the two fields
    /// from the start that supplied execution info, preserving omission too
    /// (service/history/workflow/mutable_state_impl.go:3002-3004 and
    /// service/history/workflow/retry.go:189,251-253 @ v1.32.0).
    pub workflow_execution_timeout: Option<Duration>,
    /// Includes the zero materialized for an unlimited command.
    pub workflow_run_timeout: Option<Duration>,
    /// The input that the workflow was started with.
    pub input: Payloads,
    /// The headers that came with that input.
    pub header: Option<Headers>,
    /// The memo at the start, without what the run changed in it since.
    pub memo: Memo,
    /// The search attributes at the start, without what the run changed in them since.
    pub search_attributes: SearchAttributes,
    /// The start's links, which a continue-as-new hands on.
    pub links: Vec<Link>,
    /// Not the one that an options update may have set since
    /// (`service/history/workflow/retry.go:262 @ v1.32.0`).
    pub priority: Option<Priority>,
    /// The schedule that the next cron run keeps.
    pub cron_schedule: Option<String>,
    /// The last successful run's result, which a failed run hands on unchanged.
    pub last_completion_result: Option<Payloads>,
    /// The versioning that the start inherited or was given.
    pub versioning_info: Option<WorkflowVersioningInfo>,
    /// The original assignment survives later changes to the routing target.
    pub inherited_build_id: Option<BuildId>,
}

/// A command observes the current assignment. Retry and cron instead
/// copy the original ID, even if that assignment has since changed
/// (service/history/workflow/mutable_state_impl.go:2763-2790,
/// service/history/transfer_queue_active_task_executor.go:965-979 and
/// service/history/workflow/retry.go:274-301 @ v1.32.0).
#[derive(Debug, Default)]
pub(crate) struct LegacyInheritance {
    /// A bare assignment takes priority over the most recent stamp.
    pub build: Option<BuildId>,
    /// Inherited observation, which by itself leaves the run unassigned.
    pub stamp: Option<WorkerVersionStamp>,
}

impl LegacyInheritance {
    /// The caller excludes explicit child overrides before selection.
    pub(crate) fn command(state: &WorkflowState, requested: bool) -> Self {
        if !requested || state.effective_behavior() != VersioningBehavior::Unspecified {
            return Self::default();
        }
        Self {
            build: state.assigned_build_id().cloned(),
            stamp: Self::source_stamp(state),
        }
    }

    /// Retry also uses this rule without checking a command flag.
    pub(crate) fn source_stamp(state: &WorkflowState) -> Option<WorkerVersionStamp> {
        if state.assigned_build_id().is_some()
            || state.effective_behavior() != VersioningBehavior::Unspecified
        {
            return None;
        }
        // StampIfUsingVersioning checks only the opt-in bit
        // (common/worker_versioning/worker_versioning.go:174-179 @ v1.32.0).
        state
            .versioning_info
            .as_ref()?
            .most_recent_worker_version_stamp
            .as_ref()
            .filter(|s| s.use_versioning)
            .cloned()
    }
}

/// What the next run takes from its predecessor's first event.
///
/// Legacy starts preserve the durations but have no recorded deadline.
pub fn started_event_inputs(event: &HistoryEvent) -> Result<SuccessorStartedEvent> {
    match &event.kind {
        HistoryEventKind::WorkflowExecutionStarted {
            workflow_execution_timeout,
            input,
            header,
            memo,
            search_attributes,
            links,
            priority,
            cron_schedule,
            last_completion_result,
            versioning_info,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV2 {
            workflow_execution_timeout,
            input,
            header,
            memo,
            search_attributes,
            links,
            priority,
            cron_schedule,
            last_completion_result,
            versioning_info,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV3 {
            workflow_execution_timeout,
            input,
            header,
            memo,
            search_attributes,
            links,
            priority,
            cron_schedule,
            last_completion_result,
            versioning_info,
            ..
        } => Ok(SuccessorStartedEvent {
            recorded_expiration: event.kind.recorded_execution_expiration(),
            workflow_execution_timeout: *workflow_execution_timeout,
            workflow_run_timeout: event.kind.started_run_timeout(),
            input: input.clone(),
            header: header.clone(),
            memo: memo.clone(),
            search_attributes: search_attributes.clone(),
            links: links.clone(),
            priority: priority.clone(),
            cron_schedule: cron_schedule.clone(),
            last_completion_result: last_completion_result.clone(),
            versioning_info: versioning_info.clone(),
            inherited_build_id: event.kind.inherited_build_id().cloned(),
        }),
        _ => Err(anyhow!(
            "required successor history is not a workflow started event"
        )),
    }
}

/// The repository point read hydrates split history values just like its page read.
/// A missing/corrupt start must fail before the close can commit, never fabricate metadata.
pub(crate) async fn load_started_event_inputs<R: RunRepository>(
    repo: &R,
    run_key: RunKey,
) -> Result<SuccessorStartedEvent> {
    let event = repo
        .read_history_event(run_key, 1)
        .await
        .with_context(|| format!("read successor start history for run {}", run_key.0))?
        .ok_or_else(|| anyhow!("successor start history is missing for run {}", run_key.0))?;
    started_event_inputs(&event)
        .with_context(|| format!("invalid successor start history for run {}", run_key.0))
}

/// A selected delay and evaluation instant are immutable for one lane submission.
#[derive(Clone, Copy, Debug)]
pub struct SuccessorTiming {
    /// The instant that the delay was chosen at, before the close commits.
    pub now: OffsetDateTime,
    /// How long the next run waits before its first workflow task.
    pub backoff: Duration,
}

impl SuccessorTiming {
    /// Apply the shared minimum between runs after selection, with the closing
    /// run's lifetime measured as the kernel's `continue_as_new_lifetime` defines it.
    pub(crate) fn minimum_backoff(self, state: &WorkflowState) -> Option<Duration> {
        continue_as_new_successor_backoff(state, self.now, Some(self.backoff))
    }
}

/// Timeout and workflow-task successors deliberately carry different prior results.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SuccessorCause {
    /// The run closed in a workflow task's completion.
    WorkflowTask,
    /// The run timed out.
    RunTimeout,
}

/// Prepared reads and decisions; boxing keeps payload metadata out of every lane future's stack.
#[derive(Clone, Debug)]
pub enum SuccessorPlan {
    /// The continue-as-new has this fault, so the close is refused and nothing starts.
    RefusedContinueAsNew(crate::ContinueAsNewError),
    /// The next run is the one that a continue-as-new command asks for. The close event
    /// carries all but these fields, which come from the run's own start.
    ContinueAsNew {
        /// The start's links.
        links: Vec<Link>,
        /// The chain's deadline.
        recorded_expiration: Option<OffsetDateTime>,
        /// Whether the start gave a zero for the chain's timeout, not nothing.
        // The close carries the chain duration. Only the start distinguishes
        // the two unlimited forms (service/history/workflow/mutable_state_impl.go:2744-2746 @ v1.32.0).
        zero_execution_timeout: bool,
    },
    /// The next run is another attempt under the retry policy.
    Retry {
        /// What it takes from the run's start.
        started: Box<SuccessorStartedEvent>,
        /// When it was chosen, and how long it waits.
        timing: SuccessorTiming,
        /// How the run closed. It must match the close event.
        cause: SuccessorCause,
    },
    /// The next run is the cron schedule's.
    Cron {
        /// What it takes from the run's start.
        started: Box<SuccessorStartedEvent>,
        /// When it was chosen, and how long it waits.
        timing: SuccessorTiming,
        /// How the run closed. It must match the close event.
        cause: SuccessorCause,
    },
}

impl SuccessorPlan {
    /// The chain's deadline as the run's start recorded it.
    ///
    /// The lane combines this immutable input with its own fenced state.
    /// A reset must use the refreshed clock even if its copied event has
    /// an earlier expiration (service/history/workflow/mutable_state_impl.go:9081-9097 @ v1.32.0).
    pub fn recorded_expiration(&self) -> Option<OffsetDateTime> {
        match self {
            Self::ContinueAsNew {
                recorded_expiration,
                ..
            } => *recorded_expiration,
            Self::Retry { started, .. } | Self::Cron { started, .. } => started.recorded_expiration,
            Self::RefusedContinueAsNew(_) => None,
        }
    }
}

/// Build from authoritative close history and immutable prepared inputs.
/// The caller reuses this start for the fenced pair and explicit size fallback.
pub(crate) fn build_successor_start(
    transition: &Transition,
    plan: Option<&SuccessorPlan>,
    successor_now: OffsetDateTime,
) -> Result<Option<StartRequest>> {
    successor_start_after(
        &transition.next_state,
        &transition.history_events,
        plan,
        successor_now,
    )
}

/// The start of the run that follows `state`, from the events of its close and the plan
/// that was made before it. `None` if the close names no next run.
///
/// For a caller that holds the closed state and those events, and no longer the
/// transition that made them.
///
/// `successor_now` is when the next run starts, and its timeouts count from it. It is the
/// wall clock's time at which the close was submitted, read once and kept when the commit
/// is tried again, so that every attempt writes the same start. It isn't the time that a
/// retry's or a cron schedule's delay was chosen at, which is in the plan
/// ([`SuccessorTiming::now`]).
///
/// The run key of the returned start is the normal engine's. A caller that keeps the next
/// run on the fast path marks it ([`RunKey::on_fast_path`]).
pub fn successor_start_after(
    state: &WorkflowState,
    close_events: &[HistoryEvent],
    plan: Option<&SuccessorPlan>,
    successor_now: OffsetDateTime,
) -> Result<Option<StartRequest>> {
    if let Some((workflow_type, task_queue)) = close_events.iter().find_map(|e| match &e.kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew {
            workflow_type,
            task_queue,
            ..
        } => Some((workflow_type, task_queue)),
        _ => None,
    }) {
        // The event is still tentative. Its inherited defaults and the
        // buffered-event check came from the same lane attempt. Rejecting
        // here discards the entire transition before either run is written
        // (service/history/api/command_attr_validator.go:402-421,451-453 @ v1.32.0).
        if let Some(SuccessorPlan::RefusedContinueAsNew(error)) = plan {
            // Only errors after queue normalization include the queue in
            // their context (service/history/api/command_attr_validator.go:402-453 @ v1.32.0).
            let contextual = |message: &str| {
                format!(
                    "{message}. WorkflowType={} TaskQueue=name:\"{}\" kind:TASK_QUEUE_KIND_NORMAL",
                    workflow_type.0, task_queue.0
                )
            };
            let (cause, message) = match error {
                crate::ContinueAsNewError::Mapping(message) => (
                    WorkflowTaskFailedCause::BadSearchAttributes,
                    message.clone(),
                ),
                crate::ContinueAsNewError::WorkflowType(message) => (
                    WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                    message.clone(),
                ),
                crate::ContinueAsNewError::Timing(message) => (
                    WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                    contextual(message),
                ),
                crate::ContinueAsNewError::Validation(message) => (
                    WorkflowTaskFailedCause::BadSearchAttributes,
                    contextual(&format!(
                        "invalid SearchAttributes on ContinueAsNewWorkflowExecutionCommand: {message}"
                    )),
                ),
            };
            return Err(
                crate::KernelRejected(tokeira_kernel::Reject::InvalidCommandAttributes {
                    cause,
                    message: Some(message),
                })
                .into(),
            );
        }
        let Some(SuccessorPlan::ContinueAsNew {
            links,
            zero_execution_timeout,
            ..
        }) = plan
        else {
            return Err(anyhow!(
                "continue-as-new close is missing its matching runtime plan"
            ));
        };
        return Ok(build_continue_as_new_start(
            state,
            close_events,
            successor_now,
            links.clone(),
            *zero_execution_timeout,
        ));
    }
    let close = close_events.iter().find_map(|event| match &event.kind {
        HistoryEventKind::WorkflowExecutionFailed {
            new_execution_run_id: Some(id),
            failure,
            ..
        } => Some((
            *id,
            SuccessorCause::WorkflowTask,
            Some(failure.clone()),
            None,
        )),
        HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id: Some(id),
            result,
            ..
        } => Some((
            *id,
            SuccessorCause::WorkflowTask,
            None,
            Some(result.clone()),
        )),
        HistoryEventKind::WorkflowExecutionTimedOut {
            new_execution_run_id: Some(id),
            ..
        } => Some((
            *id,
            SuccessorCause::RunTimeout,
            Some(workflow_run_timeout_failure()),
            None,
        )),
        _ => None,
    });
    let Some((id, actual_cause, failure, result)) = close else {
        return Ok(None);
    };
    let mut start = match plan
        .ok_or_else(|| anyhow!("successor close is missing its runtime plan"))?
    {
        SuccessorPlan::Retry {
            started,
            timing,
            cause,
        } => {
            ensure!(
                *cause == actual_cause && failure.is_some(),
                "retry plan does not match its closing event"
            );
            let policy = state
                .retry_policy
                .as_ref()
                .ok_or_else(|| anyhow!("retry successor has no retry policy"))?;
            // handleRetry supplies no result, while run-timeout retry carries the
            // started result (service/history/api/respondworkflowtaskcompleted/
            // workflow_task_completed_handler.go:1466-1476 and
            // service/history/timer_queue_active_task_executor.go:750-761 @ v1.32.0).
            let last_result = (*cause == SuccessorCause::RunTimeout)
                .then(|| started.last_completion_result.clone())
                .flatten();
            build_retry_successor_start(state, started, policy, id, *timing, failure, last_result)
        }
        SuccessorPlan::Cron {
            started,
            timing,
            cause,
        } => {
            ensure!(
                *cause == actual_cause,
                "cron plan does not match its closing event"
            );
            let schedule = started
                .cron_schedule
                .as_deref()
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow!("cron successor has no original schedule"))?;
            // A successful empty result is still this run's result. Only failure/
            // timeout inherits the started result (handleCron @ v1.32.0).
            let last_result = if failure.is_some() {
                started.last_completion_result.clone()
            } else {
                result
            };
            build_cron_successor_start(state, schedule, started, id, *timing, failure, last_result)
        }
        SuccessorPlan::ContinueAsNew { .. } | SuccessorPlan::RefusedContinueAsNew(_) => {
            return Err(anyhow!(
                "successor close has a mismatched continue-as-new plan"
            ));
        }
    };
    // Delay evaluation and successor creation have separate clocks in
    // handleRetry/handleCron (service/history/api/respondworkflowtaskcompleted/
    // workflow_task_completed_handler.go @ v1.32.0). Preserve that separation:
    // reusing the close timestamp would regress our timestamp-derived TaskIds
    // when the new run's event ids restart at one. The lane freezes this clock
    // before its OCC loop, so retries and size fallback retain the same start.
    start.now = successor_now;
    start.request.received_at = successor_now;
    Ok(Some(start))
}

fn build_continue_as_new_start(
    new_state: &WorkflowState,
    history_events: &[HistoryEvent],
    now: OffsetDateTime,
    links: Vec<Link>,
    zero_execution_timeout: bool,
) -> Option<StartRequest> {
    let successor_event = history_events.iter().find_map(|event| match &event.kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew {
            new_run_id,
            workflow_type,
            task_queue,
            input,
            memo,
            search_attributes,
            workflow_execution_timeout,
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            backoff_start_interval,
            cron_schedule,
            header,
            initiator,
            last_completion_result,
            successor_versioning_info,
            inherit_build_id,
            ..
        } => Some((
            *new_run_id,
            workflow_type.clone(),
            task_queue.clone(),
            input.clone(),
            memo.clone(),
            search_attributes.clone(),
            *workflow_execution_timeout,
            *workflow_run_timeout,
            *workflow_task_timeout,
            retry_policy.clone(),
            *backoff_start_interval,
            cron_schedule.clone(),
            header.clone(),
            *initiator,
            last_completion_result.clone(),
            successor_versioning_info.clone(),
            *inherit_build_id,
        )),
        _ => None,
    });
    if let Some((
        successor_run_id,
        workflow_type,
        task_queue,
        input,
        memo,
        search_attributes,
        workflow_execution_timeout,
        workflow_run_timeout,
        workflow_task_timeout,
        retry_policy,
        backoff_start_interval,
        cron_schedule,
        header,
        initiator,
        successor_last_completion_result,
        mut successor_versioning_info,
        inherit_build_id,
    )) = successor_event
    {
        // Carry the chain's origin forward: the
        // successor inherits the first run's id and
        // start time so execution-level timeouts and
        // lineage queries span the whole
        // continue-as-new chain, not just this hop.
        // `unwrap_or(self)` seeds the time on the first
        // run, which has no predecessor to inherit
        // from.
        let first_execution_run_id = Some(new_state.first_run());
        let first_run_started_at = Some(
            new_state
                .first_run_started_at
                .unwrap_or(new_state.started_at),
        );
        let successor_run_key = RunKey::derive(
            new_state.namespace_id,
            &new_state.workflow_id,
            successor_run_id,
        );
        // Root identity only propagates within a
        // child lineage; a top-level run is its own
        // root, so the successor carries no root ref.
        let (root_workflow_id, root_run_id) = if new_state.parent_run_key.is_some() {
            (new_state.root_workflow_id.clone(), new_state.root_run_id)
        } else {
            (None, None)
        };
        // Read the committed completion, including its new worker stamp.
        // Preparing this from the pre-completion image loses the first opt-in.
        let legacy = LegacyInheritance::command(new_state, inherit_build_id);
        if legacy.stamp.is_some() {
            successor_versioning_info
                .get_or_insert_default()
                .most_recent_worker_version_stamp = legacy.stamp;
        }
        let start_request = StartRequest {
            run_key: successor_run_key,
            advice_policy: crate::runtime::continue_as_new_advice_policy(),
            namespace_id: new_state.namespace_id,
            workflow_id: new_state.workflow_id.clone(),
            run_id: successor_run_id,
            workflow_type,
            // Empty task_queue means "reuse the predecessor's queue"
            task_queue: if task_queue.0.is_empty() {
                new_state.task_queue.clone()
            } else {
                task_queue
            },
            deployment: new_state.deployment.clone(),
            build_id: legacy.build.or_else(|| {
                new_state
                    .build_id
                    .clone()
                    .filter(|_| new_state.deployment.is_some())
            }),
            // Runtime already resolved whether an
            // override is compatible with the
            // successor queue and committed it in
            // `successor_versioning_info`.
            versioning_override: None,
            // The close event keeps the requested delay; only the successor's
            // first workflow task is held to the minimum interval between runs,
            // measured from the closing run's execution time, or from its start
            // while that is still ahead
            // (service/history/workflow/mutable_state_impl.go:2786,2868-2894 @ v1.32.0).
            // Cron and retry successors carry a delay already selected for them.
            workflow_start_delay: if initiator == tokeira_kernel::ContinueAsNewInitiator::Workflow {
                continue_as_new_successor_backoff(
                    new_state,
                    new_state.closed_at.unwrap_or(new_state.started_at),
                    backoff_start_interval,
                )
            } else {
                backoff_start_interval
            },
            // Temporal carries completion callbacks
            // and priority into continue-as-new start
            // requests so run-chain completion and
            // scheduling intent survive the hop
            // (`service/history/workflow/mutable_state_impl.go:2655,2757 @ v1.32.0`).
            completion_callbacks: new_state.completion_callbacks.clone(),
            // The summary and details describe the start that set them, so no
            // later run gets them
            // (addWorkflowExecutionStartedEventForContinueAsNew in
            // service/history/workflow/mutable_state_impl.go @ v1.32.0).
            user_metadata: None,
            links,
            on_conflict_options: None,
            priority: new_state.priority.clone(),
            input,
            header,
            memo,
            search_attributes,
            workflow_execution_timeout: workflow_execution_timeout
                .or(zero_execution_timeout.then_some(Duration::ZERO)),
            workflow_run_timeout,
            workflow_task_timeout,
            retry_policy,
            conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            // The successor's Initiator is carried from
            // its close event: WORKFLOW for an explicit
            // continue-as-new, CRON_SCHEDULE for a cron
            // restart.
            initiator: Some(initiator),
            attempt: 1,
            continued_execution_run_id: Some(new_state.run_id),
            first_execution_run_id,
            // A child that retries / continues-as-new /
            // cron-restarts is still a child of the same
            // parent: propagate the parent linkage so the
            // successor's own WorkflowExecutionStarted event
            // authors ParentWorkflowNamespace/Execution and
            // the parent is notified only once the whole
            // chain ends (NewExecutionRunId==""). A top-level
            // run carries None here and stays parentless.
            parent_run_key: new_state.parent_run_key,
            parent_workflow_id: new_state.parent_workflow_id.clone(),
            parent_run_id: new_state.parent_run_id,
            parent_namespace_id: new_state.parent_namespace_id,
            parent_namespace_name: new_state.parent_namespace_name.clone(),
            parent_initiated_event_id: new_state.parent_initiated_event_id,
            root_workflow_id,
            root_run_id,
            // The new run is its own original run: the kernel gives a start
            // without one the run's own ID. Only a reset keeps another's
            // (service/history/workflow/mutable_state_impl.go:2929-2936 @ v1.32.0).
            original_execution_run_id: None,
            continued_failure: new_state.close_failure.clone(),
            // Cron carries the last SUCCESSFUL result
            // forward even across a failed run; the
            // authoritative value is on the CaN event
            // (this run's result on complete, the
            // carried-forward result on failure), not
            // `close_result` (None on failure).
            last_completion_result: successor_last_completion_result,
            first_run_started_at,
            request: tokeira_types::RequestContext {
                // Deterministic request id keyed on
                // (predecessor, successor) so a
                // replayed continue-as-new dedupes
                // to the same successor start instead
                // of forking a duplicate run.
                request_id: tokeira_types::RequestId(format!(
                    "continue-as-new:{}:{}",
                    new_state.run_id.0, successor_run_id.0
                )),
                caller_identity: None,
                principal: None,
                received_at: now,
            },
            now,
            client_cron_schedule: None,
            cron_schedule,
            eager_execution_accepted: false,
            reserved_poller_identity: None,
            inherited_versioning_info: successor_versioning_info,
        };
        Some(start_request)
    } else {
        None
    }
}

#[cfg(test)]
#[path = "successor_legacy_tests.rs"]
pub(crate) mod legacy_tests;
