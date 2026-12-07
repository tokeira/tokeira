//! A run's successor: the run its close names as the next in the workflow's
//! chain, and the decisions that name one.
//!
//! Three closes name a successor. A continue-as-new names it in its own event.
//! A retry or cron close records the run's real outcome (completed, failed or
//! timed out) with `new_execution_run_id` set, and the successor is a fresh
//! run: v1.31.0 starts it in the close's own transaction
//! (`SetupNewWorkflowForRetryOrCron`, `service/history/workflow/retry.go:155-345`
//! @ v1.31.0); the fast path starts it right after the close commits, dated
//! at that start (the reason is at the start, in `backend/cross_run.rs`).
//!
//! The decisions follow v1.31.0, not the existing runtime, where the two differ;
//! each difference is named where it is made. The continue-as-new start is the
//! existing runtime's builder (`tokeira-runtime`, `successor.rs`,
//! `build_continue_as_new_start`), adapted to take the started event's links as
//! an argument: that builder is private to its crate, and the spike does not
//! change the runtime.
//!
//! **The delay is worked out twice, the same way.** A retry or cron close's
//! event does not record how long its successor waits for its first workflow
//! task. The completion (or run timeout) that decides to continue works it out
//! from the run's state and the close's time; the successor's start works it
//! out again from the same state and the close event's `happened_at`, which the
//! kernel stamps with that same time. Both are pure functions of those inputs,
//! so they agree, and nothing more needs to be stored.

use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    ContinueAsNewInitiator, HistoryEvent, HistoryEventKind, Link, RetryState, StartRequest,
    WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowState, continue_as_new_min_backoff,
    deadline_after,
};
use tokeira_runtime::retry::{
    ActivityFailure, RetryDecision, RetryExhaustedReason, evaluate_activity_retry,
};
use tokeira_types::{
    Headers, Memo, Payload, Payloads, RequestContext, RequestId, RunId, RunKey, SearchAttributes,
};

use crate::failure;

/// What a successor copies from its predecessor's started event. v1.31.0's
/// retry and cron successors read these from the start event, never from later
/// state (`retry.go:278-345` @ v1.31.0); a continue-as-new successor takes the
/// links.
#[derive(Debug, Clone)]
pub struct StartedInputs {
    /// The workflow's input.
    pub input: Payloads,
    /// The start's header.
    pub header: Option<Headers>,
    /// The memo the run started with.
    pub memo: Memo,
    /// The search attributes the run started with.
    pub search_attributes: SearchAttributes,
    /// The start's links.
    pub links: Vec<Link>,
    /// The client's cron schedule, if any.
    pub cron_schedule: Option<String>,
    /// The result the run was started with, from the cron chain's last
    /// successful run.
    pub last_completion_result: Option<Payloads>,
}

/// The successor inputs a started event holds; `None` for any other event.
pub fn started_inputs(event: &HistoryEvent) -> Option<StartedInputs> {
    match &event.kind {
        HistoryEventKind::WorkflowExecutionStarted {
            input,
            header,
            memo,
            search_attributes,
            links,
            cron_schedule,
            last_completion_result,
            ..
        }
        | HistoryEventKind::WorkflowExecutionStartedV2 {
            input,
            header,
            memo,
            search_attributes,
            links,
            cron_schedule,
            last_completion_result,
            ..
        } => Some(StartedInputs {
            input: input.clone(),
            header: header.clone(),
            memo: memo.clone(),
            search_attributes: search_attributes.clone(),
            links: links.clone(),
            cron_schedule: cron_schedule
                .clone()
                .filter(|schedule| !schedule.is_empty()),
            last_completion_result: last_completion_result.clone(),
        }),
        _ => None,
    }
}

/// The run a close names as the next in its workflow's chain: a
/// continue-as-new's successor, or the run a retry or cron close starts. `None`
/// for any other event.
pub fn next_run(kind: &HistoryEventKind) -> Option<RunId> {
    match kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew { new_run_id, .. } => Some(*new_run_id),
        HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionFailed {
            new_execution_run_id,
            ..
        }
        | HistoryEventKind::WorkflowExecutionTimedOut {
            new_execution_run_id,
            ..
        } => *new_execution_run_id,
        _ => None,
    }
}

/// Whether the run retries after failing with `failure` at `now`, and the
/// retry state its close records: v1.31.0's `GetRetryBackoffDuration`
/// (`workflow/mutable_state_impl.go:1630-1649` @ v1.31.0). A run with no policy
/// does not retry (`RetryPolicyNotSet`). Otherwise the decision is v1.31.0's
/// `getBackoffInterval`, the function its activity retries use too
/// (`retry.go:32-113`), here the runtime's port of it,
/// [`evaluate_activity_retry`], with the expiration of the whole chain: the
/// first run's start plus the execution timeout.
///
/// `Some(backoff)` means the run retries after `backoff`, recorded as
/// `InProgress`. The existing runtime decides with its own exponential formula
/// and ignores an application failure's `next_retry_delay`; v1.31.0 honours
/// it, and so does this.
pub fn workflow_retry(
    state: &WorkflowState,
    failure: &ActivityFailure,
    now: OffsetDateTime,
) -> (Option<Duration>, RetryState) {
    let Some(policy) = state.retry_policy.as_ref() else {
        return (None, RetryState::RetryPolicyNotSet);
    };
    let expiration = execution_expiration(state);
    match evaluate_activity_retry(policy, state.attempt, failure, now, expiration) {
        RetryDecision::Retry { backoff, .. } => (Some(backoff), RetryState::InProgress),
        RetryDecision::Exhausted { reason } => (
            None,
            match reason {
                RetryExhaustedReason::NonRetryableFailure => RetryState::NonRetryableFailure,
                RetryExhaustedReason::MaximumAttemptsReached => RetryState::MaximumAttemptsReached,
                RetryExhaustedReason::Timeout => RetryState::Timeout,
            },
        ),
    }
}

/// When the workflow's whole chain expires: the first run's start plus the
/// execution timeout, as v1.31.0 sets `WorkflowExecutionExpirationTime` once
/// and carries it down the chain (`common/util.go:550-561`, `retry.go:327-330`
/// @ v1.31.0). `None` without an execution timeout.
pub fn execution_expiration(state: &WorkflowState) -> Option<OffsetDateTime> {
    state
        .workflow_execution_timeout
        .filter(|timeout| timeout.is_positive())
        .map(|timeout| {
            deadline_after(
                state.first_run_started_at.unwrap_or(state.started_at),
                timeout,
            )
        })
}

/// How long until the cron schedule's next time after the run's execution
/// time, from `now`: v1.31.0's `GetCronBackoffDuration`
/// (`mutable_state_impl.go:1651-1657` @ v1.31.0), using the runtime's port of
/// `GetBackoffForNextSchedule`. `None` without a schedule, or when the
/// schedule has no next time; v1.31.0's `NoBackoff` then ends the chain.
pub fn cron_backoff(
    state: &WorkflowState,
    schedule: Option<&str>,
    now: OffsetDateTime,
) -> Option<Duration> {
    let schedule = schedule.filter(|schedule| !schedule.is_empty())?;
    tokeira_runtime::cron_backoff_for_next_schedule(schedule, execution_time(state), now).ok()
}

/// When the run began executing: its start, after any first-task delay
/// (v1.31.0's `ExecutionTime`).
fn execution_time(state: &WorkflowState) -> OffsetDateTime {
    deadline_after(
        state.started_at,
        state.workflow_start_delay.unwrap_or(Duration::ZERO),
    )
}

/// The start of the run a retry or cron close names, for the closed run
/// `state`, its started event's `started` inputs and its `close` event; `None`
/// when `close` names no such run, or the delay cannot be worked out again
/// (which the close's own decision rules out).
///
/// It follows v1.31.0's `SetupNewWorkflowForRetryOrCron` (`retry.go:155-345`
/// @ v1.31.0) field by field:
/// - a retry is attempt `n + 1` and keeps the run's completion callbacks,
///   which its close left unfired; a cron run is attempt 1 and keeps none,
///   since its predecessor's close fired them (`:233-239`);
/// - a retry after a failure carries no last result; a cron run carries the
///   run's result, or after a failure or timeout the result the run started
///   with; a successor after a run timeout carries that started result too
///   (`handleRetry`, `handleCron`,
///   `workflow_task_completed_handler.go:1354-1364,1396-1398`;
///   `timer_queue_active_task_executor.go:743-754` @ v1.31.0);
/// - the first task waits the retry or cron delay, raised to the minimum
///   interval between runs of a chain (`ContinueAsNewMinBackoff`);
/// - no user metadata is carried: v1.31.0's new start request has none.
///
/// The existing runtime's builders (`runtime/workflow_task.rs`,
/// `build_retry_successor_start`, `build_cron_successor_start`) also carry
/// user metadata on both and completion callbacks on a cron run; v1.31.0
/// carries neither, and this follows v1.31.0. Worker versioning is outside the
/// spike, so no versioning is inherited.
///
/// The request id is keyed on (predecessor, successor), as the existing
/// runtime keys it, so a repeated start is answered by the run it already
/// started.
pub fn retry_or_cron_start(
    state: &WorkflowState,
    started: &StartedInputs,
    close: &HistoryEvent,
    now: OffsetDateTime,
) -> Option<StartRequest> {
    let (successor_run_id, initiator, retry_class, continued_failure, last_completion_result) =
        match &close.kind {
            HistoryEventKind::WorkflowExecutionCompleted {
                new_execution_run_id: Some(id),
                result,
                ..
            } => (
                *id,
                ContinueAsNewInitiator::CronSchedule,
                None,
                None,
                Some(result.clone()),
            ),
            HistoryEventKind::WorkflowExecutionFailed {
                new_execution_run_id: Some(id),
                failure,
                retry_state,
                ..
            } => {
                if *retry_state == RetryState::InProgress {
                    (
                        *id,
                        ContinueAsNewInitiator::Retry,
                        Some(failure::retry_class(failure)),
                        Some(failure.clone()),
                        None,
                    )
                } else {
                    (
                        *id,
                        ContinueAsNewInitiator::CronSchedule,
                        None,
                        Some(failure.clone()),
                        started.last_completion_result.clone(),
                    )
                }
            }
            HistoryEventKind::WorkflowExecutionTimedOut {
                new_execution_run_id: Some(id),
                retry_state,
                ..
            } => (
                *id,
                if *retry_state == RetryState::InProgress {
                    ContinueAsNewInitiator::Retry
                } else {
                    ContinueAsNewInitiator::CronSchedule
                },
                Some(ActivityFailure::Timeout(failure::START_TO_CLOSE)),
                Some(failure::run_timeout()),
                started.last_completion_result.clone(),
            ),
            _ => return None,
        };
    let retry = initiator == ContinueAsNewInitiator::Retry;
    let backoff = if retry {
        let class = retry_class?;
        workflow_retry(state, &class, close.happened_at).0?
    } else {
        cron_backoff(state, started.cron_schedule.as_deref(), close.happened_at)?
    };
    let first_task_delay =
        continue_as_new_min_backoff(Some(backoff), close.happened_at - execution_time(state));
    let (root_workflow_id, root_run_id) = root_identity(state);
    Some(StartRequest {
        run_key: RunKey::derive(state.namespace_id, &state.workflow_id, successor_run_id),
        advice_policy: tokeira_runtime::continue_as_new_advice_policy(),
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: successor_run_id,
        workflow_type: state.workflow_type.clone(),
        task_queue: state.task_queue.clone(),
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
        versioning_override: None,
        workflow_start_delay: first_task_delay,
        completion_callbacks: if retry {
            state.completion_callbacks.clone()
        } else {
            Vec::new()
        },
        user_metadata: None,
        links: started.links.clone(),
        on_conflict_options: None,
        priority: state.priority.clone(),
        input: started.input.clone(),
        header: started.header.clone(),
        memo: started.memo.clone(),
        search_attributes: started.search_attributes.clone(),
        workflow_execution_timeout: state.workflow_execution_timeout,
        workflow_run_timeout: state.workflow_run_timeout,
        workflow_task_timeout: state.workflow_task_timeout,
        retry_policy: state.retry_policy.clone(),
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        initiator: Some(initiator),
        attempt: if retry { state.attempt + 1 } else { 1 },
        continued_execution_run_id: Some(state.run_id),
        first_execution_run_id: Some(state.first_execution_run_id.unwrap_or(state.run_id)),
        // A retrying or cron child is still its parent's child; the parent is
        // told only when the whole chain ends.
        parent_run_key: state.parent_run_key,
        parent_workflow_id: state.parent_workflow_id.clone(),
        parent_run_id: state.parent_run_id,
        parent_namespace_id: state.parent_namespace_id,
        parent_namespace_name: state.parent_namespace_name.clone(),
        parent_initiated_event_id: state.parent_initiated_event_id,
        root_workflow_id,
        root_run_id,
        // A chain's next run is its own original run. v1.31.0 builds every
        // successor's started event (continue-as-new, retry, cron) with the new
        // run's id here (`AddWorkflowExecutionStartedEventWithOptions`,
        // `workflow/mutable_state_impl.go:2730-2737`;
        // `historybuilder/event_factory.go:70` @ v1.31.0); only a reset run
        // names another, which is how `IsResetRun` (:1022-1025 there) tells it
        // apart. The existing runtime's builders carry the first run's id
        // forward, so their successors read as reset runs; this follows
        // v1.31.0.
        original_execution_run_id: Some(successor_run_id),
        continued_failure,
        last_completion_result,
        first_run_started_at: Some(state.first_run_started_at.unwrap_or(state.started_at)),
        request: RequestContext {
            request_id: RequestId(format!(
                "{}:{}:{}",
                if retry {
                    "workflow-retry"
                } else {
                    "cron-successor"
                },
                state.run_id.0,
                successor_run_id.0
            )),
            caller_identity: None,
            principal: None,
            received_at: now,
        },
        now,
        client_cron_schedule: None,
        cron_schedule: started.cron_schedule.clone(),
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    })
}

/// Root identity propagates only within a child lineage; a top-level run is
/// its own root.
fn root_identity(state: &WorkflowState) -> (Option<tokeira_types::WorkflowId>, Option<RunId>) {
    if state.parent_run_key.is_some() {
        (state.root_workflow_id.clone(), state.root_run_id)
    } else {
        (None, None)
    }
}

/// The successor's start, for the closed run `state` whose close event is
/// `close`; `None` when `close` is not a continue-as-new.
///
/// The request id is keyed on (predecessor, successor), so a repeated start
/// (a retry, or a delivery racing a lookup that started it first) is answered
/// by the run it already started.
pub fn continue_as_new_start(
    state: &WorkflowState,
    close: &HistoryEvent,
    links: Vec<Link>,
    now: OffsetDateTime,
) -> Option<StartRequest> {
    let HistoryEventKind::WorkflowExecutionContinuedAsNew {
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
        ..
    } = &close.kind
    else {
        return None;
    };
    let successor_run_id = *new_run_id;
    // The chain's origin carries forward, so execution-level timeouts and
    // lineage span the whole chain; the first run seeds it with its own.
    let first_execution_run_id = Some(state.first_execution_run_id.unwrap_or(state.run_id));
    let first_run_started_at = Some(state.first_run_started_at.unwrap_or(state.started_at));
    let (root_workflow_id, root_run_id) = root_identity(state);
    Some(StartRequest {
        run_key: RunKey::derive(state.namespace_id, &state.workflow_id, successor_run_id),
        advice_policy: tokeira_runtime::continue_as_new_advice_policy(),
        namespace_id: state.namespace_id,
        workflow_id: state.workflow_id.clone(),
        run_id: successor_run_id,
        workflow_type: workflow_type.clone(),
        // An empty queue means the predecessor's.
        task_queue: if task_queue.0.is_empty() {
            state.task_queue.clone()
        } else {
            task_queue.clone()
        },
        deployment: state.deployment.clone(),
        build_id: state.build_id.clone(),
        versioning_override: None,
        workflow_start_delay: *backoff_start_interval,
        // Completion callbacks and priority survive the hop
        // (`workflow/mutable_state_impl.go:2480,2573` @ v1.31.0).
        completion_callbacks: state.completion_callbacks.clone(),
        user_metadata: state.user_metadata.clone(),
        links,
        on_conflict_options: None,
        priority: state.priority.clone(),
        input: input.clone(),
        header: header.clone(),
        memo: memo.clone(),
        search_attributes: search_attributes.clone(),
        workflow_execution_timeout: *workflow_execution_timeout,
        workflow_run_timeout: *workflow_run_timeout,
        workflow_task_timeout: *workflow_task_timeout,
        retry_policy: retry_policy.clone(),
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        initiator: Some(*initiator),
        attempt: 1,
        continued_execution_run_id: Some(state.run_id),
        first_execution_run_id,
        // A child that continues as new is still its parent's child, which is
        // told only when the whole chain ends.
        parent_run_key: state.parent_run_key,
        parent_workflow_id: state.parent_workflow_id.clone(),
        parent_run_id: state.parent_run_id,
        parent_namespace_id: state.parent_namespace_id,
        parent_namespace_name: state.parent_namespace_name.clone(),
        parent_initiated_event_id: state.parent_initiated_event_id,
        root_workflow_id,
        root_run_id,
        // Its own id, as for a retry or cron run (see `retry_or_cron_start`).
        original_execution_run_id: Some(successor_run_id),
        continued_failure: state.close_failure.clone(),
        // The close event holds the result a cron chain carries forward.
        last_completion_result: last_completion_result.clone(),
        first_run_started_at,
        request: RequestContext {
            request_id: RequestId(format!(
                "continue-as-new:{}:{}",
                state.run_id.0, successor_run_id.0
            )),
            caller_identity: None,
            principal: None,
            received_at: now,
        },
        now,
        client_cron_schedule: None,
        cron_schedule: cron_schedule.clone(),
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: successor_versioning_info.clone(),
    })
}

/// The continuation a workflow task's close command calls for, decided as
/// v1.31.0's `handleCommandCompleteWorkflow` and `handleCommandFailWorkflow`
/// decide it (`workflow_task_completed_handler.go:723-736,782-817` @
/// v1.31.0): a failure retries first; a failure that does not retry, or a
/// completion, then continues on the cron schedule.
#[derive(Debug, Clone, PartialEq)]
pub enum Continuation {
    /// No successor. `retry_state` is what a failure's close records.
    Ends {
        /// The failed close's retry state; `None` for a completion.
        retry_state: Option<RetryState>,
    },
    /// The run retries.
    Retry,
    /// The run continues on its cron schedule after `backoff`.
    Cron {
        /// The wait before the successor's first workflow task.
        backoff: Duration,
        /// The failed close's retry state; `RetryPolicyNotSet` for a
        /// completion, which records none.
        retry_state: RetryState,
    },
}

/// What a workflow task's `CompleteWorkflow` (`failure` is `None`) or
/// `FailWorkflow` (`failure` is the workflow's) calls for at `now`, for a run
/// started with the cron schedule `cron_schedule`.
pub fn close_continuation(
    state: &WorkflowState,
    cron_schedule: Option<&str>,
    failure: Option<&Payload>,
    now: OffsetDateTime,
) -> Continuation {
    let retry_state = match failure {
        Some(failure) => {
            let (backoff, retry_state) = workflow_retry(state, &failure::retry_class(failure), now);
            if backoff.is_some() {
                return Continuation::Retry;
            }
            Some(retry_state)
        }
        None => None,
    };
    match cron_backoff(state, cron_schedule, now) {
        Some(backoff) => Continuation::Cron {
            backoff,
            retry_state: retry_state.unwrap_or(RetryState::RetryPolicyNotSet),
        },
        None => Continuation::Ends { retry_state },
    }
}

/// What a run timeout at `now` calls for, decided as v1.31.0's
/// `executeWorkflowRunTimeoutTask` decides it
/// (`timer_queue_active_task_executor.go:680-697` @ v1.31.0): past the
/// chain's expiration nothing continues and the close records `Timeout`;
/// otherwise the run retries as for a start-to-close timeout failure, and if
/// it does not, continues on its cron schedule. The retry state is the retry
/// decision's either way.
///
/// The existing runtime records `Timeout` for any run with a retry policy
/// that does not retry, and does not check the policy's non-retryable types;
/// v1.31.0 records the decision's own state (`MaximumAttemptsReached`, ...),
/// and this follows v1.31.0.
pub fn timeout_continuation(
    state: &WorkflowState,
    cron_schedule: Option<&str>,
    now: OffsetDateTime,
) -> Continuation {
    if execution_expiration(state).is_some_and(|expiration| expiration <= now) {
        return Continuation::Ends {
            retry_state: Some(RetryState::Timeout),
        };
    }
    let (backoff, retry_state) = workflow_retry(
        state,
        &ActivityFailure::Timeout(failure::START_TO_CLOSE),
        now,
    );
    if backoff.is_some() {
        return Continuation::Retry;
    }
    match cron_backoff(state, cron_schedule, now) {
        Some(backoff) => Continuation::Cron {
            backoff,
            retry_state,
        },
        None => Continuation::Ends {
            retry_state: Some(retry_state),
        },
    }
}
