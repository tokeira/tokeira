//! The next run of a chain: which closes have one, and how it starts.
//!
//! Three closes name a next run. A continue-as-new names it in its own event. A retry or cron
//! close records the run's real outcome (completed, failed or timed out) with
//! `new_execution_run_id` set, and the next run is a fresh one. v1.32.0 creates it in the
//! close's own transaction (`SetupNewWorkflowForRetryOrCron`,
//! `service/history/workflow/retry.go:116-345` @ v1.32.0). Here both go into one record of
//! the log, so that no crash can part them.
//!
//! The rules are the normal engine's ([`tokeira_runtime::decisions`]): which close continues,
//! after what delay, and what the next run's start holds. This module holds only what the
//! fast path adds to them.
//!
//! **The close decides, and the start is read from it.** A worker's completion and a timer's
//! timeout both end in a close event, and whoever commits the close asks
//! [`successor_start`] for the start that belongs to it. It works the plan out from the
//! closed run, the run's started event and the close event. A close doesn't change what the
//! decision read (the attempt, the policy, the chain's deadline), and the kernel stamps the
//! close event with the time of the decision, so the plan is the one that the close was
//! decided by.

use anyhow::{Result, anyhow, bail};
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    HistoryEvent, HistoryEventKind, RetryState, StartRequest, WorkflowState, deadline_after,
};
use tokeira_runtime::{
    chain_goes_on,
    decisions::{
        SuccessorCause, SuccessorPlan, SuccessorStartedEvent, SuccessorTiming,
        successor_start_after, workflow_retry, workflow_run_timeout_failure,
    },
};
use tokeira_types::Payload;

/// Whether a close event leaves the workflow running in a new run: a
/// continue-as-new, or a retry or cron close. `None` for an event that does not
/// close a run. Such a close does not resolve the parent's pending child; the
/// last run's close does (`transfer_queue_active_task_executor.go:374-509` @
/// v1.32.0).
pub fn continues(kind: &HistoryEventKind) -> Option<bool> {
    match kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => Some(true),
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
        } => Some(new_execution_run_id.is_some()),
        HistoryEventKind::WorkflowExecutionCanceled { .. }
        | HistoryEventKind::WorkflowExecutionTerminated { .. } => Some(false),
        _ => None,
    }
}

/// How long until the cron schedule's next time after the run's execution time,
/// from `now`; `None` without a schedule, or when the schedule has no next time,
/// which ends the chain (`GetCronBackoffDuration`,
/// `service/history/workflow/mutable_state_impl.go:1786-1794` @ v1.32.0).
fn cron_backoff(
    state: &WorkflowState,
    started: &SuccessorStartedEvent,
    now: OffsetDateTime,
) -> Option<Duration> {
    let schedule = started
        .cron_schedule
        .as_deref()
        .filter(|schedule| !schedule.is_empty())?;
    let execution_time = deadline_after(
        state.started_at,
        state.workflow_start_delay.unwrap_or(Duration::ZERO),
    );
    tokeira_runtime::cron_backoff_for_next_schedule(schedule, execution_time, now)
}

/// The continuation a close calls for.
#[derive(Debug, Clone, PartialEq)]
pub enum Continuation {
    /// No next run. `retry_state` is what a failure's close records.
    Ends {
        /// The failed close's retry state; `None` for a completion.
        retry_state: Option<RetryState>,
    },
    /// The run retries.
    Retry,
    /// The run continues on its cron schedule after `backoff`.
    Cron {
        /// The wait before the next run's first workflow task.
        backoff: Duration,
        /// The failed close's retry state; `RetryPolicyNotSet` for a
        /// completion, which records none.
        retry_state: RetryState,
    },
}

/// What a workflow task's `CompleteWorkflow` (`failure` is `None`) or
/// `FailWorkflow` (`failure` is the workflow's) calls for at `now`: a failure
/// retries first; one that does not retry, or a completion, then continues on
/// the cron schedule (`handleCommandCompleteWorkflow`,
/// `handleCommandFailWorkflow`,
/// `service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:832-849,887-919`
/// @ v1.32.0).
pub fn close_continuation(
    state: &WorkflowState,
    started: &SuccessorStartedEvent,
    failure: Option<&Payload>,
    now: OffsetDateTime,
) -> Continuation {
    let declined = match failure {
        Some(failure) => match workflow_retry(state, failure, started.recorded_expiration, now) {
            Ok(_) => return Continuation::Retry,
            Err(retry_state) => Some(retry_state),
        },
        None => None,
    };
    match cron_backoff(state, started, now) {
        Some(backoff) => Continuation::Cron {
            backoff,
            retry_state: declined.unwrap_or(RetryState::RetryPolicyNotSet),
        },
        None => Continuation::Ends {
            retry_state: declined,
        },
    }
}

/// What a run timeout at `now` calls for: past the chain's deadline nothing
/// continues and the close records `Timeout`; otherwise the run retries as for a
/// timeout failure, and if it does not, continues on its cron schedule. The
/// close keeps why there is no retry either way
/// (`executeWorkflowRunTimeoutTask`,
/// `service/history/timer_queue_active_task_executor.go:680-719` @ v1.32.0).
pub fn timeout_continuation(
    state: &WorkflowState,
    started: &SuccessorStartedEvent,
    now: OffsetDateTime,
) -> Continuation {
    if !chain_goes_on(state.execution_expiration(started.recorded_expiration), now) {
        return Continuation::Ends {
            retry_state: Some(RetryState::Timeout),
        };
    }
    close_continuation(state, started, Some(&workflow_run_timeout_failure()), now)
}

/// The start of a chain's next run.
#[derive(Debug, Clone)]
pub struct SuccessorStart {
    /// The start the kernel applies.
    pub request: StartRequest,
    /// The chain's deadline, which every run of the chain records unchanged
    /// (`WorkflowExecutionExpirationTime`,
    /// `service/history/workflow/retry.go:305-308` @ v1.32.0); `None` for a chain
    /// with no execution timeout.
    pub expiration: Option<OffsetDateTime>,
}

/// The start of the run that `close` names, for the closed run `state` that was
/// started with `started`; `None` when `close` names no run.
///
/// The builders are the normal engine's, with one difference. That engine
/// copies the completion callbacks into a cron chain's next run as well; v1.32.0 copies
/// them only into a retry (`service/history/workflow/retry.go:191-197` @
/// v1.32.0), because a cron run's own close delivered them. They are cleared
/// here.
///
/// The next run starts when the close happened, as in v1.32.0, and later by as many
/// nanoseconds as the close's event ID says. The edge makes an event's task ID of its time
/// and its event ID, and the event IDs begin at 1 again. At the very same time the first task
/// IDs of the next run would be lower than that of the close, but they have to grow along the
/// chain (`TestWorkflowContinueAsNewTaskID`, `tests/continue_as_new_test.go` @ v1.32.0).
pub fn successor_start(
    state: &WorkflowState,
    started: SuccessorStartedEvent,
    close: &HistoryEvent,
) -> Result<Option<SuccessorStart>> {
    let decided_at = close.happened_at;
    let started = Box::new(started);
    let retry = |started: Box<SuccessorStartedEvent>, failure: &Payload, cause| match workflow_retry(
        state,
        failure,
        started.recorded_expiration,
        decided_at,
    ) {
        Ok(backoff) => Ok(SuccessorPlan::Retry {
            started,
            timing: SuccessorTiming {
                now: decided_at,
                backoff,
            },
            cause,
        }),
        Err(declined) => Err(anyhow!(
            "event {} retries the run, but its retry is now declined: {declined:?}",
            close.event_id
        )),
    };
    let cron = |started: Box<SuccessorStartedEvent>, cause| {
        let backoff = cron_backoff(state, &started, decided_at).ok_or_else(|| {
            anyhow!(
                "event {} continues a cron chain that has no next time",
                close.event_id
            )
        })?;
        anyhow::Ok(SuccessorPlan::Cron {
            started,
            timing: SuccessorTiming {
                now: decided_at,
                backoff,
            },
            cause,
        })
    };
    let plan = match &close.kind {
        HistoryEventKind::WorkflowExecutionContinuedAsNew { .. } => SuccessorPlan::ContinueAsNew {
            links: started.links.clone(),
            recorded_expiration: started.recorded_expiration,
            // A zero and an absent execution timeout both mean no limit, and only
            // the predecessor's start still tells them apart; the successor's
            // start repeats the one it had.
            zero_execution_timeout: started.workflow_execution_timeout == Some(Duration::ZERO),
        },
        HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id: Some(_),
            ..
        } => cron(started, SuccessorCause::WorkflowTask)?,
        HistoryEventKind::WorkflowExecutionFailed {
            new_execution_run_id: Some(_),
            failure,
            retry_state,
            ..
        } => {
            if *retry_state == RetryState::InProgress {
                retry(started, failure, SuccessorCause::WorkflowTask)?
            } else {
                cron(started, SuccessorCause::WorkflowTask)?
            }
        }
        HistoryEventKind::WorkflowExecutionTimedOut {
            new_execution_run_id: Some(_),
            retry_state,
            ..
        } => {
            if *retry_state == RetryState::InProgress {
                retry(
                    started,
                    &workflow_run_timeout_failure(),
                    SuccessorCause::RunTimeout,
                )?
            } else {
                cron(started, SuccessorCause::RunTimeout)?
            }
        }
        _ => return Ok(None),
    };
    let starts_at = decided_at + Duration::nanoseconds(close.event_id);
    let Some(mut request) =
        successor_start_after(state, std::slice::from_ref(close), Some(&plan), starts_at)?
    else {
        bail!("event {} names no next run to start", close.event_id);
    };
    request.run_key = request.run_key.on_fast_path();
    if matches!(plan, SuccessorPlan::Cron { .. }) {
        request.completion_callbacks.clear();
    }
    Ok(Some(SuccessorStart {
        request,
        expiration: state.execution_expiration(plan.recorded_expiration()),
    }))
}
