//! How a workflow goes on in another run: when it continues as new, as the next attempt under its
//! retry policy, or at the next time of its cron schedule.
//!
//! Whether a close has a next run is decided before it, by the completion of a worker
//! ([`completion_command`]) or by the timeout of the run. The close event names that run, and
//! whoever commits the close starts it in the same record ([`next_run`]). So nobody finds the
//! workflow without a run in between, and no crash can lose the next one.

use anyhow::{Context as _, Result, ensure};
use prost::Message as _;
use tokeira_chasm::{ChasmError, EngineComponent as _, VersionedTransition};
use tokeira_kernel::{
    Command, CronContinuation, RetryContinuation, Transition, WorkflowCommand,
    WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    ContinueAsNewError, KernelRejected,
    chasm::{NewExecution, TransitionContext},
    decisions::{
        SuccessorPlan, SuccessorStartedEvent, refuse_continue_as_new,
        resolve_continue_as_new_timeouts, started_event_inputs, successor_start_after,
    },
};
use tokeira_types::{RunId, Uuid};

use super::{FastPath, WorkflowRun, execution_key, rejection, state_of};
use crate::{
    successor::{Continuation, close_continuation, continues, successor_start},
    workflow::WorkflowError,
};

/// The run that the close of `run` names, ready to begin together with that close. `None` if
/// `run` hasn't closed, or if it was the last one.
pub(super) fn next_run(fast: &FastPath, run: &WorkflowRun) -> Result<Option<NewExecution>> {
    let Some(close) = run.close_event()? else {
        return Ok(None);
    };
    if continues(&close.kind) != Some(true) {
        return Ok(None);
    }
    let Some(start) = successor_start(state_of(run)?, started_with(run)?, &close)? else {
        return Ok(None);
    };
    let request = &start.request;
    let key = execution_key(request.namespace_id, &request.workflow_id, request.run_id);
    let mut next = WorkflowRun::from_data(fast.initial(request, Some(run))?);
    let now = fast.engine.now();
    let mut ctx = TransitionContext::new(key.clone(), VersionedTransition::default(), now);
    next.start_successor(start, &mut ctx).map_err(rejection)?;
    Ok(Some(NewExecution {
        key,
        data: next.into_data().encode_to_vec(),
        // A repeated start is looked up in the run's own data.
        request_id: None,
        tasks: ctx.take_staged_tasks(),
        visibility: None,
    }))
}

/// Whether a worker closes the run with `command`.
pub(super) fn closes(command: &WorkflowCommand) -> bool {
    matches!(
        command.semantic_command(),
        WorkflowCommand::CompleteWorkflow { .. }
            | WorkflowCommand::FailWorkflow { .. }
            | WorkflowCommand::ContinueAsNew { .. }
            | WorkflowCommand::CancelWorkflow { .. }
    )
}

/// The command for a worker's completion, with how `run` goes on if the completion closes it.
///
/// v1.32.0 acts on the first command that closes the run, and ignores any later one
/// (`workflow_task_completed_handler.go:797-831,852-886,1043-1078 @ v1.32.0`).
///
/// `fault` is what the edge has found wrong with a continue-as-new. If there is anything wrong
/// with it, the plan is in the answer, and [`refuse_successor`] refuses the completion with it
/// once the kernel has judged what comes before that command.
pub(super) fn completion_command(
    run: &WorkflowRun,
    mut req: WorkflowTaskCompletedRequest,
    fault: Option<ContinueAsNewError>,
) -> Result<(Command, Option<SuccessorPlan>)> {
    let close = req.commands.iter().position(closes);
    let continues_as_new = close.is_some_and(|index| {
        matches!(
            req.commands[index].semantic_command(),
            WorkflowCommand::ContinueAsNew { .. }
        )
    });
    // Without this the run would continue with something that v1.32.0 refuses.
    ensure!(
        fault.is_none() || continues_as_new,
        "a completion has a faulty continue-as-new, and closes the run in another way"
    );
    let Some(index) = close else {
        return Ok((Command::WorkflowTaskCompleted(req), None));
    };
    let state = state_of(run)?;
    let refused = refuse_continue_as_new(&mut req, index, &state.workflow_type.0, fault);
    if refused.is_some() {
        return Ok((Command::WorkflowTaskCompleted(req), refused));
    }
    let failure = match req.commands[index].semantic_command_mut() {
        WorkflowCommand::ContinueAsNew {
            workflow_run_timeout,
            workflow_task_timeout,
            ..
        } => {
            // The next run is started from the close event, so the event has the timeouts that
            // apply. For a run without a timeout it has a zero, as in v1.32.0
            // (`command_attr_validator.go:435-445 @ v1.32.0`).
            let (run, task) = resolve_continue_as_new_timeouts(
                state,
                *workflow_run_timeout,
                *workflow_task_timeout,
            );
            *workflow_run_timeout = Some(run.unwrap_or_default());
            *workflow_task_timeout = task;
            return Ok((Command::WorkflowTaskCompleted(req), None));
        }
        WorkflowCommand::CompleteWorkflow { .. } => None,
        WorkflowCommand::FailWorkflow { failure } => Some(failure.clone()),
        _ => return Ok((Command::WorkflowTaskCompleted(req), None)),
    };
    let started = started_with(run)?;
    let new_run_id = RunId(Uuid::new_v4());
    let retry_continuation = match close_continuation(state, &started, failure.as_ref(), req.now) {
        Continuation::Retry => RetryContinuation::Retry { new_run_id },
        Continuation::Cron {
            backoff,
            retry_state,
        } => {
            let command = Command::WorkflowTaskCompletedWithCron {
                request: req,
                cron_continuation: CronContinuation {
                    failure_retry_state: retry_state,
                    new_run_id,
                    first_workflow_task_backoff: backoff,
                    input: started.input,
                    cron_schedule: started.cron_schedule.unwrap_or_default(),
                },
            };
            return Ok((command, None));
        }
        // The kernel has to hear this. Otherwise it records that the failure is tried again.
        Continuation::Ends {
            retry_state: Some(retry_state),
        } => RetryContinuation::Terminal { retry_state },
        Continuation::Ends { retry_state: None } => {
            return Ok((Command::WorkflowTaskCompleted(req), None));
        }
    };
    let command = Command::WorkflowTaskCompletedWithRetry {
        request: req,
        retry_continuation,
    };
    Ok((command, None))
}

/// Refuse a completion with a faulty continue-as-new. `closing` is what the kernel would make of
/// it. The refusal quotes from the event in there, and nothing is written.
pub(super) fn refuse_successor(
    closing: &Transition,
    refused: Option<&SuccessorPlan>,
) -> Result<(), WorkflowError> {
    let Some(plan) = refused else {
        return Ok(());
    };
    let (state, events) = (&closing.next_state, &closing.history_events);
    let Err(error) = successor_start_after(state, events, Some(plan), state.started_at) else {
        return Ok(());
    };
    Err(match error.downcast::<KernelRejected>() {
        Ok(KernelRejected(reject)) => WorkflowError::Rejected(reject),
        Err(error) => WorkflowError::Chasm(ChasmError::Internal(error.to_string())),
    })
}

/// What the start of `run` has brought that its next run needs.
fn started_with(run: &WorkflowRun) -> Result<SuccessorStartedEvent> {
    let first = run.event(1)?.context("a run has no start event")?;
    started_event_inputs(&first)
}
