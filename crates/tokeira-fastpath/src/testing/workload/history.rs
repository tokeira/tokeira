//! What the history of a run says, in the events' older and newer forms.

use std::{collections::BTreeSet, time::Duration};

use time::OffsetDateTime;
use tokeira_kernel::{
    HistoryEventKind as Kind, UpdateEventOutcome, UpdateProtocolBody, WorkflowCommand,
    WorkflowState, WorkflowTaskType,
};
use tokeira_runtime::UpdateOutcome;
use tokeira_types::{RunKey, WorkflowTaskToken};

use crate::testing::truth::{Version, Workflow, causes::child_of};

/// The end of the update `update_id`, if a worker has taken it on and has said something since.
pub(super) fn outcome_of(
    it: &Workflow,
    version: &Version,
    update_id: &str,
) -> Option<UpdateOutcome> {
    let mut events = it.history[..version.events].iter();
    events.find_map(|event| match &event.kind {
        Kind::WorkflowExecutionUpdateCompleted {
            update_id: id,
            result,
            accepted_event_id,
        } if id == update_id => Some(UpdateOutcome::Completed {
            accepted_event_id: *accepted_event_id,
            result: result.clone(),
        }),
        Kind::WorkflowExecutionUpdateCompletedV2 {
            update_id: id,
            accepted_event_id,
            outcome: UpdateEventOutcome::Success(result),
            ..
        }
        | Kind::WorkflowExecutionUpdateCompletedV3 {
            update_id: id,
            accepted_event_id,
            outcome: UpdateEventOutcome::Success(result),
            ..
        } if id == update_id => Some(UpdateOutcome::Completed {
            accepted_event_id: *accepted_event_id,
            result: result.clone(),
        }),
        _ => None,
    })
}

/// The update that `kind` says a worker has taken on.
fn accepted(kind: &Kind) -> Option<&String> {
    match kind {
        Kind::WorkflowExecutionUpdateAccepted { update_id, .. }
        | Kind::WorkflowExecutionUpdateAcceptedV2 { update_id, .. } => Some(update_id),
        _ => None,
    }
}

pub(super) fn is_accepted(it: &Workflow, version: &Version, update_id: &str) -> bool {
    it.has(version, |kind| {
        accepted(kind).is_some_and(|id| id == update_id)
    })
}

/// Whether `it` has at `version` what the worker of the task `token` has said with `commands`: the
/// end of the task, and after that something for each of them, in their order.
pub(super) fn has_done(
    it: &Workflow,
    version: &Version,
    token: &WorkflowTaskToken,
    commands: &[WorkflowCommand],
) -> bool {
    let since = usize::try_from(token.started_event_id).expect("it is a number of an event");
    let events = it.history.get(since..version.events).unwrap_or_default();
    let mut events = events.iter().map(|event| &event.kind);
    let mut commands = commands.iter().filter(|it| !is_refusal(it)).peekable();
    let is_over = matches!(events.next(), Some(Kind::WorkflowTaskCompleted { started_event_id, .. })
        if *started_event_id == token.started_event_id);
    if !is_over {
        // A task that was only there for an update, and whose worker has refused that, leaves
        // nothing (`skipWorkflowTaskCompletedEvent`, `workflow_task_state_machine.go:687-749`
        // @ v1.32.0).
        let was = |version: &&Version| runs(&version.state, token);
        let task = it.versions.iter().find(was);
        let task = task.and_then(|version| version.state.pending_workflow_task.as_ref());
        let speculative = task.is_some_and(|it| it.task_type == WorkflowTaskType::Speculative);
        return speculative && commands.peek().is_none();
    }
    commands.all(|command| events.any(|kind| shows(kind, command)))
}

/// Whether `command` refuses an update. History never hears of that.
fn is_refusal(command: &WorkflowCommand) -> bool {
    matches!(
        command,
        WorkflowCommand::ProtocolMessage {
            body: UpdateProtocolBody::Rejected { .. },
            ..
        }
    )
}

/// Whether `kind` is what `command` leaves in the history.
fn shows(kind: &Kind, command: &WorkflowCommand) -> bool {
    match command {
        WorkflowCommand::ScheduleActivity { activity_id, .. } => {
            matches!(kind, Kind::ActivityTaskScheduled { activity_id: id, .. } if id == activity_id)
        }
        WorkflowCommand::StartTimer { timer_id, fire_at } => {
            matches!(kind, Kind::TimerStarted { timer_id: id, fire_at: at, .. }
                if id == timer_id && at == fire_at)
        }
        WorkflowCommand::CancelTimer { timer_id } => {
            matches!(kind, Kind::TimerCanceled { timer_id: id, .. } if id == timer_id)
        }
        WorkflowCommand::StartChildWorkflow {
            child_workflow_id,
            namespace_id,
            ..
        } => child_of(kind) == Some((*namespace_id, child_workflow_id.0.clone())),
        WorkflowCommand::SignalExternalWorkflowExecution {
            target_workflow_id,
            signal_name,
            ..
        } => {
            matches!(kind, Kind::SignalExternalWorkflowExecutionInitiated {
                target_workflow_id: id,
                signal_name: name,
                ..
            } if id == target_workflow_id && name == signal_name)
        }
        WorkflowCommand::RequestCancelExternalWorkflowExecution {
            target_workflow_id, ..
        } => {
            matches!(kind, Kind::RequestCancelExternalWorkflowExecutionInitiated {
                target_workflow_id: id,
                ..
            }
            | Kind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                target_workflow_id: id,
                ..
            } if id == target_workflow_id)
        }
        WorkflowCommand::ProtocolMessage { body, .. } => match body {
            UpdateProtocolBody::Accepted { update_id, .. } => accepted(kind) == Some(update_id),
            UpdateProtocolBody::Completed { update_id, .. } => {
                matches!(kind, Kind::WorkflowExecutionUpdateCompleted { update_id: id, .. }
                    | Kind::WorkflowExecutionUpdateCompletedV2 { update_id: id, .. }
                    | Kind::WorkflowExecutionUpdateCompletedV3 { update_id: id, .. }
                    if id == update_id)
            }
            body => panic!("no worker of a workload sends {body:?}"),
        },
        WorkflowCommand::CompleteWorkflow { .. } => {
            matches!(kind, Kind::WorkflowExecutionCompleted { .. })
        }
        WorkflowCommand::FailWorkflow { .. } => {
            matches!(kind, Kind::WorkflowExecutionFailed { .. })
        }
        WorkflowCommand::ContinueAsNew { new_run_id, .. } => {
            matches!(kind, Kind::WorkflowExecutionContinuedAsNew { new_run_id: id, .. }
                if id == new_run_id)
        }
        command => panic!("no worker of a workload sends {command:?}"),
    }
}

/// Whether the task `token` has failed at `version` of `it`. Only a first attempt leaves an event of
/// that (`workflow_task_state_machine.go:326-332,930-943` @ v1.32.0).
pub(super) fn has_failed(it: &Workflow, version: &Version, token: &WorkflowTaskToken) -> bool {
    let has_an_event = it.has(version, |kind| {
        matches!(kind, Kind::WorkflowTaskFailed { started_event_id, .. }
            if *started_event_id == token.started_event_id)
    });
    !runs(&version.state, token) && (has_an_event || token.attempt > 1)
}

/// Whether the workflow task of `token` runs in `state`.
pub(super) fn runs(state: &WorkflowState, token: &WorkflowTaskToken) -> bool {
    let task = state.pending_workflow_task.as_ref();
    task.is_some_and(|task| {
        task.logical_seq == token.logical_seq
            && task.attempt == token.attempt
            && task.started_event_id == Some(token.started_event_id)
    })
}

/// Whether an event of the kind `kind` waits for another one that says how it has ended.
fn asks(kind: &Kind) -> bool {
    matches!(
        kind,
        Kind::TimerStarted { .. }
            | Kind::ActivityTaskScheduled { .. }
            | Kind::StartChildWorkflowExecutionInitiated { .. }
            | Kind::StartChildWorkflowExecutionInitiatedV2 { .. }
            | Kind::SignalExternalWorkflowExecutionInitiated { .. }
            | Kind::RequestCancelExternalWorkflowExecutionInitiated { .. }
            | Kind::RequestCancelExternalWorkflowExecutionInitiatedWithReason { .. }
    ) || accepted(kind).is_some()
}

/// The event that one of the kind `kind` ends.
pub(super) fn ends(kind: &Kind) -> Option<i64> {
    Some(match kind {
        Kind::TimerFired {
            started_event_id: id,
            ..
        }
        | Kind::TimerCanceled {
            started_event_id: id,
            ..
        }
        | Kind::ActivityTaskCompleted {
            scheduled_event_id: id,
            ..
        }
        | Kind::ActivityTaskFailed {
            scheduled_event_id: id,
            ..
        }
        | Kind::ActivityTaskTimedOut {
            scheduled_event_id: id,
            ..
        }
        | Kind::StartChildWorkflowExecutionFailed {
            initiated_event_id: id,
            ..
        }
        | Kind::ChildWorkflowExecutionCompleted {
            initiated_event_id: id,
            ..
        }
        | Kind::ChildWorkflowExecutionFailed {
            initiated_event_id: id,
            ..
        }
        | Kind::ChildWorkflowExecutionTimedOut {
            initiated_event_id: id,
            ..
        }
        | Kind::ChildWorkflowExecutionTimedOutV2 {
            initiated_event_id: id,
            ..
        }
        | Kind::ChildWorkflowExecutionCanceled {
            initiated_event_id: id,
            ..
        }
        | Kind::ChildWorkflowExecutionTerminated {
            initiated_event_id: id,
            ..
        }
        | Kind::ChildWorkflowExecutionTerminatedV2 {
            initiated_event_id: id,
            ..
        }
        | Kind::ExternalWorkflowExecutionSignaled {
            initiated_event_id: id,
            ..
        }
        | Kind::ExternalWorkflowExecutionSignaledV2 {
            initiated_event_id: id,
            ..
        }
        | Kind::SignalExternalWorkflowExecutionFailed {
            initiated_event_id: id,
            ..
        }
        | Kind::SignalExternalWorkflowExecutionFailedV2 {
            initiated_event_id: id,
            ..
        }
        | Kind::ExternalWorkflowExecutionCancelRequested {
            initiated_event_id: id,
            ..
        }
        | Kind::RequestCancelExternalWorkflowExecutionFailed {
            initiated_event_id: id,
            ..
        }
        | Kind::RequestCancelExternalWorkflowExecutionFailedV2 {
            initiated_event_id: id,
            ..
        }
        | Kind::WorkflowExecutionUpdateCompleted {
            accepted_event_id: id,
            ..
        }
        | Kind::WorkflowExecutionUpdateCompletedV2 {
            accepted_event_id: id,
            ..
        }
        | Kind::WorkflowExecutionUpdateCompletedV3 {
            accepted_event_id: id,
            ..
        } => *id,
        _ => return None,
    })
}

/// Check that whatever has happened to `run` has happened once: no signal is there twice, nothing
/// has ended twice or was never asked for, and no timer has fired early. One may only be late if
/// there `was_trouble` between the time at which it was due and the one at which it fired.
/// `signals` are those that other runs have had. None of them may come here as well.
pub(super) fn adds_up<'a>(
    run: RunKey,
    it: &'a Workflow,
    signals: &mut BTreeSet<&'a str>,
    was_trouble: impl Fn(OffsetDateTime, OffsetDateTime) -> bool,
) {
    let mut open = BTreeSet::new();
    for event in &it.history {
        if asks(&event.kind) {
            open.insert(event.event_id);
        }
        if let Some(asked) = ends(&event.kind) {
            assert!(open.remove(&asked), "{run:?}: {event:?} ends nothing");
        }
        match &event.kind {
            Kind::WorkflowExecutionSignaled { request_id, .. } => {
                let is_new = signals.insert(request_id);
                assert!(is_new, "{run:?}: {event:?} is there twice");
            }
            Kind::TimerFired {
                started_event_id, ..
            } => {
                let Some(Kind::TimerStarted { fire_at, .. }) = it.event(*started_event_id) else {
                    panic!("{run:?}: {event:?} is of no timer");
                };
                let (due, at) = (*fire_at, event.happened_at);
                assert!(due <= at, "{run:?}: {event:?} comes too early");
                let on_time = at - due < Duration::from_secs(1);
                assert!(
                    on_time || was_trouble(due, at),
                    "{run:?}: {event:?} was due at {due:?}"
                );
            }
            _ => {}
        }
    }
}
