//! What the history of a run says, in the events' older and newer forms.

use std::{
    collections::{BTreeSet, HashSet},
    ops::RangeInclusive,
    time::Duration,
};

use time::OffsetDateTime;
use tokeira_kernel::{
    HistoryEventKind as Kind, UpdateEventOutcome, UpdateProtocolBody, WorkflowCommand,
    WorkflowState, WorkflowTaskType,
};
use tokeira_runtime::UpdateOutcome;
use tokeira_types::{LogicalTaskSeq, Payloads, RunKey, WorkflowTaskToken};

use super::answers::Answers;
use crate::testing::truth::{
    Version, Workflow,
    causes::{child_of, policy_of},
};

/// The end of the update `update_id`, if a worker has taken it on and has said something since.
pub(super) fn outcome_of(
    it: &Workflow,
    version: &Version,
    update_id: &str,
) -> Option<UpdateOutcome> {
    let events = it.history[..version.events].iter();
    let mut ends = events.filter_map(|event| completed(&event.kind));
    let (_, accepted_event_id, result) = ends.find(|(id, ..)| *id == update_id)?;
    Some(UpdateOutcome::Completed {
        accepted_event_id,
        result: result.clone(),
    })
}

/// The update that `kind` says a worker has done, the event with which it was taken on, and its
/// result.
fn completed(kind: &Kind) -> Option<(&String, i64, &Payloads)> {
    match kind {
        Kind::WorkflowExecutionUpdateCompleted {
            update_id,
            result,
            accepted_event_id,
        }
        | Kind::WorkflowExecutionUpdateCompletedV2 {
            update_id,
            accepted_event_id,
            outcome: UpdateEventOutcome::Success(result),
            ..
        }
        | Kind::WorkflowExecutionUpdateCompletedV3 {
            update_id,
            accepted_event_id,
            outcome: UpdateEventOutcome::Success(result),
            ..
        } => Some((update_id, *accepted_event_id, result)),
        _ => None,
    }
}

/// The update that `kind` says a worker has taken on.
fn accepted(kind: &Kind) -> Option<&String> {
    match kind {
        Kind::WorkflowExecutionUpdateAccepted { update_id, .. }
        | Kind::WorkflowExecutionUpdateAcceptedV2 { update_id, .. } => Some(update_id),
        _ => None,
    }
}

/// All updates that a worker of `it` has taken on.
pub(super) fn updates_of(it: &Workflow) -> Vec<String> {
    let taken = it.history.iter().filter_map(|event| accepted(&event.kind));
    taken.cloned().collect()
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
    let mut commands = commands.iter().filter(|it| !is_refusal(it)).peekable();
    if !is_completed(it, version, token) {
        // A task that was only there for an update, and whose worker has refused that, leaves
        // nothing (`skipWorkflowTaskCompletedEvent`, `workflow_task_state_machine.go:687-749`
        // @ v1.32.0).
        let was = |version: &&Version| runs(&version.state, token);
        let task = it.versions.iter().find(was);
        let task = task.and_then(|version| version.state.pending_workflow_task.as_ref());
        let speculative = task.is_some_and(|it| it.task_type == WorkflowTaskType::Speculative);
        return speculative && commands.peek().is_none();
    }
    let events = &it.history[after_the_start_of(token) + 1..version.events];
    // What comes after the start of the next task is no longer of this one.
    let events = events.iter().map(|event| &event.kind);
    let mut events = events.take_while(|kind| !matches!(kind, Kind::WorkflowTaskStarted { .. }));
    commands.all(|command| events.any(|kind| shows(kind, command)))
}

/// The index of the event that comes after the start of the task `token`.
fn after_the_start_of(token: &WorkflowTaskToken) -> usize {
    usize::try_from(token.started_event_id).expect("it is a number of an event")
}

/// Whether the history of `it` says at `version` that a worker has done the task `token`. A task
/// that has left nothing doesn't keep the numbers of its events, so the next one can have the same.
fn is_completed(it: &Workflow, version: &Version, token: &WorkflowTaskToken) -> bool {
    let events = &it.history[..version.events];
    let end = events
        .get(after_the_start_of(token))
        .map(|event| &event.kind);
    matches!(end, Some(Kind::WorkflowTaskCompleted { logical_seq, .. })
        if *logical_seq == token.logical_seq)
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
            parent_close_policy,
            ..
        } => {
            child_of(kind) == Some((*namespace_id, child_workflow_id.0.clone()))
                && policy_of(kind) == Some(*parent_close_policy)
        }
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
            UpdateProtocolBody::Completed {
                update_id, result, ..
            } => completed(kind).is_some_and(|(id, _, is)| id == update_id && is == result),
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

/// Which task of `it` has asked for a child with the event `asked`, and how many children the task
/// has asked for before this one.
pub(super) fn task_of_child(it: &Workflow, asked: i64) -> Option<(LogicalTaskSeq, usize)> {
    let task = |kind: &Kind| match kind {
        Kind::StartChildWorkflowExecutionInitiated {
            workflow_task_completed_event_id,
            ..
        }
        | Kind::StartChildWorkflowExecutionInitiatedV2 {
            workflow_task_completed_event_id,
            ..
        } => Some(*workflow_task_completed_event_id),
        _ => None,
    };
    let end = it.event(asked).and_then(task)?;
    let Kind::WorkflowTaskCompleted { logical_seq, .. } = it.event(end)? else {
        return None;
    };
    let before = it.history.iter().filter(|event| event.event_id < asked);
    let before = before
        .filter(|event| task(&event.kind) == Some(end))
        .count();
    Some((*logical_seq, before))
}

/// How the server begins to say why it doesn't take `commands` for the task `token` of `it`, if it
/// doesn't. A worker of a workload can have named something that isn't there after the commands
/// before it. Or it has ended the workflow without having seen every event that has come
/// (`workflow_task_completed_handler.go:801,856,1047` @ v1.32.0).
pub(super) fn mistake_of(
    it: &Workflow,
    token: &WorkflowTaskToken,
    commands: &[WorkflowCommand],
) -> Option<&'static str> {
    let ends = commands.last().is_some_and(|last| {
        matches!(
            last,
            WorkflowCommand::CompleteWorkflow { .. }
                | WorkflowCommand::FailWorkflow { .. }
                | WorkflowCommand::ContinueAsNew { .. }
        )
    });
    let mut versions = it.versions.iter();
    let mut overlooks = || {
        versions
            .any(|version| runs(&version.state, token) && !version.state.buffered_events.is_empty())
    };
    first_mistake(commands).or_else(|| (ends && overlooks()).then_some(OVERLOOKS))
}

/// What the server says to a worker that hasn't seen every event.
pub(super) const OVERLOOKS: &str = "UnhandledCommand";

/// How the server begins to say why the first of `commands` can't be done that can't be done after
/// those before it.
fn first_mistake(commands: &[WorkflowCommand]) -> Option<&'static str> {
    let (mut started, mut cancelled) = (HashSet::new(), HashSet::new());
    commands.iter().find_map(|command| match command {
        WorkflowCommand::StartChildWorkflow {
            child_workflow_id, ..
        } => {
            started.insert(child_workflow_id);
            None
        }
        // `command_attr_validator.go:291-296` @ v1.32.0.
        WorkflowCommand::RequestCancelExternalWorkflowExecution {
            target_workflow_id, ..
        } if started.contains(target_workflow_id) => {
            Some("BadRequestCancelExternalWorkflowExecutionAttributes: Start and RequestCancel")
        }
        // `mutable_state_impl.go:5489-5508` @ v1.32.0.
        WorkflowCommand::CancelTimer { timer_id } => {
            let is_there = cancelled.insert(timer_id);
            (!is_there).then_some("BadCancelTimerAttributes: ")
        }
        _ => None,
    })
}

/// Whether the task `token` has failed at `version` of `it`. Only a first attempt leaves an event of
/// that (`workflow_task_state_machine.go:326-332,930-943` @ v1.32.0).
pub(super) fn has_failed(it: &Workflow, version: &Version, token: &WorkflowTaskToken) -> bool {
    let has_an_event = it.has(version, |kind| {
        matches!(kind, Kind::WorkflowTaskFailed { logical_seq, .. }
            if *logical_seq == token.logical_seq)
    });
    !runs(&version.state, token) && (has_an_event || token.attempt > 1)
}

/// Whether the answer to the task `token` of `it` has ended the wait of the update `id` with one of
/// the changes `during`, by their place among all changes of the store. If a task times out, its
/// updates go on waiting.
pub(super) fn waits_until(
    it: &Workflow,
    during: &RangeInclusive<usize>,
    token: &WorkflowTaskToken,
    id: &str,
) -> bool {
    let mut changes = it.versions.windows(2);
    changes.any(|change| {
        let (before, after) = (&change[0], &change[1]);
        during.contains(&after.order)
            && runs(&before.state, token)
            && before.state.admitted_updates.contains(id)
            && !after.state.admitted_updates.contains(id)
            // Somebody else can close the run while a worker has its task. That ends the wait as
            // well, and says nothing of the worker's answer.
            && (after.state.is_open() || is_completed(it, after, token))
    })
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

/// Check that whatever has happened to `run` has happened once: no signal and no request to cancel
/// is there twice, nothing has ended twice or was never asked for, and no timer has fired early.
/// One may only be late if there `was_trouble` between the time at which it was due and the one at
/// which it fired. Each task that is done is done as a worker has said in one of the `answers`.
///
/// `came` is what other runs have been sent. None of that may come here as well.
pub(super) fn adds_up(
    run: RunKey,
    it: &Workflow,
    answers: &Answers,
    came: &mut BTreeSet<String>,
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
                let is_new = came.insert(format!("signal {request_id}"));
                assert!(is_new, "{run:?}: {event:?} is there twice");
            }
            Kind::WorkflowExecutionCancelRequested {
                external_workflow_execution: Some(caller),
                external_initiated_event_id: asked,
                ..
            } => {
                // The close policy of a parent names no event, but it is for one child.
                let child = it.state().parent_initiated_event_id;
                let call = match asked {
                    0 => format!("the policy for child {child}"),
                    asked => format!("event {asked}"),
                };
                let is_new = came.insert(format!("{call} of run {:?}", caller.run_id));
                assert!(is_new, "{run:?}: {event:?} is there twice");
            }
            Kind::WorkflowTaskCompleted { logical_seq, .. } => assert!(
                answers.explain(it, *logical_seq),
                "{run:?}: no worker has said that {event:?} comes to this"
            ),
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
