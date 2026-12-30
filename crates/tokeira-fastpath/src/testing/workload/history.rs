//! What the history of a run says, in the events' older and newer forms.

use std::collections::BTreeSet;

use tokeira_kernel::{HistoryEventKind as Kind, UpdateEventOutcome};
use tokeira_runtime::UpdateOutcome;
use tokeira_types::RunKey;

use crate::testing::truth::{Version, Workflow};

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
fn ends(kind: &Kind) -> Option<i64> {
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
/// has ended twice or was never asked for, and no timer has fired early.
pub(super) fn adds_up(run: RunKey, it: &Workflow) {
    let (mut open, mut signals) = (BTreeSet::new(), BTreeSet::new());
    for event in &it.history {
        if asks(&event.kind) {
            open.insert(event.event_id);
        }
        if let Some(asked) = ends(&event.kind) {
            assert!(open.remove(&asked), "{run:?}: {event:?} ends nothing");
        }
        match &event.kind {
            Kind::WorkflowExecutionSignaled { request_id, .. } => {
                let is_new = request_id.is_empty() || signals.insert(request_id);
                assert!(is_new, "{run:?}: {event:?} is there twice");
            }
            Kind::TimerFired {
                started_event_id, ..
            } => {
                let started = &it.history[*started_event_id as usize - 1].kind;
                let on_time = matches!(started, Kind::TimerStarted { fire_at, .. }
                    if *fire_at <= event.happened_at);
                assert!(on_time, "{run:?}: {event:?} comes too early");
            }
            _ => {}
        }
    }
}
