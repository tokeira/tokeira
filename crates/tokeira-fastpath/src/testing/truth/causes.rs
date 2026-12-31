//! What a run has from another one, and whether that one had it to give.
//!
//! A call between two runs is a change of each, and the second may only be made once the first is
//! durable. So whenever the store takes a change, all that it says of another run has to be in the
//! store already: the caller has asked for the signal that comes, the target has the signal that
//! the caller says was delivered, and a child has begun or ended as its parent says.

use anyhow::{Result, ensure};
use tokeira_kernel::{ExternalWorkflowExecution, HistoryEventKind as Kind};
use tokeira_types::{ExecutionStatus, NamespaceId, RunId, RunKey, WorkflowId};

use super::{Name, Truth, Workflow};

/// How the name of a signal begins that a workflow sends. The rest is different for each.
pub(crate) const CALL: &str = "call-";

impl Truth {
    /// Check what `run` says of others since its event with the index `from`.
    pub(super) fn has_causes(&self, run: RunKey, from: usize) -> Result<()> {
        let Some(it) = self.workflow(run) else {
            return Ok(());
        };
        let buffered = it.state().buffered_events.iter().map(|it| &it.kind);
        let written = it.history[from..].iter().map(|it| &it.kind);
        for kind in written.chain(buffered) {
            ensure!(
                self.has_a_cause(it, kind),
                "{run:?} has {kind:?}, and nothing in the store has brought that about"
            );
        }
        Ok(())
    }

    fn has_a_cause(&self, it: &Workflow, kind: &Kind) -> bool {
        let own = it.name();
        match kind {
            Kind::WorkflowExecutionStarted { .. }
            | Kind::WorkflowExecutionStartedV2 { .. }
            | Kind::WorkflowExecutionStartedV3 { .. } => {
                let state = it.state();
                state.parent_run_key.is_none()
                    || self.parent_of(it).is_some_and(|parent| {
                        let asked = parent.event(state.parent_initiated_event_id);
                        asked.and_then(child_of) == Some(own)
                    })
            }
            Kind::WorkflowExecutionSignaled { signal_name, .. }
                if signal_name.starts_with(CALL) =>
            {
                self.workflows().any(|(_, caller)| {
                    caller.has(caller.now(), |kind| {
                        signal_of(kind) == Some((own.clone(), signal_name))
                    })
                })
            }
            Kind::WorkflowExecutionCancelRequested {
                external_workflow_execution: Some(caller),
                external_initiated_event_id: asked,
                ..
            } => self.run_of(caller).is_some_and(|caller| match asked {
                // The close policy of its parent names no event.
                0 => {
                    let is_parent = |kind: &Kind| child_of(kind) == Some(own.clone());
                    !caller.state().is_open() && caller.has(caller.now(), is_parent)
                }
                asked => caller.event(*asked).and_then(cancelled_by) == Some(own),
            }),
            Kind::WorkflowExecutionTerminated { reason, .. }
                if reason == "by parent close policy" =>
            {
                let parent = self.parent_of(it);
                parent.is_some_and(|parent| !parent.state().is_open())
            }
            Kind::ExternalWorkflowExecutionSignaled {
                initiated_event_id: asked,
                ..
            }
            | Kind::ExternalWorkflowExecutionSignaledV2 {
                initiated_event_id: asked,
                ..
            } => it
                .event(*asked)
                .and_then(signal_of)
                .is_some_and(|(target, name)| {
                    self.all_of(&target).any(|target| {
                        target.has(target.now(), |kind| {
                            matches!(kind, Kind::WorkflowExecutionSignaled { signal_name, .. }
                            if signal_name == name)
                        })
                    })
                }),
            // One that has closed, or has been asked before, grants it without a change.
            Kind::ExternalWorkflowExecutionCancelRequested {
                initiated_event_id: asked,
                ..
            } => it
                .event(*asked)
                .and_then(cancelled_by)
                .is_some_and(|target| {
                    let mut target = self.all_of(&target).map(Workflow::state);
                    target.any(|target| target.cancel_requested || !target.is_open())
                }),
            Kind::ChildWorkflowExecutionStarted {
                child_run_id,
                initiated_event_id,
                ..
            } => it
                .event(*initiated_event_id)
                .and_then(child_of)
                .is_some_and(|name| {
                    let mut runs = self.all_of(&name);
                    let child = runs.find(|run| run.state().run_id == *child_run_id);
                    child.is_some_and(|child| {
                        let state = child.state();
                        let asked = state.parent_initiated_event_id;
                        state.parent_run_key == Some(it.state().run_key)
                            && asked == *initiated_event_id
                    })
                }),
            _ => end_of_a_child(kind).is_none_or(|(asked, status)| {
                self.child(it, asked).is_some_and(|mut runs| {
                    let last = runs.next();
                    last.is_some_and(|last| last.ends_for_good() && last.state().status == status)
                })
            }),
        }
    }

    /// The runs of the child that `it` has asked for with its event `asked`, the last one first.
    /// `None` if it doesn't say that the child has begun.
    pub(crate) fn child<'a>(
        &'a self,
        it: &Workflow,
        asked: i64,
    ) -> Option<impl Iterator<Item = &'a Workflow> + Clone + use<'a>> {
        let name = it.event(asked).and_then(child_of)?;
        let written = it.history.iter().map(|event| &event.kind);
        let buffered = it.state().buffered_events.iter().map(|event| &event.kind);
        let first = written.chain(buffered).find_map(|kind| match kind {
            Kind::ChildWorkflowExecutionStarted {
                child_run_id,
                initiated_event_id,
                ..
            } if *initiated_event_id == asked => Some(*child_run_id),
            _ => None,
        })?;
        Some(self.chain_of(&name, first))
    }

    /// The runs of the chain that begins with the run `first`, the last one first.
    fn chain_of<'a>(
        &'a self,
        name: &Name,
        first: RunId,
    ) -> impl Iterator<Item = &'a Workflow> + Clone + use<'a> {
        let runs = self.all_of(name).rev();
        runs.filter(move |it| it.state().first_run() == first)
    }

    /// The runs of the workflow `name`, the oldest first.
    pub(crate) fn all_of<'a>(
        &'a self,
        name: &Name,
    ) -> impl DoubleEndedIterator<Item = &'a Workflow> + Clone + use<'a> {
        let runs = self.runs_of(name).iter();
        runs.filter_map(|run| self.workflow(*run))
    }

    fn run_of(&self, run: &ExternalWorkflowExecution) -> Option<&Workflow> {
        let mut runs = self.all_of(&name(run.namespace_id, &run.workflow_id));
        runs.find(|it| it.state().run_id == run.run_id)
    }

    fn parent_of(&self, it: &Workflow) -> Option<&Workflow> {
        self.workflow(it.state().parent_run_key?)
    }
}

fn name(namespace: NamespaceId, workflow_id: &WorkflowId) -> Name {
    (namespace, workflow_id.0.clone())
}

/// Whom `kind` asks for a signal, and the name of that.
pub(crate) fn signal_of(kind: &Kind) -> Option<(Name, &String)> {
    match kind {
        Kind::SignalExternalWorkflowExecutionInitiated {
            namespace_id,
            target_workflow_id,
            signal_name,
            ..
        } => Some((name(*namespace_id, target_workflow_id), signal_name)),
        _ => None,
    }
}

/// Whom `kind` asks to cancel.
fn cancelled_by(kind: &Kind) -> Option<Name> {
    match kind {
        Kind::RequestCancelExternalWorkflowExecutionInitiated {
            namespace_id,
            target_workflow_id,
            ..
        }
        | Kind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
            namespace_id,
            target_workflow_id,
            ..
        } => Some(name(*namespace_id, target_workflow_id)),
        _ => None,
    }
}

/// The child that `kind` asks for.
pub(crate) fn child_of(kind: &Kind) -> Option<Name> {
    match kind {
        Kind::StartChildWorkflowExecutionInitiated {
            namespace_id,
            child_workflow_id,
            ..
        }
        | Kind::StartChildWorkflowExecutionInitiatedV2 {
            namespace_id,
            child_workflow_id,
            ..
        } => Some(name(*namespace_id, child_workflow_id)),
        _ => None,
    }
}

/// If `kind` says how a child has ended: the event that has asked for it, and how.
fn end_of_a_child(kind: &Kind) -> Option<(i64, ExecutionStatus)> {
    Some(match kind {
        Kind::ChildWorkflowExecutionCompleted {
            initiated_event_id: asked,
            ..
        } => (*asked, ExecutionStatus::Completed),
        Kind::ChildWorkflowExecutionFailed {
            initiated_event_id: asked,
            ..
        } => (*asked, ExecutionStatus::Failed),
        Kind::ChildWorkflowExecutionCanceled {
            initiated_event_id: asked,
            ..
        } => (*asked, ExecutionStatus::Cancelled),
        Kind::ChildWorkflowExecutionTerminated {
            initiated_event_id: asked,
            ..
        }
        | Kind::ChildWorkflowExecutionTerminatedV2 {
            initiated_event_id: asked,
            ..
        } => (*asked, ExecutionStatus::Terminated),
        Kind::ChildWorkflowExecutionTimedOut {
            initiated_event_id: asked,
            ..
        }
        | Kind::ChildWorkflowExecutionTimedOutV2 {
            initiated_event_id: asked,
            ..
        } => (*asked, ExecutionStatus::TimedOut),
        _ => return None,
    })
}
