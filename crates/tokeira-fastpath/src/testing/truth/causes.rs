//! What a run has from another one, and whether that one had it to give.
//!
//! A call between two runs is a change of each, and the second may only be made once the first is
//! durable. So whenever the store takes a change, all that it says of another run has to be in the
//! store already: the caller has asked for the signal that comes, the target has the signal that
//! the caller says was delivered, and a child has begun or ended as its parent says.

use anyhow::{Result, ensure};
use tokeira_kernel::{ExternalWorkflowExecution, HistoryEventKind as Kind, ParentClosePolicy};
use tokeira_types::{ExecutionStatus, NamespaceId, RunId, RunKey, WorkflowId};

use super::{Name, Truth, Version, Workflow};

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
            } => match asked {
                // The close policy of its parent names no event.
                0 => self.is_left_with(it, ParentClosePolicy::RequestCancel, Some(caller)),
                asked => {
                    let caller = self.run_of(caller);
                    let asked = caller.and_then(|caller| caller.event(*asked));
                    asked.and_then(cancelled_by) == Some(own)
                }
            },
            Kind::WorkflowExecutionTerminated { reason, .. }
                if reason == "by parent close policy" =>
            {
                self.is_left_with(it, ParentClosePolicy::Terminate, None)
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
            // One that has closed, or has been asked before, grants it without a change. But it has
            // to be the one that was there while the caller waited.
            Kind::ExternalWorkflowExecutionCancelRequested {
                initiated_event_id: asked,
                ..
            } => it
                .event(*asked)
                .and_then(cancelled_by)
                .is_some_and(|target| {
                    let mut runs = self.all_of(&target);
                    let has_it = |kind: &Kind| cancel_of(kind) == Some((it.state().run_id, *asked));
                    runs.any(|target| target.has(target.now(), has_it))
                        || self.was(&target, it, *asked, |last| {
                            last.is_some_and(|(last, version)| {
                                version.state.cancel_requested || last.is_over(version)
                            })
                        })
                }),
            // A workflow can't call itself. Otherwise there was nobody.
            Kind::RequestCancelExternalWorkflowExecutionFailed {
                initiated_event_id: asked,
                ..
            }
            | Kind::RequestCancelExternalWorkflowExecutionFailedV2 {
                initiated_event_id: asked,
                ..
            } => it
                .event(*asked)
                .and_then(cancelled_by)
                .is_some_and(|target| {
                    target == own || self.was(&target, it, *asked, |last| last.is_none())
                }),
            // A signal is no use to one that has closed either.
            Kind::SignalExternalWorkflowExecutionFailed {
                initiated_event_id: asked,
                ..
            }
            | Kind::SignalExternalWorkflowExecutionFailedV2 {
                initiated_event_id: asked,
                ..
            } => it
                .event(*asked)
                .and_then(signal_of)
                .is_some_and(|(target, _)| {
                    let is_gone = |last: Option<(&Workflow, &Version)>| {
                        last.is_none_or(|(last, version)| last.is_over(version))
                    };
                    target == own || self.was(&target, it, *asked, is_gone)
                }),
            Kind::StartChildWorkflowExecutionFailed {
                initiated_event_id: asked,
                ..
            } => it.event(*asked).and_then(child_of).is_some_and(|child| {
                self.was(&child, it, *asked, |last| {
                    last.is_some_and(|(_, version)| version.state.is_open())
                })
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

    /// Whether the last run of the workflow `name` was so at any moment since `it` has had its event
    /// `asked`. There may have been no run at all.
    fn was(
        &self,
        name: &Name,
        it: &Workflow,
        asked: i64,
        is_so: impl Fn(Option<(&Workflow, &Version)>) -> bool,
    ) -> bool {
        let events = usize::try_from(asked).expect("it is a number of an event");
        let mut versions = it.versions.iter();
        let since = versions.find(|version| version.events >= events);
        let since = since.expect("it has this event").order;
        let begins = |run: &Workflow| run.versions[0].order;
        let mut runs = self.all_of(name).peekable();
        let nobody_yet = runs.peek().is_none_or(|first| begins(first) > since);
        if nobody_yet && is_so(None) {
            return true;
        }
        while let Some(run) = runs.next() {
            // Each version is there until the next one, and the last one until there is a new run.
            let next = runs.peek().map_or(usize::MAX, |next| begins(next));
            let ends = run.versions.iter().skip(1).map(|version| version.order);
            let ends = ends.chain([next]);
            let mut lasting = run.versions.iter().zip(ends);
            if lasting.any(|(version, end)| end > since && is_so(Some((run, version)))) {
                return true;
            }
        }
        false
    }

    /// Whether the parent of `it` has closed, and has asked for this policy when it started `it`.
    /// It is the run `parent`, if that is given.
    fn is_left_with(
        &self,
        it: &Workflow,
        policy: ParentClosePolicy,
        parent: Option<&ExternalWorkflowExecution>,
    ) -> bool {
        let asked = it.state().parent_initiated_event_id;
        self.parent_of(it).is_some_and(|is| {
            !is.state().is_open()
                && parent.is_none_or(|parent| parent.run_id == is.state().run_id)
                && is.event(asked).and_then(policy_of) == Some(policy)
        })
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

/// If `kind` is the request of another run to cancel: which run that is, and its event that asks for
/// it. A parent's close policy names no event but 0.
pub(crate) fn cancel_of(kind: &Kind) -> Option<(RunId, i64)> {
    match kind {
        Kind::WorkflowExecutionCancelRequested {
            external_workflow_execution: Some(caller),
            external_initiated_event_id: asked,
            ..
        } => Some((caller.run_id, *asked)),
        _ => None,
    }
}

/// What is to become of the child that `kind` asks for when its parent closes.
pub(crate) fn policy_of(kind: &Kind) -> Option<ParentClosePolicy> {
    match kind {
        Kind::StartChildWorkflowExecutionInitiated {
            parent_close_policy,
            ..
        }
        | Kind::StartChildWorkflowExecutionInitiatedV2 {
            parent_close_policy,
            ..
        } => Some(*parent_close_policy),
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
