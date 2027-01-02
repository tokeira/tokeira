//! What a workflow does to other workflows: it signals and cancels them. What it does with its
//! children is in [`children`](super::children).
//!
//! Most of this work takes two changes: one of the other run, and then one that records on this
//! run how it went. Between the two there can be a crash. So the work can happen a second time,
//! and then the other run has to show that it was done. A child shows it by its run ID. A signal
//! and a request to cancel leave a note ([`WorkflowData::taken`]), which goes on to the next run
//! of the workflow, because the second call can find that one.
//!
//! **Only one lock at a time.** Two workflows can signal each other. If the work on the other run
//! waited while it had this one's lock, both could wait for ever.
//!
//! **But the caller doesn't close meanwhile.** A run that has closed calls nobody, and one that
//! has called somebody says so before it closes. So a call holds off the close of its run, from
//! before it looks whether the run still wants it until the run has recorded how it went
//! ([`Residents::calling`](crate::residents::Residents::calling)). What can take long and needs
//! nothing of the run comes before that.

use std::{pin::pin, time::Duration};

use anyhow::{Context as _, Result};
use time::OffsetDateTime;
use tokeira_chasm::ExecutionKey;
use tokeira_kernel::{
    Command, HistoryEvent, Reject, StartRequest, Transition, WorkflowState,
    limits::MAXIMUM_SIGNALS_PER_EXECUTION,
};
use tokeira_runtime::{
    ExternalInitiation, KernelRejected, TerminalCause, chasm::TransitionContext, external_command,
};
use tokeira_storage::fast_path::LOGS;
use tokeira_types::{NamespaceId, RunId, Uuid, WorkflowId};
use tokio::time::timeout;

use super::{
    Arc, FastPath, IdGuard, Step, WorkflowRun,
    clients::{cancel_answered, refuse_a_late_signal},
    debts::passes,
    execution_key, id_of, log_of, place, refusal, rejection, state_of, take_state,
    timers::namespace_of,
};
use crate::{
    pauses::Pauses,
    residents::{Hold, Stage},
    workflow::{CrossRunEffect, Taken, WorkflowData},
    writer::{PATIENCE, WriteError},
};

/// How long a look for a name may take. v1.32.0 gives a whole task as long (`taskTimeout`,
/// `transfer_queue_task_executor_base.go:36 @ v1.32.0`).
const LOOK: Duration = Duration::from_secs(3);

impl FastPath {
    /// Send the signal or the cancel request that the run `source` has asked for with its event
    /// `initiated`, and record there how it went. If `source` closes before that, nobody is to
    /// hear of it (`processSignalExecution` and `processCancelExecution`,
    /// `transfer_queue_active_task_executor.go:511-815 @ v1.32.0`).
    pub(super) async fn call_external(
        self: &Arc<Self>,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
        initiated: i64,
    ) -> Result<()> {
        // A workflow calls only others of its own namespace. A command for another one is refused.
        let (name, gone) = self.namespace(namespace_of(source)?).await?;
        let stays_open = self.logs.residents().calling(id_of(source)).await;
        let look = |run: &mut WorkflowRun| Ok((take_state(run)?, run.event(initiated)?));
        let Some((sender, event)) = self.owed(source, effect, look).await? else {
            return Ok(());
        };
        let event = event.with_context(|| format!("there is no event {initiated}"))?;
        let accepted = ExternalInitiation::of(&event)
            .with_context(|| format!("event {initiated} calls no other workflow"))?;
        let refused = match gone {
            true => Some(TerminalCause::MissingNamespace),
            false => {
                let signal = accepted.signal;
                self.reach(&stays_open, &sender, &event, signal).await?
            }
        };
        let outcome = |now| {
            let accepted = accepted.clone();
            accepted.resolved(refused, name.clone(), now)
        };
        self.record_a_call(&stays_open, source, outcome).await
    }

    /// Give the target of `event` its signal or cancel request, and say why if it never gets it.
    /// `share` keeps the sender open.
    async fn reach(
        self: &Arc<Self>,
        share: &Hold,
        sender: &WorkflowState,
        event: &HistoryEvent,
        signal: bool,
    ) -> Result<Option<TerminalCause>> {
        let (namespace_id, workflow_id, run_id, command) =
            external_command(sender, event, signal, self.now())?;
        // A workflow can't call itself, also not another run of its own
        // (`transfer_queue_active_task_executor.go:572-586,714-734 @ v1.32.0`).
        if namespace_id == sender.namespace_id && workflow_id == sender.workflow_id {
            return Ok(Some(TerminalCause::MissingExecution));
        }
        let call = Taken::new(sender.run_key, event.event_id);
        let children_only = event.kind.child_workflow_only();
        let take = |run: &mut WorkflowRun, ctx: &mut TransitionContext| {
            // It came before, and the sender couldn't record that. The request ID of a signal
            // isn't asked, because a client can have used the same one.
            if run.taken()?.contains(&call) {
                return Ok(Step::Keep(()));
            }
            let state = state_of(run)?;
            // A run that is no child of the sender doesn't exist for a call to children only. The
            // place of this check is v1.32.0's: a signal is first refused by a run that has
            // closed, has too many of them, or is about to close, and a cancel request is granted
            // by one that has closed (`signalworkflow/api.go:45-85`,
            // `requestcancelworkflow/api.go:46-80 @ v1.32.0`).
            let stranger =
                children_only && state.is_open() && state.parent_run_key != Some(sender.run_key);
            let full = signal && state.signal_count >= MAXIMUM_SIGNALS_PER_EXECUTION;
            if signal {
                refuse_a_late_signal(run)?;
            }
            if stranger && !full {
                return Err(KernelRejected(Reject::MissingRun).into());
            }
            if !signal && cancel_answered(run, "")?.is_some() {
                return Ok(Step::Keep(()));
            }
            let transition = run.apply_call(command, ctx).map(Box::new);
            let transition = transition.map_err(rejection)?;
            self.note(run, call)?;
            Ok(Step::Commit(transition))
        };
        let sent = async {
            let (guard, target) = self.lock_target(namespace_id, &workflow_id, run_id).await?;
            let tell =
                |fast: Arc<Self>, taken: Box<Transition>| async move { fast.tell(&taken).await };
            self.change_locked(guard, &target, take, tell).await
        };
        let log = log_of(namespace_id, &workflow_id);
        let Err(error) = self.logs.call(share, log, sent).await else {
            return Ok(None);
        };
        // A store that refuses the content of the change says nothing about the call, so that comes
        // again (`convertError` in `handler.go:2281-2302 @ v1.32.0`).
        match TerminalCause::from_error(&error, signal) {
            None => Err(error),
            refused => Ok(refused),
        }
    }

    /// Note in `run` that it has taken `call`, in the change with which it does so.
    pub(super) fn note(&self, run: &mut WorkflowRun, call: Taken) -> Result<()> {
        let mut taken = self.taken_and_not_over(run)?;
        taken.push(call);
        Ok(run.set_taken(taken)?)
    }

    /// The data of the run that `request` starts. `last` is the run that had its workflow ID
    /// before. If that one has taken a call that comes again, the new run is asked then, and has
    /// to know it.
    pub(super) fn initial(
        &self,
        request: &StartRequest,
        last: Option<&WorkflowRun>,
    ) -> Result<WorkflowData> {
        let taken = last.map(|last| self.taken_and_not_over(last)).transpose()?;
        Ok(WorkflowData {
            taken: taken.unwrap_or_default(),
            ..WorkflowRun::initial(request)
        })
    }

    /// The calls that `run` has taken, without those that can't come again.
    ///
    /// Only a run that is in memory can make a call, and all that can are there once the fast path
    /// serves. A run leaves memory only when the store says that it has finished and owes nothing.
    /// If a server ever serves before it has them all, a note has to stay until then.
    fn taken_and_not_over(&self, run: &WorkflowRun) -> Result<Vec<Taken>> {
        let mut again = Vec::new();
        for call in run.taken()? {
            let caller = call.caller()?;
            let can_call = (0..LOGS).any(|log| {
                let table = self.logs.residents().table(log);
                let Some(caller) = table.get(caller) else {
                    return false;
                };
                match caller.stage() {
                    Stage::Running | Stage::Cut { .. } | Stage::Aside(_) => true,
                    // It has closed and calls nobody any more. But the next server applies its
                    // close policy again, unless the store says that this is done. What only
                    // memory knows of that isn't enough.
                    Stage::Owing | Stage::Settled => {
                        !caller.copy().is_some_and(|copy| copy.finished)
                            && policy_of_the_parent(run).as_ref() == Some(call)
                    }
                }
            });
            if can_call {
                again.push(call.clone());
            }
        }
        Ok(again)
    }

    /// The lock of a workflow ID, and the run that a call means: the one with `run_id`, or else
    /// the last one. That can't change while the caller has the lock.
    pub(super) async fn lock_target(
        &self,
        namespace_id: NamespaceId,
        workflow_id: &WorkflowId,
        run_id: Option<RunId>,
    ) -> Result<(IdGuard, ExecutionKey)> {
        // The lock is that of the ID, whichever run is named.
        let named = execution_key(
            namespace_id,
            workflow_id,
            run_id.unwrap_or(RunId(Uuid::nil())),
        );
        let guard = self.lock(&named).await?;
        if run_id.is_some() {
            return Ok((guard, named));
        }
        let last = self.last_run(namespace_id, workflow_id, &guard).await?;
        let (last, _) = last.ok_or(KernelRejected(Reject::MissingRun))?;
        Ok((guard, last))
    }

    /// Record on the run `source` how a call went that has arrived, or that never will. `outcome`
    /// says that at a time, and the call has `share` in `source`.
    ///
    /// This tries until the run has the record. If the share were let go in between, the run could
    /// close and would never say what it has done. But no close waits for that longer than for
    /// anything else that the store doesn't take.
    pub(super) async fn record_a_call(
        self: &Arc<Self>,
        share: &Hold,
        source: &ExecutionKey,
        outcome: impl Fn(OffsetDateTime) -> Command,
    ) -> Result<()> {
        let (log, _) = place(source)?;
        let mut recorded = pin!(async {
            let mut pauses = Pauses::default();
            loop {
                let takes_again = self.logs.takes_again(log);
                let Err(error) = self.record(source, outcome(self.now())).await else {
                    return Ok(());
                };
                if !passes(&error) {
                    tracing::warn!(run = ?source, %error, "a workflow can't record how one of its calls went. That is tried again");
                }
                let pause = self.logs.pause(pauses.next(), takes_again);
                pause.await.map_err(refusal)?;
            }
        });
        if let Ok(recorded) = timeout(PATIENCE, &mut recorded).await {
            return recorded;
        }
        let why = "it refuses to record how a call of the workflow went";
        let _until_recorded = share.stuck(WriteError::AppendsFailing(why.into()));
        recorded.await
    }

    /// Record on the run `source` how work on another run went. If it has closed, or has recorded
    /// this already, that is fine too.
    pub(super) async fn record(
        self: &Arc<Self>,
        source: &ExecutionKey,
        command: Command,
    ) -> Result<()> {
        let Err(error) = self.apply(source, command).await else {
            return Ok(());
        };
        match error.downcast_ref() {
            Some(KernelRejected(
                Reject::RunClosed(_)
                | Reject::MissingRun
                | Reject::UnknownExternalSignal(_)
                | Reject::UnknownExternalCancel(_)
                | Reject::UnknownChild(_)
                | Reject::StaleChildConfirmation { .. }
                | Reject::ChildStartAlreadyConfirmed(_)
                | Reject::StaleChildResult,
            )) => Ok(()),
            _ => Err(error),
        }
    }

    /// The name of a namespace as an event shows it, and whether the namespace is gone.
    pub(super) async fn namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<(Option<String>, bool)> {
        let Some(names) = &self.names else {
            return Ok((None, false));
        };
        let name = found_in_time(names.name_for_id(namespace_id)).await?;
        let gone = name.is_none();
        Ok((name, gone))
    }
}

/// What the close policy of its parent is among the calls that the child `run` takes. `None` if it
/// has no parent.
pub(super) fn policy_of_the_parent(run: &WorkflowRun) -> Option<Taken> {
    let state = state_of(run).ok()?;
    let parent = state.parent_run_key?;
    Some(Taken::new(parent, state.parent_initiated_event_id))
}

/// What a look for a name finds, or for where the tasks of a queue go. If that takes too long, it
/// is an error, and whoever needs it begins again. So a look that got lost holds nothing up for
/// good.
pub(super) async fn found_in_time<T>(look: impl Future<Output = Result<T>>) -> Result<T> {
    let found = timeout(LOOK, look).await;
    found.context("the look for a name or a queue has taken too long")?
}
