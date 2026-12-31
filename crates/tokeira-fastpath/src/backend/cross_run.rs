//! What a workflow does to other workflows: it signals and cancels them. What it does with its
//! children is in [`children`](super::children).
//!
//! Most of this work takes two changes: one of the other run, and then one that records on this
//! run how it went. Between the two there can be a crash. So the work can happen a second time,
//! and then the other run has to show that it was done: a signal by its request ID, a cancel
//! request by the run that was asked, a child by its run ID.
//!
//! **Only one lock at a time.** Two workflows can signal each other. If the work on the other run
//! waited while it had this one's lock, both could wait for ever.
//!
//! **But the caller doesn't close meanwhile.** A run that has closed calls nobody, and one that
//! has called somebody says so before it closes. So a call holds off the close of its run, from
//! before it looks whether the run still wants it until the run has recorded how it went
//! ([`Residents::calling`](crate::residents::Residents::calling)). What can take long and needs
//! nothing of the run comes before that.

use std::time::Duration;

use anyhow::{Context as _, Result};
use tokeira_chasm::ExecutionKey;
use tokeira_kernel::{
    Command, HistoryEvent, Reject, WorkflowState, limits::MAXIMUM_SIGNALS_PER_EXECUTION,
};
use tokeira_runtime::{ExternalInitiation, KernelRejected, TerminalCause, external_command};
use tokeira_types::{NamespaceId, RunId, Uuid, WorkflowId};
use tokio::time::timeout;

use super::{
    Arc, FastPath, IdGuard, WorkflowRun,
    clients::{cancel_answered, signal_answered},
    execution_key, id_of, state_of, take_state,
    timers::namespace_of,
};
use crate::workflow::CrossRunEffect;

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
        let _stays_open = self.logs.residents().calling(id_of(source)).await;
        let look = |run: &mut WorkflowRun| Ok((take_state(run)?, run.event(initiated)?));
        let Some((sender, event)) = self.owed(source, effect, look).await? else {
            return Ok(());
        };
        let event = event.with_context(|| format!("there is no event {initiated}"))?;
        let accepted = ExternalInitiation::of(&event)
            .with_context(|| format!("event {initiated} calls no other workflow"))?;
        let refused = match gone {
            true => Some(TerminalCause::MissingNamespace),
            false => self.reach(&sender, &event, accepted.signal).await?,
        };
        self.record(source, accepted.resolved(refused, name, self.now()))
            .await
    }

    /// Give the target of `event` its signal or cancel request, and say why if it never gets it.
    async fn reach(
        self: &Arc<Self>,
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
        let children_only = event.kind.child_workflow_only();
        let request_id = match &command {
            Command::Signal(request) => Some(request.request.request_id.0.clone()),
            _ => None,
        };
        // A run that is no child of the sender doesn't exist for a call to children only. The
        // place of this check is v1.32.0's: a signal is first refused by a run that has closed,
        // has too many of them, or is about to close, and a cancel request is granted by one that
        // has closed (`signalworkflow/api.go:45-85`, `requestcancelworkflow/api.go:46-80
        // @ v1.32.0`).
        let answered = |run: &WorkflowRun| {
            let state = state_of(run)?;
            let stranger =
                children_only && state.is_open() && state.parent_run_key != Some(sender.run_key);
            let Some(request_id) = &request_id else {
                return match stranger {
                    true => Err(KernelRejected(Reject::MissingRun).into()),
                    false => cancel_answered(run, ""),
                };
            };
            let answered = signal_answered(run, request_id)?;
            if stranger && answered.is_none() && state.signal_count < MAXIMUM_SIGNALS_PER_EXECUTION
            {
                return Err(KernelRejected(Reject::MissingRun).into());
            }
            Ok(answered)
        };
        let sent = async {
            let (guard, target) = self.lock_target(namespace_id, &workflow_id, run_id).await?;
            self.apply_locked(guard, &target, command, answered).await
        };
        let Err(error) = sent.await else {
            return Ok(None);
        };
        // v1.32.0 records any signal that the target refuses as invalid with this cause, so also
        // one that is too large (`transfer_queue_active_task_executor.go:755-786 @ v1.32.0`).
        let invalid = error
            .downcast_ref::<tonic::Status>()
            .is_some_and(|status| status.code() == tonic::Code::InvalidArgument);
        match TerminalCause::from_error(&error, signal) {
            None if signal && invalid => Ok(Some(TerminalCause::SignalLimit)),
            None => Err(error),
            refused => Ok(refused),
        }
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
        let (last, _) = self
            .last_run(namespace_id, workflow_id)?
            .ok_or(KernelRejected(Reject::MissingRun))?;
        Ok((guard, last))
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

/// What a look for a name finds. If that takes too long, it is an error, and whoever needs the
/// name begins again. So a look that got lost holds nothing up for good.
pub(super) async fn found_in_time<T>(look: impl Future<Output = Result<T>>) -> Result<T> {
    let found = timeout(LOOK, look).await;
    found.context("the look for a name has taken too long")?
}
