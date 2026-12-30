//! What a workflow does to other workflows: it signals and cancels them. What it does with its
//! children is in [`children`](super::children).
//!
//! A run asks for such work with one of its changes, and owes it from then on
//! ([`CrossRunEffect`]). The work begins once that change is durable, and nobody waits for it, as
//! in v1.32.0, where a transfer task does it later. Most of it takes two changes: one of the
//! other run, and then one that records on this run how it went. Between the two there can be a
//! crash. So the work can happen a second time, and then the other run has to show that it was
//! done: a signal by its request ID, a cancel request by the run that was asked, a child by its
//! run ID.
//!
//! **Only one lock at a time.** Two workflows can signal each other. If the work on the other run
//! waited while it had this one's lock, both could wait for ever.
//!
//! **What can't be done now is tried again.** The pauses get longer and differ at random. So after
//! an outage of the store its debts don't come back all at once.

use std::{sync::Weak, time::Duration};

use anyhow::{Context as _, Result, bail};
use async_trait::async_trait;
use tokeira_chasm::{ExecutionKey, ScheduledTask, Task as _};
use tokeira_kernel::{
    Command, HistoryEvent, Reject, WorkflowState, limits::MAXIMUM_SIGNALS_PER_EXECUTION,
};
use tokeira_runtime::{
    ExternalInitiation, KernelRejected, TerminalCause, WorkflowClosing, chasm::SideEffectExecutor,
    external_command,
};
use tokeira_types::{NamespaceId, RunId, Uuid, WorkflowId};
use tokio::time::sleep;

use super::{
    Arc, FastPath, IdGuard, WorkflowRun,
    clients::{cancel_answered, signal_answered},
    execution_key, state_of, unless_missing,
};
use crate::workflow::{CrossRunEffect, cross_run_type};

/// The first pause before failed work is tried again. Each later one is twice as long.
const FIRST_PAUSE: Duration = Duration::from_millis(100);

/// A store that works again gets all the debts within this time.
const LONGEST_PAUSE: Duration = Duration::from_secs(10);

/// Begins what a durable change of a run has asked for.
pub(super) struct CrossRun(pub(super) Weak<FastPath>);

#[async_trait]
impl SideEffectExecutor for CrossRun {
    fn task_type_id(&self) -> u32 {
        cross_run_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let effect = CrossRunEffect::decode(&task.payload)?;
        // The run has the lock of its ID while this is called, and the work may need it.
        begin(self.0.clone(), key.clone(), effect, Debt::New);
        Ok(())
    }
}

/// Whether the work may have been done already.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Debt {
    /// This server has begun it.
    New,
    /// A run that has closed owes it since before this server started, and can't record that it
    /// was done.
    Inherited,
}

/// Do what the run `source` owes, apart from the caller.
pub(super) fn begin(
    fast: Weak<FastPath>,
    source: ExecutionKey,
    effect: CrossRunEffect,
    debt: Debt,
) {
    tokio::spawn(pay(fast, source, effect, debt));
}

/// Do what the run `source` owes, as often as it takes.
async fn pay(fast: Weak<FastPath>, source: ExecutionKey, effect: CrossRunEffect, debt: Debt) {
    let mut pause = FIRST_PAUSE;
    loop {
        // Nothing holds the fast path during a pause, so that it can go.
        let Some(held) = fast.upgrade() else {
            return;
        };
        let Err(error) = held.attempt(&source, &effect, debt).await else {
            return;
        };
        // The writer says itself that the store takes nothing. A target that is about to close is
        // nothing special.
        let passes = error.is::<WorkflowClosing>()
            || error
                .downcast_ref::<tonic::Status>()
                .is_some_and(|status| status.code() == tonic::Code::Unavailable);
        if !passes {
            tracing::warn!(?source, ?effect, %error, "work on another workflow has failed. It is tried again");
        }
        let logs = held.logs.clone();
        drop(held);
        tokio::select! {
            _ = logs.until_stopped() => return,
            () = sleep(about(pause)) => {}
        }
        pause = (2 * pause).min(LONGEST_PAUSE);
    }
}

/// At random between half of `pause` and all of it.
fn about(pause: Duration) -> Duration {
    let half = pause / 2;
    let drawn = Uuid::new_v4().as_u128() % (half.as_millis() + 1);
    half + Duration::from_millis(drawn as u64)
}

impl FastPath {
    async fn attempt(
        self: &Arc<Self>,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
        debt: Debt,
    ) -> Result<()> {
        match effect {
            CrossRunEffect::SignalExternal { initiated_event_id }
            | CrossRunEffect::CancelExternal { initiated_event_id } => {
                self.call_external(source, effect, *initiated_event_id)
                    .await
            }
            CrossRunEffect::StartChild { initiated_event_id } => {
                self.start_child(source, effect, *initiated_event_id).await
            }
            CrossRunEffect::ReleaseChild { initiated_event_id } => {
                self.release_child(source, effect, *initiated_event_id)
                    .await
            }
            CrossRunEffect::ChildResult => self.report_to_parent(source, effect).await,
            CrossRunEffect::ParentClose { .. } => self.close_child(source, effect, debt).await,
            CrossRunEffect::DeliverCallbacks
            | CrossRunEffect::NexusStart { .. }
            | CrossRunEffect::NexusCancel { .. } => {
                bail!("the fast path doesn't take what asks for this")
            }
        }
    }

    /// What `look` finds in the run `source`, or `None` if it doesn't owe `effect` any more.
    pub(super) async fn owed<T>(
        &self,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
        look: impl FnOnce(&WorkflowRun) -> Result<T>,
    ) -> Result<Option<T>> {
        let found = self
            .read(source, |run| {
                run.owes(effect).then(|| look(run)).transpose()
            })
            .await;
        Ok(unless_missing(found)?.flatten())
    }

    /// Send the signal or the cancel request that the run `source` has asked for with its event
    /// `initiated`, and record there how it went. If `source` closes before that, nobody is to
    /// hear of it (`processSignalExecution` and `processCancelExecution`,
    /// `transfer_queue_active_task_executor.go:511-815 @ v1.32.0`).
    async fn call_external(
        self: &Arc<Self>,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
        initiated: i64,
    ) -> Result<()> {
        let look = |run: &WorkflowRun| Ok((state_of(run)?, run.event(initiated)?));
        let Some((sender, event)) = self.owed(source, effect, look).await? else {
            return Ok(());
        };
        let event = event.with_context(|| format!("there is no event {initiated}"))?;
        let accepted = ExternalInitiation::of(&event)
            .with_context(|| format!("event {initiated} calls no other workflow"))?;
        let (name, gone) = self.namespace(accepted.target.namespace_id).await?;
        let refused = match gone {
            true => Some(TerminalCause::MissingNamespace),
            false => self.reach(&sender, &event, accepted.signal).await?,
        };
        self.record(source, accepted.resolved(refused, name, self.now()))
            .await
            .map(drop)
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

    /// Record on the run `source` how its work on another run went, and say whether it had closed
    /// before that. If it had, or has recorded this already, it owes nothing any more.
    pub(super) async fn record(
        self: &Arc<Self>,
        source: &ExecutionKey,
        command: Command,
    ) -> Result<bool> {
        let Err(error) = self.apply(source, command).await else {
            return Ok(false);
        };
        match error.downcast_ref() {
            Some(KernelRejected(Reject::RunClosed(_) | Reject::MissingRun)) => Ok(true),
            Some(KernelRejected(
                Reject::UnknownExternalSignal(_)
                | Reject::UnknownExternalCancel(_)
                | Reject::UnknownChild(_)
                | Reject::StaleChildConfirmation { .. }
                | Reject::ChildStartAlreadyConfirmed(_)
                | Reject::StaleChildResult,
            )) => Ok(false),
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
        let name = names.name_for_id(namespace_id).await?;
        let gone = name.is_none();
        Ok((name, gone))
    }
}
