//! Cross-run effects: the work one fast-path run's transition calls for on
//! another run, carried out after the commit.
//!
//! A [`CrossRunEffect`] is a side-effect task the source run holds until the work
//! is recorded on it. [`CrossRunExecutor`] receives it after the commit (and again
//! from the outbox rebuild after a restart) and hands it to a spawned delivery
//! loop, so the request that committed it is answered without waiting, as
//! v1.31.0 answers it before its transfer task runs. The loop retries until the
//! work is recorded or no longer owed.
//!
//! **Idempotency.** Each effect is two transitions, one on the target and one on
//! the source, with nothing atomic between them, as in v1.31.0. The target's is
//! made with a request id derived from the source run and the initiating event,
//! so a repeat is answered from the target's request-id record and writes
//! nothing; the source's resolution removes the pending entry, so the kernel
//! refuses a second one. A crash between the two repeats the first, harmlessly.
//!
//! Child workflows and Nexus operations have their own modules (`children`,
//! `nexus`); this one holds the delivery loop, the recovery after a restart,
//! signals, cancels and continue-as-new successors.
//!
//! **Scope.** The targets are fast-path runs in a fast-path namespace. A command
//! aimed at another namespace is refused before its completion commits
//! ([`super::refuse_foreign_targets`]); v1.31.0 refuses cross-namespace
//! commands by default anyway (`system.enableCrossNamespaceCommands`).

use std::{
    sync::{Arc, OnceLock, Weak},
    time::Duration,
};

use anyhow::{Result, anyhow, bail};
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_chasm::{ExecutionKey, ScheduledTask, Task};
use tokeira_kernel::{
    CancelRequest, Command, ExternalCancelResolvedRequest, ExternalCancelResult,
    ExternalResolutionMetadata, ExternalSignalResolvedRequest, ExternalSignalResult,
    ExternalWorkflowExecution, HistoryEvent, HistoryEventKind, Reject, SignalRequest,
    WorkflowState,
};
use tokeira_runtime::{KernelRejected, StartWorkflowResult, chasm::SideEffectExecutor};
use tokeira_types::{NamespaceId, RequestContext, RequestId, RunId, RunKey};

use super::FastPath;
use crate::{
    successor,
    workflow::{CrossRunEffect, cross_run_type},
};

/// `..._FAILED_CAUSE_EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND`: the target is
/// missing or, for a signal, closed (`transfer_queue_active_task_executor.go:
/// 706-730` @ v1.31.0). The history serializer renders the name as its enum
/// value; the existing runtime records the same name.
const EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND: &str = "EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND";
/// `..._FAILED_CAUSE_NAMESPACE_NOT_FOUND`: the target namespace is not registered.
pub(super) const NAMESPACE_NOT_FOUND: &str = "NAMESPACE_NOT_FOUND";
/// `SIGNAL_EXTERNAL_WORKFLOW_EXECUTION_FAILED_CAUSE_SIGNAL_COUNT_LIMIT_EXCEEDED`.
const SIGNAL_COUNT_LIMIT_EXCEEDED: &str = "SIGNAL_COUNT_LIMIT_EXCEEDED";
/// The identity v1.31.0's history service sends its internal requests with.
pub(super) const HISTORY_SERVICE: &str = "history-service";

/// The first retry of a failed delivery waits this long; each further one
/// twice as long as the last, up to [`MAX_BACKOFF`].
pub(super) const FIRST_BACKOFF: Duration = Duration::from_millis(100);
pub(super) const MAX_BACKOFF: Duration = Duration::from_secs(64);

/// Hands each committed [`CrossRunEffect`] to a delivery loop.
///
/// Executors are registered before the backend exists, so this holds a handle
/// the backend fills once it is built. The loop holds the backend weakly, so a
/// dropped backend ends it.
#[derive(Debug, Default)]
pub(super) struct CrossRunExecutor {
    pub(super) fast: Arc<OnceLock<Weak<FastPath>>>,
}

#[async_trait]
impl SideEffectExecutor for CrossRunExecutor {
    fn task_type_id(&self) -> u32 {
        cross_run_type()
    }

    async fn execute(&self, key: &ExecutionKey, task: &ScheduledTask) -> Result<()> {
        let effect = CrossRunEffect::decode(&task.payload)?;
        let weak = self
            .fast
            .get()
            .cloned()
            .ok_or_else(|| anyhow!("a cross-run effect arrived before the fast path opened"))?;
        // A successor starts before the close's caller is answered: v1.31.0
        // creates it in the close's own transaction, so a client that saw the
        // close and asks for the successor by run id must find it. This runs
        // inside the close's commit, after it is durable; if it fails, the
        // retry loop takes over, and any lookup of the workflow starts it first
        // (`FastPath::current`).
        if matches!(effect, CrossRunEffect::StartSuccessor { .. })
            && let Some(fast) = weak.upgrade()
        {
            match Box::pin(fast.attempt(key, &effect)).await {
                Ok(()) => return Ok(()),
                Err(error) => {
                    tracing::warn!(?error, ?key, "successor start failed; retrying");
                }
            }
        }
        tokio::spawn(FastPath::carry_out(weak, key.clone(), effect));
        Ok(())
    }
}

/// What a source read finds for an effect it still owes.
struct Owed {
    state: WorkflowState,
    event: HistoryEvent,
}

impl FastPath {
    /// Deliver `effect` for the run at `source`, retrying with backoff until it
    /// is recorded or no longer owed (v1.31.0 retries a transfer task's
    /// transient failure the same way).
    pub(super) async fn carry_out(this: Weak<Self>, source: ExecutionKey, effect: CrossRunEffect) {
        let mut backoff = FIRST_BACKOFF;
        loop {
            let Some(fast) = this.upgrade() else {
                return;
            };
            let outcome = fast.attempt(&source, &effect).await;
            let cancel = fast.cancel.clone();
            drop(fast);
            match outcome {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        ?source,
                        ?effect,
                        "cross-run effect failed; retrying"
                    );
                }
            }
            tokio::select! {
                () = cancel.cancelled() => return,
                () = tokio::time::sleep(backoff) => {}
            }
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
    }

    async fn attempt(&self, source: &ExecutionKey, effect: &CrossRunEffect) -> Result<()> {
        match effect {
            CrossRunEffect::SignalExternal { initiated_event_id }
            | CrossRunEffect::CancelExternal { initiated_event_id } => {
                self.external(source, effect, *initiated_event_id).await
            }
            CrossRunEffect::StartSuccessor { run_id } => {
                self.start_successor(source, *run_id).await
            }
            CrossRunEffect::StartChild { initiated_event_id } => {
                self.start_child(source, *initiated_event_id).await
            }
            CrossRunEffect::ReleaseChild { initiated_event_id } => {
                self.release_child(source, *initiated_event_id).await
            }
            CrossRunEffect::ChildResult => self.report_child_result(source).await,
            CrossRunEffect::ParentClose { .. } => self.apply_parent_close(source, effect).await,
            CrossRunEffect::NexusStart {
                scheduled_event_id,
                attempt,
            } => {
                self.nexus_start(source, *scheduled_event_id, *attempt)
                    .await
            }
            CrossRunEffect::DeliverCallbacks => self.create_callback_delivery(source).await,
            CrossRunEffect::NexusCancel {
                scheduled_event_id,
                requested_event_id,
                attempt,
            } => {
                self.nexus_cancel(source, *scheduled_event_id, *requested_event_id, *attempt)
                    .await
            }
        }
    }

    /// Signal or cancel another workflow for the open run at `source`.
    async fn external(
        &self,
        source: &ExecutionKey,
        effect: &CrossRunEffect,
        initiated: i64,
    ) -> Result<()> {
        let owed = self
            .read(source, |c| {
                if !c.owes(effect) {
                    return Ok(None);
                }
                let (Some(state), Some(event)) = (c.state()?, c.event(initiated)?) else {
                    return Ok(None);
                };
                Ok(Some(Owed { state, event }))
            })
            .await?;
        // Recorded already, or the source closed: v1.31.0 skips the task of a
        // closed source (`transfer_queue_active_task_executor.go:501-503,
        // 644-647` @ v1.31.0).
        let Some(owed) = owed else {
            return Ok(());
        };
        if matches!(effect, CrossRunEffect::SignalExternal { .. }) {
            self.signal_external(owed).await
        } else {
            self.cancel_external(owed).await
        }
    }

    /// Start the run the closed run at `source` continued as (a
    /// continue-as-new's successor, or the next run of a retry or cron chain),
    /// unless it has started. Every caller may race another (the close's
    /// delivery, a lookup, the sweep at open); the start's request id is keyed
    /// on (predecessor, successor), so the loser is answered with the run the
    /// winner started.
    pub(super) async fn start_successor(&self, source: &ExecutionKey, run_id: RunId) -> Result<()> {
        let owed = self
            .read(source, |c| {
                if c.continued_as()? != Some(run_id) {
                    return Ok(None);
                }
                let Some(state) = c.state()? else {
                    return Ok(None);
                };
                if self.owns_run(RunKey::derive(
                    state.namespace_id,
                    &state.workflow_id,
                    run_id,
                )) {
                    return Ok(None);
                }
                let history = c.history()?;
                let started = history
                    .first()
                    .and_then(|(event, _)| successor::started_inputs(event));
                let close = history
                    .into_iter()
                    .rev()
                    .map(|(event, _)| event)
                    .find(|event| successor::next_run(&event.kind) == Some(run_id));
                Ok(close.map(|close| (state, close, started)))
            })
            .await?;
        let Some((state, close, started)) = owed else {
            return Ok(());
        };
        // Dated at this start, not at the close. v1.31.0 creates the successor
        // in the close's own transaction, at the close's time: a continue-as-new
        // at its event's time (`mutable_state_impl.go:5719-5727`), a retry or
        // cron run at the closing handler's `Now()`
        // (`workflow_task_completed_handler.go:1340-1348`,
        // `timer_queue_active_task_executor.go:732-740` @ v1.31.0). Its task ids
        // still rise along the chain, because v1.31.0 draws them from the
        // shard's sequence. The edge derives a task id from the event's time
        // plus its event id (`history_serializer.rs` `event_task_id`), so a
        // successor dated at the close would carry task ids below the close
        // event's, which `TestWorkflowContinueAsNewTaskID` refuses. Dating it
        // here keeps them rising, as the existing runtime's clock read does; the
        // cost is a start, first task and run timeout late by the gap between
        // the close and this commit. That is an open deviation (README), closed
        // only by an edge task id that rises along a chain.
        let now = OffsetDateTime::now_utc();
        let start = if matches!(
            close.kind,
            HistoryEventKind::WorkflowExecutionContinuedAsNew { .. }
        ) {
            let links = started.map(|started| started.links).unwrap_or_default();
            successor::continue_as_new_start(&state, &close, links, now)
        } else {
            started
                .and_then(|started| successor::retry_or_cron_start(&state, &started, &close, now))
        }
        .ok_or_else(|| {
            anyhow!(
                "event {} names a successor whose start cannot be built",
                close.event_id
            )
        })?;
        match Box::pin(self.start_indexed(start, None)).await {
            Ok(StartWorkflowResult::Started { .. } | StartWorkflowResult::Deduped { .. }) => Ok(()),
            // Every lookup of the workflow starts an owed successor before it
            // answers, and every start looks the workflow up first, so no other
            // run can take the id in between. Should one have, the successor
            // cannot start, and retrying would not change that.
            Ok(other) => {
                tracing::error!(?source, ?other, "a successor could not start");
                Ok(())
            }
            Err(error) => match error.downcast_ref::<KernelRejected>() {
                Some(rejected) => {
                    tracing::error!(?source, ?rejected, "a successor could not start");
                    Ok(())
                }
                None => Err(error),
            },
        }
    }

    /// Carry out what a closed run's close left owed to other runs and a crash
    /// cut off. The engine never delivers a closed run's tasks again, and every
    /// such effect's completion shows on the other run, so this reads every
    /// closed run's list once (`WorkflowRun::post_close`) and each attempt
    /// redoes only what did not happen. One that fails goes to a delivery loop.
    /// Run once at open.
    pub(super) async fn recover_post_close(self: &Arc<Self>) -> Result<()> {
        let keys: Vec<ExecutionKey> = self
            .runs
            .read()
            .expect("run index poisoned")
            .values()
            .cloned()
            .collect();
        for key in keys {
            for effect in self.read(&key, |c| c.post_close()).await? {
                if let Err(error) = Box::pin(self.attempt(&key, &effect)).await {
                    tracing::warn!(?error, ?key, ?effect, "post-close effect failed; retrying");
                    tokio::spawn(Self::carry_out(Arc::downgrade(self), key.clone(), effect));
                }
            }
        }
        Ok(())
    }

    /// v1.31.0's `processSignalExecution`
    /// (`transfer_queue_active_task_executor.go:610-766` @ v1.31.0), as the
    /// existing runtime's `drive_external` follows it: an unregistered target
    /// namespace and a signal to the source's own workflow id fail without
    /// reaching a target; otherwise the target is signalled, and only a missing
    /// or closed target, or one at its signal limit, fails the signal. Any other
    /// error is retried, including a target that is closing.
    async fn signal_external(&self, Owed { state, event }: Owed) -> Result<()> {
        let HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id,
            namespace_id,
            target_workflow_id,
            target_run_id,
            signal_name,
            input,
            header,
            control,
            ..
        } = &event.kind
        else {
            bail!("event {} is not a signal initiation", event.event_id);
        };
        let now = OffsetDateTime::now_utc();
        let (target_namespace, namespace_missing) = self.namespace_name(*namespace_id).await?;
        let cause = if namespace_missing {
            Some(NAMESPACE_NOT_FOUND)
        } else if state.namespace_id == *namespace_id && state.workflow_id == *target_workflow_id {
            // A run id does not make a signal to the source's own workflow
            // valid (`transfer_queue_active_task_executor.go:682-696` @ v1.31.0).
            Some(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
        } else if let Some(target) = self
            .resolve(*namespace_id, target_workflow_id, *target_run_id)
            .await?
        {
            let request = SignalRequest {
                signal_name: signal_name.clone(),
                input: input.clone(),
                header: header.clone(),
                links: Vec::new(),
                request: internal_request(
                    format!("ext-signal-{:?}-{}", state.run_key, event.event_id),
                    now,
                ),
                now,
            };
            match self.signal(target, request).await {
                Ok(_) => None,
                Err(error) => match error.downcast_ref::<KernelRejected>() {
                    Some(KernelRejected(Reject::RunClosed(_) | Reject::MissingRun)) => {
                        Some(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
                    }
                    Some(KernelRejected(Reject::SignalLimitExceeded)) => {
                        Some(SIGNAL_COUNT_LIMIT_EXCEEDED)
                    }
                    _ => return Err(error),
                },
            }
        } else {
            Some(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
        };
        let command = Command::ExternalSignalResolvedV2 {
            metadata: ExternalResolutionMetadata {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                control: control.clone(),
            },
            request: ExternalSignalResolvedRequest {
                initiated_event_id: event.event_id,
                result: match cause {
                    None => ExternalSignalResult::Signaled,
                    Some(cause) => ExternalSignalResult::Failed {
                        cause: cause.into(),
                    },
                },
                target_namespace,
                now,
            },
        };
        self.record_on_source(state.run_key, command).await
    }

    /// v1.31.0's `processCancelExecution`
    /// (`transfer_queue_active_task_executor.go:484-609` @ v1.31.0), as the
    /// existing runtime's `drive_external` follows it. A target that is closed
    /// or already asked to cancel counts as asked: v1.31.0's cancel answers both
    /// as a success that writes nothing (`requestcancelworkflow/api.go:46-53,
    /// 73-80` @ v1.31.0).
    async fn cancel_external(&self, Owed { state, event }: Owed) -> Result<()> {
        let HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
            workflow_task_completed_event_id,
            namespace_id,
            target_workflow_id,
            target_run_id,
            control,
            ..
        } = &event.kind
        else {
            bail!("event {} is not a cancel initiation", event.event_id);
        };
        let now = OffsetDateTime::now_utc();
        let (target_namespace, namespace_missing) = self.namespace_name(*namespace_id).await?;
        let cause = if namespace_missing {
            Some(NAMESPACE_NOT_FOUND)
        } else if state.namespace_id == *namespace_id && state.workflow_id == *target_workflow_id {
            Some(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
        } else if let Some(target) = self
            .resolve(*namespace_id, target_workflow_id, *target_run_id)
            .await?
        {
            let request = CancelRequest {
                reason: format!(
                    "cancel requested by external workflow {}",
                    state.workflow_id.0
                ),
                external_initiator: Some(ExternalWorkflowExecution {
                    namespace_id: state.namespace_id,
                    workflow_id: state.workflow_id.clone(),
                    run_id: state.run_id,
                }),
                external_initiated_event_id: event.event_id,
                links: Vec::new(),
                request: internal_request(
                    format!("ext-cancel-{:?}-{}", state.run_key, event.event_id),
                    now,
                ),
                now,
            };
            match self.request_cancel(target, request).await {
                Ok(_) => None,
                Err(error) => match error.downcast_ref::<KernelRejected>() {
                    Some(KernelRejected(Reject::MissingRun)) => {
                        Some(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
                    }
                    _ => return Err(error),
                },
            }
        } else {
            Some(EXTERNAL_WORKFLOW_EXECUTION_NOT_FOUND)
        };
        let command = Command::ExternalCancelResolvedV2 {
            metadata: ExternalResolutionMetadata {
                workflow_task_completed_event_id: *workflow_task_completed_event_id,
                control: control.clone(),
            },
            request: ExternalCancelResolvedRequest {
                initiated_event_id: event.event_id,
                result: match cause {
                    None => ExternalCancelResult::CancelRequested,
                    Some(cause) => ExternalCancelResult::Failed {
                        cause: cause.into(),
                    },
                },
                target_namespace,
                now,
            },
        };
        self.record_on_source(state.run_key, command).await
    }

    /// Record an effect's outcome on the run that owes it. A run that closed
    /// since, or one that already recorded it (a duplicate delivery), or whose
    /// child resolved meanwhile, refuses the command; either way nothing more
    /// is owed.
    pub(super) async fn record_on_source(&self, source: RunKey, command: Command) -> Result<()> {
        let key = self.key_of(source)?;
        match self.apply(&key, command).await {
            Ok(_) => Ok(()),
            Err(error) => match error.downcast_ref::<KernelRejected>() {
                Some(KernelRejected(
                    Reject::RunClosed(_)
                    | Reject::UnknownExternalSignal(_)
                    | Reject::UnknownExternalCancel(_)
                    | Reject::UnknownChild(_)
                    | Reject::StaleChildConfirmation { .. }
                    | Reject::StaleChildResult,
                )) => Ok(()),
                _ => Err(error),
            },
        }
    }

    /// The registered name of `namespace_id`, and whether it is missing. Without
    /// a resolver (a test harness) every namespace counts as registered and the
    /// name is left out, as the existing runtime does.
    pub(super) async fn namespace_name(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<(Option<String>, bool)> {
        match &self.namespace_names {
            Some(names) => {
                let name = names.name_for_id(namespace_id).await?;
                let missing = name.is_none();
                Ok((name, missing))
            }
            None => Ok((None, false)),
        }
    }
}

/// A request from v1.31.0's history service to another run.
pub(super) fn internal_request(request_id: String, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(request_id),
        caller_identity: Some(HISTORY_SERVICE.into()),
        principal: None,
        received_at: now,
    }
}
