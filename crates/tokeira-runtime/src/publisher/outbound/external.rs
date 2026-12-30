//! Rehydrate external operations from accepted history and settle only verified
//! outcomes. Transport/lookup failures leave the source operation discoverable.

use std::sync::{Arc, RwLock};

use anyhow::{Result, ensure};
use time::OffsetDateTime;
use tokeira_kernel::{
    Command, ExternalCancelResolvedRequest, ExternalCancelResult, ExternalResolutionMetadata,
    ExternalSignalResolvedRequest, ExternalSignalResult, HistoryEvent, HistoryEventKind, LoadedRun,
    OperationKind, Reject, WorkflowState, limits::MAXIMUM_SIGNALS_PER_EXECUTION,
};
use tokeira_storage::{
    CommitResult, OperationRow, RecoveryError, RunRepository, codec::holds_binary_metadata,
};
use tokeira_types::{ExecutionRef, RequestId, RunKey};

use super::{RuntimeDispatchPublisher, authority, require_applied};
use crate::{
    KernelRejected,
    outbound::{delivery::ReceiverIsOlder, driver::Attempt},
    shard::ShardOwner,
};

/// Why a signal or a cancel request for another workflow has failed for good. The
/// sender's history records it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TerminalCause {
    /// There is no such workflow, or none that can take the call.
    MissingExecution,
    /// The namespace of the target is gone.
    MissingNamespace,
    /// The target has as many signals as it can have.
    SignalLimit,
}

impl TerminalCause {
    fn name(self) -> &'static str {
        match self {
            Self::MissingExecution => {
                crate::signal_limits::SignalRefusal::RunClosed.external_cause()
            }
            Self::MissingNamespace => "NAMESPACE_NOT_FOUND",
            Self::SignalLimit => crate::signal_limits::SignalRefusal::SignalLimit.external_cause(),
        }
    }

    /// The cause that `error` stands for, or `None` if the call has to be tried again.
    ///
    /// That `None` is no success. [`ExternalInitiation::resolved`] takes a `None` for one, so a
    /// caller returns the error here and never hands the `None` on.
    pub fn from_error(error: &anyhow::Error, signal: bool) -> Option<Self> {
        // Only typed terminal refusals resolve the initiation. Unknown errors
        // retain it for retry even when their text resembles a terminal cause
        // (service/history/transfer_queue_active_task_executor.go:599-613,747-766 @ v1.32.0).
        match error.downcast_ref::<KernelRejected>() {
            Some(KernelRejected(tokeira_kernel::Reject::MissingRun)) => {
                Some(Self::MissingExecution)
            }
            Some(KernelRejected(tokeira_kernel::Reject::RunClosed(_))) if signal => {
                Some(Self::MissingExecution)
            }
            Some(KernelRejected(tokeira_kernel::Reject::SignalLimitExceeded)) if signal => {
                Some(Self::SignalLimit)
            }
            _ => None,
        }
    }
}

/// What an accepted signal or cancel request for another workflow says of itself.
#[derive(Clone, Debug)]
pub struct ExternalInitiation {
    /// The workflow that it is for.
    pub target: ExecutionRef,
    /// Whether it is a signal and not a cancel request.
    pub signal: bool,
    initiated_event_id: i64,
    metadata: ExternalResolutionMetadata,
}

impl ExternalInitiation {
    /// What `event` has asked for, or `None` if it is about something else.
    pub fn of(event: &HistoryEvent) -> Option<Self> {
        let (namespace_id, workflow_id, run_id, completion, control) = match &event.kind {
            HistoryEventKind::SignalExternalWorkflowExecutionInitiated {
                namespace_id,
                target_workflow_id,
                target_run_id,
                workflow_task_completed_event_id,
                control,
                ..
            }
            | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly {
                namespace_id,
                target_workflow_id,
                target_run_id,
                workflow_task_completed_event_id,
                control,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiated {
                namespace_id,
                target_workflow_id,
                target_run_id,
                workflow_task_completed_event_id,
                control,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedChildOnly {
                namespace_id,
                target_workflow_id,
                target_run_id,
                workflow_task_completed_event_id,
                control,
                ..
            }
            | HistoryEventKind::RequestCancelExternalWorkflowExecutionInitiatedWithReason {
                namespace_id,
                target_workflow_id,
                target_run_id,
                workflow_task_completed_event_id,
                control,
                ..
            } => (
                *namespace_id,
                target_workflow_id,
                *target_run_id,
                *workflow_task_completed_event_id,
                control,
            ),
            _ => return None,
        };
        Some(Self {
            target: ExecutionRef {
                namespace_id,
                workflow_id: workflow_id.clone(),
                run_id,
            },
            signal: matches!(
                &event.kind,
                HistoryEventKind::SignalExternalWorkflowExecutionInitiated { .. }
                    | HistoryEventKind::SignalExternalWorkflowExecutionInitiatedChildOnly { .. }
            ),
            initiated_event_id: event.event_id,
            metadata: ExternalResolutionMetadata {
                workflow_task_completed_event_id: completion,
                control: control.clone(),
            },
        })
    }

    /// The command that tells the sender how its request has ended. `refused` is why the target
    /// never gets it, and `None` if the target has taken it. If neither is known, there is
    /// nothing to tell yet.
    pub fn resolved(
        self,
        refused: Option<TerminalCause>,
        target_namespace: Option<String>,
        now: OffsetDateTime,
    ) -> Command {
        let cause = refused.map(|cause| cause.name().to_owned());
        if self.signal {
            Command::ExternalSignalResolvedV2 {
                metadata: self.metadata,
                request: ExternalSignalResolvedRequest {
                    initiated_event_id: self.initiated_event_id,
                    result: match cause {
                        None => ExternalSignalResult::Signaled,
                        Some(cause) => ExternalSignalResult::Failed { cause },
                    },
                    target_namespace,
                    now,
                },
            }
        } else {
            Command::ExternalCancelResolvedV2 {
                metadata: self.metadata,
                request: ExternalCancelResolvedRequest {
                    initiated_event_id: self.initiated_event_id,
                    result: match cause {
                        None => ExternalCancelResult::CancelRequested,
                        Some(cause) => ExternalCancelResult::Failed { cause },
                    },
                    target_namespace,
                    now,
                },
            }
        }
    }
}

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    pub(super) async fn drive_external(
        &self,
        row: OperationRow,
        attempt: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        let source = self.operation_source(&row, &attempt, owner).await?;
        let initiation = row.incarnation.key.initiating_event;
        let signal = row.incarnation.key.kind == OperationKind::ExternalSignal;
        let history = self
            .repo
            .read_history(source.run_key, initiation - 1, 1)
            .await?;
        let event = history
            .first()
            .filter(|event| event.event_id == initiation)
            .ok_or(RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "external initiation history missing",
            })?;
        let accepted = ExternalInitiation::of(event)
            .filter(|accepted| accepted.signal == signal)
            .ok_or(RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "external initiation kind mismatch",
            })?;
        let execution = accepted.target.clone();
        let (namespace_id, workflow_id, run_id) = (
            execution.namespace_id,
            &execution.workflow_id,
            execution.run_id,
        );
        let target_namespace = match &self.namespace_resolver {
            Some(resolver) => resolver.name_for_id(namespace_id).await?,
            None => None,
        };
        let request_id = RequestId(format!(
            "ext-{}-{:?}-{initiation}",
            if signal { "signal" } else { "cancel" },
            source.run_key
        ));
        let missing_namespace = self.namespace_resolver.is_some() && target_namespace.is_none();
        let outcome = if missing_namespace {
            Some(TerminalCause::MissingNamespace)
        } else if source.namespace_id == namespace_id && source.workflow_id == *workflow_id {
            // Self-targeting fails even with a different explicit run ID. The
            // same workflow ID in another namespace is an ordinary target.
            Some(TerminalCause::MissingExecution)
        } else if self
            .external_provenance(&execution, &request_id, &row)
            .await?
        {
            None
        } else if let Some(target) = self.external_target(&execution).await? {
            attempt.validate(owner)?;
            // Two things in this work matter that 0.9.1 would act without: the
            // relation to the sender, and payload metadata that isn't UTF-8. A
            // signal's input and header would go into the target's history with
            // altered text in its place, and the target could never decode them.
            // 0.9.1 also records a text of its own as the reason of a
            // cancellation, "cancel requested by external workflow <ID>"
            // (external_command in publisher/outbound/delivery.rs @ v0.9.1). But
            // a cancellation in time is worth more than its reason.
            let kind = &event.kind;
            let child_only = kind.child_workflow_only();
            let send = |exact: bool| {
                self.destination(
                    target,
                    (namespace_id, workflow_id),
                    crate::DeliveryPhase::External,
                    authority(&row),
                    &attempt,
                    owner,
                    async move { Ok(exact && (child_only || holds_binary_metadata(kind)?)) },
                )
            };
            let mut result = send(true).await;
            if result
                .as_ref()
                .is_err_and(|error| error.is::<ReceiverIsOlder>())
            {
                // SDKs signal and cancel every child in this form, so waiting
                // for the shard would stop much ordinary work. The check is all
                // that the owner lacks. Once it is made here, the owner can do
                // the rest under the number that it knows. Nothing that this
                // node does makes up for altered metadata, so such a signal
                // waits, unless the check refuses it.
                let refusal = if child_only {
                    self.stranger_refusal(&source, target, signal).await?
                } else {
                    None
                };
                if let Some(refusal) = refusal {
                    result = Err(KernelRejected(refusal).into());
                } else if !holds_binary_metadata(kind)? {
                    result = send(false).await;
                }
            }
            // Read evidence after every reply, including an apparent failure.
            // Closed targets and repeated requests can succeed without
            // recording a new cause (service/history/api/requestcancelworkflow/api.go:46-53,73-79 @ v1.32.0).
            if self
                .external_provenance(&execution, &request_id, &row)
                .await?
            {
                None
            } else {
                match result {
                    Ok(CommitResult::Applied { new_state })
                        if !signal
                            && new_state.run_key == target
                            && (!new_state.is_open() || new_state.cancel_requested) =>
                    {
                        None
                    }
                    Err(error) => match TerminalCause::from_error(&error, signal) {
                        Some(cause) => {
                            // A refusal has no commit-time current pointer check.
                            // Retry against a successor published during delivery.
                            if run_id.is_none()
                                && self.external_target(&execution).await? != Some(target)
                            {
                                return Err(RecoveryError::Obsolete.into());
                            }
                            Some(cause)
                        }
                        None => return Err(error),
                    },
                    _ => anyhow::bail!("external destination outcome remains unverified"),
                }
            }
        } else {
            Some(TerminalCause::MissingExecution)
        };
        let command = accepted.resolved(outcome, target_namespace, self.clock.now());
        require_applied(self.source_outcome(&row, command, &attempt, owner).await?)?;
        Ok(())
    }

    /// The refusal that an owner of this release would give to a signal or a
    /// cancellation for children only, or `None` if the target may take it.
    ///
    /// The sender can decide this because a run gets its parent at its start and
    /// keeps it, so what it reads still holds when the owner acts. If the run
    /// closes in between, 0.9.1 answers for a closed run as this release does:
    /// a signal is refused and a cancellation succeeds, whoever sent it.
    /// If the workflow ID gets another current run, the owner calls the
    /// reference obsolete, and the sender looks again. The caller checks the
    /// current run once more after a refusal, as it does after the owner's.
    ///
    /// The order is the owner's: a closed run first, then the signal limit,
    /// then the parent (service/history/api/signalworkflow/api.go:45-85 and
    /// service/history/api/requestcancelworkflow/api.go:46-79 @ v1.32.0).
    async fn stranger_refusal(
        &self,
        source: &WorkflowState,
        target: RunKey,
        signal: bool,
    ) -> Result<Option<Reject>> {
        // Without the state nothing is known about the parent. Fail and try
        // again. The owner wouldn't notice a stranger.
        let LoadedRun::Existing(run) = self.repo.load_run(target).await? else {
            anyhow::bail!("external target is temporarily unavailable");
        };
        if !run.is_open()
            || (run.parent_workflow_id.as_ref() == Some(&source.workflow_id)
                && run.parent_run_id == Some(source.run_id))
        {
            return Ok(None);
        }
        Ok(Some(
            if signal && run.signal_count >= MAXIMUM_SIGNALS_PER_EXECUTION {
                Reject::SignalLimitExceeded
            } else {
                Reject::MissingRun
            },
        ))
    }

    async fn external_provenance(
        &self,
        execution: &ExecutionRef,
        request: &RequestId,
        row: &OperationRow,
    ) -> Result<bool> {
        let Some(record) = self.repo.lookup_request_dedupe(execution, request).await? else {
            return Ok(false);
        };
        ensure!(
            record.namespace_id == execution.namespace_id
                && record.workflow_id == execution.workflow_id
                && execution.run_id.is_none_or(|run| record.run_id == run)
                && record
                    .outbound_origin
                    .is_some_and(|origin| origin.incarnation == row.incarnation),
            RecoveryError::InvalidIdentity {
                run: row.incarnation.key.source_run,
                detail: "external request dedupe provenance mismatch"
            }
        );
        Ok(true)
    }

    async fn external_target(
        &self,
        execution: &ExecutionRef,
    ) -> Result<Option<tokeira_types::RunKey>> {
        if execution.run_id.is_some() {
            self.repo.resolve_execution(execution).await
        } else {
            // The open-run index would hide a closed current run that can
            // still acknowledge a duplicate signal or a cancellation
            // (service/history/api/signalworkflow/api.go:45-57 and
            // service/history/api/requestcancelworkflow/api.go:46-53 @ v1.32.0).
            self.repo
                .find_latest_run(execution.namespace_id, &execution.workflow_id)
                .await
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_typed_definitive_refusals_can_become_history() {
        let unknown = anyhow::anyhow!("kernel rejected: workflow not found / signal limit");
        assert_eq!(TerminalCause::from_error(&unknown, true), None);
        let unavailable = anyhow::Error::new(crate::NotShardOwner::local(
            tokeira_types::ShardId(0),
            tokeira_types::ShardEpoch::ZERO,
        ));
        assert_eq!(TerminalCause::from_error(&unavailable, false), None);
        let limit = anyhow::Error::new(KernelRejected(tokeira_kernel::Reject::SignalLimitExceeded))
            .context("destination");
        assert_eq!(
            TerminalCause::from_error(&limit, true),
            Some(TerminalCause::SignalLimit)
        );
        assert_eq!(TerminalCause::from_error(&limit, false), None);
    }
}
