//! Owned delivery of committed references. Hydration grants no authority: every
//! destination commit rechecks the source and every source outcome uses the
//! acquisition captured before transport. The publisher remains a delivery aid.

use std::{
    pin::Pin,
    sync::{Arc, RwLock},
};

use anyhow::{Result, ensure};
use tokeira_kernel::{Command, LoadedRun, OperationKind, Transition, WorkflowState};
use tokeira_storage::{CommitResult, DeliveryGuard, OperationRow, RecoveryError, RunRepository};
use tokeira_types::{NamespaceId, RunKey, WorkflowId, execution_home_bundle};

use super::RuntimeDispatchPublisher;
use crate::{
    lane::OutboundSubmission,
    outbound::{
        delivery::{ReceiverIsOlder, WaitsForShard},
        driver::Attempt,
    },
    shard::ShardOwner,
};

pub(super) mod child;
mod close;
pub(super) mod delivery;
#[cfg(test)]
mod exact_tests;
pub(super) mod external;
pub(super) mod nexus;
mod system_nexus;

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    /// Rebuild disposable tracking from a fully published snapshot under the
    /// original acquisition. Used before releasing the publication barrier and
    /// again after a lost publication reply; no new deadlines are calculated.
    pub(crate) fn track_published_outbound(&self, state: &WorkflowState, attempt: &Attempt) {
        self.track_published_outbound_inner(state, attempt, true);
    }

    /// Restore tracking while reset publication still excludes authoritative starts.
    /// Activity delivery is armed separately after that barrier is released.
    pub(crate) fn track_prepared_outbound(&self, state: &WorkflowState, attempt: &Attempt) {
        self.track_published_outbound_inner(state, attempt, false);
    }

    pub(crate) fn track_visible_activity_eligibility(
        &self,
        state: &WorkflowState,
        attempt: &Attempt,
    ) {
        self.activity_tracking
            .eligibility
            .recovery()
            .for_acquisition(attempt.acquisition.clone())
            .refresh(state, attempt.acquisition.shard_id, self.clock.now());
        self.activity_tracking.eligibility.activated();
    }

    fn track_published_outbound_inner(
        &self,
        state: &WorkflowState,
        attempt: &Attempt,
        deliver: bool,
    ) {
        let entries = tokeira_storage::recovery_entries(state);
        let home = attempt.acquisition.shard_id;
        let activity = self
            .activity_tracking
            .for_acquisition(attempt.acquisition.clone());
        activity.remove_all_for_run(state.run_key);
        for entry in entries.activities {
            let cancel_requested = state
                .activities
                .get(&entry.activity_id)
                .is_some_and(|activity| activity.cancel_requested);
            activity.insert(crate::ActivityTrackingEntry {
                timeouts: state
                    .activities
                    .get(&entry.activity_id)
                    .map(crate::activity_timeout::ActivityTimeouts::from),
                run_key: state.run_key,
                shard_id: home,
                activity_id: entry.activity_id,
                original_scheduled_at: entry.original_scheduled_at,
                last_dispatched_at: entry
                    .current_attempt_scheduled_at
                    .unwrap_or(entry.original_scheduled_at),
                started_at: entry.started_at,
                last_heartbeat_at: entry.last_heartbeat_at,
                cancel_requested,
            });
        }
        if deliver {
            activity.refresh_eligibility(state, home, self.clock.now());
        }
        let nexus = self
            .nexus_timeout_tracking
            .for_acquisition(attempt.acquisition.clone());
        nexus.remove_all_for_run(state.run_key);
        for entry in entries.nexus_timeouts {
            nexus.insert(crate::NexusTimeoutEntry {
                timeouts: state
                    .pending_nexus_operations
                    .get(&entry.operation_id)
                    .map(crate::nexus::NexusTimeouts::from),
                run_key: state.run_key,
                shard_id: home,
                operation_id: entry.operation_id,
                scheduled_event_id: entry.scheduled_event_id,
                scheduled_at: entry.scheduled_at,
            });
        }
        let callbacks = self
            .completion_callback_tracking
            .for_acquisition(attempt.acquisition.clone());
        callbacks.remove_all_for_run(state.run_key);
        for entry in entries.completion_callbacks {
            callbacks.insert(crate::CompletionCallbackTrackingEntry {
                timing: state
                    .completion_callbacks
                    .get(entry.callback_index)
                    // Recovery may have lost the Scheduled invocation. Unknown
                    // timing requests an immediate authoritative reload.
                    .filter(|callback| callback.state != tokeira_kernel::CallbackState::Scheduled)
                    .map(crate::nexus::CompletionCallbackTiming::from),
                run_key: state.run_key,
                shard_id: home,
                callback_index: entry.callback_index,
            });
        }
    }

    /// Execute only authoritative work discovered by the bounded owned driver.
    ///
    /// The future is boxed here and not by its caller. It holds whole runs, and a
    /// build without optimization keeps room for it on the stack wherever it is made.
    pub(crate) fn drive_outbound_operation<'a>(
        &'a self,
        row: OperationRow,
        attempt: Attempt,
        owner: &'a Arc<RwLock<ShardOwner>>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        if let Err(error) = attempt.validate(owner) {
            return Box::pin(std::future::ready(Err(error)));
        }
        match row.incarnation.key.kind {
            OperationKind::ChildStart => Box::pin(self.drive_child_start(row, attempt, owner)),
            OperationKind::ChildRelease => Box::pin(self.drive_child_release(row, attempt, owner)),
            OperationKind::ExternalSignal | OperationKind::ExternalCancel => {
                Box::pin(self.drive_external(row, attempt, owner))
            }
            OperationKind::NexusStart | OperationKind::NexusCancel => {
                Box::pin(self.drive_nexus(row, attempt, owner))
            }
        }
    }

    async fn operation_source(
        &self,
        row: &OperationRow,
        attempt: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<WorkflowState> {
        let source_run = row.incarnation.key.source_run;
        if let LoadedRun::Existing(state) = self.repo.load_run(source_run).await?
            && tokeira_storage::derive_operations(&state, row.source_home)?
                .iter()
                .any(|pending| pending.incarnation == row.incarnation)
        {
            return Ok(state);
        }
        // Reclaim only a missing or underived cause. A later current-pointer
        // guard refusal says nothing about index staleness and needs no scan.
        // Closed sources may be absent from acquisition's recovery scan, so
        // discovery must finish their bounded deletions under the original fence.
        attempt.validate(owner)?;
        self.repo
            .reconcile_outbound_run(row.source_home, source_run, attempt.fence.clone())
            .await?;
        Err(RecoveryError::Obsolete.into())
    }

    async fn source_outcome(
        &self,
        row: &OperationRow,
        command: Command,
        attempt: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<CommitResult> {
        attempt.validate(owner)?;
        let state = self.operation_source(row, attempt, owner).await?;
        self.pick_lane(state.run_key)?
            .submit_outbound(
                state.run_key,
                command,
                OutboundSubmission {
                    required_parent: None,
                    attempt: attempt.clone(),
                    source_fence: attempt.fence.clone(),
                    authority: DeliveryGuard::Operation {
                        incarnation: row.incarnation,
                    },
                },
                None,
            )
            .await
    }

    /// Deliver one committed reference to the owner of its home shard, this node
    /// or a peer. `exact` answers whether an owner that still runs 0.9.1 would
    /// do this work with a loss that stays. It is a future so that only a
    /// delivery to a peer runs it. This node knows every form that it stores,
    /// so a local delivery doesn't pay for the look into the recipe, nor for a
    /// read of it. If the look fails, nothing is sent and the work is tried
    /// again.
    async fn destination(
        &self,
        run: RunKey,
        identity: (NamespaceId, &WorkflowId),
        phase: crate::DeliveryPhase,
        authority: DeliveryGuard,
        source_attempt: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
        exact: impl Future<Output = Result<bool>> + Send,
    ) -> Result<CommitResult> {
        source_attempt.validate(owner)?;
        let home = execution_home_bundle(
            identity.0.0.as_bytes(),
            identity.1.0.as_bytes(),
            owner
                .read()
                .expect("shard owner lock poisoned")
                .shard_count(),
        );
        let mut reference = crate::OutboundDeliveryReference {
            authority,
            source_fence: source_attempt.fence.clone(),
            phase,
            destination: run,
            destination_home: home,
            exact: false,
        };
        // Same-home delivery must retain the original local acquisition token,
        // including its generation when the durable lease epoch was reused.
        let attempt = if home == source_attempt.acquisition.shard_id {
            source_attempt.clone()
        } else {
            match Attempt::capture(owner, home) {
                Some(attempt) => attempt,
                None => {
                    let transport = self
                        .outbound_transport
                        .read()
                        .expect("outbound transport lock poisoned")
                        .clone()
                        .ok_or_else(|| {
                            WaitsForShard(home).after(crate::NotShardOwner::local(
                                home,
                                tokeira_types::ShardEpoch::ZERO,
                            ))
                        })?;
                    reference.exact = exact.await?;
                    let outcome = transport
                        .deliver(reference, None)
                        .await
                        .map_err(|error| WaitsForShard(home).after(error))?;
                    source_attempt.validate(owner)?;
                    return self.observe_remote_outcome(run, home, outcome).await;
                }
            }
        };
        self.receive_outbound(&reference, attempt, owner).await
    }

    async fn observe_remote_outcome(
        &self,
        run: RunKey,
        home: tokeira_types::ShardId,
        outcome: crate::OutboundDeliveryOutcome,
    ) -> Result<CommitResult> {
        match outcome {
            crate::OutboundDeliveryOutcome::Applied { run_id, seq } => {
                let LoadedRun::Existing(state) = self.repo.load_run(run).await? else {
                    anyhow::bail!("outbound target observation unavailable");
                };
                ensure!(
                    state.run_id == run_id && state.transition_seq >= seq,
                    RecoveryError::Obsolete
                );
                Ok(CommitResult::Applied { new_state: state })
            }
            crate::OutboundDeliveryOutcome::SystemFailure(_)
            | crate::OutboundDeliveryOutcome::DuplicateVerified { .. } => {
                anyhow::bail!("unexpected system Nexus answer")
            }
            crate::OutboundDeliveryOutcome::Terminal(cause) => {
                Err(crate::KernelRejected(match cause {
                    crate::OutboundTerminalCause::MissingExecution => {
                        tokeira_kernel::Reject::MissingRun
                    }
                    crate::OutboundTerminalCause::ClosedExecution => {
                        tokeira_kernel::Reject::RunClosed(tokeira_types::ExecutionStatus::Completed)
                    }
                    crate::OutboundTerminalCause::SignalLimit => {
                        tokeira_kernel::Reject::SignalLimitExceeded
                    }
                })
                .into())
            }
            crate::OutboundDeliveryOutcome::Obsolete => Err(RecoveryError::Obsolete.into()),
            crate::OutboundDeliveryOutcome::NotOwner => Err(WaitsForShard(home).after(
                crate::NotShardOwner::local(home, tokeira_types::ShardEpoch::ZERO),
            )),
            // Also what 0.9.1 answers when it can't read what the sender stored.
            crate::OutboundDeliveryOutcome::Retryable => Err(WaitsForShard(home)
                .after(anyhow::anyhow!("outbound destination requires rediscovery"))),
            // A failure and never a refusal. A refusal would go into the
            // sender's history, where the move of the shard can't undo it.
            crate::OutboundDeliveryOutcome::OlderReceiver => {
                Err(WaitsForShard(home).after(ReceiverIsOlder(home)))
            }
        }
    }
}

fn authority(row: &OperationRow) -> DeliveryGuard {
    DeliveryGuard::Operation {
        incarnation: row.incarnation,
    }
}

/// Metadata owns a sequence but no public event. The lane/store still apply the
/// normal fencing, derivation and projection rules to this complete state.
fn metadata_transition(mut state: WorkflowState) -> Transition {
    let expected_seq = state.transition_seq;
    state.transition_seq = tokeira_types::TransitionSeq(expected_seq.0 + 1);
    Transition {
        expected_seq,
        next_state: state,
        history_events: Default::default(),
        event_principals: Default::default(),
        request_dedupe_ops: Default::default(),
        activity_ops: Default::default(),
        timer_ops: Default::default(),
        dispatch_ops: Default::default(),
        events_numbered_at_close: 0,
        workflow_task_heartbeat_timed_out: false,
        growth_limits: Some(crate::run_growth::run_growth_limits()),
        current_run_seen: None,
    }
}

fn require_applied(result: CommitResult) -> Result<WorkflowState> {
    match result {
        CommitResult::Applied { new_state } => Ok(new_state),
        other => anyhow::bail!("outbound transition did not apply: {other:?}"),
    }
}
