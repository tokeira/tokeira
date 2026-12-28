//! Committed close obligations survive source closure and delivery loss. Target
//! lineage and current-pointer guards prevent an old parent from affecting a
//! reused workflow ID; only a definitive relationship outcome retires an intent.

use std::{
    pin::Pin,
    sync::{Arc, RwLock},
};

use anyhow::{Result, ensure};
use tokeira_kernel::{ChildOutcomeIdentity, LoadedRun, WorkflowState};
use tokeira_storage::{
    CommitResult, DefinitiveOutcome, DeliveryGuard, IntentDescriptor, IntentPayload,
    IntentRetirement, IntentRow, RecoveryError, RunRepository, codec::holds_binary_metadata,
};
use tokeira_types::{ExecutionStatus, RunKey};

use super::RuntimeDispatchPublisher;
use crate::{outbound::driver::Attempt, shard::ShardOwner};

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    /// Deliver what a closed run owes, and retire the intent once its outcome is
    /// definitive. The future is boxed as in [`Self::drive_outbound_operation`].
    pub(crate) fn drive_outbound_intent<'a>(
        &'a self,
        descriptor: IntentDescriptor,
        attempt: Attempt,
        owner: &'a Arc<RwLock<ShardOwner>>,
    ) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>> {
        Box::pin(self.deliver_intent(descriptor, attempt, owner))
    }

    async fn deliver_intent(
        &self,
        descriptor: IntentDescriptor,
        attempt: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<()> {
        attempt.validate(owner)?;
        let Some(intent) = self.repo.load_intent(descriptor.key).await? else {
            return Ok(());
        };
        ensure!(
            intent.source_home == attempt.acquisition.shard_id,
            "intent source home changed"
        );
        if matches!(intent.payload, IntentPayload::CloseBatch { .. }) {
            attempt.validate(owner)?;
            self.repo
                .expand_close_batch(intent.key, attempt.fence)
                .await?;
            return Ok(());
        }
        let outcome = match &intent.payload {
            IntentPayload::ParentClose { .. } => {
                self.deliver_parent_close(&intent, &attempt, owner).await?
            }
            IntentPayload::ChildRelease { .. } => {
                self.deliver_child_release(&intent, &attempt, owner).await?
            }
            IntentPayload::ChildResult { .. } => {
                self.deliver_child_result(&intent, &attempt, owner).await?
            }
            IntentPayload::CloseBatch { .. } => unreachable!("batch expanded above"),
            IntentPayload::Successor { .. } => {
                anyhow::bail!("successor requires atomic publication")
            }
        };
        attempt.validate(owner)?;
        self.repo
            .retire_intent(
                IntentRetirement {
                    key: intent.key,
                    outcome,
                },
                attempt.fence,
            )
            .await?;
        Ok(())
    }

    async fn deliver_child_release(
        &self,
        intent: &IntentRow,
        attempt: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<DefinitiveOutcome> {
        let IntentPayload::ChildRelease { release } = &intent.payload else {
            unreachable!("kind checked");
        };
        let LoadedRun::Existing(source) = self
            .repo
            .load_outbound_source(intent.key.source_run)
            .await?
        else {
            return Err(RecoveryError::InvalidIdentity {
                run: intent.key.source_run,
                detail: "child release source unavailable while intent remains",
            }
            .into());
        };
        ensure!(
            !source.is_open(),
            "child release intent source is still open"
        );
        let target = RunKey::derive(
            release.namespace_id,
            &release.workflow_id,
            release.child_run_id,
        );
        let LoadedRun::Existing(child) = self.repo.load_outbound_source(target).await? else {
            return Ok(DefinitiveOutcome::Absent);
        };
        if !child.is_open() {
            return Ok(DefinitiveOutcome::Absent);
        }
        if !self.child_release_matches(&source, &child, release).await? {
            return Ok(DefinitiveOutcome::Obsolete);
        }
        attempt.validate(owner)?;
        let result = self
            .destination(
                target,
                (release.namespace_id, &release.workflow_id),
                crate::DeliveryPhase::ChildRelease,
                DeliveryGuard::Intent(intent.key),
                attempt,
                owner,
                // A release holds only identifiers.
                async { Ok(false) },
            )
            .await?;
        if let CommitResult::Applied { new_state } = result {
            if !new_state.is_open() {
                return Ok(DefinitiveOutcome::Absent);
            }
            if self
                .child_release_matches(&source, &new_state, release)
                .await?
                && new_state
                    .outbound
                    .as_ref()
                    .and_then(|outbound| outbound.child_gate.as_ref())
                    .is_some_and(|gate| gate.released)
            {
                // This includes an idempotent release after cancellation. Only
                // retire the intent; the closed source snapshot is immutable.
                return Ok(applied(&new_state));
            }
        }
        anyhow::bail!("child release target outcome requires rediscovery")
    }

    async fn deliver_parent_close(
        &self,
        intent: &IntentRow,
        attempt: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<DefinitiveOutcome> {
        let IntentPayload::ParentClose {
            namespace_id,
            workflow_id,
            initiating_event,
            first_child_run,
            policy: _,
        } = &intent.payload
        else {
            unreachable!("kind checked");
        };
        let Some(first) = first_child_run else {
            // No seed/confirmation means no authorized child could be created:
            // source closure and guarded child creation conflict in storage.
            return Ok(DefinitiveOutcome::Absent);
        };
        let Some(target) = self
            .repo
            .find_latest_run(*namespace_id, workflow_id)
            .await?
        else {
            return Ok(DefinitiveOutcome::Absent);
        };
        let LoadedRun::Existing(child) = self.repo.load_outbound_source(target).await? else {
            return Ok(DefinitiveOutcome::Absent);
        };
        if child.namespace_id != *namespace_id
            || child.workflow_id != *workflow_id
            || child.parent_initiated_event_id != *initiating_event
            || !self.began_chain(*first, &child).await?
        {
            return Ok(DefinitiveOutcome::Obsolete);
        }
        if !child.is_open() {
            return Ok(DefinitiveOutcome::Absent);
        }
        let LoadedRun::Existing(source) = self
            .repo
            .load_outbound_source(intent.key.source_run)
            .await?
        else {
            return Err(RecoveryError::InvalidIdentity {
                run: intent.key.source_run,
                detail: "parent-close source unavailable while intent remains",
            }
            .into());
        };
        // A sibling with the same workflow ID (or even a reset
        // reconnection to this chain) cannot override its owner's policy.
        if source.is_open()
            || !self
                .child_belongs_to(&source, &child, *initiating_event)
                .await?
        {
            return Ok(DefinitiveOutcome::Obsolete);
        }
        attempt.validate(owner)?;
        let result = self
            .destination(
                target,
                (*namespace_id, workflow_id),
                crate::DeliveryPhase::ParentClose,
                DeliveryGuard::CurrentIntent {
                    key: intent.key,
                    expected_current: Some(target),
                },
                attempt,
                owner,
                // The policy and its fixed reason are the same in 0.9.1. For a child
                // that it knows by another run than the parent does it answers that
                // the work is obsolete (publisher/outbound/delivery.rs @ v0.9.1).
                // That answer settles nothing here. The work stays stored, and the
                // driver tries it again until the shard has moved.
                async { Ok(false) },
            )
            .await?;
        match result {
            CommitResult::Applied { new_state }
                if !new_state.is_open() || new_state.cancel_requested =>
            {
                Ok(applied(&new_state))
            }
            _ => anyhow::bail!("parent-close target outcome requires rediscovery"),
        }
    }

    async fn deliver_child_result(
        &self,
        intent: &IntentRow,
        attempt: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<DefinitiveOutcome> {
        let IntentPayload::ChildResult {
            parent_run,
            identity,
            terminal_event,
        } = &intent.payload
        else {
            unreachable!("kind checked");
        };
        let LoadedRun::Existing(source) = self
            .repo
            .load_outbound_source(intent.key.source_run)
            .await?
        else {
            return Err(RecoveryError::InvalidIdentity {
                run: intent.key.source_run,
                detail: "child-result source unavailable while intent remains",
            }
            .into());
        };
        let Some((parent, known)) = self.result_parent(&source, *parent_run, *identity).await?
        else {
            return Ok(DefinitiveOutcome::Obsolete);
        };
        let target = parent.run_key;
        attempt.validate(owner)?;
        let result = self
            .destination(
                target,
                (parent.namespace_id, &parent.workflow_id),
                crate::DeliveryPhase::ChildResult,
                DeliveryGuard::Intent(intent.key),
                attempt,
                owner,
                // 0.9.1 knows every form that a result has. But it copies the
                // payloads into the parent's history as it reads them, with
                // altered text in the place of metadata that isn't UTF-8, and
                // the parent could never decode them. The state holds a result
                // and a failure as the last event does. Only a cancelled
                // child's details have to be read from there. The details of
                // a termination go to no parent
                // (child_result_command in publisher/outbound/delivery.rs @ v0.9.1).
                // It also drops a result if the parent knows the child by another
                // run than the result names.
                async {
                    if known != *identity {
                        return Ok(true);
                    }
                    match source.status {
                        ExecutionStatus::Completed => holds_binary_metadata(&source.close_result),
                        ExecutionStatus::Failed => holds_binary_metadata(&source.close_failure),
                        ExecutionStatus::Cancelled => {
                            let event =
                                self.delivery_event(source.run_key, *terminal_event).await?;
                            holds_binary_metadata(&event.kind)
                        }
                        _ => Ok(false),
                    }
                },
            )
            .await?;
        match result {
            CommitResult::Applied { new_state }
                if !new_state
                    .children
                    .contains_key(&identity.parent_initiated_event) =>
            {
                Ok(applied(&new_state))
            }
            _ => anyhow::bail!("child result target outcome requires rediscovery"),
        }
    }

    /// Both ends independently resolve the original relationship. A delayed
    /// reference may reach a different owner after another reset. Only the
    /// actual child can supply a missing Started (service/history/api/recordchildworkflowcompleted/api.go:108-135 @ v1.32.0).
    ///
    /// The identity that comes back names the child by the first run that the parent
    /// has for it, which is what the parent's transition compares.
    pub(super) async fn result_parent(
        &self,
        source: &WorkflowState,
        parent_run: RunKey,
        mut identity: ChildOutcomeIdentity,
    ) -> Result<Option<(WorkflowState, ChildOutcomeIdentity)>> {
        ensure!(
            !source.is_open()
                && source.parent_run_key == Some(parent_run)
                && source.parent_initiated_event_id == identity.parent_initiated_event
                && source.first_execution_run_id.unwrap_or(source.run_id)
                    == identity.child_first_run
                && source.run_id == identity.child_final_run,
            RecoveryError::InvalidIdentity {
                run: source.run_key,
                detail: "child terminal lineage mismatch"
            }
        );
        let Some(parent) = self.child_parent(source, None).await? else {
            return Ok(None);
        };
        let id = identity.parent_initiated_event;
        let Some(child) = parent.children.get(&id) else {
            return Ok(None);
        };
        if child.child_workflow_id != source.workflow_id
            || child.namespace_id != source.namespace_id
        {
            return Ok(None);
        }
        let seed = parent
            .outbound
            .as_ref()
            .and_then(|o| o.child_seeds.get(&id))
            .map(|seed| seed.child_run_id);
        identity.child_first_run = match child.child_run_id.or(seed) {
            Some(known) => {
                if seed.is_some_and(|seed| seed != known)
                    || !self.began_chain(known, source).await?
                {
                    return Ok(None);
                }
                known
            }
            // The parent has no name for the child to compare. It gets one with this
            // result, which supplies the missing Started.
            None => self.chain_start(source).await?,
        };
        Ok(Some((parent, identity)))
    }
}

fn applied(state: &WorkflowState) -> DefinitiveOutcome {
    DefinitiveOutcome::Applied {
        run: state.run_key,
        seq: state.transition_seq,
    }
}
