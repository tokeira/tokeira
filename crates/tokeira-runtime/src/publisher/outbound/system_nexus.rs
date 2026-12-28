//! Route the reserved endpoint by target workflow. References identify a
//! scheduled event, never a caller-supplied request. Only the source publisher
//! can turn an observed answer into a fenced operation resolution.

use std::{
    sync::{Arc, RwLock},
    time::Duration,
};

use anyhow::{Result, ensure};
use tokeira_kernel::{
    Link, LinkWorkflowEventReference, LoadedRun, NexusResolution, OperationKind,
    PendingNexusOperation, limits::SYSTEM_NEXUS_ENDPOINT,
};
use tokeira_proto::enums::EventType;
use tokeira_storage::{DeliveryGuard, OperationRow, RecoveryError, RunRepository};
use tokeira_types::{NamespaceId, RequestId, RunKey, TransitionSeq, execution_home_bundle};
use tokio::time::Instant;
use tonic::Code;

use super::RuntimeDispatchPublisher;
use crate::{
    DeliveryPhase, OutboundDeliveryOutcome as Outcome, OutboundDeliveryReference as Reference,
    SystemNexusDelivery, SystemNexusFailure,
    lane::OutboundSubmission,
    outbound::{
        delivery::{
            SystemRequestMismatch, committed_by_attempt, system_request_record, system_run_id,
        },
        driver::Attempt,
    },
    shard::ShardOwner,
};

// The history client converts the gRPC deadline into a service error
// before Nexus adds its type (common/rpc/grpc.go:114-125,
// common/serviceerror/convert.go:56 and
// components/nexusoperations/executors.go:535-540,1050-1061 @ v1.32.0).
fn deadline_exceeded() -> Outcome {
    Outcome::SystemFailure(SystemNexusFailure {
        system_resource_exhausted: false,
        code: Code::DeadlineExceeded,
        message: "DeadlineExceeded: context deadline exceeded".into(),
    })
}

fn unavailable() -> SystemNexusFailure {
    SystemNexusFailure {
        system_resource_exhausted: false,
        code: Code::Unavailable,
        message: "Unavailable: system Nexus target owner unavailable".into(),
    }
}

// The history client retries fewer errors than the operation. In particular,
// a bare Aborted or ResourceExhausted lacks the typed detail that permits
// a retry. Ownership loss arrives as NotOwner, transport loss as Retryable
// (common/util.go:130-131,204-209,338-377,766-790 @ v1.32.0).
fn history_retry_delay(outcome: &Outcome, call_id: uuid::Uuid) -> Option<Duration> {
    const INTERVAL: Duration = Duration::from_millis(50);
    let base = match outcome {
        Outcome::NotOwner | Outcome::Retryable => INTERVAL,
        Outcome::SystemFailure(error) => match error.code {
            Code::ResourceExhausted if error.system_resource_exhausted => Duration::from_secs(1),
            Code::Internal | Code::Unavailable => {
                // Tokeira's service_error formats these messages as `Kind: text`.
                // Strip only the first prefix because Temporal compares the exact
                // handover text (common/util.go:130-131,356-377 @ v1.32.0).
                if let Some((_, "Namespace replication in Handover state.")) =
                    error.message.split_once(": ")
                {
                    return None;
                }
                INTERVAL
            }
            _ => return None,
        },
        _ => return None,
    };
    // Spread retries over [80%, 100%) using the fresh call UUID so a
    // resend needs no new identity. System overload uses the longer throttle
    // interval (common/util.go:45-46,179-180, common/backoff/retry.go:15-24,81-83
    // and common/backoff/retrypolicy.go:173-184 @ v1.32.0).
    let spread = base / 5;
    Some(base - spread + Duration::from_nanos((call_id.as_u128() % spread.as_nanos()) as u64))
}

impl<R: RunRepository + 'static> RuntimeDispatchPublisher<R> {
    /// Check the request deadline before resolving the target. Revalidate
    /// source ownership after the call and verify a successful reply against
    /// the committed request record before allowing a source resolution.
    /// On `Err` nothing was resolved at the source. The driver re-invokes
    /// the same pending attempt with a fresh call id.
    pub(super) async fn invoke_system(
        &self,
        row: &OperationRow,
        namespace_id: NamespaceId,
        pending: &PendingNexusOperation,
        source: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<NexusResolution> {
        let handler = self.nexus_registry.system()?;
        let namespace = self
            .resolve_namespace_name(namespace_id)
            .await
            .ok_or_else(|| anyhow::anyhow!("system Nexus namespace unavailable"))?;
        let timeout = match self.start_budget(row, pending, self.clock.now()).await {
            Ok(timeout) => timeout,
            Err(timeout_type) => return Ok(NexusResolution::TimedOut { timeout_type }),
        };
        let deadline = Instant::now() + timeout;
        let workflow = match handler.target(&namespace, pending) {
            Ok(workflow) => workflow,
            Err(error) => return handler.resolve(&namespace, pending, Err(error)),
        };
        // Route by the processed target, as in components/nexusoperations/executors.go:1119-1144
        // and client/history/client_gen.go:1310-1327 @ v1.32.0. The receiver
        // recomputes both identifiers before allowing any effect.
        let home = execution_home_bundle(
            namespace_id.0.as_bytes(),
            workflow.0.as_bytes(),
            owner
                .read()
                .expect("shard owner lock poisoned")
                .shard_count(),
        );
        let call_id = self.identities.next_uuid();
        let run_id = system_run_id(&pending.operation_id, pending.attempt, call_id)?;
        let reference = Reference {
            phase: DeliveryPhase::SystemNexus { call_id },
            authority: super::authority(row),
            source_fence: source.fence.clone(),
            destination: RunKey::derive(namespace_id, &workflow, run_id),
            destination_home: home,
            // This phase has its own rule for an older receiver.
            exact: false,
        };
        // Only the history client's final answer reaches attempt accounting
        // (common/resource/fx.go:328-333, client/history/retryable_client_gen.go:944-957
        // and common/backoff/retry.go:63-101 @ v1.32.0).
        //
        // If a TERMINATE_EXISTING start loses its reply, Temporal history
        // generates a fresh run id on resend. During the minimum reuse interval
        // a namespace-scoped ResourceExhausted (BUSY_WORKFLOW) fails the attempt.
        // After that interval history replaces the run again
        // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:87,117-139
        // and service/history/api/workflow_id_dedup.go:104-105,183-204 @ v1.32.0).
        // Tokeira deliberately keeps the call id so a transport fault alone
        // cannot cause either outcome. DuplicateVerified reports the committed
        // run with started: false.
        let send = || async {
            source.validate(owner)?;
            if Instant::now() >= deadline {
                return Ok(deadline_exceeded());
            }
            let call = self.send_system(&reference, source, owner, deadline);
            let outcome = tokio::time::timeout_at(deadline, call)
                .await
                .unwrap_or_else(|_| deadline_exceeded());
            source.validate(owner)?;
            Ok::<_, anyhow::Error>(outcome)
        };
        let mut outcome = send().await?;
        if let Some(delay) = history_retry_delay(&outcome, call_id) {
            let retry_at = Instant::now() + delay;
            // Preserve the first error if the backoff would consume the
            // remaining budget or the timer wakes after the deadline.
            if retry_at < deadline {
                tokio::time::sleep_until(retry_at).await;
                if Instant::now() < deadline {
                    outcome = send().await?;
                }
            }
        }
        let answer = match outcome {
            Outcome::Applied { run_id, seq } | Outcome::DuplicateVerified { run_id, seq } => {
                // A storage error prevents the source save. Advancing the
                // attempt would invent a history failure
                // (components/nexusoperations/executors.go:339-345 and
                // chasm/lib/nexusoperation/operation_tasks.go:199-212 @ v1.32.0).
                let request = RequestId(pending.operation_id.clone());
                let duplicate = matches!(outcome, Outcome::DuplicateVerified { .. });
                let verified = match system_request_record(
                    self.repo.as_ref(),
                    namespace_id,
                    &workflow,
                    &request,
                )
                .await
                {
                    // Applied claims an effect by this exact attempt. A
                    // guarded duplicate only claims the selected request id
                    // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:333-339 @ v1.32.0).
                    Ok(Some(record))
                        if record.run_id == run_id
                            && record.first_seen_transition_seq == seq
                            && (duplicate
                                || committed_by_attempt(&record, reference.authority)) =>
                    {
                        true
                    }
                    Ok(_) if duplicate => {
                        let run = RunKey::derive(namespace_id, &workflow, run_id);
                        self.request_held_by(run, &request)
                            .await?
                            .is_some_and(|reached| reached >= seq)
                    }
                    Ok(_) => false,
                    // A corrupt record fails verification just like a missing
                    // one. Propagating it would repeat this attempt indefinitely.
                    Err(error) if error.is::<SystemRequestMismatch>() => false,
                    Err(error) => return Err(error),
                };
                if verified {
                    // Report a verified duplicate like a concurrent create
                    // that found its winner, even on the lost reply path above
                    // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-66,290-304 @ v1.32.0).
                    let started = matches!(outcome, Outcome::Applied { .. })
                        && RunKey::derive(namespace_id, &workflow, run_id) == reference.destination;
                    Ok((workflow, run_id, started))
                } else {
                    Err(unavailable())
                }
            }
            Outcome::SystemFailure(error) => Err(error),
            // A peer cannot retire a source attempt. If it is still current,
            // charge even an obsolete reply to backoff. Otherwise the source
            // guard rejects the resolution without touching the newer attempt.
            Outcome::Obsolete
            | Outcome::NotOwner
            | Outcome::Retryable
            | Outcome::Terminal(_)
            | Outcome::OlderReceiver => Err(unavailable()),
        };
        handler.resolve(&namespace, pending, answer)
    }

    /// The sequence that `run` has reached, if the run itself holds the
    /// operation's request ID.
    ///
    /// This proves the answer to a delivery whose create lost, when the request
    /// record can't: an update's ID has no record, and a later start with the
    /// same ID takes the record over.
    async fn request_held_by(
        &self,
        run: RunKey,
        request: &RequestId,
    ) -> Result<Option<TransitionSeq>> {
        let LoadedRun::Existing(state) = self.repo.load_run(run).await? else {
            return Ok(None);
        };
        let held = crate::runtime::run_records_request(self.repo.as_ref(), &state, request).await?;
        Ok(held.then_some(state.transition_seq))
    }

    async fn send_system(
        &self,
        reference: &Reference,
        source: &Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
        deadline: Instant,
    ) -> Outcome {
        // A retry may find new placement, but cannot renew the caller's
        // budget (components/nexusoperations/executors.go:253-276 @ v1.32.0).
        let home = reference.destination_home;
        let local = if home == source.acquisition.shard_id {
            Some(source.clone())
        } else {
            Attempt::capture(owner, home)
        };
        if let Some(attempt) = local {
            return self.receive_system(reference, attempt, owner).await;
        }
        let transport = self
            .outbound_transport
            .read()
            .expect("outbound transport lock poisoned")
            .clone();
        let Some(transport) = transport else {
            return Outcome::NotOwner;
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        match transport.deliver(reference.clone(), Some(remaining)).await {
            Ok(outcome) => outcome,
            Err(error)
                if error.is::<tokio::time::error::Elapsed>()
                    || error.downcast_ref::<tonic::Status>().is_some_and(|s| {
                        s.code() == Code::DeadlineExceeded
                            || (s.code() == Code::Cancelled && s.message() == "Timeout expired")
                    }) =>
            {
                deadline_exceeded()
            }
            Err(error) => {
                let text = error.to_string();
                let end = text
                    .floor_char_boundary(crate::MAX_SERVICE_ERROR_MESSAGE_BYTES.min(text.len()));
                tracing::warn!(error = %&text[..end], "system Nexus peer delivery failed");
                Outcome::Retryable
            }
        }
    }

    /// Accept only a local target acquisition. A peer never follows a
    /// redirect or resolves the caller on the sender's behalf.
    pub(crate) async fn receive_system(
        &self,
        reference: &Reference,
        attempt: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Outcome {
        match self.apply_system(reference, attempt, owner).await {
            Ok(outcome) => outcome,
            Err(error)
                if error.is::<crate::NotShardOwner>()
                    || error.is::<tokeira_storage::LeaseFenceLost>() =>
            {
                Outcome::NotOwner
            }
            Err(error)
                if matches!(
                    error.downcast_ref::<RecoveryError>(),
                    Some(RecoveryError::Obsolete)
                ) =>
            {
                Outcome::Obsolete
            }
            Err(error) => {
                tracing::warn!(%error, "system Nexus delivery could not be verified");
                Outcome::Retryable
            }
        }
    }

    async fn apply_system(
        &self,
        reference: &Reference,
        attempt: Attempt,
        owner: &Arc<RwLock<ShardOwner>>,
    ) -> Result<Outcome> {
        attempt.validate(owner)?;
        let DeliveryGuard::Operation { incarnation } = reference.authority else {
            return Err(RecoveryError::Obsolete.into());
        };
        ensure!(
            incarnation.key.kind == OperationKind::NexusStart && incarnation.requested_event == 0,
            RecoveryError::Obsolete
        );
        let LoadedRun::Existing(source) = self.repo.load_run(incarnation.key.source_run).await?
        else {
            return Err(RecoveryError::Obsolete.into());
        };
        let shards = owner
            .read()
            .expect("shard owner lock poisoned")
            .shard_count();
        let home = execution_home_bundle(
            source.namespace_id.0.as_bytes(),
            source.workflow_id.0.as_bytes(),
            shards,
        );
        reference.source_fence.ensure_home(home)?;
        ensure!(
            tokeira_storage::derive_operations(&source, home)?
                .iter()
                .any(|row| row.incarnation == incarnation),
            RecoveryError::Obsolete
        );
        let pending = source
            .pending_nexus_operations
            .values()
            .find(|op| op.scheduled_event_id == incarnation.key.initiating_event)
            // The caller judges deadlines (components/nexusoperations/executors.go:220-238
            // @ v1.32.0). A fast target clock must not veto a live call. The
            // attempt number also names the backoff state before the caller
            // commits NexusOperationRetry, so require that durable transition.
            .filter(|op| op.endpoint == SYSTEM_NEXUS_ENDPOINT && op.next_attempt_at.is_none())
            .ok_or(RecoveryError::Obsolete)?;
        let namespace_id = source.namespace_id;
        let namespace = self
            .resolve_namespace_name(namespace_id)
            .await
            .ok_or_else(|| anyhow::anyhow!("system Nexus namespace unavailable"))?;
        let handler = self.nexus_registry.system()?;
        let workflow = match handler.target(&namespace, pending) {
            Ok(workflow) => workflow,
            Err(error) => return Ok(Outcome::SystemFailure(error)),
        };
        let call_id = reference
            .phase
            .system_call_id()
            .filter(|id| !id.is_nil())
            .ok_or(RecoveryError::Obsolete)?;
        let run_id = system_run_id(&pending.operation_id, pending.attempt, call_id)?;
        ensure!(
            reference.destination == RunKey::derive(namespace_id, &workflow, run_id)
                && reference.destination_home == attempt.acquisition.shard_id
                && reference.destination_home
                    == execution_home_bundle(
                        namespace_id.0.as_bytes(),
                        workflow.0.as_bytes(),
                        shards
                    ),
            RecoveryError::Obsolete
        );
        let request = RequestId(pending.operation_id.clone());
        let lookup =
            || system_request_record(self.repo.as_ref(), namespace_id, &workflow, &request);
        attempt.validate(owner)?;
        let submission = OutboundSubmission {
            required_parent: None,
            attempt,
            authority: reference.authority,
            source_fence: reference.source_fence.clone(),
        };
        // The request record can belong to an earlier call of this same
        // attempt. Only the lifecycle path can select the current run and
        // validate the signal before deduplicating it
        // (service/history/api/signalwithstartworkflow/signal_with_start_workflow.go:41-75,319-339 @ v1.32.0).
        let previous = lookup().await?;
        let caller = Link::WorkflowEvent {
            namespace,
            workflow_id: source.workflow_id.0.clone(),
            run_id: source.run_id.0.to_string(),
            reference: Some(LinkWorkflowEventReference::Event {
                event_id: pending.scheduled_event_id,
                event_type: EventType::NexusOperationScheduled as i32,
            }),
        };
        // Hydration alone would race lease transfer or operation timeout. All
        // target commands carry this guard through OCC and replacement into
        // the same storage transaction as the effect and request record.
        let delivery = SystemNexusDelivery {
            proposed: reference.destination,
            run_id,
            request_id: request.clone(),
            submission,
        };
        match handler
            .execute(namespace_id, caller, pending, delivery)
            .await
        {
            Ok((run_id, started)) => {
                let Some(record) = lookup().await?.filter(|r| r.run_id == run_id) else {
                    let run = RunKey::derive(namespace_id, &workflow, run_id);
                    let held = self.request_held_by(run, &request).await?;
                    let seq = held
                        .filter(|_| !started)
                        .ok_or_else(|| anyhow::anyhow!("system Nexus commit proof unavailable"))?;
                    return Ok(Outcome::DuplicateVerified { run_id, seq });
                };
                let seq = record.first_seen_transition_seq;
                // A racing delivery can win after the initial lookup. The
                // proposed id alone cannot distinguish the winner from a retry.
                let ours = committed_by_attempt(&record, reference.authority);
                ensure!(
                    !started || (ours && record.run_key == reference.destination),
                    "system Nexus start proof mismatch"
                );
                if !started
                    && (!ours
                        || record.run_key == reference.destination
                        || previous.as_ref() == Some(&record))
                {
                    Ok(Outcome::DuplicateVerified { run_id, seq })
                } else {
                    Ok(Outcome::Applied { run_id, seq })
                }
            }
            Err(refusal) => Ok(refusal),
        }
    }
}

#[cfg(test)]
mod tests {
    //! Isolate history-client classification and jitter from timer granularity.

    use super::*;
    use uuid::Uuid;

    #[test]
    fn history_retry_delay_matches_handover_text_and_jitter_bounds() {
        let failure = |code, message: &str, system_resource_exhausted| {
            Outcome::SystemFailure(SystemNexusFailure {
                code,
                message: message.into(),
                system_resource_exhausted,
            })
        };
        let handover = failure(
            Code::Unavailable,
            "Unavailable: Namespace replication in Handover state.",
            false,
        );
        let limited = failure(Code::ResourceExhausted, "ResourceExhausted: busy", false);
        for outcome in [handover, limited] {
            assert_eq!(history_retry_delay(&outcome, Uuid::from_u128(1)), None);
        }
        let similar = failure(
            Code::Unavailable,
            "Unavailable: Namespace replication in Handover state",
            false,
        );
        let overload = failure(Code::ResourceExhausted, "ResourceExhausted: busy", true);
        for (outcome, minimum_ms, limit_ms) in [
            (Outcome::NotOwner, 40, 50),
            (Outcome::Retryable, 40, 50),
            (similar, 40, 50),
            (overload, 800, 1000),
        ] {
            let minimum = Duration::from_millis(minimum_ms);
            let limit = Duration::from_millis(limit_ms);
            let spread = (limit - minimum).as_nanos();
            for (id, expected) in [
                (spread - 1, limit - Duration::from_nanos(1)),
                (spread, minimum),
            ] {
                assert_eq!(
                    history_retry_delay(&outcome, Uuid::from_u128(id)),
                    Some(expected),
                    "{outcome:?}"
                );
            }
        }
    }
}
