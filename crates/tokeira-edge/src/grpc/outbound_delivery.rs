//! Bounded, purpose-authenticated transport of committed outbound references.
//! Wire validation lives here; runtime alone hydrates and validates workflow
//! relationships. Responses contain no payloads, credentials or redirect URLs.

use std::{fmt, sync::Arc};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use tokeira_kernel::{OperationIncarnation, OperationKey, OperationKind};
use tokeira_proto::internal::runtime::{self as wire, outbound_delivery_request::Reference};
use tokeira_runtime::{
    DeliveryPhase, OutboundDeliveryOutcome, OutboundDeliveryReference, OutboundDeliveryTransport,
    OutboundTerminalCause, SystemNexusFailure, TokeiraRuntime,
};
use tokeira_storage::{
    DeliveryGuard, ExecutionHomeFence, IntentKey, IntentKind, RunRepository, WriteFence,
};
use tokeira_types::{RunId, RunKey, ShardEpoch, ShardId, TransitionSeq};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use super::{
    peer_transport::PeerChannels,
    workflow_offer::{
        OUTBOUND_TIMEOUT, OfferGate, OfferResponseLimit, OutboundBudget, PeerOfferEndpoint,
    },
};
use crate::RoutingCache;

const MAX_REFERENCE_BYTES: usize = 4096;

#[cfg(test)]
#[path = "outbound_delivery_tests.rs"]
pub(crate) mod tests;

/// Installed only on network stacks; the outer gate removes its route when peer
/// bootstrap material is absent, before authentication or protobuf decoding.
pub struct OutboundDeliveryGrpc<R> {
    runtime: Arc<TokeiraRuntime<R>>,
    peer: Option<Arc<PeerOfferEndpoint>>,
}

impl<R> fmt::Debug for OutboundDeliveryGrpc<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OutboundDeliveryGrpc")
            .finish_non_exhaustive()
    }
}

impl<R: RunRepository + 'static> OutboundDeliveryGrpc<R> {
    /// Reuse already-validated bootstrap material; this constructor reads no file.
    pub fn new(runtime: Arc<TokeiraRuntime<R>>, peer: Option<Arc<PeerOfferEndpoint>>) -> Self {
        Self { runtime, peer }
    }

    /// Enforce purpose authentication, concurrency, deadline and pre-decode size.
    pub fn into_service(
        self,
    ) -> OfferGate<wire::outbound_delivery_server::OutboundDeliveryServer<Self>> {
        let peer = self.peer.clone();
        OfferGate::new(
            wire::outbound_delivery_server::OutboundDeliveryServer::new(self)
                .max_decoding_message_size(MAX_REFERENCE_BYTES)
                .max_encoding_message_size(MAX_REFERENCE_BYTES),
            peer,
        )
    }
}

#[tonic::async_trait]
impl<R: RunRepository + 'static> wire::outbound_delivery_server::OutboundDelivery
    for OutboundDeliveryGrpc<R>
{
    async fn deliver(
        &self,
        request: Request<wire::OutboundDeliveryRequest>,
    ) -> Result<Response<wire::OutboundDeliveryResponse>, Status> {
        // The service is exposed only through into_service's pre-decode gate.
        if self.peer.is_none() {
            return Err(Status::unimplemented("unknown method"));
        }
        let (_, extensions, request) = request.into_parts();
        let system = request.phase == wire::OutboundDeliveryPhase::SystemNexus as i32;
        let outcome = match decode_reference(request) {
            Ok(reference) => {
                OutboundBudget::admit(&extensions, reference.phase);
                self.runtime.deliver_outbound_reference(reference).await
            }
            // Only a receiver that understands the phase can reject its
            // contents definitively. A bare status could come from a proxy.
            Err(status) if system => OutboundDeliveryOutcome::SystemFailure(SystemNexusFailure {
                system_resource_exhausted: false,
                code: status.code(),
                message: format!("{:?}: {}", status.code(), status.message()),
            }),
            Err(status) => return Err(status),
        };
        Ok(Response::new(encode_outcome(outcome)))
    }
}

/// One bounded attempt against the current placement snapshot. Owner changes
/// yield to durable discovery, which resolves placement afresh on its next try.
#[derive(Debug)]
pub struct RemoteOutboundDelivery {
    routing: Arc<RoutingCache>,
    peer: Arc<PeerOfferEndpoint>,
    channels: PeerChannels,
}

impl RemoteOutboundDelivery {
    /// Use the existing routing subscription and validated peer signer.
    pub fn new(routing: Arc<RoutingCache>, peer: Arc<PeerOfferEndpoint>) -> Self {
        Self {
            routing,
            peer,
            channels: PeerChannels::default(),
        }
    }

    /// Reach destination owners through `connector` instead of a TCP dial.
    pub fn with_peer_connector(mut self, connector: super::peer_transport::PeerConnector) -> Self {
        self.channels = PeerChannels::with_connector(connector);
        self
    }
}

#[async_trait]
impl OutboundDeliveryTransport for RemoteOutboundDelivery {
    async fn deliver(
        &self,
        reference: OutboundDeliveryReference,
        remaining: Option<std::time::Duration>,
    ) -> Result<OutboundDeliveryOutcome> {
        let snapshot = self.routing.snapshot();
        let owner = snapshot
            .lookup_bundle_owner(reference.destination_home)
            .ok_or_else(|| anyhow!("outbound destination has no placement"))?;
        let endpoint = snapshot
            .lookup_node_endpoint(owner.node_id)
            .ok_or_else(|| anyhow!("outbound destination has no endpoint"))?;
        let channel = self.channels.get(&endpoint.as_authority())?;
        let now = self.peer.unix_seconds()?;
        let token = self.peer.signer().outbound_token_at(now)?;
        let wire = encode_reference(&reference)?;
        let mut request = Request::new(wire);
        // Propagate the same bound to the peer and the local wait. The
        // receiver's wall clock can differ from the caller's
        // (components/nexusoperations/executors.go:220-230 @ v1.32.0).
        let timeout = if reference.phase.system_call_id().is_some() {
            let max = tokeira_runtime::nexus::NEXUS_REQUEST_TIMEOUT.unsigned_abs();
            remaining.unwrap_or(max).min(max)
        } else {
            remaining.map_or(OUTBOUND_TIMEOUT, |left| left.min(OUTBOUND_TIMEOUT))
        };
        request.set_timeout(timeout);
        request
            .metadata_mut()
            .insert("authorization", token.authorization().parse()?);
        let mut client = wire::outbound_delivery_client::OutboundDeliveryClient::new(
            OfferResponseLimit::new(channel),
        )
        .max_decoding_message_size(MAX_REFERENCE_BYTES)
        .max_encoding_message_size(MAX_REFERENCE_BYTES);
        match tokio::time::timeout(timeout, client.deliver(request)).await? {
            Ok(response) => decode_outcome(response.into_inner(), &reference),
            Err(status) => peer_refusal(status, &reference),
        }
    }
}

fn peer_refusal(
    status: Status,
    reference: &OutboundDeliveryReference,
) -> Result<OutboundDeliveryOutcome> {
    let system = reference.phase.system_call_id().is_some();
    // Freeze the old decoder's exact refusal independently of our own
    // diagnostics. Other transport statuses carry no service answer either,
    // but remain transport errors for the caller's normal unavailable path.
    if (system || reference.exact)
        && status.code() == tonic::Code::InvalidArgument
        && status.message() == "malformed outbound reference"
    {
        // 0.9.1 answers each phase number that it doesn't know like this,
        // before it reads or writes anything (decode_reference in
        // crates/tokeira-edge/src/grpc/outbound_delivery.rs @ v0.9.1). An
        // owner of this release would give a damaged exact reference the same
        // answer. That is tried again too, so nothing is lost by the mix-up.
        return Ok(if reference.exact {
            OutboundDeliveryOutcome::OlderReceiver
        } else {
            OutboundDeliveryOutcome::Retryable
        });
    }
    if system && let Some(message) = super::status_limit::limited_message(status.message()) {
        return Err(Status::new(status.code(), message).into());
    }
    Err(status.into())
}

fn invalid() -> Status {
    Status::invalid_argument("malformed outbound reference")
}

fn uuid(bytes: &[u8]) -> Result<Uuid, Status> {
    let value = Uuid::from_slice(bytes).map_err(|_| invalid())?;
    if value.is_nil() {
        return Err(invalid());
    }
    Ok(value)
}

fn decode_reference(
    value: wire::OutboundDeliveryRequest,
) -> Result<OutboundDeliveryReference, Status> {
    let system = value.phase == wire::OutboundDeliveryPhase::SystemNexus as i32;
    decode_fields(value).map_err(|status| {
        if system {
            Status::invalid_argument("invalid system Nexus delivery reference")
        } else {
            status
        }
    })
}

fn decode_fields(
    value: wire::OutboundDeliveryRequest,
) -> Result<OutboundDeliveryReference, Status> {
    let source = RunKey(uuid(&value.source_run_key)?);
    let destination = RunKey(uuid(&value.destination_run_key)?);
    if value.source_owner.is_empty()
        || value.source_owner.len() > 256
        || !value.source_owner.is_ascii()
        || value.source_epoch == 0
    {
        return Err(invalid());
    }
    let wire_phase = wire::OutboundDeliveryPhase::try_from(value.phase).map_err(|_| invalid())?;
    let exact = matches!(
        wire_phase,
        wire::OutboundDeliveryPhase::ChildStartExact
            | wire::OutboundDeliveryPhase::ChildReplaceExact
            | wire::OutboundDeliveryPhase::ExternalExact
            | wire::OutboundDeliveryPhase::ChildResultExact
    );
    let phase = match wire_phase {
        wire::OutboundDeliveryPhase::ChildStart | wire::OutboundDeliveryPhase::ChildStartExact => {
            DeliveryPhase::ChildStart
        }
        wire::OutboundDeliveryPhase::ChildReplace
        | wire::OutboundDeliveryPhase::ChildReplaceExact => DeliveryPhase::ChildReplace,
        wire::OutboundDeliveryPhase::ChildRelease => DeliveryPhase::ChildRelease,
        wire::OutboundDeliveryPhase::External | wire::OutboundDeliveryPhase::ExternalExact => {
            DeliveryPhase::External
        }
        wire::OutboundDeliveryPhase::ParentClose => DeliveryPhase::ParentClose,
        wire::OutboundDeliveryPhase::ChildResult
        | wire::OutboundDeliveryPhase::ChildResultExact => DeliveryPhase::ChildResult,
        wire::OutboundDeliveryPhase::SystemNexus => DeliveryPhase::SystemNexus {
            call_id: uuid(value.system_call_id.as_deref().ok_or_else(invalid)?)?,
        },
        wire::OutboundDeliveryPhase::Unspecified => return Err(invalid()),
    };
    if phase.system_call_id().is_none() && value.system_call_id.is_some() {
        return Err(invalid());
    }
    let current = value
        .expected_current_run_key
        .as_deref()
        .map(uuid)
        .transpose()?
        .map(RunKey);
    let authority = match value.reference.ok_or_else(invalid)? {
        Reference::Operation(operation) => {
            if operation.initiating_event_id <= 0 || operation.requested_event_id < 0 {
                return Err(invalid());
            }
            let kind = match (operation.kind, phase) {
                (1, DeliveryPhase::ChildStart | DeliveryPhase::ChildReplace) => {
                    OperationKind::ChildStart
                }
                (2, DeliveryPhase::ChildRelease) => OperationKind::ChildRelease,
                (3, DeliveryPhase::External) => OperationKind::ExternalSignal,
                (4, DeliveryPhase::External) => OperationKind::ExternalCancel,
                (5, DeliveryPhase::SystemNexus { .. }) if operation.requested_event_id == 0 => {
                    OperationKind::NexusStart
                }
                _ => return Err(invalid()),
            };
            let incarnation = OperationIncarnation {
                key: OperationKey {
                    source_run: source,
                    kind,
                    initiating_event: operation.initiating_event_id,
                },
                requested_event: operation.requested_event_id,
                attempt: operation.attempt,
            };
            if phase == DeliveryPhase::ChildStart {
                DeliveryGuard::CurrentOperation {
                    incarnation,
                    expected_current: current,
                }
            } else {
                if current.is_some() {
                    return Err(invalid());
                }
                DeliveryGuard::Operation { incarnation }
            }
        }
        Reference::Intent(intent) => {
            if intent.closing_transition_seq == 0 {
                return Err(invalid());
            }
            let kind = match (intent.kind, phase) {
                (1, DeliveryPhase::ParentClose) => IntentKind::ParentClose,
                (2, DeliveryPhase::ChildResult) => IntentKind::ChildResult,
                _ => return Err(invalid()),
            };
            let key = IntentKey {
                source_run: source,
                close_seq: TransitionSeq(intent.closing_transition_seq),
                kind,
                ordinal: intent.ordinal,
            };
            if phase == DeliveryPhase::ParentClose {
                if current != Some(destination) {
                    return Err(invalid());
                }
                DeliveryGuard::CurrentIntent {
                    key,
                    expected_current: current,
                }
            } else {
                if current.is_some() {
                    return Err(invalid());
                }
                DeliveryGuard::Intent(key)
            }
        }
    };
    Ok(OutboundDeliveryReference {
        authority,
        phase,
        destination,
        destination_home: ShardId(value.destination_home),
        source_fence: WriteFence::Lease(ExecutionHomeFence {
            home: ShardId(value.source_home),
            owner: value.source_owner,
            epoch: ShardEpoch(value.source_epoch),
        }),
        exact,
    })
}

fn encode_reference(
    reference: &OutboundDeliveryReference,
) -> Result<wire::OutboundDeliveryRequest> {
    let WriteFence::Lease(fence) = &reference.source_fence else {
        anyhow::bail!("unfenced execution cannot use peer delivery");
    };
    let (source, wire_reference, current) = match reference.authority {
        DeliveryGuard::Operation { incarnation }
        | DeliveryGuard::CurrentOperation { incarnation, .. } => {
            let current = match reference.authority {
                DeliveryGuard::CurrentOperation {
                    expected_current, ..
                } => expected_current,
                _ => None,
            };
            (
                incarnation.key.source_run,
                Reference::Operation(wire::OutboundOperationReference {
                    kind: incarnation.key.kind as u32,
                    initiating_event_id: incarnation.key.initiating_event,
                    requested_event_id: incarnation.requested_event,
                    attempt: incarnation.attempt,
                }),
                current,
            )
        }
        DeliveryGuard::Intent(key) | DeliveryGuard::CurrentIntent { key, .. } => {
            let current = match reference.authority {
                DeliveryGuard::CurrentIntent {
                    expected_current, ..
                } => expected_current,
                _ => None,
            };
            (
                key.source_run,
                Reference::Intent(wire::OutboundIntentReference {
                    kind: key.kind as u32,
                    closing_transition_seq: key.close_seq.0,
                    ordinal: key.ordinal,
                }),
                current,
            )
        }
    };
    let phase = match (reference.phase, reference.exact) {
        (DeliveryPhase::ChildStart, false) => wire::OutboundDeliveryPhase::ChildStart,
        (DeliveryPhase::ChildStart, true) => wire::OutboundDeliveryPhase::ChildStartExact,
        (DeliveryPhase::ChildReplace, false) => wire::OutboundDeliveryPhase::ChildReplace,
        (DeliveryPhase::ChildReplace, true) => wire::OutboundDeliveryPhase::ChildReplaceExact,
        (DeliveryPhase::ChildRelease, false) => wire::OutboundDeliveryPhase::ChildRelease,
        (DeliveryPhase::External, false) => wire::OutboundDeliveryPhase::External,
        (DeliveryPhase::External, true) => wire::OutboundDeliveryPhase::ExternalExact,
        (DeliveryPhase::ParentClose, false) => wire::OutboundDeliveryPhase::ParentClose,
        (DeliveryPhase::ChildResult, false) => wire::OutboundDeliveryPhase::ChildResult,
        (DeliveryPhase::ChildResult, true) => wire::OutboundDeliveryPhase::ChildResultExact,
        (DeliveryPhase::SystemNexus { .. }, false) => wire::OutboundDeliveryPhase::SystemNexus,
        // Sending the plain number instead would drop the sender's condition
        // without a word.
        (
            DeliveryPhase::ChildRelease
            | DeliveryPhase::ParentClose
            | DeliveryPhase::SystemNexus { .. },
            true,
        ) => anyhow::bail!("{:?} has no exact phase", reference.phase),
    };
    Ok(wire::OutboundDeliveryRequest {
        source_run_key: source.0.as_bytes().to_vec(),
        reference: Some(wire_reference),
        destination_run_key: reference.destination.0.as_bytes().to_vec(),
        destination_home: reference.destination_home.0,
        phase: phase as i32,
        expected_current_run_key: current.map(|key| key.0.as_bytes().to_vec()),
        source_home: fence.home.0,
        source_owner: fence.owner.clone(),
        source_epoch: fence.epoch.0,
        system_call_id: reference
            .phase
            .system_call_id()
            .map(|id| id.as_bytes().to_vec()),
    })
}

fn encode_outcome(outcome: OutboundDeliveryOutcome) -> wire::OutboundDeliveryResponse {
    let mut response = wire::OutboundDeliveryResponse::default();
    response.outcome = match outcome {
        OutboundDeliveryOutcome::Applied { run_id, seq } => {
            response.target_run_id = Some(run_id.0.as_bytes().to_vec());
            response.target_transition_seq = Some(seq.0);
            wire::OutboundDeliveryOutcome::Applied
        }
        OutboundDeliveryOutcome::DuplicateVerified { run_id, seq } => {
            response.target_run_id = Some(run_id.0.as_bytes().to_vec());
            response.target_transition_seq = Some(seq.0);
            wire::OutboundDeliveryOutcome::DuplicateVerified
        }
        OutboundDeliveryOutcome::SystemFailure(error) => {
            let retryable = error.retryable();
            response.system_failure = Some(wire::SystemNexusFailure {
                code: error.code as i32,
                system_resource_exhausted: error.system_resource_exhausted,
                message: error.message,
            });
            if retryable {
                wire::OutboundDeliveryOutcome::Retryable
            } else {
                wire::OutboundDeliveryOutcome::Terminal
            }
        }
        OutboundDeliveryOutcome::Terminal(cause) => {
            response.terminal_cause = Some(match cause {
                OutboundTerminalCause::MissingExecution => {
                    wire::OutboundTerminalCause::MissingExecution
                }
                OutboundTerminalCause::ClosedExecution => {
                    wire::OutboundTerminalCause::ClosedExecution
                }
                OutboundTerminalCause::SignalLimit => wire::OutboundTerminalCause::SignalLimit,
            } as i32);
            wire::OutboundDeliveryOutcome::Terminal
        }
        OutboundDeliveryOutcome::Obsolete => wire::OutboundDeliveryOutcome::Obsolete,
        OutboundDeliveryOutcome::NotOwner => wire::OutboundDeliveryOutcome::NotOwner,
        // Only a sender's transport concludes that a receiver is older, so no
        // receiver holds that outcome. It has no number, and a peer that got
        // it would have to try again as well.
        OutboundDeliveryOutcome::Retryable | OutboundDeliveryOutcome::OlderReceiver => {
            wire::OutboundDeliveryOutcome::Retryable
        }
    } as i32;
    response
}

fn decode_outcome(
    value: wire::OutboundDeliveryResponse,
    reference: &OutboundDeliveryReference,
) -> Result<OutboundDeliveryOutcome> {
    anyhow::ensure!(
        value.reset_redirect_run_id.is_none(),
        "unexpected outbound redirect"
    );
    let outcome = wire::OutboundDeliveryOutcome::try_from(value.outcome)?;
    if let Some(error) = value.system_failure {
        let code = tonic::Code::from_i32(error.code);
        anyhow::ensure!(
            reference.phase.system_call_id().is_some()
                && value.terminal_cause.is_none()
                && value.target_run_id.is_none()
                && value.target_transition_seq.is_none()
                && !error.message.is_empty()
                && (!error.system_resource_exhausted || code == tonic::Code::ResourceExhausted)
                && code != tonic::Code::Ok
                && code as i32 == error.code,
            "invalid system failure"
        );
        let failure = SystemNexusFailure {
            code,
            message: error.message,
            system_resource_exhausted: error.system_resource_exhausted,
        };
        let expected = if failure.retryable() {
            wire::OutboundDeliveryOutcome::Retryable
        } else {
            wire::OutboundDeliveryOutcome::Terminal
        };
        anyhow::ensure!(outcome == expected, "inconsistent system failure");
        return Ok(OutboundDeliveryOutcome::SystemFailure(failure));
    }
    if matches!(
        outcome,
        wire::OutboundDeliveryOutcome::Applied | wire::OutboundDeliveryOutcome::DuplicateVerified
    ) {
        anyhow::ensure!(value.terminal_cause.is_none(), "ambiguous outbound outcome");
        let run_id = RunId(uuid(
            value
                .target_run_id
                .as_deref()
                .ok_or_else(|| anyhow!("missing target identity"))?,
        )?);
        let seq = value
            .target_transition_seq
            .filter(|seq| *seq > 0)
            .ok_or_else(|| anyhow!("missing target sequence"))?;
        let seq = TransitionSeq(seq);
        if outcome == wire::OutboundDeliveryOutcome::DuplicateVerified {
            anyhow::ensure!(
                reference.phase.system_call_id().is_some(),
                "unexpected duplicate proof"
            );
            return Ok(OutboundDeliveryOutcome::DuplicateVerified { run_id, seq });
        }
        return Ok(OutboundDeliveryOutcome::Applied { run_id, seq });
    }
    anyhow::ensure!(
        value.target_run_id.is_none() && value.target_transition_seq.is_none(),
        "unexpected target identity"
    );
    if outcome == wire::OutboundDeliveryOutcome::Terminal {
        anyhow::ensure!(
            reference.phase == DeliveryPhase::External,
            "unexpected terminal refusal"
        );
        let cause = wire::OutboundTerminalCause::try_from(
            value
                .terminal_cause
                .ok_or_else(|| anyhow!("missing terminal cause"))?,
        )?;
        let signal = reference
            .authority
            .operation()
            .is_some_and(|op| op.key.kind == OperationKind::ExternalSignal);
        return Ok(OutboundDeliveryOutcome::Terminal(match cause {
            wire::OutboundTerminalCause::MissingExecution => {
                OutboundTerminalCause::MissingExecution
            }
            wire::OutboundTerminalCause::ClosedExecution if signal => {
                OutboundTerminalCause::ClosedExecution
            }
            wire::OutboundTerminalCause::SignalLimit if signal => {
                OutboundTerminalCause::SignalLimit
            }
            _ => anyhow::bail!("invalid terminal refusal for outbound kind"),
        }));
    }
    anyhow::ensure!(value.terminal_cause.is_none(), "unexpected terminal cause");
    Ok(match outcome {
        wire::OutboundDeliveryOutcome::Obsolete => OutboundDeliveryOutcome::Obsolete,
        wire::OutboundDeliveryOutcome::NotOwner => OutboundDeliveryOutcome::NotOwner,
        wire::OutboundDeliveryOutcome::Retryable => OutboundDeliveryOutcome::Retryable,
        _ => anyhow::bail!("unsupported outbound response"),
    })
}
