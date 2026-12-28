//! Bounded reference round-trips and rejection before recipe hydration.

use super::*;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use proptest::prelude::*;
use prost::Message;
use std::{
    sync::atomic::{AtomicUsize, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use tokeira_auth::peer::{PeerMaterial, PeerVerifier};
use tonic::{body::Body, codegen::Service};

#[derive(Debug)]
struct WireFixture(Arc<AtomicUsize>);

#[tonic::async_trait]
impl wire::outbound_delivery_server::OutboundDelivery for WireFixture {
    async fn deliver(
        &self,
        request: tonic::Request<wire::OutboundDeliveryRequest>,
    ) -> Result<tonic::Response<wire::OutboundDeliveryResponse>, Status> {
        decode_reference(request.into_inner())?;
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(tonic::Response::new(encode_outcome(
            OutboundDeliveryOutcome::Retryable,
        )))
    }
}

fn endpoint() -> Arc<PeerOfferEndpoint> {
    let material = PeerMaterial::generate().unwrap();
    Arc::new(PeerOfferEndpoint::new(
        PeerVerifier::new(material.profile().clone()).unwrap(),
        material.signer(material.profile()).unwrap(),
    ))
}

fn framed(payload: Vec<u8>) -> Body {
    let mut bytes = vec![0];
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend(payload);
    Body::new(Full::new(Bytes::from(bytes)))
}

fn reference(seed: u128, phase: u8) -> OutboundDeliveryReference {
    let source = RunKey(Uuid::from_u128(seed.saturating_add(1)));
    let destination = RunKey(Uuid::from_u128(7));
    let incarnation = OperationIncarnation {
        key: OperationKey {
            source_run: source,
            kind: match phase {
                0 | 1 => OperationKind::ChildStart,
                2 => OperationKind::ChildRelease,
                3 => OperationKind::ExternalSignal,
                7 => OperationKind::NexusStart,
                _ => OperationKind::ExternalCancel,
            },
            initiating_event: 4,
        },
        requested_event: 0,
        attempt: 0,
    };
    let source_seq = TransitionSeq(8);
    let authority = match phase {
        0 => DeliveryGuard::CurrentOperation {
            incarnation,
            expected_current: Some(destination),
        },
        5 => DeliveryGuard::CurrentIntent {
            key: IntentKey {
                source_run: source,
                close_seq: source_seq,
                kind: IntentKind::ParentClose,
                ordinal: 2,
            },
            expected_current: Some(destination),
        },
        6 => DeliveryGuard::Intent(IntentKey {
            source_run: source,
            close_seq: source_seq,
            kind: IntentKind::ChildResult,
            ordinal: 0,
        }),
        _ => DeliveryGuard::Operation { incarnation },
    };
    OutboundDeliveryReference {
        authority,
        destination,
        destination_home: ShardId(2),
        source_fence: WriteFence::Lease(ExecutionHomeFence {
            home: ShardId(1),
            owner: "source-node".into(),
            epoch: ShardEpoch(3),
        }),
        phase: match phase {
            0 => DeliveryPhase::ChildStart,
            1 => DeliveryPhase::ChildReplace,
            2 => DeliveryPhase::ChildRelease,
            3 | 4 => DeliveryPhase::External,
            5 => DeliveryPhase::ParentClose,
            7 => DeliveryPhase::SystemNexus {
                call_id: Uuid::from_u128(11),
            },
            _ => DeliveryPhase::ChildResult,
        },
        exact: false,
    }
}

/// The references of [`reference`] by number, with the exact number of each
/// phase that has one.
const PHASES: [(u8, i32, Option<i32>); 8] = [
    (0, 1, Some(8)),
    (1, 2, Some(9)),
    (2, 3, None),
    (3, 4, Some(10)),
    (4, 4, Some(10)),
    (5, 5, None),
    (6, 6, Some(11)),
    (7, 7, None),
];

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: outbound-dispatch-recovery, Property 18: Remote delivery grants no extra authority.
    #[test]
    fn grpc_frame_and_credentials_are_checked_before_reference_hydration(seed in 0u128..u128::MAX, auth in 0u8..5, oversized in any::<bool>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let peer = endpoint();
            let other = endpoint();
            let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
            let calls = Arc::new(AtomicUsize::new(0));
            let server = wire::outbound_delivery_server::OutboundDeliveryServer::new(WireFixture(calls.clone()))
                .max_decoding_message_size(MAX_REFERENCE_BYTES);
            let mut gate = OfferGate::new(server, (auth != 4).then_some(peer.clone()));
            let size = MAX_REFERENCE_BYTES + usize::from(oversized);
            let mut payload = encode_reference(&reference(seed, 3)).unwrap().encode_to_vec();
            let padding = size - payload.len() - 4;
            payload.extend_from_slice(&[0x9a, 0x06]);
            prost::encoding::encode_varint(padding as u64, &mut payload);
            payload.resize(size, 0);
            let mut request = http::Request::builder()
                .uri("/tokeira.internal.runtime.v1.OutboundDelivery/Deliver")
                .header("content-type", "application/grpc");
            let token = match auth {
                0 | 4 => Some(peer.signer().outbound_token_at(now).unwrap()),
                1 => Some(peer.signer().token_at(now).unwrap()),
                2 => Some(other.signer().outbound_token_at(now).unwrap()),
                _ => None,
            };
            if let Some(token) = token { request = request.header("authorization", token.authorization()); }
            let response = gate.call(request.body(framed(payload)).unwrap()).await.unwrap();
            let initial = response.headers().get("grpc-status").cloned();
            let body = response.into_body().collect().await.unwrap();
            let status = initial.or_else(|| body.trailers().and_then(|headers| headers.get("grpc-status")).cloned()).unwrap();
            prop_assert_eq!(calls.load(Ordering::SeqCst), usize::from(auth == 0 && !oversized));
            match auth {
                0 => prop_assert_eq!(status, if oversized { "8" } else { "0" }),
                1 => prop_assert_eq!(status, "7"),
                2 | 3 => prop_assert_eq!(status, "16"),
                _ => prop_assert_eq!(status, "12"),
            }
            Ok(())
        })?;
    }

    // Feature: outbound-dispatch-recovery, Property 18: Remote delivery grants no extra authority.
    #[test]
    fn references_round_trip_and_reject_unknown_authority(seed in any::<u128>(), phase in 0u8..8, exact in any::<bool>(), mutation in 0u8..7) {
        let mut reference = reference(seed, phase);
        reference.exact = exact && PHASES[usize::from(phase)].2.is_some();
        let mut encoded = encode_reference(&reference).unwrap();
        prop_assert_eq!(decode_reference(encoded.clone()).unwrap(), reference.clone());
        match mutation {
            0 => encoded.source_run_key.clear(),
            1 => encoded.destination_run_key = vec![0; 16],
            2 => encoded.reference = None,
            3 => encoded.phase = 99,
            4 => encoded.source_owner = "x".repeat(257),
            5 => encoded.source_epoch = 0,
            _ => match encoded.reference.as_mut().unwrap() {
                Reference::Operation(op) => op.kind = 99,
                Reference::Intent(intent) => intent.kind = 99,
            },
        }
        prop_assert_eq!(decode_reference(encoded).unwrap_err().code(), tonic::Code::InvalidArgument);
        let outcome = OutboundDeliveryOutcome::Applied { run_id: RunId(Uuid::from_u128(8)), seq: TransitionSeq(12) };
        prop_assert_eq!(decode_outcome(encode_outcome(outcome.clone()), &reference).unwrap(), outcome);
        let mut response = encode_outcome(OutboundDeliveryOutcome::Retryable);
        response.terminal_cause = Some(1);
        prop_assert!(decode_outcome(response, &reference).is_err());
        let mut response = encode_outcome(OutboundDeliveryOutcome::Retryable);
        response.outcome = 99;
        prop_assert!(decode_outcome(response, &reference).is_err());
    }
}

#[test]
fn system_nexus_distinguishes_unknown_phase_transport_and_service_refusals() {
    let reference = reference(12, 7);
    let mut unknown = encode_reference(&reference).unwrap();
    assert_eq!(unknown.phase, 7);
    unknown.phase = 99;
    let status = decode_reference(unknown).unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    assert_eq!(status.message(), "malformed outbound reference");
    assert_eq!(
        peer_refusal(status, &reference).unwrap(),
        OutboundDeliveryOutcome::Retryable
    );
    assert!(peer_refusal(invalid(), &self::reference(12, 3)).is_err());
    for message in [
        "malformed outbound reference ",
        "different refusal",
        &"a".repeat(5_000),
    ] {
        let error = peer_refusal(Status::invalid_argument(message), &reference).unwrap_err();
        let status = error.downcast::<Status>().unwrap();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message().len(), message.len().min(4_000));
    }
    assert!(peer_refusal(Status::internal("malformed outbound reference"), &reference).is_err());
    for outcome in [
        OutboundDeliveryOutcome::DuplicateVerified {
            run_id: RunId::new(),
            seq: TransitionSeq(5),
        },
        OutboundDeliveryOutcome::SystemFailure(SystemNexusFailure {
            system_resource_exhausted: true,
            code: tonic::Code::ResourceExhausted,
            message: "ResourceExhausted: overload".into(),
        }),
        OutboundDeliveryOutcome::SystemFailure(SystemNexusFailure {
            system_resource_exhausted: false,
            code: tonic::Code::Unavailable,
            message: "Unavailable: unavailable".into(),
        }),
        OutboundDeliveryOutcome::SystemFailure(SystemNexusFailure {
            system_resource_exhausted: false,
            code: tonic::Code::InvalidArgument,
            message: "InvalidArgument: malformed outbound reference".into(),
        }),
    ] {
        let response = encode_outcome(outcome.clone());
        assert_eq!(
            decode_outcome(response.clone(), &reference).unwrap(),
            outcome
        );
        assert!(decode_outcome(response, &self::reference(12, 3)).is_err());
    }
}

#[test]
fn exact_phases_round_trip_and_old_numbers_stay() {
    for (phase, plain, exact) in PHASES {
        let mut reference = reference(12, phase);
        let encoded = encode_reference(&reference).unwrap();
        assert_eq!(encoded.phase, plain);
        assert_eq!(decode_reference(encoded.clone()).unwrap(), reference);
        reference.exact = true;
        let Some(number) = exact else {
            let error = encode_reference(&reference).unwrap_err();
            assert!(error.to_string().contains("no exact phase"), "{error}");
            continue;
        };
        let marked = encode_reference(&reference).unwrap();
        assert_eq!(marked.phase, number);
        assert_eq!(decode_reference(marked.clone()).unwrap(), reference);
        // The number is the only difference on the wire.
        assert_eq!(
            wire::OutboundDeliveryRequest {
                phase: plain,
                ..marked
            },
            encoded
        );
    }
}

// The plain numbers are the ones that 0.9.1 knows. It refuses every other one.
#[test]
fn an_older_receiver_declines_an_exact_phase() {
    for (phase, plain, exact) in PHASES {
        let mut reference = reference(12, phase);
        if exact.is_none() {
            continue;
        }
        assert!((1..=6).contains(&plain));
        // Without the flag the text says that the reference is damaged.
        assert!(peer_refusal(invalid(), &reference).is_err());
        reference.exact = true;
        assert!(encode_reference(&reference).unwrap().phase > 6);
        assert_eq!(
            peer_refusal(
                Status::invalid_argument("malformed outbound reference"),
                &reference
            )
            .unwrap(),
            OutboundDeliveryOutcome::OlderReceiver
        );
        for status in [
            Status::invalid_argument("malformed outbound reference "),
            Status::invalid_argument("invalid request at proxy"),
            Status::internal("malformed outbound reference"),
        ] {
            let error = peer_refusal(status.clone(), &reference).unwrap_err();
            let kept = error.downcast::<Status>().unwrap();
            assert_eq!(
                (kept.code(), kept.message()),
                (status.code(), status.message())
            );
        }
        let response = encode_outcome(OutboundDeliveryOutcome::OlderReceiver);
        assert_eq!(
            decode_outcome(response, &reference).unwrap(),
            OutboundDeliveryOutcome::Retryable
        );
    }
}

#[test]
fn system_nexus_rejects_bad_known_references_distinctly() {
    let mut external = encode_reference(&reference(12, 3)).unwrap();
    external.system_call_id = Some(Uuid::from_u128(11).as_bytes().to_vec());
    assert_eq!(
        decode_reference(external).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    for mutation in 0..9 {
        let mut encoded = encode_reference(&reference(12, 7)).unwrap();
        let Some(Reference::Operation(operation)) = encoded.reference.as_mut() else {
            panic!()
        };
        match mutation {
            0 => encoded.source_run_key = vec![0; 16],
            1 => encoded.destination_run_key = vec![0; 16],
            2 => operation.requested_event_id = 1,
            3 => operation.kind = 3,
            4 => encoded.reference = encode_reference(&reference(12, 6)).unwrap().reference,
            5 => encoded.expected_current_run_key = Some(Uuid::from_u128(9).as_bytes().to_vec()),
            6 => encoded.system_call_id = None,
            7 => encoded.system_call_id = Some(vec![0; 16]),
            _ => encoded.source_epoch = 0,
        }
        let status = decode_reference(encoded).unwrap_err();
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert_eq!(status.message(), "invalid system Nexus delivery reference");
    }
}

#[cfg(feature = "test-support")]
pub(crate) mod channel {
    use super::*;
    use crate::grpc::peer_transport::test_io::ClientIo;
    use std::io;
    use tokeira_types::{
        BundleOwner, IncarnationId, NodeEndpoint, PlacementConfig, RoutingSnapshot,
    };
    use tokio_stream::wrappers::UnboundedReceiverStream;
    use tonic::transport::Server;

    #[derive(Clone, Copy, Debug)]
    pub(crate) enum Refusal {
        Legacy,
        Intermediary,
    }

    #[tonic::async_trait]
    impl wire::outbound_delivery_server::OutboundDelivery for Refusal {
        async fn deliver(
            &self,
            request: Request<wire::OutboundDeliveryRequest>,
        ) -> Result<Response<wire::OutboundDeliveryResponse>, Status> {
            // 0.9.1 knows the phases 1 to 6.
            assert!(request.get_ref().phase > 6);
            match self {
                Self::Legacy => Err(Status::invalid_argument("malformed outbound reference")),
                Self::Intermediary => Err(Status::invalid_argument("invalid request at proxy")),
            }
        }
    }

    // The sender's transport tells an older owner from a proxy and from an
    // owner of this release, which knows the number and answers for itself.
    #[tokio::test]
    async fn an_exact_phase_reaches_each_kind_of_owner() {
        let runtime = Arc::new(TokeiraRuntime::new(
            Arc::new(tokeira_storage::InMemoryStore::default()),
            1,
            Default::default(),
            Default::default(),
            Default::default(),
        ));
        for (phase, _, exact) in PHASES {
            if exact.is_none() {
                continue;
            }
            let reference = OutboundDeliveryReference {
                exact: true,
                ..reference(12, phase)
            };
            let send = async |refusal| {
                system_peer(runtime.clone(), refusal)
                    .deliver(reference.clone(), None)
                    .await
            };
            assert_eq!(
                send(Some(Refusal::Legacy)).await.unwrap(),
                OutboundDeliveryOutcome::OlderReceiver
            );
            let error = send(Some(Refusal::Intermediary)).await.unwrap_err();
            assert_eq!(
                error.downcast::<Status>().unwrap().message(),
                "invalid request at proxy"
            );
            assert_eq!(send(None).await.unwrap(), OutboundDeliveryOutcome::NotOwner);
        }
    }

    pub(crate) fn system_peer(
        runtime: Arc<TokeiraRuntime<tokeira_storage::InMemoryStore>>,
        refusal: Option<Refusal>,
    ) -> RemoteOutboundDelivery {
        let placement = PlacementConfig {
            shard_count: 8,
            bundle_count: 8,
            partition_count: 8,
            hash_version: 1,
        };
        let cache = Arc::new(RoutingCache::new(placement));
        let node = IncarnationId(Uuid::from_u128(9));
        let mut snapshot = RoutingSnapshot::new(placement);
        for id in 0..placement.bundle_count {
            snapshot.execution_bundle_owners.insert(
                ShardId(id),
                BundleOwner {
                    node_id: node,
                    epoch: ShardEpoch(1),
                },
            );
        }
        snapshot.node_endpoints.insert(
            node,
            NodeEndpoint {
                host: "destination.invalid".into(),
                port: 7233,
            },
        );
        cache.replace_snapshot(snapshot);
        let peer = endpoint();
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        let incoming = UnboundedReceiverStream::new(receive);
        let mut builder = Server::builder();
        let server = match refusal {
            Some(refusal) => builder.add_service(OfferGate::new(
                wire::outbound_delivery_server::OutboundDeliveryServer::new(refusal),
                Some(peer.clone()),
            )),
            None => builder
                .add_service(OutboundDeliveryGrpc::new(runtime, Some(peer.clone())).into_service()),
        };
        tokio::spawn(server.serve_with_incoming(incoming));
        RemoteOutboundDelivery::new(cache, peer).with_peer_connector(Arc::new(move |endpoint| {
            assert_eq!(
                endpoint.uri().authority().unwrap().as_str(),
                "destination.invalid:7233"
            );
            let send = send.clone();
            endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
                let (client, server) = tokio::io::duplex(MAX_REFERENCE_BYTES);
                send.send(Ok::<_, io::Error>(server)).unwrap();
                std::future::ready(Ok::<_, io::Error>(ClientIo(client)))
            }))
        }))
    }
}
