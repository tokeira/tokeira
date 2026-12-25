//! What the gate lets through, how long a call waits for a slot, and how an answer
//! reads on the other side. `tests/batch_operations.rs` runs a batch across two nodes.

use std::{
    io,
    sync::atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use proptest::prelude::*;
use prost::Message;
use tokeira_auth::peer::{PeerMaterial, PeerVerifier};
use tokeira_storage::test_hooks::{StoreFault, repository::backend_fault};
use tokeira_types::{ShardEpoch, ShardId};
use tokio::sync::{Semaphore, mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{body::Body, codegen::Service, service::Routes, transport::Server};

use super::*;
use crate::grpc::peer_transport::test_io::ClientIo;

/// Counts the calls it is handed, and holds each until `release` has a permit for it.
#[derive(Clone, Debug)]
struct Handler {
    entered: Arc<AtomicUsize>,
    release: Arc<Semaphore>,
}

impl Handler {
    fn new(releases: usize) -> Self {
        Self {
            entered: Arc::default(),
            release: Arc::new(Semaphore::new(releases)),
        }
    }
}

#[tonic::async_trait]
impl wire::batch_delivery_server::BatchDelivery for Handler {
    async fn apply_batch_target(
        &self,
        request: Request<wire::ApplyBatchTargetRequest>,
    ) -> Result<Response<wire::ApplyBatchTargetResponse>, Status> {
        decode_request(request.into_inner())
            .map_err(|_| Status::invalid_argument("malformed batch target"))?;
        self.entered.fetch_add(1, Ordering::SeqCst);
        self.release
            .acquire()
            .await
            .expect("the test keeps the handler open")
            .forget();
        Ok(Response::new(encode_response(Some(Ok(())))))
    }
}

type Gate = OfferGate<BatchDeliveryServer<Handler>>;

fn gate(handler: &Handler, peer: Option<Arc<PeerOfferEndpoint>>) -> Gate {
    let server =
        BatchDeliveryServer::new(handler.clone()).max_decoding_message_size(MAX_REQUEST_BYTES);
    OfferGate::new(server, peer)
}

fn endpoint() -> Arc<PeerOfferEndpoint> {
    let material = PeerMaterial::generate().expect("material");
    Arc::new(PeerOfferEndpoint::new(
        PeerVerifier::new(material.profile().clone()).expect("verifier"),
        material.signer(material.profile()).expect("signer"),
    ))
}

fn target(workflow_id: String, run_id: Option<String>) -> ForwardedBatchTarget {
    ForwardedBatchTarget {
        batch: BatchOperationId {
            key: BatchOperationKey {
                namespace_id: NamespaceId(Uuid::from_u128(1)),
                job_id: "job".to_owned(),
            },
            incarnation: Uuid::from_u128(2),
        },
        epoch: 3,
        target: WorkflowExecutionRef {
            workflow_id,
            run_id,
        },
    }
}

fn request(
    token: Option<&str>,
    target: &ForwardedBatchTarget,
    timeout: &str,
) -> http::Request<Body> {
    let payload = encode_request(target).encode_to_vec();
    let mut bytes = vec![0];
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend(payload);
    let mut request = http::Request::builder()
        .uri(BATCH_PATH)
        .header("content-type", "application/grpc")
        .header("grpc-timeout", timeout);
    if let Some(token) = token {
        request = request.header("authorization", token);
    }
    request
        .body(Body::new(Full::new(Bytes::from(bytes))))
        .expect("request")
}

async fn code_of(gate: &mut Gate, request: http::Request<Body>) -> Code {
    let response = gate.call(request).await.expect("the gate answers");
    let initial = response.headers().get("grpc-status").cloned();
    let body = response.into_body().collect().await.expect("body");
    let status = initial
        .or_else(|| body.trailers()?.get("grpc-status").cloned())
        .expect("a status");
    Code::from_bytes(status.as_bytes())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: v132-batch-operations-and-workers: only a peer of this cluster, with the
    // credential for this purpose, is read at all.
    #[test]
    fn credentials_and_size_are_checked_before_a_target_is_read(
        auth in 0u8..6,
        oversized in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime").block_on(async {
            let (peer, other) = (endpoint(), endpoint());
            let now = peer.unix_seconds().expect("clock");
            let signer = peer.signer();
            let token = match auth {
                0 | 5 => Some(signer.batch_token_at(now)),
                1 => Some(signer.token_at(now)),
                2 => Some(signer.outbound_token_at(now)),
                3 => Some(other.signer().batch_token_at(now)),
                _ => None,
            }
            .map(|token| token.expect("token"));
            let handler = Handler::new(1);
            let mut gate = gate(&handler, (auth != 5).then_some(peer));
            let size = if oversized { MAX_REQUEST_BYTES } else { 1 };
            let target = target("w".repeat(size), None);
            let code = code_of(
                &mut gate,
                request(token.as_ref().map(|token| token.authorization()), &target, "5S"),
            )
            .await;
            let expected = match auth {
                0 if oversized => Code::ResourceExhausted,
                0 => Code::Ok,
                1 | 2 => Code::PermissionDenied,
                3 | 4 => Code::Unauthenticated,
                _ => Code::Unimplemented,
            };
            prop_assert_eq!(code, expected);
            prop_assert_eq!(handler.entered.load(Ordering::SeqCst), usize::from(expected == Code::Ok));
            Ok(())
        })?;
    }

    #[test]
    fn a_target_reads_the_same_on_the_other_side(
        workflow_id in ".{0,40}",
        run_id in proptest::option::of(".{0,40}"),
        shorten in 0usize..3,
    ) {
        let sent = target(workflow_id, run_id);
        prop_assert_eq!(decode_request(encode_request(&sent)).expect("decodes"), sent.clone());
        let mut broken = encode_request(&sent);
        match shorten {
            0 => broken.namespace_id.truncate(15),
            1 => broken.incarnation.clear(),
            _ => broken.job_id.clear(),
        }
        prop_assert!(decode_request(broken).is_err());
    }

    // The largest answer fits what the caller reads.
    #[test]
    fn an_answer_stays_within_its_bound(length in 0usize..20_000, overloaded in any::<bool>()) {
        let message = "é".repeat(length / 2);
        let error = if overloaded {
            EdgeError::LaneOverloaded(message)
        } else {
            EdgeError::BadRequest(message)
        };
        let response = encode_response(Some(Err(error)));
        prop_assert!(response.encoded_len() <= super::super::workflow_offer::MAX_OFFER_RESPONSE_BYTES);
        let read = decode_response("there:7233", response).expect_err("a refusal");
        prop_assert_eq!(matches!(read, EdgeError::LaneOverloaded(_)), overloaded);
    }
}

/// A call over the number of slots waits for one and is then handled. If none is free
/// before the caller's deadline, it was never read.
#[tokio::test(start_paused = true)]
async fn a_busy_owner_lets_calls_wait() {
    let peer = endpoint();
    let token = peer
        .signer()
        .batch_token_at(peer.unix_seconds().expect("clock"))
        .expect("token");
    let handler = Handler::new(0);
    let gate = gate(&handler, Some(peer));
    let call = |timeout: &'static str| {
        let (mut gate, token) = (gate.clone(), token.clone());
        tokio::spawn(async move {
            let target = target("wf".to_owned(), None);
            let request = request(Some(token.authorization()), &target, timeout);
            code_of(&mut gate, request).await
        })
    };
    let settle = || async {
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
    };
    let held: Vec<_> = (0..64).map(|_| call("30S")).collect();
    settle().await;
    let (short, long) = (call("2S"), call("20S"));
    assert_eq!(short.await.expect("joined"), Code::DeadlineExceeded);
    assert_eq!(handler.entered.load(Ordering::SeqCst), 64);
    handler.release.add_permits(1);
    settle().await;
    assert_eq!(handler.entered.load(Ordering::SeqCst), 65);
    handler.release.add_permits(64);
    assert_eq!(long.await.expect("joined"), Code::Ok);
    for call in held {
        assert_eq!(call.await.expect("joined"), Code::Ok);
    }
}

/// Calls to a node that serves `routes`, over connections in memory.
fn calls_to(routes: Routes, peer: Arc<PeerOfferEndpoint>) -> RemoteBatchTargets {
    let (connect, connected) = mpsc::unbounded_channel();
    let server = Server::builder().add_routes(routes);
    tokio::spawn(server.serve_with_incoming(UnboundedReceiverStream::new(connected)));
    RemoteBatchTargets::new(peer).with_peer_connector(Arc::new(move |endpoint| {
        let connect = connect.clone();
        endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
            let (client, server) = tokio::io::duplex(4096);
            connect
                .send(Ok::<_, io::Error>(server))
                .expect("the server runs");
            std::future::ready(Ok::<_, io::Error>(ClientIo(client)))
        }))
    }))
}

/// A server that has no such method says so, and that is no answer about the target.
#[tokio::test]
async fn a_node_that_does_not_know_the_call_is_recognized() {
    let peer = endpoint();
    let handler = Handler::new(1);
    let without_credentials = Routes::new(gate(&handler, None));
    for routes in [Routes::default(), without_credentials] {
        let calls = calls_to(routes, peer.clone());
        let answer = calls
            .apply("old:7233", &target("wf".to_owned(), None), BATCH_TIMEOUT)
            .await;
        assert!(
            matches!(answer, Err(BatchTargetError::UnknownCall)),
            "{answer:?}"
        );
    }
    let current = calls_to(Routes::new(gate(&handler, Some(peer.clone()))), peer);
    current
        .apply("new:7233", &target("wf".to_owned(), None), BATCH_TIMEOUT)
        .await
        .expect("this node applies the target");
}

/// Refuses every call with one status.
struct Refuses(Code);

#[tonic::async_trait]
impl wire::batch_delivery_server::BatchDelivery for Refuses {
    async fn apply_batch_target(
        &self,
        _: Request<wire::ApplyBatchTargetRequest>,
    ) -> Result<Response<wire::ApplyBatchTargetResponse>, Status> {
        Err(Status::new(self.0, "why"))
    }
}

/// A refused credential is no missing owner. Any other failure of the call may be one.
#[tokio::test]
async fn a_refused_credential_is_told_from_a_missing_owner() {
    let peer = endpoint();
    let handler = Handler::new(0);
    let other_cluster = Routes::new(gate(&handler, Some(endpoint())));
    let refusing = |code| Routes::new(BatchDeliveryServer::new(Refuses(code)));
    for (routes, refused) in [
        (other_cluster, true),
        (refusing(Code::Unauthenticated), true),
        (refusing(Code::PermissionDenied), true),
        (refusing(Code::Unavailable), false),
        (refusing(Code::DeadlineExceeded), false),
        (refusing(Code::Internal), false),
        (refusing(Code::InvalidArgument), false),
    ] {
        let answer = calls_to(routes, peer.clone())
            .apply("there:7233", &target("wf".to_owned(), None), BATCH_TIMEOUT)
            .await;
        match answer {
            Err(BatchTargetError::CredentialRefused(_)) => assert!(refused),
            Err(BatchTargetError::Failed(EdgeError::RemoteRouteUnsupported { .. })) => {
                assert!(!refused);
            }
            other => panic!("{other:?}"),
        }
    }
    assert_eq!(handler.entered.load(Ordering::SeqCst), 0);
}

/// Only what the operation answered counts against a target as such. Anything else
/// means that the owner wasn't found there.
#[test]
fn answers_keep_their_meaning_across_nodes() {
    let decode = |response| decode_response("there:7233", response);
    let read = |applied| decode(encode_response(applied));
    assert!(read(Some(Ok(()))).is_ok());
    for error in [
        read(None),
        read(Some(Err(EdgeError::RemoteRouteUnsupported {
            target: "elsewhere".to_owned(),
        }))),
        read(Some(Err(EdgeError::NotShardOwner {
            bundle_id: ShardId(3),
            current_epoch: ShardEpoch::ZERO,
            current_owner_node_id: None,
        }))),
        // The owner couldn't reach the store, which says nothing about the target.
        read(Some(
            backend_fault(StoreFault::TimeoutBeforeApply).map_err(EdgeError::from),
        )),
        decode(wire::ApplyBatchTargetResponse::default()),
        decode(wire::ApplyBatchTargetResponse {
            outcome: wire::BatchTargetOutcome::Refused as i32,
            refusal: None,
        }),
        decode(wire::ApplyBatchTargetResponse {
            outcome: 99,
            refusal: None,
        }),
    ] {
        assert!(
            matches!(&error, Err(EdgeError::RemoteRouteUnsupported { target }) if target == "there:7233"),
            "{error:?}"
        );
    }
    assert!(matches!(
        read(Some(Err(EdgeError::PersistenceLimitExceeded))),
        Err(EdgeError::LaneOverloaded(_))
    ));
    assert!(matches!(
        read(Some(Err(EdgeError::NamespaceNotFound("ns".to_owned())))),
        Err(EdgeError::NamespaceNotFound(_))
    ));
    for (error, code) in [
        (
            EdgeError::BadRequest("why".to_owned()),
            Code::InvalidArgument,
        ),
        (
            EdgeError::Unimplemented("why".to_owned()),
            Code::Unimplemented,
        ),
    ] {
        let refused = read(Some(Err(error)));
        let Err(EdgeError::ForwardedStatus(status)) = refused else {
            panic!("{refused:?}");
        };
        assert_eq!((status.code(), status.message()), (code, "why"));
    }
}
