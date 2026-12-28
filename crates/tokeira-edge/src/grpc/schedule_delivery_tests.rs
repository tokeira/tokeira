//! What the gate lets through, how long a call waits for a slot, and how an answer reads on
//! the other side. What a schedule does with the answers is tested in the runtime
//! (`schedule/tests/nodes/homes.rs`), and `workflow_service/tests/schedule_wakes.rs` makes a
//! start through this call.

use std::{
    io,
    sync::atomic::{AtomicUsize, Ordering},
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use proptest::prelude::*;
use prost::Message;
use tokeira_auth::peer::{PeerMaterial, PeerVerifier};
use tokeira_types::{
    BundleOwner, IncarnationId, NodeEndpoint, PlacementConfig, RoutingSnapshot, ShardEpoch,
};
use tokio::sync::{Semaphore, mpsc};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{Code, body::Body, codegen::Service, service::Routes, transport::Server};

use super::*;
use crate::grpc::{
    peer_transport::test_io::ClientIo, workflow_offer::MAX_OFFER_RESPONSE_BYTES as MAX_RESPONSE,
};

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
impl wire::schedule_delivery_server::ScheduleDelivery for Handler {
    async fn send_schedule_action(
        &self,
        request: Request<wire::SendScheduleActionRequest>,
    ) -> Result<Response<wire::SendScheduleActionResponse>, Status> {
        decode_request(request.into_inner())
            .map_err(|_| Status::invalid_argument("malformed schedule action"))?;
        self.entered.fetch_add(1, Ordering::SeqCst);
        let released = self.release.acquire().await;
        released.expect("the test keeps the handler open").forget();
        let done = ScheduleActionOutcome::Done(Some(RUN));
        Ok(Response::new(encode_response(done)))
    }
}

const RUN: RunId = RunId(Uuid::from_u128(7));

type Gate = OfferGate<ScheduleDeliveryServer<Handler>>;

fn gate(handler: &Handler, peer: Option<Arc<PeerOfferEndpoint>>) -> Gate {
    OfferGate::new(server(handler.clone()), peer)
}

pub(crate) fn endpoint() -> Arc<PeerOfferEndpoint> {
    let material = PeerMaterial::generate().expect("material");
    Arc::new(PeerOfferEndpoint::new(
        PeerVerifier::new(material.profile().clone()).expect("verifier"),
        material.signer(material.profile()).expect("signer"),
    ))
}

fn start(schedule_id: String) -> ScheduleActionRef {
    ScheduleActionRef {
        namespace_id: NamespaceId(Uuid::from_u128(1)),
        schedule_id: ScheduleId(schedule_id),
        key: Uuid::from_u128(2),
        request_id: RequestId("request".to_owned()),
        home: ShardId(3),
        target_run: None,
    }
}

fn request(token: Option<&str>, action: &ScheduleActionRef, timeout: &str) -> http::Request<Body> {
    let payload = encode_request(action).encode_to_vec();
    let mut bytes = vec![0];
    bytes.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    bytes.extend(payload);
    let mut request = http::Request::builder()
        .uri(SCHEDULE_PATH)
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

    // Feature: v132-lifecycle-fidelity: only a peer of this cluster, with the credential for
    // this purpose, is read at all.
    #[test]
    fn credentials_and_size_are_checked_before_an_action_is_read(
        auth in 0u8..7,
        oversized in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().expect("runtime").block_on(async {
            let (peer, other) = (endpoint(), endpoint());
            let now = peer.unix_seconds().expect("clock");
            let signer = peer.signer();
            let token = match auth {
                0 | 6 => Some(signer.schedule_token_at(now)),
                1 => Some(signer.token_at(now)),
                2 => Some(signer.outbound_token_at(now)),
                3 => Some(signer.batch_token_at(now)),
                4 => Some(other.signer().schedule_token_at(now)),
                _ => None,
            }
            .map(|token| token.expect("token"));
            let handler = Handler::new(1);
            let mut gate = gate(&handler, (auth != 6).then_some(peer));
            let size = if oversized { MAX_REQUEST_BYTES } else { 1 };
            let action = start("s".repeat(size));
            let token = token.as_ref().map(|token| token.authorization());
            let code = code_of(&mut gate, request(token, &action, "5S")).await;
            let expected = match auth {
                0 if oversized => Code::ResourceExhausted,
                0 => Code::Ok,
                1..=3 => Code::PermissionDenied,
                4 | 5 => Code::Unauthenticated,
                _ => Code::Unimplemented,
            };
            prop_assert_eq!(code, expected);
            prop_assert_eq!(handler.entered.load(Ordering::SeqCst), usize::from(expected == Code::Ok));
            Ok(())
        })?;
    }

    #[test]
    fn an_action_reads_the_same_on_the_other_side(
        schedule_id in ".{0,40}",
        request_id in ".{1,40}",
        home in any::<u32>(),
        target_run in proptest::option::of(any::<u128>()),
        broken in 0usize..4,
    ) {
        let mut sent = start(schedule_id);
        sent.request_id = RequestId(request_id);
        sent.home = ShardId(home);
        sent.target_run = target_run.map(|run| RunId(Uuid::from_u128(run)));
        prop_assert_eq!(decode_request(encode_request(&sent)).expect("decodes"), sent.clone());
        let mut wire = encode_request(&sent);
        match broken {
            0 => wire.namespace_id.truncate(15),
            1 => wire.schedule_key.clear(),
            2 => wire.request_id.clear(),
            _ => wire.target_run_id = Some(vec![1]),
        }
        prop_assert!(decode_request(wire).is_err());
    }

    // The largest answer fits what the caller reads.
    #[test]
    fn an_answer_reads_the_same_and_stays_within_its_bound(
        length in 0usize..20_000,
        kind in 0u8..5,
    ) {
        let reason = "é".repeat(length / 2);
        let sent = match kind {
            0 | 1 => ScheduleActionOutcome::Done((kind == 0).then_some(RUN)),
            2 => ScheduleActionOutcome::Refused(reason.clone()),
            3 => ScheduleActionOutcome::Retry(reason.clone()),
            _ => ScheduleActionOutcome::Gone,
        };
        let mut action = start("s".to_owned());
        action.target_run = (kind == 1).then_some(RUN);
        let response = encode_response(sent.clone());
        prop_assert!(response.encoded_len() <= MAX_RESPONSE);
        let read = decode_response(&action, response).expect("reads");
        match (&read, limited_message(&reason)) {
            (ScheduleActionOutcome::Refused(read) | ScheduleActionOutcome::Retry(read), Some(short)) => {
                prop_assert_eq!(read, &short);
            }
            _ => prop_assert_eq!(read, sent),
        }
    }
}

/// A start without a run couldn't be recorded. What a later release may answer is no verdict.
#[test]
fn an_answer_that_does_not_fit_is_no_verdict() {
    use wire::ScheduleActionOutcome as Wire;
    let start = start("s".to_owned());
    let mut stop = start.clone();
    stop.target_run = Some(RUN);
    let answer = |outcome, run_id: Option<&[u8]>| wire::SendScheduleActionResponse {
        outcome,
        run_id: run_id.map(<[u8]>::to_vec),
        reason: String::new(),
    };
    let run: &[u8] = RUN.0.as_bytes();
    for (action, answer) in [
        (&start, answer(Wire::Done as i32, None)),
        (&start, answer(Wire::Done as i32, Some(&[1]))),
        (&stop, answer(Wire::Done as i32, Some(run))),
        (&start, answer(Wire::Unspecified as i32, Some(run))),
        (&start, answer(99, Some(run))),
    ] {
        let read = decode_response(action, answer.clone());
        assert!(read.is_err(), "{answer:?}: {read:?}");
    }
}

/// A call over the number of slots waits for one and is then handled. If none is free before
/// the caller's deadline, it was never read. No caller waits longer than one attempt.
#[tokio::test(start_paused = true)]
async fn a_busy_owner_lets_calls_wait() {
    let peer = endpoint();
    let token = peer
        .signer()
        .schedule_token_at(peer.unix_seconds().expect("clock"))
        .expect("token");
    let handler = Handler::new(0);
    let gate = gate(&handler, Some(peer));
    let call = |timeout: &'static str| {
        let (mut gate, token) = (gate.clone(), token.clone());
        tokio::spawn(async move {
            let action = start("s".to_owned());
            let request = request(Some(token.authorization()), &action, timeout);
            code_of(&mut gate, request).await
        })
    };
    let settle = || async {
        for _ in 0..200 {
            tokio::task::yield_now().await;
        }
    };
    let begun = tokio::time::Instant::now();
    let held: Vec<_> = (0..64).map(|_| call("30S")).collect();
    settle().await;
    let (short, long) = (call("2S"), call("4S"));
    assert_eq!(short.await.expect("joined"), Code::DeadlineExceeded);
    assert_eq!(begun.elapsed(), Duration::from_secs(2));
    assert_eq!(handler.entered.load(Ordering::SeqCst), 64);
    handler.release.add_permits(1);
    settle().await;
    assert_eq!(handler.entered.load(Ordering::SeqCst), 65);
    handler.release.add_permits(1);
    settle().await;
    let mut codes = Vec::new();
    for call in held {
        codes.push(call.await.expect("joined"));
    }
    codes.push(long.await.expect("joined"));
    assert_eq!(begun.elapsed(), SCHEDULE_TIMEOUT);
    assert_eq!(codes.iter().filter(|code| **code == Code::Ok).count(), 2);
    let late = |code: &&Code| **code == Code::DeadlineExceeded;
    assert_eq!(codes.iter().filter(late).count(), 63);
}

/// Calls to a node that serves `routes`, over connections in memory.
pub(crate) fn calls_to(
    routes: Routes,
    peer: Arc<PeerOfferEndpoint>,
    home: ShardId,
) -> RemoteScheduleActions {
    let placement = PlacementConfig {
        shard_count: home.0 + 1,
        bundle_count: home.0 + 1,
        partition_count: home.0 + 1,
        hash_version: 1,
    };
    let node = IncarnationId(Uuid::from_u128(9));
    let mut snapshot = RoutingSnapshot::new(placement);
    let owner = BundleOwner {
        node_id: node,
        epoch: ShardEpoch(1),
    };
    snapshot.execution_bundle_owners.insert(home, owner);
    let address = NodeEndpoint {
        host: "owner.invalid".to_owned(),
        port: 7233,
    };
    snapshot.node_endpoints.insert(node, address);
    let routing = Arc::new(RoutingCache::new(placement));
    routing.replace_snapshot(snapshot);

    let (connect, connected) = mpsc::unbounded_channel();
    let server = Server::builder().add_routes(routes);
    tokio::spawn(server.serve_with_incoming(UnboundedReceiverStream::new(connected)));
    RemoteScheduleActions::new(routing, peer).with_peer_connector(Arc::new(move |endpoint| {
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

/// Refuses every call with one status.
struct Refuses(Code);

#[tonic::async_trait]
impl wire::schedule_delivery_server::ScheduleDelivery for Refuses {
    async fn send_schedule_action(
        &self,
        _: Request<wire::SendScheduleActionRequest>,
    ) -> Result<Response<wire::SendScheduleActionResponse>, Status> {
        Err(Status::new(self.0, "why"))
    }
}

/// Such a call says nothing about the start, so the caller tries again.
#[tokio::test]
async fn a_call_that_fails_is_no_verdict() {
    let peer = endpoint();
    let action = start("s".to_owned());
    let handler = Handler::new(1);
    let refusing = |code| Routes::new(ScheduleDeliveryServer::new(Refuses(code)));
    for routes in [
        Routes::default(),
        Routes::new(gate(&handler, None)),
        Routes::new(gate(&handler, Some(endpoint()))),
        refusing(Code::Unavailable),
        refusing(Code::InvalidArgument),
        refusing(Code::NotFound),
    ] {
        let calls = calls_to(routes, peer.clone(), action.home);
        let answer = calls.send(&action, SCHEDULE_TIMEOUT).await;
        assert!(answer.is_err(), "{answer:?}");
    }
    let calls = calls_to(
        Routes::new(gate(&handler, Some(peer.clone()))),
        peer,
        action.home,
    );
    let mut without_owner = action.clone();
    without_owner.home = ShardId(0);
    let answer = calls.send(&without_owner, SCHEDULE_TIMEOUT).await;
    let error = answer.expect_err("nobody owns the home");
    assert!(error.to_string().contains("no node owns"), "{error}");
    assert_eq!(handler.entered.load(Ordering::SeqCst), 0);
    let answer = calls.send(&action, SCHEDULE_TIMEOUT).await;
    let done = ScheduleActionOutcome::Done(Some(RUN));
    assert_eq!(answer.expect("the owner answers"), done);
}
