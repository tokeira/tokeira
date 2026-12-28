//! A client meets one address, whoever answers there. The server is the one that
//! `tokeirad` builds for DSQL, on an in-memory store.

use std::{future::poll_fn, time::Instant};

use tokeira_proto::workflowservice::{
    GetSystemInfoRequest, workflow_service_client::WorkflowServiceClient,
};
use tokeira_storage::InMemoryStore;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    sync::Notify,
    task::JoinHandle,
};
use tonic::{Code, transport::Channel};

use super::*;
use crate::{
    ConstructedStack,
    alone::AloneStart,
    membership_stop_tests::SHARDS,
    peer::delivery_harness::Repository,
    start_order_tests::{Node, Stores, repository, standalone_config, start_with, stop},
    successor::other_holder,
};

const GRPC: &str = "application/grpc";
const GRPC_WEB: &str = "application/grpc-web+proto";

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().expect("an address")
}

/// A start whose stand-in answers, and the address.
async fn answered() -> (AloneStart, SocketAddr) {
    let start = AloneStart::default();
    start.listen(any(), SHARDS).await.expect("a loopback port");
    let addr = start.stand_in().expect("it listens").addr();
    (start, addr)
}

/// Build the server that takes the place of `start`'s stand-in.
fn server(
    start: &AloneStart,
    addr: SocketAddr,
    repository: &Arc<Repository<InMemoryStore>>,
) -> JoinHandle<Result<ConstructedStack>> {
    let mut config = standalone_config(any());
    config.runtime.successor = true;
    tokio::spawn(start_with(
        Node::Listener,
        addr,
        config,
        Arc::clone(repository),
        Stores::default(),
        start.clone(),
    ))
}

/// The status that `addr` gives in the headers of its answer to an empty call.
async fn call(addr: SocketAddr, path: &str, kind: &'static str) -> Status {
    let endpoint = Channel::from_shared(format!("http://{addr}")).expect("a URI");
    let mut channel = endpoint.connect().await.expect("somebody listens");
    let request = Request::post(path)
        .header(header::CONTENT_TYPE, kind)
        .header(header::TE, "trailers")
        .body(Body::empty())
        .expect("a request");
    poll_fn(|cx| channel.poll_ready(cx))
        .await
        .expect("a connection");
    let answer = channel.call(request).await.expect("an answer");
    assert_eq!(answer.status(), StatusCode::OK, "{path}");
    Status::from_header_map(answer.headers()).expect("a status in the headers")
}

/// Connect to `addr` and make a call that names no shard.
pub(crate) async fn system_info(addr: SocketAddr) -> Result<(), Status> {
    WorkflowServiceClient::connect(format!("http://{addr}"))
        .await
        .expect("no connection is refused")
        .get_system_info(GetSystemInfoRequest::default())
        .await
        .map(drop)
}

/// What `addr` answers to an HTTP/1.1 request with this first line and headers.
async fn http(addr: SocketAddr, request: &str) -> String {
    let mut connection = TcpStream::connect(addr).await.expect("somebody listens");
    let request = format!("{request}\r\nhost: node\r\nconnection: close\r\n\r\n");
    connection
        .write_all(request.as_bytes())
        .await
        .expect("it reads the request");
    let mut answer = String::new();
    connection
        .read_to_string(&mut answer)
        .await
        .expect("it answers");
    answer
}

#[tokio::test]
async fn the_stand_in_answers_every_call_with_unavailable() {
    let (_start, addr) = answered().await;
    for service in SERVED {
        for kind in [GRPC, GRPC_WEB] {
            let status = call(addr, &format!("/{service}/Method"), kind).await;
            assert_eq!(status.code(), Code::Unavailable, "{service} {kind}");
            assert_eq!(status.message(), SHARD_UNAVAILABLE, "{service} {kind}");
        }
    }
    let status = system_info(addr).await.expect_err("no server yet");
    assert_eq!(
        (status.code(), status.message()),
        (
            Code::Unavailable,
            "shard unavailable, please backoff and retry"
        )
    );
}

#[tokio::test]
async fn http_callers_get_503() {
    let (_start, addr) = answered().await;
    for request in [
        "GET /api/v1/namespaces HTTP/1.1",
        "POST /nexus/endpoints/an-endpoint/services/a-service/an-operation HTTP/1.1\r\n\
         content-type: application/json\r\ncontent-length: 0",
        "GET / HTTP/1.1",
    ] {
        let answer = http(addr, request).await;
        assert!(answer.starts_with("HTTP/1.1 503 "), "{request}: {answer}");
        assert!(answer.ends_with("\r\n\r\n"), "{request}: {answer}");
    }
    // A browser asks this first, and gives a gRPC-web call up if it is refused.
    let preflight = "OPTIONS /temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo \
                     HTTP/1.1\r\norigin: http://ui\r\naccess-control-request-method: POST";
    let answer = http(addr, preflight).await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    let answer = answer.to_lowercase();
    assert!(answer.contains("access-control-allow-origin"), "{answer}");
}

/// A load balancer probes with a call like these and compares the status.
#[tokio::test]
async fn an_unknown_service_gets_the_same_answer_from_both() {
    let (start, addr) = answered().await;
    let paths = ["/grpc.health.v1.Health/Check", "/x.Y/Z"];
    let mut before = Vec::new();
    for path in paths {
        before.push(call(addr, path, GRPC).await);
    }
    let server = server(&start, addr, &repository()).await;
    let server = server.expect("no panic").expect("the server starts");
    system_info(addr).await.expect("the server answers");
    for (path, before) in paths.into_iter().zip(before) {
        let after = call(addr, path, GRPC).await;
        assert_eq!(before.code(), Code::Unimplemented, "{path}");
        assert_eq!(
            (before.code(), before.message()),
            (after.code(), after.message()),
            "{path}"
        );
    }
    stop(server).await;
}

/// The assembly of the server compares its services with the list.
#[tokio::test]
async fn the_stand_in_knows_every_service_of_the_server() {
    let (start, addr) = answered().await;
    let server = server(&start, addr, &repository()).await;
    let server = server.expect("the lists are the same");
    stop(server.expect("the server starts")).await;
}

#[test]
#[should_panic(expected = "the stand-in's list of the services")]
fn a_service_that_the_stand_in_does_not_know_is_noticed() {
    ListenerRoutes::default().finish();
}

const SETTINGS: u8 = 4;
const GOAWAY: u8 = 7;

/// Open an HTTP/2 connection by hand. This client answers nothing, also not when
/// the server asks if it is there.
async fn open(addr: SocketAddr) -> TcpStream {
    let mut open = TcpStream::connect(addr).await.expect("somebody listens");
    // The beginning of every such connection, with no setting changed.
    let preface = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00";
    open.write_all(preface).await.expect("it reads");
    until_frame(&mut open, SETTINGS).await;
    open
}

/// Read the frames of an HTTP/2 connection up to one of this kind.
async fn until_frame(connection: &mut TcpStream, kind: u8) {
    loop {
        let mut head = [0; 9];
        connection.read_exact(&mut head).await.expect("a frame");
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]);
        let mut payload = vec![0; length as usize];
        connection
            .read_exact(&mut payload)
            .await
            .expect("the frame's payload");
        if head[3] == kind {
            return;
        }
    }
}

/// How the calls went of a client that connects anew for each.
#[derive(Debug, Default)]
pub(crate) struct Calls {
    pub(crate) refused: usize,
    answered: usize,
}

/// Call once in every `interval`, and stop after the third answer of a server.
/// `refused` is told of each refusal.
pub(crate) async fn call_until_answered(
    addr: SocketAddr,
    interval: Duration,
    refused: Arc<Notify>,
) -> Calls {
    let mut calls = Calls::default();
    let mut interval = tokio::time::interval(interval);
    while calls.answered < 3 {
        interval.tick().await;
        match system_info(addr).await {
            Ok(()) => calls.answered += 1,
            Err(status) if status.message() == SHARD_UNAVAILABLE => {
                assert_eq!(status.code(), Code::Unavailable);
                calls.refused += 1;
                refused.notify_one();
            }
            // The stand-in left between the connection and the call. It has told
            // the client that it didn't look at the call, and clients repeat
            // such a call by themselves, which this one doesn't.
            Err(status) => assert!(
                std::error::Error::source(&status).is_some(),
                "somebody gave this answer: {status:?}"
            ),
        }
    }
    calls
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_connection_is_refused_during_the_change() {
    let (start, addr) = answered().await;
    let repository = repository();
    let (asked, go_on) = repository.pause_preparation();
    let starting = server(&start, addr, &repository);
    asked.await.expect("the server comes to record");

    let mut open = open(addr).await;
    let refused = Arc::new(Notify::new());
    let often = Duration::from_millis(1);
    let calling = tokio::spawn(call_until_answered(addr, often, Arc::clone(&refused)));
    refused.notified().await;

    go_on.send(()).expect("the server waits");
    let server = starting
        .await
        .expect("no panic")
        .expect("the server starts");
    let calls = calling.await.expect("only refusals and answers");
    assert!(calls.refused > 0, "{calls:?}");
    until_frame(&mut open, GOAWAY).await;
    let left = Instant::now();
    let mut rest = Vec::new();
    // It ends by a close or by a reset.
    let ended = tokio::time::timeout(LAST_CONNECTIONS * 10, open.read_to_end(&mut rest)).await;
    assert!(ended.is_ok(), "still open after {:?}", left.elapsed());

    // The server's handle of the socket was the last one.
    stop(server).await;
    let error = TcpStream::connect(addr).await.expect_err("nobody listens");
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
}

/// A balancer can have sent the client here while the old process serves. With its
/// next connection it can get there.
#[tokio::test]
async fn a_client_is_soon_told_to_connect_again() {
    let (_start, addr) = answered().await;
    let mut open = open(addr).await;
    let told = tokio::time::timeout(Duration::from_secs(10), until_frame(&mut open, GOAWAY));
    told.await.expect("it holds on to its client");
    let status = system_info(addr).await.expect_err("no server yet");
    assert_eq!(status.message(), SHARD_UNAVAILABLE);
}

/// The successor gives its claim back then, and waits for the other process.
#[tokio::test]
async fn the_stand_in_stays_when_the_recording_is_refused() {
    let (start, addr) = answered().await;
    let repository = repository();
    repository.refuse_as_held_by("an-engine");
    let refused = server(&start, addr, &repository).await.expect("no panic");
    let error = refused.expect_err("the other claim is held");
    assert_eq!(other_holder(&error), Some("an-engine"), "{error:#}");
    let status = system_info(addr).await.expect_err("no server yet");
    assert_eq!(status.message(), SHARD_UNAVAILABLE);

    let server = server(&start, addr, &repository).await.expect("no panic");
    let server = server.expect("nobody holds the claim any more");
    system_info(addr).await.expect("the server answers");
    stop(server).await;
}

#[tokio::test]
async fn nobody_answers_for_a_successor_that_has_ended() {
    let (start, addr) = answered().await;
    let mut open = TcpStream::connect(addr).await.expect("somebody listens");
    drop(start);
    let mut rest = Vec::new();
    let _ = open.read_to_end(&mut rest).await;
    let error = TcpStream::connect(addr).await.expect_err("nobody listens");
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
}
