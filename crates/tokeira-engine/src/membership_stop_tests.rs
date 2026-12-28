//! A node under a placement controller gives up its shards as soon as it is
//! told to stop, while its open requests go on.
//!
//! The node is the one `tokeirad` builds, with its sockets on loopback, and its
//! controller is played by the test.

use std::{
    convert::Infallible,
    net::SocketAddr,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, StreamBody};
use hyper::{
    Request, Response,
    body::{Frame, Incoming},
    service::service_fn,
};
use hyper_util::rt::{TokioExecutor, TokioIo};
use prost::Message;
use tokeira_clock::system_clock;
use tokeira_config::{Cli, peer::PeerConfig};
use tokeira_proto::{
    internal::controller::{
        BundleOwnerMessage, BundleOwnershipEntry, ControllerDirective, DescribeControllerResponse,
        DesiredPlacementDirective, DrainDirective, FullRoutingSnapshot, NodeDrainState,
        NodeEndpointEntry, NodeEndpointMessage, PlacementConfigMessage, RoutingUpdate,
        RuntimeHeartbeat, RuntimeMembershipRequest, bundle_ownership_entry::State as BundleState,
        controller_directive::Directive, node_endpoint_entry::State as NodeState,
        routing_update::Update, runtime_membership_request::Request as MembershipRequest,
    },
    workflowservice::{
        GetSystemInfoRequest, GetSystemInfoResponse, workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_storage::{InMemoryStore, LeaseRepository};
use tokeira_types::{IncarnationId, data_version::DATA_VERSION};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::JoinHandle,
};
use tokio_stream::wrappers::{ReceiverStream, UnboundedReceiverStream};
use tonic::{
    Status,
    codegen::http::uri::PathAndQuery,
    transport::{Channel, Endpoint},
};
use tonic_prost::ProstCodec;

use super::{
    ChasmExtensions, ConstructedStack, StackTransport, TokeiraConfig, TokeiradHandle,
    build_in_memory_stack, peer, serve_from_cli,
};

pub(super) const SHARDS: u32 = 4;

type Frames = mpsc::UnboundedSender<Result<Frame<Bytes>, Infallible>>;
type Answer = Response<StreamBody<UnboundedReceiverStream<Result<Frame<Bytes>, Infallible>>>>;

/// The placement controller's end of one membership stream.
pub(super) struct Membership {
    /// Closed once the node has left the stream.
    heartbeats: mpsc::UnboundedReceiver<RuntimeHeartbeat>,
    directives: Frames,
}

impl Membership {
    fn direct(&self, directive: Directive) {
        let directive = ControllerDirective {
            directive: Some(directive),
        };
        self.directives
            .send(Ok(Frame::data(envelope(&directive))))
            .expect("the node is on the stream");
    }

    pub(super) fn offer(&self, shards: impl IntoIterator<Item = u32>) {
        self.direct(Directive::DesiredPlacement(DesiredPlacementDirective {
            acquire_bundles: shards.into_iter().collect(),
            data_version: DATA_VERSION.0,
            ..Default::default()
        }));
    }

    /// Tell the node to give up its shards, and wait until it says that it does.
    pub(super) async fn drain(&mut self) {
        self.direct(Directive::Drain(DrainDirective {}));
        loop {
            let heartbeat = self.heartbeats.recv().await.expect("the node is running");
            if heartbeat.drain_state() != NodeDrainState::Active {
                return;
            }
        }
    }

    pub(super) async fn all_serve(&mut self) {
        loop {
            let heartbeat = self.heartbeats.recv().await.expect("the node is running");
            if heartbeat.serving_bundles == (0..SHARDS).collect::<Vec<_>>() {
                return;
            }
        }
    }

    async fn left(mut self) {
        while self.heartbeats.recv().await.is_some() {}
    }
}

/// A message as the Connect protocol frames it on a stream: a byte of flags and
/// the length in front.
fn envelope(message: &impl Message) -> Bytes {
    let message = message.encode_to_vec();
    let length = u32::try_from(message.len()).expect("a short message");
    [&[0][..], &length.to_be_bytes(), &message].concat().into()
}

/// Answers the question that a node asks its controller, and serves the two
/// streams that it opens to it.
pub(super) struct Controller {
    endpoint: String,
    opened: mpsc::UnboundedReceiver<Membership>,
    /// The controller's end of each routing subscription, after its snapshot.
    routes: mpsc::UnboundedReceiver<Frames>,
    /// Calls of nodes, their routing subscriptions left out.
    calls: Arc<AtomicUsize>,
    server: JoinHandle<()>,
}

impl Controller {
    pub(super) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a loopback port");
        let endpoint = format!("http://{}", listener.local_addr().expect("its address"));
        let (opened_tx, opened) = mpsc::unbounded_channel();
        let (routes_tx, routes) = mpsc::unbounded_channel();
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let server = tokio::spawn(async move {
            loop {
                let (connection, _) = listener.accept().await.expect("the node connects");
                let opened = opened_tx.clone();
                let routes = routes_tx.clone();
                let calls = Arc::clone(&counted);
                tokio::spawn(async move {
                    let service = service_fn(move |request: Request<Incoming>| {
                        if !request.uri().path().ends_with("/SubscribeRouting") {
                            calls.fetch_add(1, Ordering::SeqCst);
                        }
                        let answer = answer(request, &opened, &routes);
                        std::future::ready(Ok::<_, Infallible>(answer))
                    });
                    // How the node ends its connection is not this test's.
                    let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(connection), service)
                        .await;
                });
            }
        });
        Self {
            endpoint,
            opened,
            routes,
            calls,
            server,
        }
    }

    /// How often nodes have asked for anything but the routes.
    pub(super) fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    pub(super) async fn membership(&mut self) -> Membership {
        self.opened.recv().await.expect("the controller is serving")
    }

    /// The subscription of the next node that starts.
    pub(super) async fn subscription(&mut self) -> Frames {
        // The first only loads the routes for the node's start.
        let _loading = self.routes.recv().await.expect("the node starts");
        self.routes.recv().await.expect("the node subscribes")
    }

    /// Tell the node that the cluster has another number of shards, by which it
    /// would look for its executions in the wrong places.
    async fn contradict(&mut self) {
        let routes = self.subscription().await;
        let mut other = placement();
        other.shard_count += 1;
        routes
            .send(Ok(Frame::data(envelope(&snapshot(other)))))
            .expect("the node is subscribed");
    }
}

impl Drop for Controller {
    fn drop(&mut self) {
        self.server.abort();
    }
}

fn answer(
    request: Request<Incoming>,
    opened: &mpsc::UnboundedSender<Membership>,
    routes: &mpsc::UnboundedSender<Frames>,
) -> Answer {
    let (frames, body) = mpsc::unbounded_channel();
    let path = request.uri().path().to_owned();
    let mut content_type = "application/connect+proto";
    if path.ends_with("/SubscribeRouting") {
        let _ = frames.send(Ok(Frame::data(envelope(&snapshot(placement())))));
        // The subscription lasts as long as the controller of the test.
        let _ = routes.send(frames);
    } else if path.ends_with("/RuntimeMembership") {
        let (heartbeats_tx, heartbeats) = mpsc::unbounded_channel();
        tokio::spawn(read_requests(request.into_body(), heartbeats_tx));
        let _ = opened.send(Membership {
            heartbeats,
            directives: frames,
        });
    } else if path.ends_with("/DescribeController") {
        // A single answer has no frame of its own.
        content_type = "application/proto";
        let release = DescribeControllerResponse {
            data_version: DATA_VERSION.0,
        };
        let _ = frames.send(Ok(Frame::data(release.encode_to_vec().into())));
    } else {
        panic!("a node of this test doesn't call {path}");
    }
    Response::builder()
        .header("content-type", content_type)
        .body(StreamBody::new(UnboundedReceiverStream::new(body)))
        .expect("a valid answer")
}

async fn read_requests(mut body: Incoming, heartbeats: mpsc::UnboundedSender<RuntimeHeartbeat>) {
    let mut read = Vec::new();
    while let Some(Ok(frame)) = body.frame().await {
        read.extend_from_slice(&frame.into_data().unwrap_or_default());
        while let Some((prefix, rest)) = read.split_at_checked(5) {
            let length = u32::from_be_bytes(prefix[1..].try_into().expect("four bytes"));
            let Some(message) = rest.get(..length as usize) else {
                break;
            };
            let request = RuntimeMembershipRequest::decode(message).expect("a membership request");
            let end = prefix.len() + message.len();
            if let Some(MembershipRequest::Heartbeat(heartbeat)) = request.request {
                let _ = heartbeats.send(heartbeat);
            }
            read.drain(..end);
        }
    }
}

fn snapshot(placement: PlacementConfigMessage) -> RoutingUpdate {
    RoutingUpdate {
        update: Some(Update::Full(FullRoutingSnapshot {
            placement_config: Some(placement),
            ..Default::default()
        })),
    }
}

/// Tell the node behind `routes` that another one, at `address`, has `shard`.
pub(super) fn announce_owner(routes: &Frames, shard: u32, address: SocketAddr) {
    let node_id = IncarnationId::new().0.to_string();
    let snapshot = FullRoutingSnapshot {
        bundles: vec![BundleOwnershipEntry {
            bundle_id: shard,
            state: Some(BundleState::Owner(BundleOwnerMessage {
                owner_node_id: node_id.clone(),
                epoch: 1,
            })),
        }],
        nodes: vec![NodeEndpointEntry {
            node_id,
            state: Some(NodeState::Endpoint(NodeEndpointMessage {
                host: address.ip().to_string(),
                port: address.port().into(),
            })),
        }],
        placement_config: Some(placement()),
        generation: 1,
    };
    let update = RoutingUpdate {
        update: Some(Update::Full(snapshot)),
    };
    routes
        .send(Ok(Frame::data(envelope(&update))))
        .expect("the node is subscribed");
}

fn placement() -> PlacementConfigMessage {
    let config = super::placement_config(&sized_config());
    PlacementConfigMessage {
        shard_count: config.shard_count,
        bundle_count: config.bundle_count,
        partition_count: config.partition_count,
        hash_version: config.hash_version,
    }
}

pub(super) fn sized_config() -> TokeiraConfig {
    let mut config = TokeiraConfig::default();
    config.infrastructure.placement.shard_count = SHARDS;
    config.infrastructure.placement.bundle_count = SHARDS;
    config
}

/// A node on loopback ports of its own under `controller`, with a peer
/// credential in `directory`.
pub(super) fn node_config(controller: &Controller, directory: &Path) -> TokeiraConfig {
    let credential = directory.join("peer.json");
    peer::generate(&credential).expect("a peer credential");
    let mut config = sized_config();
    config.infrastructure.network.grpc_addr = "127.0.0.1:0".to_owned();
    config.infrastructure.placement.controller_endpoint = Some(controller.endpoint.clone());
    config.infrastructure.peer = Some(PeerConfig {
        path: credential.display().to_string(),
    });
    config.policy.nexus_completion.http_addr = "127.0.0.1:0".to_owned();
    config.policy.nexus_completion.system_callback_url = "http://127.0.0.1:0".to_owned();
    config
}

/// A call that the node is serving and that ends when the test lets it.
pub(super) struct OpenCall {
    /// The server reads a call's body to its end before it answers, and the
    /// body ends when this is dropped.
    body: mpsc::Sender<GetSystemInfoRequest>,
    pub(super) answer: JoinHandle<Result<GetSystemInfoResponse, Status>>,
}

impl OpenCall {
    pub(super) async fn start(node: SocketAddr) -> Self {
        let channel = Endpoint::from_shared(format!("http://{node}"))
            .expect("the node's address")
            .connect()
            .await
            .expect("the node accepts");
        Self::on(channel).await
    }

    /// A call on `channel`, to a node that is serving.
    pub(super) async fn on(channel: Channel) -> Self {
        let (body, sent) = mpsc::channel(1);
        body.send(GetSystemInfoRequest::default())
            .await
            .expect("room for one message");
        let mut call = tonic::client::Grpc::new(channel.clone());
        let answer = tokio::spawn(async move {
            call.ready()
                .await
                .map_err(|error| Status::unknown(error.to_string()))?;
            call.client_streaming(
                tonic::Request::new(ReceiverStream::new(sent)),
                PathAndQuery::from_static(
                    "/temporal.api.workflowservice.v1.WorkflowService/GetSystemInfo",
                ),
                ProstCodec::default(),
            )
            .await
            .map(tonic::Response::into_inner)
        });
        // The connection has taken the message once there is room for another,
        // and it carries calls in order: when the node has answered a later
        // one, it knows this one.
        let _ = body.reserve().await.expect("the call is under way");
        WorkflowServiceClient::new(channel)
            .get_system_info(GetSystemInfoRequest::default())
            .await
            .expect("the node answers");
        Self { body, answer }
    }

    async fn finish(self) {
        assert!(!self.answer.is_finished(), "the call is still open");
        drop(self.body);
        self.answer
            .await
            .expect("the call isn't cancelled")
            .expect("the node answers a call that was open when it stopped");
    }
}

/// The node that `tokeirad` builds under `controller`, on `store`.
async fn start_node(controller: &Controller, store: &InMemoryStore) -> TokeiradHandle {
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    let config = node_config(controller, &directory);
    let credential = peer::bootstrap(config.infrastructure.peer.as_ref()).expect("a credential");
    let stack = build_in_memory_stack(
        StackTransport::Network("127.0.0.1:0".parse().expect("an address")),
        Arc::new(config),
        store.clone(),
        false,
        ChasmExtensions::default(),
        Some(credential),
        system_clock(),
    )
    .await
    .expect("the node starts");
    let ConstructedStack::Network((
        server_task,
        bound_addr,
        server_stop,
        background_cancel,
        log_broadcast,
        _recorder,
        membership_stop,
        _upgrade,
    )) = stack
    else {
        panic!("a node with a listener");
    };
    TokeiradHandle {
        bound_addr,
        server: Some((server_stop, server_task)),
        background_cancel,
        membership_stop,
        log_broadcast,
        snapshot_policy: None,
    }
}

/// Everything that is logged on this thread until `logging` is dropped.
pub(super) struct Log {
    file: tempfile::NamedTempFile,
    logging: tracing::subscriber::DefaultGuard,
}

impl Log {
    pub(super) fn start() -> Self {
        let file = tempfile::NamedTempFile::new().expect("a file for the log");
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(file.reopen().expect("a second handle"))
            .finish();
        Self {
            file,
            logging: tracing::subscriber::set_default(subscriber),
        }
    }

    /// The lines that a membership's stop has logged.
    fn of_the_stop(self) -> Vec<String> {
        self.of("tokeira_engine::membership_stop:")
    }

    /// The lines that name `what`.
    pub(super) fn of(self, what: &str) -> Vec<String> {
        drop(self.logging);
        std::fs::read_to_string(self.file.path())
            .expect("the log")
            .lines()
            .filter(|line| line.contains(what))
            .map(str::to_owned)
            .collect()
    }
}

#[tokio::test]
async fn a_node_releases_its_leases_before_its_open_calls_have_ended() {
    let log = Log::start();
    let mut controller = Controller::start().await;
    let store = InMemoryStore::with_shard_count(SHARDS);
    let node = start_node(&controller, &store).await;
    let mut membership = controller.membership().await;
    membership.offer(0..SHARDS);
    membership.all_serve().await;
    let call = OpenCall::start(node.bound_addr).await;

    let shutdown = tokio::spawn(node.shutdown());
    membership.left().await;
    let leases = store.list_bundle_leases().await.expect("the leases");
    assert_eq!(leases.len(), SHARDS as usize);
    assert!(leases.iter().all(|lease| lease.is_free()), "{leases:?}");
    assert!(!shutdown.is_finished());

    call.finish().await;
    shutdown
        .await
        .expect("the stop doesn't panic")
        .expect("the node stops cleanly");
    let log = log.of_the_stop();
    let [line] = &log[..] else {
        panic!("one line: {log:?}");
    };
    assert!(line.contains("this node has given up its shards"), "{line}");
}

/// The end of its background work ends a node's client before it has given
/// anything up, and all of the leases are left.
#[tokio::test]
async fn a_node_that_was_cut_off_does_not_say_that_it_gave_up_its_shards() {
    let log = Log::start();
    let mut controller = Controller::start().await;
    let store = InMemoryStore::with_shard_count(SHARDS);
    let node = start_node(&controller, &store).await;
    let mut membership = controller.membership().await;
    membership.offer(0..SHARDS);
    membership.all_serve().await;

    node.background_cancel.cancel();
    membership.left().await;
    node.shutdown().await.expect("the node stops cleanly");
    let leases = store.list_bundle_leases().await.expect("the leases");
    let held = leases.iter().filter(|lease| !lease.is_free()).count();
    assert_eq!(held, SHARDS as usize);
    let log = log.of_the_stop();
    let [line] = &log[..] else {
        panic!("one line: {log:?}");
    };
    assert!(line.contains("WARN"), "{line}");
    assert!(line.contains("CutOff"), "{line}");
}

/// A node that would look for its executions in the wrong shards ends by itself.
/// Its shards aren't silent until their leases lapse.
#[tokio::test]
async fn a_node_whose_routes_contradict_it_gives_up_its_shards() {
    let log = Log::start();
    let mut controller = Controller::start().await;
    let store = InMemoryStore::with_shard_count(SHARDS);
    let node = start_node(&controller, &store).await;
    let mut membership = controller.membership().await;
    membership.offer(0..SHARDS);
    membership.all_serve().await;

    controller.contradict().await;
    membership.left().await;
    let leases = store.list_bundle_leases().await.expect("the leases");
    assert_eq!(leases.len(), SHARDS as usize);
    assert!(leases.iter().all(|lease| lease.is_free()), "{leases:?}");
    node.background_cancel.cancelled().await;
    node.shutdown().await.expect("the node stops cleanly");
    let log = log.of_the_stop();
    let [line] = &log[..] else {
        panic!("one line: {log:?}");
    };
    assert!(line.contains("this node has given up its shards"), "{line}");
}

/// `tokeirad` itself, serving every shard and with a call open. Its process has
/// one log and one signal handler, and nextest runs each test in a process of
/// its own.
struct Daemon {
    running: JoinHandle<anyhow::Result<()>>,
    metrics_addr: SocketAddr,
    membership: Membership,
    call: OpenCall,
    _directory: tempfile::TempDir,
}

impl Daemon {
    async fn start(controller: &mut Controller) -> Self {
        let directory = tempfile::tempdir().expect("a directory");
        let path = directory.path().canonicalize().expect("its real path");
        let config_path = path.join("tokeirad.toml");
        let mut config = node_config(controller, &path);
        // The process doesn't tell which port it took for this one.
        let free_port = TcpListener::bind("127.0.0.1:0").await.expect("a port");
        let metrics_addr = free_port.local_addr().expect("its address");
        drop(free_port);
        config.infrastructure.network.metrics_addr = metrics_addr.to_string();
        std::fs::write(&config_path, config.to_toml().expect("the config as TOML"))
            .expect("a config file");
        let (listening_tx, listening) = oneshot::channel();
        let running = tokio::spawn(serve_from_cli(
            Cli {
                command: None,
                config: Some(config_path.display().to_string()),
                dump_config: false,
                version: false,
                verbose: false,
                json: false,
            },
            ChasmExtensions::default(),
            Some(listening_tx),
        ));
        let bound_addr = listening.await.expect("the daemon starts");
        let mut membership = controller.membership().await;
        membership.offer(0..SHARDS);
        membership.all_serve().await;
        let call = OpenCall::start(bound_addr).await;
        let answer = readyz(metrics_addr).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        Self {
            running,
            metrics_addr,
            membership,
            call,
            _directory: directory,
        }
    }

    /// The daemon has given up its shards, says that it is stopping while the
    /// call is open, and ends with it.
    async fn stops(self) {
        // The client leaves its stream only once the node owns nothing.
        self.membership.left().await;
        assert!(!self.running.is_finished());
        // Nothing but the answer shows when it has changed.
        let changed = async {
            loop {
                let answer = readyz(self.metrics_addr).await;
                if !answer.starts_with("HTTP/1.1 200") {
                    return answer;
                }
            }
        };
        let answer = tokio::time::timeout(Duration::from_secs(10), changed)
            .await
            .expect("a stopping node isn't ready");
        assert!(answer.starts_with("HTTP/1.1 503"), "{answer}");
        assert!(answer.contains("this node is stopping"), "{answer}");

        self.call.finish().await;
        self.running
            .await
            .expect("the daemon doesn't panic")
            .expect("the daemon stops cleanly");
    }
}

/// What a process answers to `GET /readyz`, with its status line.
async fn readyz(address: SocketAddr) -> String {
    let mut stream = TcpStream::connect(address).await.expect("it listens");
    stream
        .write_all(b"GET /readyz HTTP/1.1\r\nhost: node\r\nconnection: close\r\n\r\n")
        .await
        .expect("it reads");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).await.expect("text");
    answer
}

/// Nobody has told this one to stop.
#[tokio::test(flavor = "multi_thread")]
async fn a_daemon_whose_routes_contradict_it_is_not_ready_while_calls_are_open() {
    let mut controller = Controller::start().await;
    let daemon = Daemon::start(&mut controller).await;
    controller.contradict().await;
    daemon.stops().await;
}

/// With a real signal.
#[tokio::test(flavor = "multi_thread")]
async fn sigterm_gives_up_the_shards_while_calls_are_open() {
    let mut controller = Controller::start().await;
    let daemon = Daemon::start(&mut controller).await;

    let delivered = std::process::Command::new("kill")
        .args(["-TERM", &std::process::id().to_string()])
        .status()
        .expect("kill runs");
    assert!(delivered.success());
    daemon.stops().await;
}
