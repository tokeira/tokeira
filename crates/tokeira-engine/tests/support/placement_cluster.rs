//! A fleet in one process, half of it of 0.9.1.
//!
//! Real: this release's placement controller with its pass loop, the membership
//! and routing clients of 0.9.1 (copied beside this file), this release's
//! membership client, and the lease statements of both releases over one
//! in-memory store. The store starts as a fleet of 0.9.1 leaves it once this
//! release has prepared it.
//!
//! Stand-ins: the work behind a node. A shard here recovers as soon as its lease
//! is taken, unless the test holds the take back, and a call is answered with
//! the name of the node that serves it.
//!
//! The clients reach the controller over pipes, on Tokio's paused clock, which
//! the store's clock follows. Or they dial a loopback socket themselves, as the
//! processes do, in real time.
//!
//! The controller, the addresses and the nodes of 0.9.1 also serve the crate's
//! own tests of a whole move, whose new nodes are real ones
//! (`src/one_way_move_tests.rs`).

use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    fmt::Write as _,
    io,
    ops::Deref,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, RwLock},
    time::Duration,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use connectrpc::{
    ConnectRpcService, Router,
    client::{Http2Connection, Http2ConnectionBuilder, SharedHttp2Connection},
};
use hyper::{
    Request, Uri, Version,
    body::Incoming,
    service::{Service as _, service_fn},
};
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    server::conn::auto,
    service::TowerToHyperService,
};
use tokeira_controller::{ConnectPlacementController, ControllerConfig, PlacementControllerState};
use tokeira_proto::connect::tokeira::internal::controller::v1::PlacementControllerExt as _;
use tokeira_runtime::{
    ConnectionHeadroom, HeartbeatInputs, MembershipClient, MembershipConfig,
    MembershipShardLifecycle, RuntimeDrain, RuntimeDrainState, ShardOwner, TakeEnd,
    controller_connection_builder,
};
use tokeira_storage::{
    ControlRepository, InMemoryStore, LeaseOutcome, LeaseRepository, MoveStage, StageSeen,
    UpgradeRows, UpgradeView, stage, tokio_store_clock,
};
use tokeira_types::{
    BundleOwner, GenerationCounter, IncarnationId, NodeEndpoint, PlacementConfig, ShardEpoch,
    ShardId,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, DuplexStream},
    net::TcpListener,
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::{Instant, interval, sleep_until, timeout},
};
use tokio_util::{sync::CancellationToken, task::TaskTracker};
use uuid::Uuid;

use super::{previous_release_membership as previous, previous_release_routing as routing};

pub(super) const SHARDS: u32 = 16;
/// The process's own default (`apps/tokeira-controller/src/config.rs`).
pub(super) const PLACEMENT_INTERVAL: Duration = Duration::from_secs(5);
/// What a controller counts for a connection that a client dialled itself: a
/// socket doesn't say which client is behind it.
pub(super) const LOOPBACK: &str = "loopback";
pub(super) const MEMBERSHIP: &str = "/RuntimeMembership";
pub(super) const ROUTING: &str = "/SubscribeRouting";
/// Never dialled: the pipes carry the calls.
const NOWHERE: &str = "http://placement-controller.invalid:7240";
const PIPE_BUFFER: usize = 64 * 1024;
/// How often the observer looks, so how exact the measured times are.
const LOOK: Duration = Duration::from_millis(10);

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A call that reached a controller.
#[derive(Clone, Debug)]
pub(super) struct Call {
    pub(super) client: String,
    path: String,
    pub(super) version: Version,
    pub(super) at: Instant,
}

/// What can befall the connections that a controller has.
#[derive(Clone, Default)]
struct Links {
    /// The server lets the open calls finish, as it does when it is told to stop.
    closing: CancellationToken,
    /// The host has gone: nothing is read, written or closed.
    silent: CancellationToken,
    /// Every connection is dropped, as by a kill of the process.
    cut: CancellationToken,
}

/// Serves a controller to whoever is connected to it, and lets a test break
/// the connections.
pub(super) struct Server {
    service: ConnectRpcService,
    links: Mutex<Links>,
    /// By the client behind it, what cuts each connection.
    cuts: Mutex<Vec<(String, CancellationToken)>>,
    calls: Mutex<Vec<Call>>,
    connections: TaskTracker,
}

impl Server {
    pub(super) fn new(router: Router) -> Arc<Self> {
        Arc::new(Self {
            service: ConnectRpcService::new(router),
            links: Mutex::default(),
            cuts: Mutex::default(),
            calls: Mutex::default(),
            connections: TaskTracker::new(),
        })
    }

    fn serve<Io>(self: &Arc<Self>, io: Io, client: &str)
    where
        Io: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    {
        let server = Arc::clone(self);
        let client = client.to_owned();
        let links = lock(&self.links).clone();
        let cut = links.cut.child_token();
        lock(&self.cuts).push((client.clone(), cut.clone()));
        self.connections.spawn(async move {
            let rpc = TowerToHyperService::new(server.service.clone());
            let service = service_fn(move |request: Request<Incoming>| {
                lock(&server.calls).push(Call {
                    client: client.clone(),
                    path: request.uri().path().to_owned(),
                    version: request.version(),
                    at: Instant::now(),
                });
                rpc.call(request)
            });
            let builder = auto::Builder::new(TokioExecutor::new());
            let connection = builder.serve_connection(TokioIo::new(io), service);
            tokio::pin!(connection);
            // How a connection ends is for the client to judge.
            tokio::select! {
                _ = connection.as_mut() => {}
                () = cut.cancelled() => {}
                () = links.silent.cancelled() => cut.cancelled().await,
                () = links.closing.cancelled() => {
                    connection.as_mut().graceful_shutdown();
                    let _ = connection.await;
                }
            }
        });
    }

    /// Take no more calls, and wait until the open ones are over.
    async fn close(&self) {
        lock(&self.links).closing.cancel();
        self.connections.close();
        self.connections.wait().await;
    }

    /// Break the connections without a word on any stream. The controller
    /// goes on, and serves whoever connects from now on.
    pub(super) fn cut_connections(&self) {
        std::mem::take(&mut *lock(&self.links)).cut.cancel();
    }

    /// Break only the connections that `client` has now, as its own TCP does
    /// that gets no answer for too long.
    pub(super) fn cut_connections_of(&self, client: &str) {
        for (_, cut) in lock(&self.cuts).iter().filter(|(of, _)| of == client) {
            cut.cancel();
        }
    }

    /// Answer nothing and close nothing from now on, on any open connection.
    pub(super) fn go_silent(&self) {
        lock(&self.links).silent.cancel();
    }

    pub(super) fn calls(&self, path: &str) -> Vec<Call> {
        lock(&self.calls)
            .iter()
            .filter(|call| call.path.ends_with(path))
            .cloned()
            .collect()
    }

    /// When `client` made each of its calls of `path`.
    pub(super) fn calls_of(&self, client: &str, path: &str) -> Vec<Instant> {
        self.calls(path)
            .into_iter()
            .filter(|call| call.client == client)
            .map(|call| call.at)
            .collect()
    }
}

/// This release's placement controller, served to whoever is connected to it.
pub(super) struct Controller {
    pub(super) state: PlacementControllerState,
    /// A lease fault that is planned on this handle meets this controller's
    /// calls and nobody else's.
    pub(super) store: InMemoryStore,
    server: Arc<Server>,
    stop: watch::Sender<bool>,
    placement: CancellationToken,
}

/// Whoever is led to a controller is led to its server.
impl Deref for Controller {
    type Target = Arc<Server>;

    fn deref(&self) -> &Self::Target {
        &self.server
    }
}

impl Controller {
    pub(super) fn start(store: &InMemoryStore, placement_interval: Duration) -> Arc<Self> {
        Self::of_shards(store, SHARDS, placement_interval)
    }

    pub(super) fn of_shards(
        store: &InMemoryStore,
        shards: u32,
        placement_interval: Duration,
    ) -> Arc<Self> {
        let store = store.clone().with_own_lease_faults();
        Self::with_control(store.clone(), shards, placement_interval, Arc::new(store))
    }

    pub(super) fn with_control(
        store: InMemoryStore,
        shards: u32,
        placement_interval: Duration,
        control: Arc<dyn ControlRepository>,
    ) -> Arc<Self> {
        let state = PlacementControllerState::new(
            ControllerConfig {
                bundle_count: shards,
                shard_count: shards,
                partition_count: shards,
                ..ControllerConfig::default()
            },
            Arc::new(store.clone()),
            control,
        )
        .with_placement_interval(placement_interval);
        let stop = watch::Sender::new(false);
        let router = Arc::new(
            ConnectPlacementController::new(state.clone()).with_stop_signal(stop.subscribe()),
        )
        .register(Router::new());
        let placement = CancellationToken::new();
        tokio::spawn(place(state.clone(), placement.clone()));
        Arc::new(Self {
            state,
            store,
            server: Server::new(router),
            stop,
            placement,
        })
    }

    /// Only the stop signal: every stream ends, and the server goes on.
    pub(super) fn end_streams(&self) {
        self.stop.send_replace(true);
    }

    /// Place nothing from now on, as a controller whose host is gone. Its
    /// connections are not touched.
    pub(super) fn end_passes(&self) {
        self.placement.cancel();
    }

    /// Stop as the process does when it is told to.
    pub(super) async fn stop(&self) {
        self.end_passes();
        self.end_streams();
        self.server.close().await;
        self.state.finish_sightings().await;
    }
}

/// The placement loop of the process, without its logs and metrics
/// (`run_placement_loop`, `apps/tokeira-controller/src/main.rs`).
async fn place(state: PlacementControllerState, stop: CancellationToken) {
    let mut next = Instant::now();
    let mut generation = JoinSet::new();
    loop {
        let tick = tokio::select! {
            biased;
            () = stop.cancelled() => return,
            () = sleep_until(next) => true,
            () = state.place_returned() => false,
        };
        let started = Instant::now();
        let published = if tick {
            state.publish_desired_placements().await
        } else {
            state.placement_after_wake().await
        };
        let deadline = started + state.placement_interval();
        if tick {
            let _ = generation.try_join_next();
            if published.is_ok() && generation.is_empty() {
                let state = state.clone();
                generation.spawn(async move { state.update_generation(next).await });
            }
            next = deadline;
        } else {
            next = next.min(deadline);
        }
    }
}

#[derive(Default)]
struct Door {
    controller: Option<Arc<Server>>,
    refused: BTreeMap<String, usize>,
}

/// Where a node looks for a controller. It leads to one controller, or to
/// nobody.
#[derive(Clone)]
pub(super) struct Address {
    door: Arc<Mutex<Door>>,
    pub(super) endpoint: String,
    piped: bool,
}

impl Address {
    pub(super) fn of_pipes() -> Self {
        Self {
            door: Arc::default(),
            endpoint: NOWHERE.to_owned(),
            piped: true,
        }
    }

    pub(super) async fn of_loopback() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("this test needs local sockets");
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let address = Self {
            door: Arc::default(),
            endpoint,
            piped: false,
        };
        let door = address.clone();
        tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept a client");
                if let Some(controller) = door.open(LOOPBACK) {
                    controller.serve(stream, LOOPBACK);
                }
            }
        });
        address
    }

    pub(super) fn lead_to(&self, controller: &Arc<Server>) {
        lock(&self.door).controller = Some(Arc::clone(controller));
    }

    pub(super) fn lead_nowhere(&self) {
        lock(&self.door).controller = None;
    }

    /// How often `client` found nobody here.
    pub(super) fn refused(&self, client: &str) -> usize {
        lock(&self.door)
            .refused
            .get(client)
            .copied()
            .unwrap_or_default()
    }

    fn open(&self, client: &str) -> Option<Arc<Server>> {
        let mut door = lock(&self.door);
        let controller = door.controller.clone();
        if controller.is_none() {
            *door.refused.entry(client.to_owned()).or_default() += 1;
        }
        controller
    }

    fn dial(&self, client: &str) -> io::Result<DuplexStream> {
        let controller = self
            .open(client)
            .ok_or_else(|| io::Error::from(io::ErrorKind::ConnectionRefused))?;
        let (near, far) = tokio::io::duplex(PIPE_BUFFER);
        controller.serve(far, client);
        Ok(near)
    }

    /// The name under which `client`'s calls and refusals are counted here.
    pub(super) fn counts_as(&self, client: String) -> String {
        if self.piped {
            client
        } else {
            LOOPBACK.to_owned()
        }
    }

    /// The connection that `client` is given, or none if it dials by itself.
    pub(super) fn connection(&self, client: &str) -> Option<SharedHttp2Connection> {
        self.piped
            .then(|| self.connect(client, Http2Connection::builder()))
    }

    /// The connection of a node of this release, which pings it as the node
    /// pings one that it dialled itself.
    pub(super) fn connection_with_pings(&self, client: &str) -> SharedHttp2Connection {
        self.connect(client, controller_connection_builder())
    }

    fn connect(&self, client: &str, builder: Http2ConnectionBuilder) -> SharedHttp2Connection {
        let (address, client) = (self.clone(), client.to_owned());
        let connector = tower::service_fn(move |_: Uri| {
            let dialled = address.dial(&client).map(TokioIo::new);
            async move { dialled }
        });
        builder
            .lazy_with_connector(connector, NOWHERE.parse().unwrap())
            .shared(1024)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Event {
    /// A controller asked the node to give the shard up.
    Asked,
    Released,
    /// A controller offered the node the shard.
    Offered,
    Taken(ShardEpoch),
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Entry {
    pub(super) node: IncarnationId,
    pub(super) shard: ShardId,
    pub(super) event: Event,
    pub(super) at: Instant,
}

#[derive(Clone, Debug, Default)]
pub(super) struct Journal(Arc<Mutex<Vec<Entry>>>);

impl Journal {
    fn write(&self, node: &Node, shard: ShardId, event: Event) {
        lock(&self.0).push(Entry {
            node: node.id,
            shard,
            event,
            at: Instant::now(),
        });
    }

    pub(super) fn entries(&self) -> Vec<Entry> {
        lock(&self.0).clone()
    }

    pub(super) fn times(&self, wanted: impl Fn(&Entry) -> bool) -> Vec<Instant> {
        self.entries()
            .iter()
            .filter(|entry| wanted(entry))
            .map(|entry| entry.at)
            .collect()
    }
}

/// What every node has, whichever its release.
#[derive(Clone, Debug)]
pub(super) struct Node {
    pub(super) name: String,
    pub(super) id: IncarnationId,
    pub(super) endpoint: NodeEndpoint,
    owner: Arc<RwLock<ShardOwner>>,
}

impl Node {
    fn new(name: String, id: u128, shards: u32) -> Self {
        Self {
            endpoint: NodeEndpoint {
                host: name.clone(),
                port: 7233,
            },
            name,
            id: IncarnationId(Uuid::from_u128(id)),
            owner: Arc::new(RwLock::new(ShardOwner::new(shards))),
        }
    }

    pub(super) fn owned(&self) -> BTreeSet<ShardId> {
        self.owner.read().unwrap().owned_shards().collect()
    }

    pub(super) fn epoch_of(&self, shard: ShardId) -> Option<ShardEpoch> {
        self.owner.read().unwrap().epoch_of(shard)
    }

    fn serve(&self, shard: ShardId, epoch: ShardEpoch) {
        let mut owner = self.owner.write().unwrap();
        let _recovery = owner.record_acquired(shard, epoch);
        owner.mark_active(shard);
    }

    /// A call for `shard` under `epoch`: the name of the node that serves it,
    /// or its refusal with the epoch that it knows.
    pub(super) fn call(
        &self,
        shard: ShardId,
        epoch: ShardEpoch,
    ) -> Result<IncarnationId, routing::RoutingError> {
        let owner = self.owner.read().unwrap();
        let current = owner.epoch_of(shard);
        if owner.is_active(shard) && current == Some(epoch) {
            return Ok(self.id);
        }
        Err(routing::RoutingError::NotShardOwner(
            routing::NotShardOwner {
                bundle_id: shard,
                current_epoch: current.unwrap_or(ShardEpoch::ZERO),
                current_owner_node_id: current.map(|_| self.id),
            },
        ))
    }

    /// Renew every lease each second, as both releases do.
    async fn renew(self, leases: Arc<dyn LeaseRepository>) {
        let mut ticks = interval(Duration::from_secs(1));
        loop {
            ticks.tick().await;
            for shard in self.owned() {
                let Some(epoch) = self.epoch_of(shard) else {
                    continue;
                };
                let renewed = leases
                    .renew_bundle(
                        shard,
                        self.id.to_string(),
                        epoch,
                        self.endpoint.as_authority(),
                        None,
                    )
                    .await;
                if matches!(renewed, Ok(LeaseOutcome::Rejected { .. }))
                    && self.epoch_of(shard) == Some(epoch)
                {
                    self.owner.write().unwrap().remove(shard);
                }
            }
        }
    }
}

/// What goes wrong with an old node's next release.
#[derive(Clone, Copy, Debug)]
pub(super) enum Trouble {
    /// The store answers only after this long.
    Slow(Duration),
    /// It loses against another write of the same row.
    Lost,
}

#[derive(Debug)]
struct OldWork {
    node: Node,
    store: InMemoryStore,
    journal: Journal,
    trouble: Arc<Mutex<VecDeque<Trouble>>>,
}

#[async_trait]
impl previous::MembershipShardLifecycle for OldWork {
    async fn acquire_shard(&self, shard: ShardId) -> Result<ShardEpoch> {
        self.journal.write(&self.node, shard, Event::Offered);
        let taken = self
            .store
            .previous_lease_repository()
            .try_acquire_bundle(
                shard,
                self.node.id.to_string(),
                self.node.endpoint.as_authority(),
            )
            .await?;
        match taken {
            LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch } => {
                if self.node.epoch_of(shard) != Some(epoch) {
                    self.node.serve(shard, epoch);
                    self.journal.write(&self.node, shard, Event::Taken(epoch));
                }
                Ok(epoch)
            }
            LeaseOutcome::Rejected { current_owner, .. } => {
                Err(anyhow!("shard lease is held by {current_owner}"))
            }
        }
    }

    /// The release first and the local drop after it, as
    /// `crates/tokeira-runtime/src/runtime/membership.rs:395-412 @ v0.9.1`.
    async fn relinquish_shard(&self, shard: ShardId) -> Result<()> {
        self.journal.write(&self.node, shard, Event::Asked);
        let Some(epoch) = self.node.epoch_of(shard) else {
            return Ok(());
        };
        let trouble = lock(&self.trouble).pop_front();
        match trouble {
            Some(Trouble::Slow(by)) => tokio::time::sleep(by).await,
            Some(Trouble::Lost) => return Err(anyhow!("failed to relinquish shard lease")),
            None => {}
        }
        let released = self
            .store
            .previous_lease_repository()
            .relinquish_bundle(shard, self.node.id.to_string(), epoch)
            .await?;
        if matches!(released, LeaseOutcome::Acquired { .. }) {
            self.node.owner.write().unwrap().remove(shard);
            self.journal.write(&self.node, shard, Event::Released);
        }
        Ok(())
    }

    fn heartbeat_inputs(&self, _: u32, _: f32) -> previous::HeartbeatInputs {
        previous::HeartbeatInputs::from_shard_owner(
            &self.node.owner.read().unwrap(),
            RuntimeDrainState::Active,
        )
    }
}

#[derive(Debug)]
struct NoBudget;

#[async_trait]
impl previous::ConnectionBudgetApplier for NoBudget {
    async fn apply_budget(&self, _: f64, _: u64, _: u32) -> Result<()> {
        Ok(())
    }

    fn available_connections(&self) -> u32 {
        10
    }
}

impl ConnectionHeadroom for NoBudget {
    fn available_connections(&self) -> u32 {
        10
    }
}

/// A node with the two clients of 0.9.1.
pub(super) struct OldNode {
    pub(super) node: Node,
    pub(super) leases: Arc<dyn LeaseRepository>,
    pub(super) routes: Arc<routing::RoutingCache>,
    trouble: Arc<Mutex<VecDeque<Trouble>>>,
    membership: JoinHandle<Result<()>>,
    routing: JoinHandle<Result<()>>,
    renewal: JoinHandle<()>,
}

impl OldNode {
    /// Take the shards `holds` of a store with `count` of them, and look for a
    /// controller at `address`. `id` gives the node its place in the order in
    /// which controllers name the nodes.
    pub(super) async fn start(
        name: String,
        id: u128,
        store: &InMemoryStore,
        count: u32,
        holds: impl IntoIterator<Item = ShardId>,
        address: &Address,
        journal: &Journal,
    ) -> Self {
        let node = Node::new(name, id, count);
        let leases: Arc<dyn LeaseRepository> = Arc::new(store.previous_lease_repository());
        let trouble = Arc::<Mutex<VecDeque<Trouble>>>::default();
        let work = Arc::new(OldWork {
            node: node.clone(),
            store: store.clone(),
            journal: journal.clone(),
            trouble: Arc::clone(&trouble),
        });
        for shard in holds {
            previous::MembershipShardLifecycle::acquire_shard(work.as_ref(), shard)
                .await
                .expect("the shard is free");
        }
        let renewal = tokio::spawn(node.clone().renew(Arc::clone(&leases)));

        let membership = previous::MembershipClient::new(
            previous::MembershipConfig {
                controller_endpoint: address.endpoint.clone(),
                // The defaults of 0.9.1 (`crates/tokeira-config/src/schema.rs`).
                heartbeat_interval: Duration::from_secs(5),
                reconnect_base_delay: Duration::from_secs(1),
                reconnect_max_delay: Duration::from_secs(30),
                node_id: node.id,
                node_endpoint: node.endpoint.clone(),
                zone: None,
                version: "0.9.1".to_owned(),
                build_id: String::new(),
            },
            work,
            Arc::clone(&node.owner),
            Arc::new(RuntimeDrain::default()),
            Arc::new(NoBudget),
        );
        let membership = match address.connection(&format!("{} membership", node.name)) {
            Some(connection) => membership.with_controller_connection(connection),
            None => membership,
        };
        let routes = Arc::new(routing::RoutingCache::new(PlacementConfig {
            shard_count: count,
            bundle_count: count,
            partition_count: count,
            hash_version: 1,
        }));
        let subscription = routing::run_routing_subscription(
            Arc::clone(&routes),
            routing::EdgeRoutingConfig {
                controller_endpoint: address.endpoint.clone(),
                max_retries: 2,
            },
            address.connection(&format!("{} routing", node.name)),
            CancellationToken::new(),
        );
        Self {
            node,
            leases,
            routes,
            trouble,
            membership: tokio::spawn(membership.run(CancellationToken::new())),
            routing: tokio::spawn(subscription),
            renewal,
        }
    }

    /// End the node as its process ends when it is killed: its connections
    /// break, and its leases are left to lapse.
    pub(super) fn end(&self) {
        self.membership.abort();
        self.routing.abort();
        self.renewal.abort();
        let mut owner = self.node.owner.write().unwrap();
        *owner = ShardOwner::new(owner.shard_count());
    }

    /// What a controller calls the node's membership client.
    pub(super) fn membership(&self) -> String {
        format!("{} membership", self.node.name)
    }

    /// What a controller calls the node's routing client.
    pub(super) fn routing(&self) -> String {
        format!("{} routing", self.node.name)
    }

    /// Whether both clients are still at work. A client of 0.9.1 that has
    /// returned never calls a controller again.
    pub(super) fn keeps_trying(&self) -> bool {
        !self.membership.is_finished() && !self.routing.is_finished()
    }

    pub(super) fn next_release(&self, trouble: Trouble) {
        lock(&self.trouble).push_back(trouble);
    }

    pub(super) fn route(&self, shard: ShardId) -> Option<(BundleOwner, NodeEndpoint)> {
        let routes = self.routes.snapshot();
        let owner = *routes.lookup_bundle_owner(shard)?;
        Some((owner, routes.lookup_node_endpoint(owner.node_id)?.clone()))
    }
}

#[derive(Debug)]
struct NewWork {
    node: Node,
    store: InMemoryStore,
    journal: Journal,
    held: watch::Receiver<BTreeSet<ShardId>>,
}

#[async_trait]
impl MembershipShardLifecycle for NewWork {
    async fn take_shard(&self, shard: ShardId, end: CancellationToken) -> TakeEnd {
        self.journal.write(&self.node, shard, Event::Offered);
        let mut held = self.held.clone();
        tokio::select! {
            () = end.cancelled() => return TakeEnd::Refused,
            let_go = held.wait_for(|held| !held.contains(&shard)) => {
                if let_go.is_err() {
                    return TakeEnd::Refused;
                }
            }
        }
        let taken = self
            .store
            .try_acquire_bundle(
                shard,
                self.node.id.to_string(),
                self.node.endpoint.as_authority(),
            )
            .await;
        match taken {
            Ok(LeaseOutcome::Acquired { epoch } | LeaseOutcome::Renewed { epoch }) => {
                if self.node.epoch_of(shard) != Some(epoch) {
                    self.node.serve(shard, epoch);
                    self.journal.write(&self.node, shard, Event::Taken(epoch));
                }
                TakeEnd::Serves
            }
            Ok(LeaseOutcome::Rejected { .. }) => TakeEnd::Refused,
            Err(error) => TakeEnd::Failed(error),
        }
    }

    async fn relinquish_shard(&self, shard: ShardId) -> Result<()> {
        self.journal.write(&self.node, shard, Event::Asked);
        let Some(epoch) = self.node.epoch_of(shard) else {
            return Ok(());
        };
        self.store
            .relinquish_bundle(shard, self.node.id.to_string(), epoch)
            .await?;
        self.node.owner.write().unwrap().remove(shard);
        self.journal.write(&self.node, shard, Event::Released);
        Ok(())
    }

    fn heartbeat_inputs(&self, _: u32, _: f32) -> HeartbeatInputs {
        HeartbeatInputs::from_shard_owner(
            &self.node.owner.read().unwrap(),
            RuntimeDrainState::Active,
        )
    }
}

/// A node with this release's membership client.
pub(super) struct NewNode {
    pub(super) node: Node,
}

/// Each owner that a route named, and since when.
type RouteHistory = Vec<(Instant, Option<BundleOwner>)>;

/// What the observer has seen.
#[derive(Default)]
struct Seen {
    rows: Option<UpgradeRows>,
    /// By old node and shard.
    routes: BTreeMap<(usize, ShardId), RouteHistory>,
    /// By old node, each generation of its routes.
    generations: BTreeMap<usize, Vec<GenerationCounter>>,
    /// By node, the longest that the store went without news of it.
    unheard: BTreeMap<Uuid, Duration>,
    /// The fewest old nodes that the store counted among the living.
    fewest_old_nodes: Option<u32>,
}

type OldRoutes = Arc<Mutex<Vec<Arc<routing::RoutingCache>>>>;

async fn observe(
    store: InMemoryStore,
    routes: OldRoutes,
    seen: Arc<Mutex<Seen>>,
    looks: watch::Sender<u64>,
) {
    let mut ticks = interval(LOOK);
    let mut look = 0_u64;
    loop {
        ticks.tick().await;
        let rows = if look.is_multiple_of(10) {
            Some(
                store
                    .upgrade_rows()
                    .await
                    .expect("no fault is planned here"),
            )
        } else {
            None
        };
        let now = Instant::now();
        {
            let mut seen = lock(&seen);
            for (index, cache) in lock(&routes).iter().enumerate() {
                let snapshot = cache.snapshot();
                let generations = seen.generations.entry(index).or_default();
                if generations.last() != Some(&snapshot.generation) {
                    generations.push(snapshot.generation);
                }
                for shard in (0..SHARDS).map(ShardId) {
                    let owner = snapshot.lookup_bundle_owner(shard).copied();
                    let history = seen.routes.entry((index, shard)).or_default();
                    if history.last().is_none_or(|(_, last)| *last != owner) {
                        history.push((now, owner));
                    }
                }
            }
            if let Some(rows) = rows {
                for row in &rows.sightings {
                    let unheard = Duration::try_from(rows.now - row.heard_at).unwrap_or_default();
                    let longest = seen.unheard.entry(row.node_id.0).or_default();
                    *longest = unheard.max(*longest);
                }
                let old = UpgradeView::new(&rows, SHARDS).old_nodes;
                seen.fewest_old_nodes = Some(seen.fewest_old_nodes.map_or(old, |n| n.min(old)));
                seen.rows = Some(rows);
            }
        }
        look += 1;
        looks.send_replace(look);
    }
}

/// Record the prepared migrations once the controllers wait for that. In the
/// process, the task behind a new node's readiness does it.
async fn record_when_told(store: InMemoryStore, recorded: Arc<OnceLock<Instant>>) {
    let mut before = StageSeen::default();
    let mut ticks = interval(Duration::from_secs(1));
    loop {
        ticks.tick().await;
        let rows = store.upgrade_rows().await.unwrap();
        let view = UpgradeView::new(&rows, SHARDS);
        before = StageSeen {
            stage: stage(&view, &before, rows.now),
            old_nodes: view.old_nodes,
        };
        if before.stage == MoveStage::Recording {
            // Before the write, so that nothing it allows can seem too early.
            recorded.get_or_init(Instant::now);
            store.prepare_to_take().await.unwrap();
            return;
        }
    }
}

pub(super) struct Cluster {
    pub(super) store: InMemoryStore,
    /// Where the old nodes look for a controller.
    pub(super) address: Address,
    pub(super) old: Vec<OldNode>,
    pub(super) new: Vec<NewNode>,
    pub(super) journal: Journal,
    pub(super) held: watch::Sender<BTreeSet<ShardId>>,
    recorded: Arc<OnceLock<Instant>>,
    seen: Arc<Mutex<Seen>>,
    looks: watch::Receiver<u64>,
}

impl Cluster {
    /// `old` nodes of 0.9.1 hold every shard between them and look for a
    /// controller at `address`, which leads nowhere yet.
    pub(super) async fn of_previous_release(address: Address, old: u32) -> Self {
        let store = InMemoryStore::with_shard_count(SHARDS)
            .with_clock(tokio_store_clock())
            .with_lease_duration(time::Duration::seconds(30));
        store.make_previous_store().await;
        let routes = OldRoutes::default();
        let seen = Arc::<Mutex<Seen>>::default();
        let (looks, looked) = watch::channel(0);
        let mut cluster = Self {
            store: store.clone(),
            address,
            old: Vec::new(),
            new: Vec::new(),
            journal: Journal::default(),
            held: watch::Sender::default(),
            recorded: Arc::default(),
            seen: Arc::clone(&seen),
            looks: looked,
        };
        for index in 0..old {
            let shards = (0..SHARDS).filter(|shard| shard % old == index);
            let node = OldNode::start(
                format!("old-{index}"),
                0x01d0 + u128::from(index),
                &cluster.store,
                SHARDS,
                shards.map(ShardId),
                &cluster.address,
                &cluster.journal,
            )
            .await;
            lock(&routes).push(Arc::clone(&node.routes));
            cluster.old.push(node);
        }
        tokio::spawn(observe(store.with_own_lease_faults(), routes, seen, looks));
        cluster
    }

    /// Add `count` nodes of this release, which look for a controller at
    /// `address`.
    pub(super) fn add_new_nodes(&mut self, address: &Address, count: u32) {
        for _ in 0..count {
            let index = self.new.len() as u128;
            let node = Node::new(format!("new-{index}"), 0x2e00 + index, SHARDS);
            let store = self.store.clone().with_own_lease_faults();
            tokio::spawn(node.clone().renew(Arc::new(store.clone())));
            let work = Arc::new(NewWork {
                node: node.clone(),
                store,
                journal: self.journal.clone(),
                held: self.held.subscribe(),
            });
            let client = MembershipClient::new(
                MembershipConfig {
                    controller_endpoint: address.endpoint.clone(),
                    heartbeat_interval: Duration::from_secs(5),
                    reconnect_base_delay: Duration::from_secs(1),
                    reconnect_max_delay: Duration::from_secs(30),
                    node_id: node.id,
                    node_endpoint: node.endpoint.clone(),
                    zone: None,
                    version: "this release".to_owned(),
                    build_id: String::new(),
                },
                work,
                Arc::clone(&node.owner),
                Arc::new(RuntimeDrain::default()),
                Arc::new(NoBudget),
            );
            let client = match address.connection(&node.name) {
                Some(connection) => client.with_controller_connection(connection),
                None => client,
            };
            tokio::spawn(client.run(CancellationToken::new()));
            self.new.push(NewNode { node });
        }
    }

    /// Start a controller, and let the old nodes' address lead to it.
    pub(super) fn start_controller(&self) -> Arc<Controller> {
        let controller = Controller::start(&self.store, PLACEMENT_INTERVAL);
        self.address.lead_to(&controller);
        controller
    }

    /// Let the new nodes record the migrations when the controllers want it.
    pub(super) fn record_when_told(&self) {
        tokio::spawn(record_when_told(
            self.store.clone(),
            Arc::clone(&self.recorded),
        ));
    }

    /// When the migrations were recorded.
    pub(super) fn recorded_at(&self) -> Instant {
        *self.recorded.get().expect("the migrations are recorded")
    }

    /// Wait until `done`, which is asked again after each look of the observer.
    pub(super) async fn until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        // On the paused clock waiting costs nothing. In real time, fail before
        // nextest kills the test, which it does after three minutes.
        let limit = Duration::from_secs(if self.address.piped { 600 } else { 100 });
        let mut looks = self.looks.clone();
        let waited = timeout(limit, async {
            while !done(self) {
                looks.changed().await.expect("the observer goes on");
            }
        })
        .await;
        assert!(waited.is_ok(), "not within {limit:?}: {what}\n{self}");
    }

    fn view(&self) -> Option<(UpgradeRows, UpgradeView)> {
        let rows = lock(&self.seen).rows.clone()?;
        let view = UpgradeView::new(&rows, SHARDS);
        Some((rows, view))
    }

    /// How many shards nodes of this release have taken.
    pub(super) fn moved(&self) -> u32 {
        self.view().map_or(0, |(_, view)| view.moved)
    }

    /// Whether the store says that the upgrade is over.
    pub(super) fn finished(&self) -> bool {
        self.view().is_some_and(|(_, view)| view.finished)
    }

    /// When a controller last wrote that it had heard `node`, by the clock of
    /// the store.
    pub(super) fn heard_at(&self, node: &Node) -> Option<time::OffsetDateTime> {
        let (rows, _) = self.view()?;
        rows.sightings
            .iter()
            .find(|row| row.node_id == node.id)
            .map(|row| row.heard_at)
    }

    pub(super) fn longest_unheard(&self, node: &Node) -> Duration {
        lock(&self.seen)
            .unheard
            .get(&node.id.0)
            .copied()
            .unwrap_or_default()
    }

    pub(super) fn fewest_old_nodes(&self) -> u32 {
        lock(&self.seen).fewest_old_nodes.unwrap_or_default()
    }

    /// Measure [`longest_unheard`](Self::longest_unheard) and
    /// [`fewest_old_nodes`](Self::fewest_old_nodes) from here on.
    pub(super) fn measure_anew(&self) {
        let mut seen = lock(&self.seen);
        seen.unheard.clear();
        seen.fewest_old_nodes = None;
    }

    /// Each generation that the routes of old node `index` have had.
    pub(super) fn generations(&self, index: usize) -> Vec<u64> {
        lock(&self.seen)
            .generations
            .get(&index)
            .map(|seen| seen.iter().map(|generation| generation.0).collect())
            .unwrap_or_default()
    }

    /// Whether the move is over: new nodes serve every shard, and every old
    /// node routes each shard to its owner, under the lease's epoch.
    pub(super) fn settled(&self) -> bool {
        let Some((rows, view)) = self.view() else {
            return false;
        };
        view.moved == SHARDS
            && view.free.is_empty()
            && view.recovering.is_empty()
            && self.old.iter().all(|old| {
                old.node.owned().is_empty()
                    && rows.leases.iter().all(|lease| {
                        old.route(lease.bundle_id).is_some_and(|(owner, endpoint)| {
                            Some(owner.node_id.to_string()) == lease.owner_node_id
                                && owner.epoch == lease.epoch
                                && Some(endpoint.as_authority()) == lease.node_endpoint
                                && self.new.iter().any(|new| {
                                    new.node.endpoint == endpoint
                                        && new.node.call(lease.bundle_id, owner.epoch).is_ok()
                                })
                        })
                    })
            })
    }

    pub(super) fn node_at(&self, endpoint: &NodeEndpoint) -> &Node {
        self.old
            .iter()
            .map(|old| &old.node)
            .chain(self.new.iter().map(|new| &new.node))
            .find(|node| node.endpoint == *endpoint)
            .expect("the endpoint is a node's")
    }

    /// The longest time that a shard had no owner in the move.
    pub(super) fn longest_without_owner(&self) -> Duration {
        self.longest_after_release(|shard, released| {
            self.journal
                .entries()
                .into_iter()
                .find(|entry| {
                    entry.shard == shard
                        && entry.at >= released
                        && matches!(entry.event, Event::Taken(_))
                })
                .map(|entry| entry.at)
        })
    }

    /// The longest time that an old node's route went on naming the old owner
    /// after a release.
    pub(super) fn longest_route_to_old_owner(&self) -> Duration {
        let seen = lock(&self.seen);
        self.longest_after_release(|shard, released| {
            (0..self.old.len())
                .map(|index| {
                    seen.routes[&(index, shard)]
                        .iter()
                        .find(|(at, owner)| {
                            *at >= released
                                && owner.is_some_and(|owner| {
                                    self.new.iter().any(|new| new.node.id == owner.node_id)
                                })
                        })
                        .map(|(at, _)| *at)
                })
                .collect::<Option<Vec<_>>>()?
                .into_iter()
                .max()
        })
    }

    fn longest_after_release(
        &self,
        next: impl Fn(ShardId, Instant) -> Option<Instant>,
    ) -> Duration {
        self.journal
            .entries()
            .iter()
            .filter(|entry| entry.event == Event::Released)
            .map(|entry| {
                next(entry.shard, entry.at)
                    .unwrap_or_else(|| panic!("nothing followed the release {entry:?}"))
                    - entry.at
            })
            .max()
            .expect("a shard was released")
    }

    /// The longest time from a take until the route of every old node named the
    /// new owner under its epoch.
    pub(super) fn longest_from_take_to_route(&self) -> Duration {
        let seen = lock(&self.seen);
        let mut longest = Duration::ZERO;
        for new in &self.new {
            for entry in self.journal.entries() {
                let Event::Taken(epoch) = entry.event else {
                    continue;
                };
                if entry.node != new.node.id {
                    continue;
                }
                let owner = BundleOwner {
                    node_id: new.node.id,
                    epoch,
                };
                for index in 0..self.old.len() {
                    let (routed, _) = seen.routes[&(index, entry.shard)]
                        .iter()
                        .find(|(_, named)| *named == Some(owner))
                        .unwrap_or_else(|| panic!("no route ever followed the take {entry:?}"));
                    longest = longest.max(routed.saturating_duration_since(entry.at));
                }
            }
        }
        longest
    }

    /// No node may be offered a shard that another still serves.
    pub(super) fn assert_offers_follow_releases(&self) {
        let entries = self.journal.entries();
        for (index, offer) in entries.iter().enumerate() {
            let by_new = self.new.iter().any(|new| new.node.id == offer.node);
            if by_new && offer.event == Event::Offered {
                assert!(
                    entries[..index].iter().any(|before| {
                        before.shard == offer.shard && before.event == Event::Released
                    }),
                    "{offer:?} came before the old owner had given the shard up"
                );
            }
        }
    }
}

impl std::fmt::Display for Cluster {
    /// What a test that waited in vain needs to know.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut text = String::new();
        if let Some((rows, view)) = self.view() {
            writeln!(text, "at {}: {view:?}", rows.now)?;
            writeln!(text, "sightings: {:?}", rows.sightings)?;
        }
        for (index, old) in self.old.iter().enumerate() {
            writeln!(
                text,
                "{}: at work {}, holds {:?}, generations {:?}",
                old.node.name,
                old.keeps_trying(),
                old.node.owned(),
                self.generations(index),
            )?;
        }
        for new in &self.new {
            writeln!(text, "{}: holds {:?}", new.node.name, new.node.owned())?;
        }
        writeln!(text, "found nobody: {:?}", lock(&self.address.door).refused)?;
        f.write_str(&text)
    }
}
