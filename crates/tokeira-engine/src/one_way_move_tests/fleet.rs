//! Old and new nodes of one store, and what an observer sees of them.
//!
//! A new node is the server that `tokeirad` builds, with its runtime, its
//! clients of the controller and its task that records the migrations. Pipes
//! take the place of its sockets. An old node is the stand-in with 0.9.1's own
//! clients ([`placement_cluster`](super::placement_cluster)).
//!
//! The observer looks every 10 milliseconds of the paused clock. For each shard
//! it asks the nodes themselves which of them would answer a call. On demand it
//! also looks from a client's side: would the node answer that a certain routing
//! table names? A shard can have a node that serves it, and a table that leads
//! elsewhere.

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt, io,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use hyper::Uri;
use hyper_util::rt::TokioIo;
use tokeira_clock::Clock;
use tokeira_config::{TokeiraConfig, peer::PeerConfig};
use tokeira_edge::{
    EdgeContext, EdgeRoutingConfig, ResolvedNamespace, RoutingCache,
    grpc::PeerConnector,
    request_id::RequestId,
    run_routing_subscription, subscribe_routing_once,
    translate::{StartWorkflowExecutionRequest, to_internal},
};
use tokeira_kernel::{
    BasicKernel, Command, Kernel as _, LoadedRun, StartRequest, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy,
};
use tokeira_observability::ReadinessStatus;
use tokeira_runtime::MembershipShardLifecycle;
use tokeira_storage::{
    CommitResult, ControlRepository as _, InMemoryStore, LastTake, PlannedFault,
    RunRepository as _, SharedForms, SharedFormsHandle, TakeFailure, UpgradeRows, UpgradeView,
    WriteFence, tokio_store_clock,
};
use tokeira_types::{
    IncarnationId, NodeEndpoint, PlacementConfig, RoutingSnapshot, ShardId, WorkflowId,
    data_version::DATA_VERSION, execution_home_bundle,
};
use tokio::{
    io::DuplexStream,
    sync::{mpsc, watch},
    time::{Instant, interval, timeout},
};
use tokio_util::sync::CancellationToken;
use tonic::transport::{Channel, Endpoint};
use uuid::Uuid;

use super::{
    placement_cluster::{Address, Controller, Event, Journal, Node, OldNode, PLACEMENT_INTERVAL},
    previous_release_routing as previous,
};
use crate::{
    ChasmExtensions, ConstructedStack, NodeTransport, StackTransport, TokeiradHandle,
    build_in_memory_stack, observability::TokeiradReadiness, peer,
    upgrade_readiness::tests::readyz,
};

pub(super) const SHARDS: u32 = 32;
/// How often the observer looks, so how exact the measured times are.
pub(super) const LOOK: Duration = Duration::from_millis(10);
/// What the owner of a store with old nodes reads at the end.
pub(super) const OLDER_NODES_CAN_GO: &str =
    "no shard can go back to an older node; the older nodes can be removed";
const PORT: u16 = 7233;
const PIPE_BUFFER: usize = 64 * 1024;
/// Runs that each shard has from the start, so that a sweep has work.
const RUNS_ON_EACH_SHARD: u32 = 2;

pub(super) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

pub(super) fn every_shard() -> impl Iterator<Item = ShardId> {
    (0..SHARDS).map(ShardId)
}

/// Let time go by on the paused clock, which jumps ahead as soon as nobody has
/// anything to do.
pub(super) async fn elapse(time: Duration) {
    tokio::time::sleep(time).await;
}

/// The new nodes, by the address that they give to others.
#[derive(Clone, Default)]
struct Doors(Arc<Mutex<BTreeMap<String, mpsc::Sender<DuplexStream>>>>);

impl Doors {
    /// Dials a new node. Nobody answers at the address of any other.
    fn connector(&self) -> PeerConnector {
        let doors = self.clone();
        Arc::new(move |endpoint: &Endpoint| {
            let doors = doors.clone();
            endpoint.connect_with_connector_lazy(tower::service_fn(move |uri: Uri| {
                let door = uri
                    .authority()
                    .and_then(|authority| lock(&doors.0).get(authority.as_str()).cloned());
                async move {
                    let refused = || io::Error::from(io::ErrorKind::ConnectionRefused);
                    let door = door.ok_or_else(refused)?;
                    let (near, far) = tokio::io::duplex(PIPE_BUFFER);
                    door.send(far).await.map_err(|_| refused())?;
                    Ok::<_, io::Error>(TokioIo::new(near))
                }
            }))
        })
    }
}

/// A node of this release.
pub(super) struct NewNode {
    pub(super) name: String,
    pub(super) id: IncarnationId,
    /// A fault that is planned on this handle meets this node's calls and
    /// nobody else's.
    pub(super) store: InMemoryStore,
    pub(super) readiness: TokeiradReadiness,
    pub(super) started: Instant,
    /// `None` once it has stopped or is lost.
    process: Option<TokeiradHandle>,
}

impl NewNode {
    pub(super) fn runs(&self) -> bool {
        self.process.is_some()
    }

    /// Where the others and the clients reach it.
    pub(super) fn endpoint(&self) -> NodeEndpoint {
        NodeEndpoint {
            host: self.name.clone(),
            port: PORT,
        }
    }
}

/// The routes that a node has from its controller.
#[derive(Clone)]
pub(super) enum Table {
    Old(Arc<previous::RoutingCache>),
    New(Arc<RoutingCache>),
}

impl Table {
    pub(super) fn routes(&self) -> Arc<RoutingSnapshot> {
        match self {
            Self::Old(table) => table.snapshot(),
            Self::New(table) => table.snapshot(),
        }
    }

    pub(super) fn is_new(&self) -> bool {
        matches!(self, Self::New(_))
    }
}

enum Answers {
    Old(Node),
    New(Arc<dyn MembershipShardLifecycle>),
}

struct Watched {
    id: IncarnationId,
    answers: Answers,
    /// A new node's.
    readiness: Option<TokeiradReadiness>,
    /// If the observer follows it.
    table: Option<Table>,
}

/// Each node that answered, and since when.
type History = Vec<(Instant, Option<IncarnationId>)>;

fn note(history: &mut History, now: Instant, node: Option<IncarnationId>) {
    if history.last().is_none_or(|(_, last)| *last != node) {
        history.push((now, node));
    }
}

/// Every time since `from` in which nobody answered, by the `history` of
/// `shard` until `looked`.
fn silences_in(
    shard: ShardId,
    history: &[(Instant, Option<IncarnationId>)],
    from: Instant,
    looked: Instant,
) -> impl Iterator<Item = Silence> {
    history
        .iter()
        .enumerate()
        .filter_map(move |(index, (at, node))| {
            let until = history.get(index + 1).map_or(looked, |(until, _)| *until);
            (node.is_none() && until > from).then_some(Silence {
                shard,
                from: *at,
                until,
            })
        })
}

/// The longest and the median of these.
fn longest_and_median(times: impl IntoIterator<Item = Duration>) -> (Duration, Duration) {
    let mut times = times.into_iter().collect::<Vec<_>>();
    times.sort();
    let at = |index: usize| times.get(index).copied().unwrap_or_default();
    (at(times.len().saturating_sub(1)), at(times.len() / 2))
}

/// A time in which nobody answered for a shard.
#[derive(Clone, Copy, Debug)]
pub(super) struct Silence {
    pub(super) shard: ShardId,
    pub(super) from: Instant,
    /// The last look, if nobody answers yet.
    pub(super) until: Instant,
}

impl Silence {
    pub(super) fn length(&self) -> Duration {
        self.until - self.from
    }
}

/// A node's recovery of a shard that it has the lease of. One that takes less
/// than a look isn't seen.
#[derive(Clone, Copy, Debug)]
pub(super) struct Sweep {
    pub(super) node: IncarnationId,
    pub(super) shard: ShardId,
    pub(super) from: Instant,
    /// The look that no longer found it. The last one, while it goes on.
    pub(super) until: Instant,
    goes_on: bool,
}

/// A node's answer on `/readyz` for the upgrade, and since when it gives it.
pub(super) type Answer = (Instant, ReadinessStatus, Option<String>);

/// What the observer has seen, from the first look on.
#[derive(Default)]
struct Seen {
    rows: Option<UpgradeRows>,
    looked: Option<Instant>,
    served: BTreeMap<ShardId, History>,
    /// By the node whose table it is and by shard, the nodes that the table
    /// named and that answered.
    followed: BTreeMap<(Uuid, ShardId), History>,
    sweeps: Vec<Sweep>,
    recorded: Option<Instant>,
    /// When each number of moved shards was first seen.
    moved: Vec<(Instant, u32)>,
    /// The most shards that a node was offered and hadn't answered for.
    most_offers: usize,
    /// The same while the node's last take was a failed one.
    most_offers_after_failure: BTreeMap<Uuid, usize>,
    /// Each failure that the store has held, in the order of its look.
    failures: Vec<(Instant, TakeFailure)>,
    answers: BTreeMap<Uuid, Vec<Answer>>,
}

impl Seen {
    /// # Panics
    ///
    /// If two nodes would answer for one shard. The observer ends with that, and
    /// so does the test that waits for its next look.
    fn look(&mut self, now: Instant, rows: UpgradeRows, nodes: &[Watched]) {
        let mut serving = BTreeMap::new();
        let mut sweeping = BTreeSet::new();
        for node in nodes {
            let serves = match &node.answers {
                Answers::Old(old) => old.owned(),
                Answers::New(new) => {
                    let has = new.heartbeat_inputs(0, 0.0);
                    let serves = has.serving_bundles.iter().copied().collect::<BTreeSet<_>>();
                    let sweeps = has.owned_bundles.iter().filter(|s| !serves.contains(s));
                    sweeping.extend(sweeps.map(|shard| (node.id.0, *shard)));
                    serves
                }
            };
            for shard in serves {
                if let Some(other) = serving.insert(shard, node.id) {
                    panic!("two nodes serve {shard:?}: {other} and {}", node.id);
                }
            }
        }
        for shard in every_shard() {
            let node = serving.get(&shard).copied();
            note(self.served.entry(shard).or_default(), now, node);
        }
        for node in nodes {
            let Some(table) = &node.table else {
                continue;
            };
            let routes = table.routes();
            for shard in every_shard() {
                let named = routes.lookup_bundle_owner(shard).map(|owner| owner.node_id);
                let answers = named.filter(|named| serving.get(&shard) == Some(named));
                let followed = self.followed.entry((node.id.0, shard)).or_default();
                note(followed, now, answers);
            }
        }
        for sweep in self.sweeps.iter_mut().filter(|sweep| sweep.goes_on) {
            sweep.until = now;
            sweep.goes_on = sweeping.remove(&(sweep.node.0, sweep.shard));
        }
        self.sweeps
            .extend(sweeping.into_iter().map(|(node, shard)| Sweep {
                node: IncarnationId(node),
                shard,
                from: now,
                until: now,
                goes_on: true,
            }));
        self.looked = Some(now);

        if rows.recorded {
            self.recorded.get_or_insert(now);
        }
        let moved = UpgradeView::new(&rows, SHARDS).moved;
        if self.moved.last().is_none_or(|(_, last)| *last != moved) {
            self.moved.push((now, moved));
        }
        for row in &rows.sightings {
            let offers = row.offers.len();
            self.most_offers = self.most_offers.max(offers);
            if row.last_take == LastTake::Failed {
                let most = self.most_offers_after_failure.entry(row.node_id.0);
                let most = most.or_default();
                *most = offers.max(*most);
            }
        }
        for failure in &rows.failures {
            if !self.failures.iter().any(|(_, seen)| seen == failure) {
                self.failures.push((now, failure.clone()));
            }
        }
        self.rows = Some(rows);
    }

    fn answered(
        &mut self,
        now: Instant,
        node: IncarnationId,
        answer: (ReadinessStatus, Option<String>),
    ) {
        let answers = self.answers.entry(node.0).or_default();
        let (status, reason) = answer;
        if answers
            .last()
            .is_none_or(|(_, last, why)| (last, why) != (&status, &reason))
        {
            answers.push((now, status, reason));
        }
    }
}

async fn observe(
    store: InMemoryStore,
    nodes: Arc<Mutex<Vec<Watched>>>,
    seen: Arc<Mutex<Seen>>,
    looks: watch::Sender<u64>,
) {
    let mut ticks = interval(LOOK);
    // A deliberate jump over idle time has only one new snapshot to see.
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        ticks.tick().await;
        let rows = store
            .upgrade_rows()
            .await
            .expect("no fault is planned here");
        let now = Instant::now();
        let readiness = {
            let nodes = lock(&nodes);
            lock(&seen).look(now, rows, &nodes);
            nodes
                .iter()
                .filter_map(|node| Some((node.id, node.readiness.clone()?)))
                .collect::<Vec<_>>()
        };
        for (node, readiness) in readiness {
            let checks = readiness.registry.check_all().await;
            let upgrade = checks
                .into_iter()
                .find(|check| check.name == "upgrade")
                .expect("the check is always there");
            lock(&seen).answered(now, node, (upgrade.status, upgrade.message));
        }
        looks.send_modify(|look| *look += 1);
    }
}

pub(super) struct Fleet {
    /// A handle on which no test plans a fault: it is the observer's too.
    pub(super) store: InMemoryStore,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) old: Vec<OldNode>,
    pub(super) new: Vec<NewNode>,
    pub(super) journal: Journal,
    doors: Doors,
    /// The peers' credential, and the directory that goes with it.
    peer: PeerConfig,
    _directory: tempfile::TempDir,
    nodes: Arc<Mutex<Vec<Watched>>>,
    seen: Arc<Mutex<Seen>>,
    looks: watch::Receiver<u64>,
}

impl Fleet {
    /// A store as 0.9.1 leaves it once this release has prepared it, with
    /// workflows on every shard, and no node yet.
    pub(super) async fn of_previous_release() -> Self {
        Self::on_a_store(true).await
    }

    /// The same workflows on a store that this release made.
    pub(super) async fn of_this_release() -> Self {
        Self::on_a_store(false).await
    }

    async fn on_a_store(of_previous_release: bool) -> Self {
        let clock = tokio_store_clock();
        let store = InMemoryStore::with_shard_count(SHARDS)
            .with_clock(Arc::clone(&clock))
            .with_lease_duration(time::Duration::seconds(30));
        let directory = tempfile::tempdir().expect("a directory");
        let credential = directory
            .path()
            .canonicalize()
            .expect("its real path")
            .join("peer.json");
        peer::generate(&credential).expect("a peer credential");
        let (looks, looked) = watch::channel(0);
        let nodes = Arc::<Mutex<Vec<Watched>>>::default();
        let seen = Arc::<Mutex<Seen>>::default();
        let fleet = Self {
            store,
            clock,
            old: Vec::new(),
            new: Vec::new(),
            journal: Journal::default(),
            doors: Doors::default(),
            peer: PeerConfig {
                path: credential.display().to_string(),
            },
            _directory: directory,
            nodes: Arc::clone(&nodes),
            seen: Arc::clone(&seen),
            looks: looked,
        };
        for shard in every_shard() {
            fleet.add_runs(shard, RUNS_ON_EACH_SHARD).await;
        }
        // Before the observer's first look. It keeps the time at which it first
        // found the migrations recorded, and a store of this release has them
        // from the beginning.
        if of_previous_release {
            fleet.store.make_previous_store().await;
        }
        tokio::spawn(observe(fleet.store.clone(), nodes, seen, looks));
        fleet
    }

    /// Start `count` more workflows whose home is `shard`. Each waits for a
    /// worker, so a sweep of the shard reads it.
    pub(super) async fn add_runs(&self, shard: ShardId, count: u32) {
        for (n, id) in workflow_ids(&format!("held-{}-{count}", shard.0), shard)
            .take(count as usize)
            .enumerate()
        {
            let start = start_request(self.clock.now(), id, &format!("held-{n}"));
            commit_start(&self.store, start, WriteFence::Unfenced)
                .await
                .expect("the workflow id is new");
        }
    }

    /// Every workflow that has ever been started.
    pub(super) async fn started_runs(&self) -> usize {
        let namespace = ResolvedNamespace::default().namespace_id;
        let runs = self.store.list_runs_for_namespace(namespace).await;
        runs.expect("the store answers").len()
    }

    /// Plan `count` faults of which each hits whichever new node makes the call
    /// first.
    pub(super) fn plan_for_whichever(
        &self,
        count: usize,
        plan: impl Fn() -> PlannedFault,
    ) -> Vec<PlannedFault> {
        let faults = (0..count).map(|_| plan()).collect::<Vec<_>>();
        for (fault, node) in faults
            .iter()
            .flat_map(|f| self.new.iter().map(move |n| (f, n)))
        {
            node.store.plan_lease_fault(fault.clone());
        }
        faults
    }

    /// Start a controller, and let `address` lead to it.
    pub(super) fn start_controller(&self, address: &Address) -> Arc<Controller> {
        let controller = Controller::of_shards(&self.store, SHARDS, PLACEMENT_INTERVAL);
        address.lead_to(&controller);
        controller
    }

    /// Add `count` nodes of 0.9.1 that hold every shard between them.
    pub(super) async fn add_old_nodes(&mut self, address: &Address, count: u32) {
        for index in 0..count {
            let holds = every_shard().filter(|shard| shard.0 % count == index);
            self.add_old_node(address, holds).await;
        }
    }

    pub(super) async fn add_old_node(
        &mut self,
        address: &Address,
        holds: impl IntoIterator<Item = ShardId>,
    ) {
        let index = self.old.len();
        let old = OldNode::start(
            format!("old-{index}"),
            0x01d0 + index as u128,
            &self.store,
            SHARDS,
            holds,
            address,
            &self.journal,
        )
        .await;
        lock(&self.nodes).push(Watched {
            id: old.node.id,
            answers: Answers::Old(old.node.clone()),
            readiness: None,
            table: None,
        });
        self.old.push(old);
    }

    /// End an old node as a kill of its process does.
    pub(super) fn end_old_node(&self, index: usize) {
        let old = &self.old[index];
        old.end();
        self.unwatch(old.node.id);
    }

    pub(super) async fn add_new_nodes(&mut self, address: &Address, count: usize) {
        for _ in 0..count {
            self.add_new_node(address).await;
        }
    }

    /// Start a node of this release that looks for a controller at `address`.
    pub(super) async fn add_new_node(&mut self, address: &Address) {
        let index = self.new.len();
        let name = format!("new-{index}");
        let id = IncarnationId(Uuid::from_u128(0x2e00 + index as u128));
        // A start on DSQL reads this before it builds the node. One on a store
        // in memory takes what the store's handle says.
        let rows = self
            .store
            .upgrade_rows()
            .await
            .expect("no fault is planned here");
        let forms = if rows.finished {
            SharedForms::Current
        } else {
            SharedForms::Previous
        };
        let store = self
            .store
            .clone()
            .with_own_lease_faults()
            .with_shared_forms(SharedFormsHandle::new(forms));
        let (door, incoming) = mpsc::channel(64);
        lock(&self.doors.0).insert(format!("{name}:{PORT}"), door);

        let mut config = TokeiraConfig::default();
        let placement = &mut config.infrastructure.placement;
        placement.controller_endpoint = Some(address.endpoint.clone());
        placement.node_host = name.clone();
        placement.node_port = Some(PORT);
        placement.shard_count = SHARDS;
        placement.bundle_count = SHARDS;
        placement.partition_count = SHARDS;
        config.infrastructure.peer = Some(self.peer.clone());
        let credential = peer::bootstrap(Some(&self.peer)).expect("a peer credential");
        let transport = NodeTransport {
            incoming,
            peers: self.doors.connector(),
            controller: Some(address.connection_with_pings(&name)),
        };
        let stack = Box::pin(build_in_memory_stack(
            StackTransport::Provided {
                transport,
                node_id: id,
            },
            Arc::new(config),
            store.clone(),
            false,
            ChasmExtensions::default(),
            Some(credential),
            Arc::clone(&self.clock),
        ))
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
            upgrade,
        )) = stack
        else {
            panic!("a node that others can call");
        };
        let readiness = TokeiradReadiness::new();
        readiness.mark_started(upgrade, background_cancel.clone());
        lock(&self.nodes).push(Watched {
            id,
            answers: Answers::New(membership_stop.lifecycle().expect("it has a controller")),
            readiness: Some(readiness.clone()),
            table: None,
        });
        self.new.push(NewNode {
            name,
            id,
            store,
            readiness,
            started: Instant::now(),
            process: Some(TokeiradHandle {
                bound_addr,
                server: Some((server_stop, server_task)),
                background_cancel,
                membership_stop,
                log_broadcast,
                snapshot_policy: None,
            }),
        });
    }

    fn unwatch(&self, id: IncarnationId) {
        lock(&self.nodes).retain(|node| node.id != id);
        // Nobody can go by its table any more.
        lock(&self.seen).followed.retain(|(of, _), _| *of != id.0);
    }

    /// From now on, look also from the side of clients, each of which goes by
    /// the table of one node. The new nodes look for a controller at `address`.
    ///
    /// The edge of a new node keeps its table to itself. So each gets another
    /// one here, from the same client of this release and over a connection of
    /// its own, as the node has one when it dials by itself.
    pub(super) async fn follow_routes(&self, address: &Address) {
        for node in self.new.iter().filter(|node| node.runs()) {
            let table = Arc::new(RoutingCache::new(PlacementConfig {
                shard_count: SHARDS,
                bundle_count: SHARDS,
                partition_count: SHARDS,
                hash_version: 1,
            }));
            let connection = address.connection_with_pings(&format!("{} routing", node.name));
            subscribe_routing_once(
                Arc::clone(&table),
                address.endpoint.clone(),
                Some(connection.clone()),
            )
            .await
            .expect("a controller gives the first table");
            let config = EdgeRoutingConfig {
                controller_endpoint: address.endpoint.clone(),
                max_retries: 2,
            };
            tokio::spawn(run_routing_subscription(
                Arc::clone(&table),
                config,
                Some(connection),
                CancellationToken::new(),
            ));
            self.follow(node.id, Table::New(table));
        }
        for old in &self.old {
            self.follow(old.node.id, Table::Old(Arc::clone(&old.routes)));
        }
        self.look().await;
    }

    /// An old node that has ended is not watched, and has no table to follow.
    fn follow(&self, id: IncarnationId, table: Table) {
        if let Some(node) = lock(&self.nodes).iter_mut().find(|node| node.id == id) {
            node.table = Some(table);
        }
    }

    /// The tables that the observer follows, of old nodes and of new ones.
    pub(super) fn tables(&self) -> (Vec<Table>, Vec<Table>) {
        let nodes = lock(&self.nodes);
        let tables = nodes.iter().filter_map(|node| node.table.clone());
        tables.partition(|table| !table.is_new())
    }

    /// End a new node as a kill of its process does: its connections break, and
    /// its leases are left to lapse.
    pub(super) fn lose(&mut self, index: usize) {
        let node = &mut self.new[index];
        node.store.stall_lease_renewals();
        lock(&self.doors.0).remove(&format!("{}:{PORT}", node.name));
        drop(node.process.take().expect("it runs"));
        let id = node.id;
        self.unwatch(id);
    }

    /// Stop a new node as `tokeirad` stops on a signal.
    pub(super) async fn stop(&mut self, index: usize) {
        let node = &mut self.new[index];
        let process = node.process.take().expect("it runs");
        process.shutdown().await.expect("it stops");
        lock(&self.doors.0).remove(&format!("{}:{PORT}", node.name));
        let id = node.id;
        self.unwatch(id);
    }

    /// A peer service of a stand-in, reached through the new nodes' own dialer.
    pub(super) fn listen(&self, endpoint: &NodeEndpoint) -> mpsc::Receiver<DuplexStream> {
        let (door, incoming) = mpsc::channel(64);
        lock(&self.doors.0).insert(endpoint.as_authority(), door);
        incoming
    }

    /// A client's connection to a new node.
    pub(super) fn channel(&self, node: &NodeEndpoint) -> Channel {
        let endpoint = Endpoint::from_shared(format!("http://{}", node.as_authority()))
            .expect("the address of a node");
        self.doors.connector()(&endpoint)
    }

    /// Wait until `done`, which is asked again after each look of the observer,
    /// for ten minutes of the paused clock.
    pub(super) async fn until(&self, what: &str, done: impl Fn(&Self) -> bool) {
        let limit = Duration::from_secs(600);
        let mut looks = self.looks.clone();
        self.look().await;
        let waited = timeout(limit, async {
            while !done(self) {
                looks.changed().await.expect("the observer goes on");
            }
        })
        .await;
        assert!(waited.is_ok(), "not within {limit:?}: {what}\n{self}");
    }

    /// Wait until the observer has looked at all that has happened so far.
    pub(super) async fn look(&self) {
        let mut looks = self.looks.clone();
        looks.mark_unchanged();
        looks.changed().await.expect("the observer goes on");
    }

    /// Wait until controllers know `count` nodes, whichever their release.
    pub(super) async fn until_heard(&self, count: usize) {
        self.until("every node is heard", |fleet| {
            fleet.rows().sightings.len() >= count
        })
        .await;
    }

    /// Wait for the end that every move has, and check it.
    pub(super) async fn until_moved(&self) {
        self.until("every new node says that the old ones can go", |fleet| {
            fleet.new.iter().filter(|node| node.runs()).all(|node| {
                fleet.last_answer(node).is_some_and(|(_, status, reason)| {
                    status == ReadinessStatus::Ready
                        && reason.as_deref() == Some(OLDER_NODES_CAN_GO)
                })
            })
        })
        .await;
        self.assert_new_nodes_have_every_shard();
    }

    pub(super) fn assert_new_nodes_have_every_shard(&self) {
        let rows = self.rows();
        for shard in every_shard() {
            let node = self.served_by(shard);
            assert!(
                self.new
                    .iter()
                    .any(|new| new.runs() && Some(new.id) == node),
                "{shard:?} is served by {node:?}\n{self}"
            );
            let lease = rows.leases.iter().find(|lease| lease.bundle_id == shard);
            assert!(
                lease.is_some_and(|lease| lease.data_version >= DATA_VERSION),
                "{lease:?}"
            );
        }
        for old in &self.old {
            assert!(old.node.owned().is_empty(), "{} has shards", old.node.name);
        }
    }

    pub(super) fn rows(&self) -> UpgradeRows {
        lock(&self.seen)
            .rows
            .clone()
            .expect("the observer has looked")
    }

    /// How many shards nodes of this release have taken.
    pub(super) fn moved(&self) -> u32 {
        lock(&self.seen).moved.last().map_or(0, |(_, moved)| *moved)
    }

    /// When the first shard had moved.
    pub(super) fn first_mark(&self) -> Option<Instant> {
        let seen = lock(&self.seen);
        seen.moved
            .iter()
            .find(|(_, moved)| *moved > 0)
            .map(|(at, _)| *at)
    }

    /// When the migrations were found recorded.
    pub(super) fn recorded(&self) -> Option<Instant> {
        lock(&self.seen).recorded
    }

    /// Who answers for `shard`.
    pub(super) fn served_by(&self, shard: ShardId) -> Option<IncarnationId> {
        lock(&self.seen).served.get(&shard)?.last()?.1
    }

    pub(super) fn silent(&self) -> BTreeSet<ShardId> {
        every_shard()
            .filter(|shard| self.served_by(*shard).is_none())
            .collect()
    }

    /// Every time since `from` in which nobody answered for a shard, in the
    /// order of the shards.
    pub(super) fn silences(&self, from: Instant) -> Vec<Silence> {
        let seen = lock(&self.seen);
        let looked = seen.looked.expect("the observer has looked");
        let silences = seen.served.iter();
        silences
            .flat_map(|(shard, served)| silences_in(*shard, served, from, looked))
            .collect()
    }

    pub(super) fn sweeps(&self) -> Vec<Sweep> {
        lock(&self.seen).sweeps.clone()
    }

    /// Every silence since `from` began with the release of the shard and ended
    /// at most half a second after the shard's own sweeps.
    ///
    /// That is 250 milliseconds until the next pass, and the rest for the take.
    /// Whatever else a shard waited for would show here: the recording of the
    /// migrations, or another shard's sweep.
    pub(super) fn assert_each_silence_is_its_own(&self, from: Instant) {
        let sweeps = self.sweeps();
        let released = self.journal.entries();
        for silence in self.silences(from) {
            let last_release = released
                .iter()
                .filter(|entry| entry.shard == silence.shard && entry.event == Event::Released)
                .map(|entry| entry.at)
                .rfind(|at| *at <= silence.from);
            assert!(
                last_release.is_some_and(|at| silence.from - at <= LOOK),
                "{silence:?} began at {last_release:?}, the last release"
            );
            let swept = sweeps
                .iter()
                .filter(|sweep| sweep.shard == silence.shard)
                .filter(|sweep| sweep.from >= silence.from && sweep.until <= silence.until)
                .map(|sweep| sweep.until - sweep.from)
                .sum::<Duration>();
            assert!(
                silence.length() <= swept + Duration::from_millis(500) + LOOK,
                "{silence:?} took {:?}, of which its own sweeps took {swept:?}",
                silence.length()
            );
        }
    }

    /// The longest and the median silence since `from`, of the longest that
    /// each shard had. A shard whose move no look saw counts as answered
    /// throughout.
    pub(super) fn measure(&self, from: Instant) -> (Duration, Duration) {
        self.measure_of(&every_shard().collect(), from)
    }

    /// The same for these shards alone.
    pub(super) fn measure_of(
        &self,
        shards: &BTreeSet<ShardId>,
        from: Instant,
    ) -> (Duration, Duration) {
        let silences = self.silences(from);
        longest_and_median(shards.iter().map(|shard| {
            let of_this = silences.iter().filter(|silence| silence.shard == *shard);
            of_this.map(Silence::length).max().unwrap_or_default()
        }))
    }

    /// The longest and the median time since `from` in which a client got no
    /// answer for a shard that went by the table of an old node, or of a new
    /// one. Of each table and shard, the longest counts.
    pub(super) fn measure_by_tables(&self, of_new: bool, from: Instant) -> (Duration, Duration) {
        let nodes = self.nodes_with_tables(of_new);
        let seen = lock(&self.seen);
        let looked = seen.looked.expect("the observer has looked");
        let followed = seen
            .followed
            .iter()
            .filter(|((of, _), _)| nodes.contains(of));
        longest_and_median(followed.map(|((_, shard), history)| {
            let silences = silences_in(*shard, history, from, looked);
            silences
                .map(|silence| silence.length())
                .max()
                .unwrap_or_default()
        }))
    }

    fn nodes_with_tables(&self, of_new: bool) -> BTreeSet<Uuid> {
        let nodes = lock(&self.nodes);
        let follows = |node: &&Watched| node.table.as_ref().is_some_and(|t| t.is_new() == of_new);
        nodes.iter().filter(follows).map(|node| node.id.0).collect()
    }

    /// The shards for which at least one table of an old node, or of a new one,
    /// leads to nobody who answers.
    pub(super) fn out_of_reach(&self, of_new: bool) -> BTreeSet<ShardId> {
        let nodes = self.nodes_with_tables(of_new);
        let seen = lock(&self.seen);
        let followed = seen
            .followed
            .iter()
            .filter(|((of, _), _)| nodes.contains(of));
        followed
            .filter(|(_, history)| history.last().is_some_and(|(_, node)| node.is_none()))
            .map(|((_, shard), _)| *shard)
            .collect()
    }

    /// The shards whose leases `node` has.
    pub(super) fn leased_by(&self, node: IncarnationId) -> BTreeSet<ShardId> {
        let owner = Some(node.to_string());
        let leases = self.rows().leases;
        let own = leases.iter().filter(|lease| lease.owner_node_id == owner);
        own.map(|lease| lease.bundle_id).collect()
    }

    /// The shards that `node` was offered and hasn't answered for.
    pub(super) fn offered_to(&self, node: IncarnationId) -> BTreeSet<ShardId> {
        let sightings = self.rows().sightings;
        let own = sightings.into_iter().find(|row| row.node_id == node);
        own.map(|row| row.offers.into_iter().collect())
            .unwrap_or_default()
    }

    /// From the first request for a shard until every shard had moved.
    pub(super) fn whole_move(&self) -> Option<Duration> {
        let first = *self.asked().first()?;
        let seen = lock(&self.seen);
        let (last, _) = seen.moved.iter().find(|(_, moved)| *moved == SHARDS)?;
        Some(*last - first)
    }

    /// How many shards were silent at once, at most, since `from`.
    pub(super) fn most_silent_at_once(&self, from: Instant) -> usize {
        let silences = self.silences(from);
        let silent_at = |at: Instant| {
            let silent = silences.iter().filter(|s| s.from <= at && at < s.until);
            silent.count()
        };
        silences
            .iter()
            .map(|s| silent_at(s.from))
            .max()
            .unwrap_or(0)
    }

    /// Print how long the move took and what [`measure`](Self::measure) and
    /// [`measure_by_tables`](Self::measure_by_tables) find.
    pub(super) fn report(&self, scenario: &str, from: Instant) {
        let (longest, median) = self.measure(from);
        fact(&format!(
            "silence, {scenario}: longest {longest:?}, median {median:?}"
        ));
        if let Some(whole) = self.whole_move() {
            fact(&format!("the whole move, {scenario}: {whole:?}"));
        }
        for (of_new, whose) in [(false, "an old"), (true, "a new")] {
            if self.nodes_with_tables(of_new).is_empty() {
                continue;
            }
            let (longest, median) = self.measure_by_tables(of_new, from);
            fact(&format!(
                "by the table of {whose} node, {scenario}: longest {longest:?}, median {median:?}"
            ));
        }
    }

    /// When an old node was asked to give a shard up.
    pub(super) fn asked(&self) -> Vec<Instant> {
        self.journal.times(|entry| entry.event == Event::Asked)
    }

    pub(super) fn most_offers(&self) -> usize {
        lock(&self.seen).most_offers
    }

    pub(super) fn most_offers_after_failure(&self, node: IncarnationId) -> usize {
        lock(&self.seen)
            .most_offers_after_failure
            .get(&node.0)
            .copied()
            .unwrap_or_default()
    }

    /// Each failed take that the store has named, in the order in which the
    /// observer saw them.
    pub(super) fn failures(&self) -> Vec<(Instant, TakeFailure)> {
        lock(&self.seen).failures.clone()
    }

    /// What `node` has said on `/readyz` of the upgrade, each answer once.
    pub(super) fn answers(&self, node: &NewNode) -> Vec<Answer> {
        lock(&self.seen)
            .answers
            .get(&node.id.0)
            .cloned()
            .unwrap_or_default()
    }

    pub(super) fn last_answer(&self, node: &NewNode) -> Option<Answer> {
        lock(&self.seen).answers.get(&node.id.0)?.last().cloned()
    }

    /// When `node` first said that it was ready, if it never took that back.
    pub(super) fn ready_since(&self, node: &NewNode) -> Option<Instant> {
        let answers = self.answers(node);
        let ready = |answer: &Answer| answer.1 == ReadinessStatus::Ready;
        let first = answers.iter().position(ready)?;
        answers[first..]
            .iter()
            .all(ready)
            .then_some(answers[first].0)
    }

    /// The status and the words of `node`'s `/readyz`, from its HTTP handler.
    pub(super) async fn readyz(&self, node: &NewNode) -> (u16, String) {
        let (status, words) = readyz(&node.readiness).await;
        (
            status.as_u16(),
            words.as_str().unwrap_or_default().to_owned(),
        )
    }
}

/// Print a number that these tests are run for. Nextest shows it on demand.
#[allow(clippy::print_stdout)]
pub(super) fn fact(what: &str) {
    println!("fact: {what}");
}

/// The ids of workflows that begin with `prefix` and whose home is `shard`.
pub(super) fn workflow_ids(prefix: &str, shard: ShardId) -> impl Iterator<Item = String> + use<> {
    let namespace = ResolvedNamespace::default().namespace_id;
    let prefix = prefix.to_owned();
    (0_u32..)
        .map(move |n| format!("{prefix}-{n}"))
        .filter(move |id| {
            execution_home_bundle(namespace.0.as_bytes(), id.as_bytes(), SHARDS) == shard
        })
}

pub(super) fn start_request(
    now: time::OffsetDateTime,
    workflow_id: String,
    request_id: &str,
) -> StartRequest {
    let context = EdgeContext {
        request_id: RequestId::new("a test"),
        claims: None,
        auth_principal: None,
        namespace: Some(ResolvedNamespace::default()),
        received_at: now,
        is_long_poll: false,
    };
    let request = StartWorkflowExecutionRequest {
        namespace: "default".to_owned(),
        workflow_id,
        workflow_type: "workflow".to_owned(),
        task_queue: "queue".to_owned(),
        input: tokeira_types::Payloads::default(),
        request_id: Some(request_id.to_owned()),
        memo: tokeira_types::Memo::default(),
        search_attributes: tokeira_types::SearchAttributes::default(),
        search_attribute_admission: None,
        identity: None,
        request_eager_execution: false,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        completion_callback_limit: usize::MAX,
        user_metadata: None,
        links: Vec::new(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: None,
        retry_policy: None,
        conflict_policy: WorkflowIdConflictPolicy::Fail,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        header: None,
        versioning_override: None,
        on_conflict_options: None,
        priority: None,
        cron_schedule: None,
        continued_failure: None,
        last_completion_result: None,
        own_refusal: None,
        run_key: None,
        run_id: None,
        now: None,
    };
    to_internal::start_request(request, &context, now).expect("a start that is allowed")
}

/// Commit a start to the store under `fence`.
pub(super) async fn commit_start(
    store: &InMemoryStore,
    start: StartRequest,
    fence: WriteFence,
) -> anyhow::Result<()> {
    let run = start.run_key;
    let WorkflowId(id) = start.workflow_id.clone();
    let transition = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .map_err(|error| anyhow::anyhow!("{error:?}"))?;
    match store.commit_transition(run, transition, fence).await? {
        CommitResult::Applied { .. } => Ok(()),
        other => Err(anyhow::anyhow!("{id} was not started: {other:?}")),
    }
}

impl fmt::Display for Fleet {
    /// What a test that waited in vain needs to know.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let seen = lock(&self.seen);
        if let Some(rows) = &seen.rows {
            writeln!(f, "at {}: {:?}", rows.now, UpgradeView::new(rows, SHARDS))?;
            writeln!(f, "sightings: {:?}", rows.sightings)?;
        }
        for old in &self.old {
            writeln!(f, "{}: holds {:?}", old.node.name, old.node.owned())?;
        }
        for new in &self.new {
            let answer = seen
                .answers
                .get(&new.id.0)
                .and_then(|answers| answers.last());
            writeln!(
                f,
                "{} ({}): runs {}, says {answer:?}",
                new.name,
                new.id,
                new.runs()
            )?;
        }
        Ok(())
    }
}
