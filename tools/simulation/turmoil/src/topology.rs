//! Who runs in a scenario, and the loop that drives them.
//!
//! Three topologies:
//!
//! - [`single_node`]: one engine node, `node`, with no controller. It owns
//!   its single bundle itself.
//! - [`Cluster`]: a placement controller and two or three engine nodes,
//!   composed from `tokeira-controller`'s public parts as
//!   `apps/tokeira-controller` composes them. Every connection between them
//!   crosses turmoil's network. [`cluster`] is the one most scenarios use,
//!   with the nodes `node-a` and `node-b`.
//! - [`upgrade()`]: the nodes of one release, those of the next and two
//!   controllers, on a store that the release before left. It brings its own
//!   worker and observer; see [`mod@upgrade`].
//!
//! Every node of this release is a listener-backed node started through
//! [`TokeiradHandle::start_in_memory_with_transport`]: its gRPC listener, its
//! calls to the other nodes and its calls to the controller are turmoil TCP,
//! and it reads the time from [`SimClock`]. Each topology's store is created
//! outside the hosts, standing in for the DSQL database, so it outlives a
//! crashed or bounced node. The store is shared memory, not network, so a
//! partition cuts traffic between hosts but never a node's store.
//!
//! A topology returns a [`Run`]. A scenario adds a worker and any observers
//! to it, then [`Run::drive`]s it with a fault schedule.
//!
//! # How the cluster forms
//!
//! The controller offers what nobody owns as soon as it hears that a node has
//! room, as many bundles as the node has places, and among nodes of one release
//! it never moves an owned bundle (`compute_desired_placement` in
//! `tokeira-controller`). Of two nodes started together, the one that is heard
//! first gets everything, and the other nothing. So with
//! [`Formation::Handover`] a previous generation, one more host, holds every
//! bundle's lease until all nodes have registered, then hands them back, and
//! the controller's next placement splits them. [`Formation::Together`] leaves
//! that out, for scenarios about the start itself.
//!
//! # Leases and node ids
//!
//! The cluster's store grants leases for a duration, as DSQL does, and judges
//! their expiry on [`SimClock`]. Each node has its own handle on the store, and
//! so has the controller, so a fault can hit one host's store calls and nobody
//! else's.
//!
//! Each node's incarnation id is drawn from the seed and the host's name. The
//! controller orders nodes by id, so this fixes which bundles each node owns
//! for a seed, and with it the queue and workflow a cluster workload picks.

pub mod upgrade;

use std::{
    error::Error,
    future::Future,
    hash::{DefaultHasher, Hash as _, Hasher as _},
    io::Write as _,
    net::{IpAddr, Ipv4Addr},
    os::unix::fs::PermissionsExt as _,
    path::{Path, PathBuf},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};

use anyhow::{Context as _, bail};
use connectrpc::client::SharedHttp2Connection;
use hyper::server::conn::http2;
use hyper_util::{
    rt::{TokioExecutor, TokioIo},
    service::TowerToHyperService,
};
use time::OffsetDateTime;
use tokeira_auth::peer::PeerMaterial;
use tokeira_config::peer::{PeerConfig, create_protected_file};
use tokeira_controller::{ConnectPlacementController, ControllerConfig, PlacementControllerState};
use tokeira_edge::PeerConnector;
use tokeira_engine::{NodeTransport, TokeiraConfig, TokeiradHandle};
use tokeira_proto::connect::tokeira::internal::controller::v1::PlacementControllerExt as _;
use tokeira_storage::{
    ControlRepository, InMemoryStore, LeaseOutcome, LeaseRepository, test_hooks::HintGate,
};
use tokeira_types::{IncarnationId, PlacementConfig, ShardEpoch, ShardId};
use tokio::{
    io::DuplexStream,
    sync::{Notify, Semaphore, mpsc},
    task::JoinSet,
    time::{Instant, sleep_until},
};
use tokio_util::sync::CancellationToken;
use tonic::transport::Endpoint;
use tower::util::MapRequest;
use turmoil::{Sim, net::TcpListener};
use uuid::Uuid;

pub use self::upgrade::upgrade;
use crate::{
    PORT, SimClock, StoreFault, Trace, WORKER, epoch,
    faults::{Fault, Hosts, Schedule},
    looks::Look,
    observe, record, turmoil_channel, turmoil_connection, turmoil_connector,
};

/// Simulated host name of the single node in [`single_node`].
pub const NODE: &str = "node";
/// Simulated host name of the placement controller in a [`Cluster`].
pub const CONTROLLER: &str = "controller";
/// Simulated host names of the two engine nodes in [`cluster`].
pub const NODES: [&str; 2] = ["node-a", "node-b"];
/// Simulated host names of the engine nodes in a [`Cluster`] of three.
pub const THREE_NODES: [&str; 3] = ["node-a", "node-b", "node-c"];
/// Simulated host name of an observer added with [`Run::observe`].
pub const OBSERVER: &str = "observer";
/// Port the controller serves on, inside the simulated network.
pub const CONTROLLER_PORT: u16 = 7240;

/// How long the store of [`cluster`] grants a lease for. A node renews its
/// leases every second, so a lease lapses only when its owner stops renewing.
pub const LEASE: Duration = Duration::from_secs(10);

/// Small enough that two nodes split the bundles visibly; `shard_count` must
/// equal `bundle_count`, which the node's config validation enforces.
pub(crate) const BUNDLES: u32 = 4;
pub(crate) const PARTITIONS: u32 = 16;
/// Simulated time a run may take. Each tick is turmoil's default 1 ms unless
/// the topology says otherwise, and computation takes no simulated time, so
/// this bounds waiting, not work.
const SINGLE_NODE_DURATION: Duration = Duration::from_secs(900);
const CLUSTER_DURATION: Duration = Duration::from_secs(900);
/// Bytes buffered in each direction of a node's in-memory pipe.
const PIPE_BUFFER: usize = 64 * 1024;
const PLACEMENT_INTERVAL: Duration = Duration::from_secs(1);
/// turmoil's default tick.
const TICK: Duration = Duration::from_millis(1);
/// Simulated host name of the cluster generation the nodes replace. It
/// serves nothing; its name only labels the leases it holds.
pub const PREVIOUS_GENERATION: &str = "previous-generation";
/// How long the previous generation waits, after all nodes have started,
/// before it hands its bundles back. A node registers with the controller a
/// few message latencies after it starts, and turmoil's default latency is at
/// most 100ms, so this covers registration many times over.
const REGISTRATION_ALLOWANCE: Duration = Duration::from_secs(2);
/// How long the platform waits before it starts a node again that couldn't
/// start.
const RESTART_DELAY: Duration = Duration::from_secs(1);

/// A built topology, ready for a worker, observers and a fault schedule.
pub struct Run {
    sim: Sim<'static>,
    trace: Arc<Mutex<Trace>>,
    store: InMemoryStore,
    hosts: Hosts,
    /// Kept for the run's length: the cluster's nodes read it at start.
    _peer_file: Option<PeerFile>,
}

impl Run {
    /// Run `script` on the worker host. A run ends when the script returns.
    ///
    /// An error from the script fails the run, with its whole chain, so a
    /// failing run says why a call failed and not only which call it was.
    pub fn worker<F, Fut>(&mut self, script: F)
    where
        F: FnOnce(Arc<Mutex<Trace>>) -> Fut,
        Fut: Future<Output = anyhow::Result<()>> + 'static,
    {
        self.client(WORKER, script);
    }

    /// Run `script` on a client host called `name`, beside any other. A run
    /// ends when the scripts of all clients have returned.
    pub fn client<F, Fut>(&mut self, name: &str, script: F)
    where
        F: FnOnce(Arc<Mutex<Trace>>) -> Fut,
        Fut: Future<Output = anyhow::Result<()>> + 'static,
    {
        let script = script(Arc::clone(&self.trace));
        self.sim.client(name, async move {
            script.await.map_err(|error| format!("{error:#}"))?;
            Ok(())
        });
    }

    /// A handle on the topology's store that reads [`SimClock`], for a script
    /// or an observer that has to know what the database holds. No planned
    /// fault hits its calls, and they count as no host's.
    pub fn store(&self) -> InMemoryStore {
        self.store.clone().with_clock(Arc::new(SimClock))
    }

    /// What the run has recorded so far, for a part of it that is built before
    /// the run and records too.
    pub fn trace_handle(&self) -> Arc<Mutex<Trace>> {
        Arc::clone(&self.trace)
    }

    /// Keep every background loop of every node at the pace that it has while
    /// there is work, to compare a run with one whose loops rest.
    pub fn never_rest(&self) {
        self.store.wakes().never_rest();
    }

    /// Record in the trace when the loops that rest look for work, and what they
    /// meet. A run with loops that never rest has hundreds of looks in a second.
    pub fn record_looks(&self) {
        self.store.record_looks();
    }

    fn looks(&self) -> Vec<Look> {
        let looks = self.store.looks().into_iter();
        looks
            .map(|look| Look {
                at: (look.at - OffsetDateTime::from(epoch()))
                    .try_into()
                    .expect("no host looks before the run begins"),
                shard: look.shard,
                what: look.what,
                found: look.found.into_iter().map(|workflow| workflow.0).collect(),
            })
            .collect()
    }

    /// Let `gate` decide what becomes of every hint that a part of a node sends
    /// to another.
    pub fn gate_wakes(&self, gate: Arc<dyn HintGate>) {
        self.store.wakes().set_hint_gate(Some(gate));
    }

    /// Run `check` on an observer host with [`Run::store`]. An error from it
    /// fails the run.
    pub fn observe<F, Fut>(&mut self, check: F)
    where
        F: Fn(InMemoryStore, Arc<Mutex<Trace>>) -> Fut + 'static,
        Fut: Future<Output = Result<(), Box<dyn Error>>> + 'static,
    {
        let store = self.store();
        let trace = Arc::clone(&self.trace);
        self.sim
            .host(OBSERVER, move || check(store.clone(), Arc::clone(&trace)));
    }

    /// Step the simulation until the clients' scripts return, applying each
    /// fault when its trigger is met.
    ///
    /// Fails if a host or a client returned an error, if simulated time ran
    /// out first, or if a fault planned for a store call never met one: such a
    /// run has tested nothing. The error carries the trace so far.
    pub fn drive(mut self, faults: impl IntoIterator<Item = Fault>) -> anyhow::Result<Trace> {
        let mut schedule = Schedule::new(faults);
        // What is due at the start must be in place before any host runs: the
        // controller makes its first store call in the first step.
        self.apply(&mut schedule);
        loop {
            match self.sim.step() {
                Ok(true) => break,
                Ok(false) => {}
                Err(error) => {
                    let trace = self.trace();
                    bail!("simulation failed: {error}\ntrace so far:\n{trace}");
                }
            }
            self.apply(&mut schedule);
        }
        let mut trace = self.trace();
        trace.store_calls = self.hosts.store_calls();
        trace.looks = self.looks();
        if let Some(fault) = schedule.never_hit() {
            bail!("no store call met this fault: {fault}\ntrace:\n{trace}");
        }
        // For reading a passing run:
        // `RUST_LOG=turmoil_sim::trace=debug cargo test -- --nocapture`.
        tracing::debug!(target: "turmoil_sim::trace", "the run's trace:\n{trace}");
        Ok(trace)
    }

    /// Record the store calls that met their fault in the last step, with what
    /// follows from it, then apply every fault that is due.
    fn apply(&mut self, schedule: &mut Schedule) {
        let now = self.sim.elapsed();
        for (host, news) in self.hosts.store_fault_news() {
            let line = if news.given_up {
                format!("{host}'s {news}")
            } else {
                format!("fault: {host}'s {news}")
            };
            record(&self.trace, now, line);
            self.hosts.fleet.store_failed(host, now);
            if let Some(followed) = schedule.follow(&mut self.sim, &self.hosts, host, &news) {
                record(&self.trace, now, followed);
            }
            self.trace
                .lock()
                .expect("trace lock is never poisoned")
                .store_faults
                .push(StoreFault {
                    at: now,
                    host,
                    news,
                });
        }
        schedule.notice(
            now,
            &self
                .trace
                .lock()
                .expect("trace lock is never poisoned")
                .steps,
        );
        for applied in schedule.apply_due(&mut self.sim, &self.hosts, now) {
            record(&self.trace, now, applied);
        }
    }

    fn trace(&self) -> Trace {
        self.trace
            .lock()
            .expect("trace lock is never poisoned")
            .clone()
    }
}

/// One engine node, [`NODE`], with no controller, on a fresh store.
pub fn single_node(seed: u64) -> Run {
    let store = InMemoryStore::default();
    let mut sim = build_sim(seed, SINGLE_NODE_DURATION, TICK, epoch());
    let mut hosts = Hosts::default();
    let node_store = hosts.add(NODE, &store);
    let stop = hosts.stop_signal(NODE);
    let starts = AtomicU64::new(0);
    sim.host(NODE, move || {
        let node_id = incarnation(seed, NODE, starts.fetch_add(1, Ordering::Relaxed));
        serve_piped_node(
            node_store.clone(),
            single_node_config(),
            None,
            node_id,
            Arc::clone(&stop),
            || {},
        )
    });
    Run {
        sim,
        trace: Arc::default(),
        store,
        hosts,
        _peer_file: None,
    }
}

/// A placement controller and two engine nodes, [`NODES`], on one shared
/// store, forming as a rolling replacement (see the module docs).
pub fn cluster(seed: u64) -> anyhow::Result<Run> {
    Cluster::default().build(seed)
}

/// How a [`Cluster`]'s nodes come to own its bundles.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Formation {
    /// A previous generation holds every bundle and hands them back once all
    /// nodes have registered, so every node ends up with some.
    Handover,
    /// Nobody holds a bundle, and all nodes start at once. The first that the
    /// controller hears is offered as many bundles as it has places for.
    Together,
}

/// What a cluster is made of. The default is [`cluster`].
#[derive(Clone, Copy, Debug)]
pub struct Cluster {
    /// The engine nodes' host names.
    pub nodes: &'static [&'static str],
    /// How many bundles the nodes share.
    pub shards: u32,
    /// How long the store grants a lease for.
    pub lease: Duration,
    /// How often the controller offers what nobody serves.
    pub placement_interval: Duration,
    /// How the nodes come to own the bundles.
    pub formation: Formation,
    /// Whether the store was last served by 0.9.1. This release's migrations
    /// are then unrecorded, no lease is marked, and the previous generation is
    /// of that release.
    pub left_by_previous_release: bool,
    /// Whether a node that couldn't start is started again, as a platform
    /// starts a process again that has exited. Otherwise it fails the run.
    pub restarts_nodes: bool,
    /// How much simulated time passes in one step. A longer one runs faster and
    /// rounds every message latency and every wait up to it.
    pub tick: Duration,
}

impl Default for Cluster {
    fn default() -> Self {
        Self {
            nodes: &NODES,
            shards: BUNDLES,
            lease: LEASE,
            placement_interval: PLACEMENT_INTERVAL,
            formation: Formation::Handover,
            left_by_previous_release: false,
            restarts_nodes: false,
            tick: TICK,
        }
    }
}

impl Cluster {
    /// Build the cluster for a run of `seed`.
    pub fn build(self, seed: u64) -> anyhow::Result<Run> {
        let peer_file = PeerFile::generate()?;
        // The store homes each run by its own shard count, which must match the
        // nodes' or a fenced write lands at a home its lease doesn't cover.
        let store = InMemoryStore::with_shard_count(self.shards).with_lease_duration(
            time::Duration::try_from(self.lease).expect("the lease duration fits a time::Duration"),
        );
        if self.left_by_previous_release {
            tokio::runtime::Builder::new_current_thread()
                .build()?
                .block_on(store.make_previous_store());
        }
        let trace: Arc<Mutex<Trace>> = Arc::default();
        let mut sim = build_sim(seed, CLUSTER_DURATION, self.tick, epoch());
        let mut hosts = Hosts::default();
        // Each node adds one permit once it has started.
        let started = Arc::new(Semaphore::new(0));
        if self.formation == Formation::Handover {
            sim.host(PREVIOUS_GENERATION, || {
                std::future::pending::<Result<(), Box<dyn Error>>>()
            });
        }
        // The controller is registered first so it is listening before a node's
        // startup asks it for the first routing snapshot.
        let controller_store = hosts.add(CONTROLLER, &store);
        let previous_store = store.clone();
        let nodes_started = Arc::clone(&started);
        let controller_trace = Arc::clone(&trace);
        let controller_starts = AtomicU64::new(0);
        sim.host(CONTROLLER, move || {
            let start = controller_starts.fetch_add(1, Ordering::Relaxed);
            // The cluster forms once: a restarted controller finds the bundles
            // owned by the nodes, so only its first start stands in for the
            // previous generation. It holds the bundles through a handle of its
            // own, so that no fault planned for the controller hits it.
            let previous =
                (start == 0 && self.formation == Formation::Handover).then(|| PreviousGeneration {
                    leases: self.previous_leases(&previous_store),
                    owner: incarnation(seed, PREVIOUS_GENERATION, 0).to_string(),
                    nodes_started: Arc::clone(&nodes_started),
                });
            serve_controller(
                self,
                // The controller judges leases the nodes renew, so its handle
                // on the shared store reads the same simulated time theirs do.
                controller_store.clone().with_clock(Arc::new(SimClock)),
                previous,
                Arc::clone(&controller_trace),
            )
        });
        for &node in self.nodes {
            let node_store = hosts.add(node, &store);
            let stop = hosts.stop_signal(node);
            let peer_path = peer_file.path.clone();
            let node_started = Arc::clone(&started);
            let node_trace = Arc::clone(&trace);
            let starts = Arc::new(AtomicU64::new(0));
            sim.host(node, move || {
                self.run_node(
                    node,
                    seed,
                    Arc::clone(&starts),
                    node_store.clone(),
                    peer_path.clone(),
                    Arc::clone(&stop),
                    Arc::clone(&node_started),
                    Arc::clone(&node_trace),
                )
            });
        }
        Ok(Run {
            sim,
            trace,
            store,
            hosts,
            _peer_file: Some(peer_file),
        })
    }

    /// An engine node host's software in the cluster: a piped node that reaches
    /// the controller, started again if the platform does that.
    #[allow(
        clippy::too_many_arguments,
        reason = "one call site hands over what one host needs"
    )]
    async fn run_node(
        self,
        host: &'static str,
        seed: u64,
        starts: Arc<AtomicU64>,
        store: InMemoryStore,
        peer_file: PathBuf,
        stop: Arc<Notify>,
        started: Arc<Semaphore>,
        trace: Arc<Mutex<Trace>>,
    ) -> Result<(), Box<dyn Error>> {
        loop {
            let served = serve_piped_node(
                store.clone(),
                self.node_config(host, &peer_file)?,
                Some(controller_connection()),
                incarnation(seed, host, starts.fetch_add(1, Ordering::Relaxed)),
                Arc::clone(&stop),
                || started.add_permits(1),
            )
            .await;
            match served {
                Err(error) if self.restarts_nodes => {
                    observe(
                        &trace,
                        format!("{host} exits and is started again: {error}"),
                    );
                    tokio::time::sleep(RESTART_DELAY).await;
                }
                ended => return ended,
            }
        }
    }

    /// The leases as the previous generation's release reads and writes them.
    fn previous_leases(self, store: &InMemoryStore) -> Arc<dyn LeaseRepository> {
        let store = store.clone().with_clock(Arc::new(SimClock));
        if self.left_by_previous_release {
            Arc::new(store.previous_lease_repository())
        } else {
            Arc::new(store)
        }
    }

    /// Several partitions for each bundle, as in production.
    fn partitions(self) -> u32 {
        PARTITIONS.max(self.shards * 4)
    }

    fn node_config(self, host: &str, peer_file: &Path) -> anyhow::Result<TokeiraConfig> {
        let mut config = TokeiraConfig::default();
        let placement = &mut config.infrastructure.placement;
        placement.controller_endpoint = Some(controller_endpoint());
        placement.node_host = host.to_owned();
        placement.node_port = Some(PORT);
        placement.shard_count = self.shards;
        placement.bundle_count = self.shards;
        placement.partition_count = self.partitions();
        config.infrastructure.peer = Some(PeerConfig {
            path: peer_file
                .to_str()
                .context("the peer file's path is not UTF-8")?
                .to_owned(),
        });
        Ok(config)
    }
}

/// The incarnation id of `host`'s `start`th start in a run of `seed`.
///
/// `DefaultHasher::new` hashes with fixed keys, so one seed and host give one
/// id on every run. A restart is a new incarnation, as a restarted process
/// is, so the start count is part of the id.
fn incarnation(seed: u64, host: &str, start: u64) -> IncarnationId {
    let mut hasher = DefaultHasher::new();
    (seed, host).hash(&mut hasher);
    IncarnationId(Uuid::from_u64_pair(hasher.finish(), start))
}

fn build_sim(seed: u64, duration: Duration, tick: Duration, begins: SystemTime) -> Sim<'static> {
    let mut builder = turmoil::Builder::new();
    builder
        .rng_seed(seed)
        .epoch(begins)
        .tick_duration(tick)
        .simulation_duration(duration);
    builder.build()
}

/// The default placement is one shard in one bundle, which a node with no
/// controller seeds and owns itself. The default store homes every run there.
fn single_node_config() -> TokeiraConfig {
    let mut config = TokeiraConfig::default();
    let placement = &mut config.infrastructure.placement;
    placement.node_host = NODE.to_owned();
    placement.node_port = Some(PORT);
    config
}

/// The controller host's software, composed as `apps/tokeira-controller`
/// composes it, minus process signals, metrics and the DSQL connection. It
/// takes every bundle for `previous` before it listens, if there is one.
///
/// It counts the membership streams that each node opens in the trace. A node
/// keeps one stream for as long as it can, so a second one shows that something
/// ended the first.
async fn serve_controller(
    cluster: Cluster,
    store: InMemoryStore,
    previous: Option<PreviousGeneration>,
    trace: Arc<Mutex<Trace>>,
) -> Result<(), Box<dyn Error>> {
    let config = ControllerConfig {
        controller_addr: format!("{CONTROLLER}:{CONTROLLER_PORT}"),
        bundle_count: cluster.shards,
        partition_count: cluster.partitions(),
        shard_count: cluster.shards,
        ..ControllerConfig::default()
    };
    if let Some(previous) = previous {
        // Taken before the controller listens, so no node can register while
        // a bundle is still unowned.
        let held = previous.hold_every_bundle(cluster.shards).await?;
        tokio::spawn(previous.hand_back_once_nodes_start(held, cluster.nodes.len()));
    }
    let state =
        PlacementControllerState::new(config, Arc::new(store.clone()), control_repository(store))
            .with_placement_interval(cluster.placement_interval);
    // This controller ends with its host.
    tokio::spawn(placement_loop(state.clone(), CancellationToken::new()));

    let router =
        Arc::new(ConnectPlacementController::new(state)).register(connectrpc::Router::new());
    let service = connectrpc::ConnectRpcService::new(router);
    let listener = TcpListener::bind((IpAddr::V4(Ipv4Addr::UNSPECIFIED), CONTROLLER_PORT)).await?;
    loop {
        let (stream, peer) = listener.accept().await?;
        let node = turmoil::reverse_lookup(peer.ip()).unwrap_or_else(|| peer.to_string());
        let trace = Arc::clone(&trace);
        let counted = move |request: http::Request<hyper::body::Incoming>| {
            if request.uri().path().ends_with("/RuntimeMembership") {
                observe(&trace, format!("{node} opens a membership stream"));
                *trace
                    .lock()
                    .expect("trace lock is never poisoned")
                    .membership_streams
                    .entry(node.clone())
                    .or_default() += 1;
            }
            request
        };
        let service = TowerToHyperService::new(MapRequest::new(service.clone(), counted));
        tokio::spawn(async move {
            if let Err(error) = http2::Builder::new(TokioExecutor::new())
                // It would be the machine's date, which differs from run to run.
                .auto_date_header(false)
                .serve_connection(TokioIo::new(stream), service)
                .await
            {
                tracing::warn!(%peer, %error, "connection to the controller ended with an error");
            }
        });
    }
}

fn control_repository(store: InMemoryStore) -> Arc<dyn ControlRepository> {
    Arc::new(store)
}

/// `run_placement_loop` in `apps/tokeira-controller`, which is private to that
/// binary, minus its metrics and the limit on its warnings. It must be changed
/// with that one: a fault that holds up a pass shows here only if the passes are
/// as they are there. Once `cancel` is cancelled it ends after the pass under
/// way.
///
/// A regular pass comes when the state asks for it, in a while or, while shards
/// move or wait, very soon. Between two of them a pass comes at once when a node
/// has room, when one gives a shard back or serves one that the routes don't
/// show, and when an edge asks for the routes. Such a pass offers no shard that
/// a node has just refused, and it never puts the next regular one off. The
/// generation is advanced beside the passes, so a store that doesn't answer for
/// it delays none.
async fn placement_loop(state: PlacementControllerState, cancel: CancellationToken) {
    let mut next = Instant::now();
    let mut generation = JoinSet::new();
    loop {
        let tick = tokio::select! {
            biased;
            () = cancel.cancelled() => break,
            () = sleep_until(next) => true,
            () = state.place_returned() => false,
        };
        let started = Instant::now();
        let placed = if tick {
            state.publish_desired_placements().await
        } else {
            state.placement_after_wake().await
        };
        let deadline = started + state.placement_interval();
        if tick {
            if let Some(Err(error)) = generation.try_join_next() {
                tracing::warn!(%error, "the advance of the generation stopped unexpectedly");
            }
            if placed.is_ok() && generation.is_empty() {
                let state = state.clone();
                generation.spawn(async move { state.update_generation(next).await });
            }
            next = deadline;
        } else {
            next = next.min(deadline);
        }
        if let Err(error) = placed {
            tracing::warn!(%error, "placement loop could not publish placements");
        }
    }
}

/// The nodes that the cluster's nodes replace, as far as the store sees them.
struct PreviousGeneration {
    leases: Arc<dyn LeaseRepository>,
    owner: String,
    nodes_started: Arc<Semaphore>,
}

impl PreviousGeneration {
    /// Take every bundle's lease, before any node exists.
    async fn hold_every_bundle(&self, shards: u32) -> anyhow::Result<Vec<(ShardId, ShardEpoch)>> {
        let endpoint = format!("{PREVIOUS_GENERATION}:{PORT}");
        let mut held = Vec::new();
        for bundle in (0..shards).map(ShardId) {
            match self
                .leases
                .try_acquire_bundle(bundle, self.owner.clone(), endpoint.clone())
                .await?
            {
                LeaseOutcome::Acquired { epoch } => held.push((bundle, epoch)),
                outcome => bail!("the previous generation could not take {bundle:?}: {outcome:?}"),
            }
        }
        Ok(held)
    }

    /// Hand the bundles back once all nodes have started and had time to
    /// register, so the controller's next placement sees them all.
    async fn hand_back_once_nodes_start(self, held: Vec<(ShardId, ShardEpoch)>, nodes: usize) {
        let nodes = u32::try_from(nodes).expect("a few nodes fit in a u32");
        if self.nodes_started.acquire_many(nodes).await.is_err() {
            return;
        }
        tokio::time::sleep(REGISTRATION_ALLOWANCE).await;
        for (bundle, epoch) in held {
            if let Err(error) = self
                .leases
                .relinquish_bundle(bundle, self.owner.clone(), epoch)
                .await
            {
                tracing::warn!(?bundle, %error, "the previous generation could not hand a bundle back");
            }
        }
    }
}

/// Listen on [`PORT`], start a node as `node_id` on `store` that reads
/// [`SimClock`], call `started`, then hand every accepted connection to the
/// node as an in-memory pipe.
///
/// `controller` must be set exactly when `config` names a controller, as
/// [`TokeiradHandle::start_in_memory_with_transport`] requires.
///
/// Returns an error when the node can't start. Once `stop` is notified the node
/// shuts down as a process does that was told to end, and its host stays up with
/// nothing listening on it.
async fn serve_piped_node(
    store: InMemoryStore,
    config: TokeiraConfig,
    controller: Option<SharedHttp2Connection>,
    node_id: IncarnationId,
    stop: Arc<Notify>,
    started: impl FnOnce(),
) -> Result<(), Box<dyn Error>> {
    // Bound before the node starts, so a peer that learns this node's address
    // from the controller never finds the port closed.
    let listener = TcpListener::bind((IpAddr::V4(Ipv4Addr::UNSPECIFIED), PORT)).await?;
    let (pipes, incoming) = mpsc::channel(64);
    let transport = NodeTransport {
        incoming,
        peers: peer_connector(),
        controller,
    };
    // Dropping the handle stops the node, so it lives as long as the host.
    let node = TokeiradHandle::start_in_memory_with_transport(
        store,
        transport,
        config,
        Arc::new(SimClock),
        node_id,
    )
    .await?;
    started();
    {
        let mut connections = pin!(pipe_connections(listener, pipes));
        tokio::select! {
            ended = &mut connections => return ended,
            () = stop.notified() => {}
        }
        // The node goes on answering while it gives its shards back.
        let mut shutdown = pin!(node.shutdown());
        tokio::select! {
            ended = &mut shutdown => ended?,
            _ = &mut connections => shutdown.await?,
        }
        // Nothing listens any more from here on.
    }
    std::future::pending().await
}

/// Hand each connection that `listener` accepts to the node at the other end of
/// `pipes`, until the node takes no more.
async fn pipe_connections(
    listener: TcpListener,
    pipes: mpsc::Sender<DuplexStream>,
) -> Result<(), Box<dyn Error>> {
    loop {
        let (mut stream, _) = listener.accept().await?;
        let (node_end, mut host_end) = tokio::io::duplex(PIPE_BUFFER);
        pipes.send(node_end).await?;
        tokio::spawn(async move {
            // Either side closing ends the copy, and dropping both ends then
            // closes the other side, which is all a connection teardown needs.
            let _ = tokio::io::copy_bidirectional(&mut stream, &mut host_end).await;
        });
    }
}

pub(crate) fn controller_endpoint() -> String {
    format!("http://{CONTROLLER}:{CONTROLLER_PORT}")
}

/// One HTTP/2 connection to the controller over turmoil's TCP. Building it
/// spawns its driver on the current host's runtime, so each host builds its
/// own.
pub(crate) fn controller_connection() -> SharedHttp2Connection {
    let authority = controller_endpoint()
        .parse()
        .expect("the controller endpoint is a valid URI");
    turmoil_connection()
        .lazy_with_connector(turmoil_connector(), authority)
        .shared(1024)
}

fn peer_connector() -> PeerConnector {
    Arc::new(|endpoint: &Endpoint| turmoil_channel(endpoint.clone()))
}

/// The placement of [`cluster`], for a client that asks its controller.
pub(crate) fn placement_config() -> PlacementConfig {
    PlacementConfig {
        shard_count: BUNDLES,
        bundle_count: BUNDLES,
        partition_count: PARTITIONS,
        hash_version: 1,
    }
}

/// The cluster's peer credential, generated for one run and removed after it.
///
/// All nodes load the same file, as nodes of one cluster do. The file is
/// created owner-only, and its path resolves no symlinks, because peer
/// bootstrap refuses anything else.
struct PeerFile {
    dir: PathBuf,
    path: PathBuf,
}

impl PeerFile {
    fn generate() -> anyhow::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        // macOS's temporary directory sits behind the `/var` symlink.
        let base = std::env::temp_dir()
            .canonicalize()
            .context("could not resolve the temporary directory")?;
        let dir = base.join(format!(
            "turmoil-sim-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir(&dir).with_context(|| format!("could not create {}", dir.display()))?;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700))?;
        let path = dir.join("peer.json");
        let material = PeerMaterial::generate()?;
        let mut file = create_protected_file(&path)?;
        file.write_all(&material.protected_bytes()?)?;
        file.sync_all()?;
        Ok(Self { dir, path })
    }
}

impl Drop for PeerFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}
