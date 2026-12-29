//! The fleet of an upgrade: nodes of one release and nodes of the next, two
//! controllers of the next, and the store that the release before left behind.
//!
//! Three old nodes own sixteen shards. Three new nodes and two controllers start
//! beside them, and the shards move over. Each node's controller address leads
//! to one controller after the other, as through a load balancer.
//!
//! # The upgrades
//!
//! There is one for each step between data versions: from 0.9.1 to 0.10.0, from
//! 0.10.0 to this release, and from this release to the next. In the last one this
//! release's own nodes are the old ones, and nobody can change their code any more
//! once they are out. This release's code plays 0.10.0 and the next release too,
//! with a data version one lower or one higher: see `releases.rs`.
//!
//! # The store
//!
//! A run is two simulations. In the first, one node of this release runs the
//! workflows that the upgrade finds. The second, fifteen minutes later on the
//! same clock, is the upgrade.
//!
//! For the upgrade from 0.9.1 the state of every run is written in the bytes of
//! 0.9.1 between the two, each lease is given to an old node, without a mark, and
//! the new release's migrations count as unrecorded. The rest of the rows are as
//! this release writes them. For the later upgrades everything stays as the first
//! simulation wrote it, except that each lease has the mark of the old release. The
//! new release's migrations count as unrecorded.
//!
//! # Old nodes
//!
//! A node of 0.9.1 is not a server here: see `upgrade/old_node.rs`. It moves, renews
//! and writes as one does, and serves no calls, so the worker calls the new nodes
//! only. It has its shards from the first moment.
//!
//! An old node of a later release is a whole one, and the worker calls it as well.
//! The node of the first simulation gives every shard back once all three have
//! registered, and the controllers offer them the shards. The new nodes join
//! when those are served. Beside each old node runs what stands for its commits
//! that come late: see `upgrade/late_write.rs`. An offer from a controller of its
//! own release reaches it on its stream, between the messages of the new one.
//!
//! # The end
//!
//! After the last fault the schedule heals the fleet, and the worker's script
//! (`workload/upgrade.rs`) waits for the end of the upgrade, looks at every
//! workflow, and gives up with an error when any of that takes too long.

mod controller;
mod late_write;
mod old_node;
mod operator;

use std::{
    error::Error,
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::{Context as _, ensure};
use connectrpc::client::SharedHttp2Connection;
use tokeira_clock::Clock;
use tokeira_kernel::LoadedRun;
use tokeira_runtime::ShardOwner;
use tokeira_storage::{
    BundleLease, CallFault, InMemoryStore, LeaseCall, LeaseOutcome, LeaseRepository as _,
    PlannedFault, RunRepository as _,
    previous_release::{encode_workflow_state, forms},
};
use tokeira_types::{
    PlacementConfig, ShardEpoch, ShardId,
    data_version::{DATA_VERSION, DataVersion},
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use turmoil::net::TcpStream;

use self::{controller::Controller, late_write::LateWrites, old_node::OldNode, operator::Operator};
use super::{
    CONTROLLER_PORT, Cluster, Formation, OBSERVER, PeerFile, RESTART_DELAY, Run, build_sim,
    controller_endpoint, incarnation, serve_piped_node,
};
use crate::{
    PORT, SimClock, Trace, WORKER, elapsed, epoch,
    faults::{Action, Fault, Hosts, Reach, Trigger},
    fleet::Fleet,
    observe,
    oracle::upgrade::{Journal, MOVED, shards_move_one_way},
    releases::{Releases, TwoReleases, runs_as},
    turmoil_connection, turmoil_connector_to,
    workload::upgrade::{Work, finish_work, leave_work},
};

/// Simulated host names of the two placement controllers.
pub const CONTROLLERS: [&str; 2] = ["controller-1", "controller-2"];
/// Simulated host names of the nodes of the release before.
pub const OLD_NODES: [&str; 3] = ["old-1", "old-2", "old-3"];
/// Simulated host names of the nodes that take over.
pub const NEW_NODES: [&str; 3] = ["new-1", "new-2", "new-3"];
/// Simulated host name of whoever drains nodes and then stops them.
pub const OPERATOR: &str = "operator";
/// How many shards there are.
pub const SHARDS: u32 = 16;
/// How long the store grants a lease for, as in production.
pub const LEASE: Duration = Duration::from_secs(30);

/// The controllers' own interval, as in production.
const PLACEMENT_INTERVAL: Duration = Duration::from_secs(5);
/// Long enough that an hour of an upgrade takes seconds. Nothing here depends on
/// what happens within ten milliseconds.
const TICK: Duration = Duration::from_millis(10);
/// Ends a run whose script waits for something that never comes, and doesn't
/// notice. The script's own limits are shorter.
const DURATION: Duration = Duration::from_secs(90 * 60);
/// How long after the first simulation the second begins.
const LATER: Duration = Duration::from_secs(15 * 60);
/// The one node of the first simulation.
const BEFORE: &str = "before";
/// How long after the last fault a schedule without an [`Action::Heal`] heals the
/// fleet.
const CALM: Duration = Duration::from_secs(1);
/// A node asks a silent controller whether it is there after this long, and waits
/// this long for the answer (`crates/tokeira-runtime/src/membership.rs`).
const KEEP_ALIVE: (Duration, Duration) = (Duration::from_secs(5), Duration::from_secs(10));
/// When old nodes that begin without shards get them. They have all registered by
/// then.
const HAND_OVER: Duration = Duration::from_secs(2);
/// When the new nodes join such a fleet. Every shard is served by then.
const NEW_NODES_JOIN: Duration = Duration::from_secs(15);
/// The slowest recovery of a shard, besides those that a fault slows down.
const SLOWEST_RECOVERY_MS: u64 = 3_000;

/// A defect that is put into a run to show that a check finds it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Broken {
    /// The controllers read that every node has all its places free and was
    /// offered nothing.
    PlacesIgnored,
    /// A node's stream ends when it names a take that failed.
    StreamEndsOnFailure,
    /// The release of a lease clears its owner and leaves nothing that a node of
    /// 0.9.1 takes for one.
    OwnerCleared,
    /// The controllers read of every failed take, but not which node failed it.
    FailureForgotten,
    /// The controllers hear of every take under way that the node serves the shard,
    /// so the shard gives its place back too early.
    TakesUncounted,
    /// The controllers take every mark for one of their own release, so a shard
    /// with any counts as moved. Nothing goes wrong in the upgrade from 0.9.1,
    /// where there is no other mark.
    AnyMarkCounts,
}

/// An upgrade that is ready to run.
#[derive(Clone, Copy, Debug)]
pub struct Upgrade {
    seed: u64,
    releases: Releases,
    sides_apart: bool,
    older_controller: bool,
    broken: Option<Broken>,
}

/// An upgrade of the fleet in the module's docs from the release that writes data
/// version `old` to the one that writes `new`.
///
/// # Panics
///
/// Unless `new` comes right after `old`, and is at most the version after this
/// release's. The code here can run a node of every version up to that one.
pub fn upgrade(seed: u64, old: DataVersion, new: DataVersion) -> Upgrade {
    assert!(
        new.0 == old.0 + 1 && old <= DATA_VERSION,
        "there is no upgrade between these two data versions"
    );
    Upgrade {
        seed,
        releases: Releases { old, new },
        sides_apart: false,
        older_controller: false,
        broken: None,
    }
}

impl Upgrade {
    /// Lead every old node to the first controller and every new one to the
    /// second. A node whose connection ends reaches the other one next.
    pub fn with_sides_apart(mut self) -> Self {
        self.sides_apart = true;
        self
    }

    /// Begin with the first controller still of the release before. It is one of the
    /// new release from its second start on.
    ///
    /// # Panics
    ///
    /// In the upgrade from 0.9.1: this repository doesn't have its controller.
    pub fn with_an_older_controller(mut self) -> Self {
        assert!(
            !self.releases.begin_at_0_9_1(),
            "no controller of 0.9.1 can run here"
        );
        self.older_controller = true;
        self
    }

    /// Put `broken` into the run.
    pub fn with_defect(mut self, broken: Broken) -> Self {
        self.broken = Some(broken);
        self
    }

    /// Run the upgrade with `faults`, which end with an [`Action::Heal`] of
    /// their own or get one that starts what the fleet can't do without.
    ///
    /// # Errors
    ///
    /// When a rule of [`oracle::upgrade`](crate::oracle::upgrade) is broken, when
    /// a workflow doesn't end as it should, or when the fleet doesn't finish the
    /// upgrade in time.
    pub fn drive(self, faults: impl IntoIterator<Item = Fault>) -> anyhow::Result<Trace> {
        let mut faults: Vec<Fault> = faults.into_iter().collect();
        if !faults.iter().any(Fault::heals) {
            faults.push(Fault::new(
                Trigger::Last(CALM),
                Action::Heal { whole: false },
            ));
        }
        let (store, work) = self.left_by_previous_release()?;
        let _hosts_say_theirs = TwoReleases::run();
        self.build(&store, work)?.drive(faults)
    }

    /// What [`faults::random`](crate::faults::random) may do to this fleet.
    pub fn reach(self) -> Reach {
        Reach {
            controllers: &CONTROLLERS,
            older_controller: self.older_controller.then_some(CONTROLLERS[0]),
            old: &OLD_NODES,
            old_ones_recover: !self.releases.begin_at_0_9_1(),
            new: &NEW_NODES,
            shards: SHARDS,
            moved: MOVED,
        }
    }

    fn build(self, store: &InMemoryStore, work: Work) -> anyhow::Result<Run> {
        let peer_file = PeerFile::generate()?;
        let trace: Arc<Mutex<Trace>> = Arc::default();
        let mut sim = build_sim(self.seed, DURATION, TICK, epoch() + LATER);
        let mut hosts = Hosts::default();
        let fleet = hosts.fleet.clone();
        let journal = Journal::new(
            Arc::clone(&trace),
            fleet.clone(),
            SHARDS,
            LEASE,
            self.releases,
        );
        let Releases { old, new } = self.releases;

        for host in CONTROLLERS {
            let first = if self.older_controller && host == CONTROLLERS[0] {
                old
            } else {
                new
            };
            let started = AtomicBool::new(false);
            let controller = Controller {
                host,
                version: new,
                store: hosts.add(host, store).with_clock(Arc::new(SimClock)),
                placement: placement(),
                placement_interval: PLACEMENT_INTERVAL,
                journal: journal.clone(),
                releases: self.releases,
                broken: self.broken,
            };
            let stop = hosts.stop_signal(host);
            sim.host(host, move || {
                let mut controller = controller.clone();
                if !started.swap(true, Ordering::Relaxed) {
                    controller.version = first;
                }
                controller.run(Arc::clone(&stop))
            });
        }
        let node = |host, version, hosts: &mut Hosts| {
            let node_store = hosts.add(host, store);
            for shard in (0..SHARDS).map(ShardId) {
                node_store.plan_lease_fault(self.recovery_of(shard));
            }
            Node {
                host,
                seed: self.seed,
                releases: self.releases,
                version,
                store: node_store,
                without_faults: store.clone().with_clock(Arc::new(SimClock)),
                peer_file: peer_file.path.clone(),
                stop: hosts.stop_signal(host),
                starts: Arc::default(),
                fleet: fleet.clone(),
                journal: journal.clone(),
                trace: Arc::clone(&trace),
            }
        };
        for (index, host) in OLD_NODES.into_iter().enumerate() {
            let first = if self.sides_apart { 0 } else { index };
            fleet.lead_to(host, &controllers_from(first));
            if !self.releases.begin_at_0_9_1() {
                let node = node(host, old, &mut hosts);
                sim.host(host, move || node.clone().run());
                continue;
            }
            let node_store = hosts.add(host, store).with_clock(Arc::new(SimClock));
            let stop = hosts.stop_signal(host);
            let (fleet, journal, trace) = (fleet.clone(), journal.clone(), Arc::clone(&trace));
            let starts = AtomicU64::new(0);
            sim.host(host, move || {
                let node = OldNode {
                    host,
                    id: incarnation(self.seed, host, starts.fetch_add(1, Ordering::Relaxed)),
                    releases: self.releases,
                    store: node_store.clone(),
                    placement: placement(),
                    fleet: fleet.clone(),
                    journal: journal.clone(),
                    trace: Arc::clone(&trace),
                    broken: self.broken,
                    owner: Arc::new(RwLock::new(ShardOwner::new(SHARDS))),
                    end: CancellationToken::new(),
                };
                node.run(Arc::clone(&stop))
            });
        }
        for (index, host) in NEW_NODES.into_iter().enumerate() {
            let first = if self.sides_apart { 1 } else { index + 1 };
            fleet.lead_to(host, &controllers_from(first));
            let node = node(host, new, &mut hosts);
            sim.host(host, move || node.clone().run());
        }
        fleet.add_group(&CONTROLLERS);
        fleet.add_group(&NEW_NODES);
        // No fault touches these two, but a host that is cut off is cut off from
        // them as well.
        fleet.add(WORKER);
        fleet.add(OPERATOR);

        let operator = Operator {
            hosts: hosts.clone(),
            trace: Arc::clone(&trace),
        };
        sim.host(OPERATOR, move || operator.clone().run());
        if !self.releases.begin_at_0_9_1() {
            let leases = store.clone().with_clock(Arc::new(SimClock));
            sim.host(BEFORE, move || hand_over(leases.clone(), self.releases));
        }
        let watched = store.clone().with_clock(Arc::new(SimClock));
        let watching = journal.clone();
        sim.host(OBSERVER, move || {
            shards_move_one_way(watched.clone(), watching.clone(), TICK)
        });

        let mut run = Run {
            sim,
            trace,
            store: store.clone(),
            hosts: hosts.clone(),
            _peer_file: Some(peer_file),
        };
        let store = run.store();
        let releases = self.releases;
        run.worker(move |trace| finish_work(trace, store, hosts, journal, work, releases));
        Ok(run)
    }

    /// How long it takes to recover `shard`, on any node: at once in the memory
    /// store, and so nodes would never have two shards under way.
    fn recovery_of(self, shard: ShardId) -> PlannedFault {
        let drawn = incarnation(self.seed, "recovery", u64::from(shard.0)).0;
        let (high, low) = drawn.as_u64_pair();
        let late = Duration::from_millis((high ^ low.rotate_left(17)) % (SLOWEST_RECOVERY_MS + 1));
        PlannedFault::next(LeaseCall::ReadRecovery, CallFault::Late(late))
            .for_shard(shard)
            .until_lifted()
    }

    /// The store as the nodes of the release before have it when the upgrade
    /// begins, and the workflows in it.
    fn left_by_previous_release(self) -> anyhow::Result<(InMemoryStore, Work)> {
        let work = Work::choose(SHARDS)?;
        let mut before = Cluster {
            nodes: &[BEFORE],
            shards: SHARDS,
            lease: LEASE,
            formation: Formation::Together,
            tick: TICK,
            ..Cluster::default()
        }
        .build(self.seed)?;
        let store = before.store.clone();
        let left = work.clone();
        before.worker(move |trace| leave_work(trace, BEFORE, left, LATER));
        before
            .drive([])
            .context("could not run the workflows that the upgrade is to find")?;
        let between = tokio::runtime::Builder::new_current_thread().build()?;
        between.block_on(async {
            if self.releases.begin_at_0_9_1() {
                self.rewrite(&store).await?;
            } else {
                for lease in store.list_bundle_leases().await? {
                    let lease_until = lease_at_the_start()?;
                    store
                        .seed_lease(BundleLease {
                            lease_until,
                            // The node of the first simulation left this release's mark.
                            // To an upgrade from 0.10.0 every shard would have moved.
                            data_version: self.releases.old,
                            ..lease
                        })
                        .await;
                }
            }
            let stopped = store.clone().with_clock(Arc::new(Stopped));
            stopped.make_store_of(self.releases.old).await;
            anyhow::Ok(())
        })?;
        Ok((store, work))
    }

    /// Write the store as 0.9.1 would have it.
    async fn rewrite(self, store: &InMemoryStore) -> anyhow::Result<()> {
        for run in store.history_snapshot().await.into_keys() {
            let LoadedRun::Existing(state) = store.load_run(run).await? else {
                continue;
            };
            let reading = forms::of_workflow_state(&state);
            ensure!(
                !reading.is_refused(),
                "0.9.1 can't hold the workflow {}",
                state.workflow_id.0
            );
            let state = reading.value.context("0.9.1 has no such workflow state")?;
            store
                .rewrite_state(run, &encode_workflow_state(&state)?)
                .await?;
        }
        let leases = store.list_bundle_leases().await?;
        for shard in (0..SHARDS).map(ShardId) {
            let host = OLD_NODES[shard.0 as usize % OLD_NODES.len()];
            let before = leases
                .iter()
                .find(|lease| lease.bundle_id == shard)
                .map_or(0, |lease| lease.epoch.0);
            store
                .seed_lease(BundleLease {
                    bundle_id: shard,
                    owner_node_id: Some(incarnation(self.seed, host, 0).to_string()),
                    epoch: ShardEpoch(before + 1),
                    lease_until: lease_at_the_start()?,
                    data_version: DataVersion::default(),
                    node_endpoint: Some(format!("{host}:{PORT}")),
                })
                .await;
        }
        Ok(())
    }
}

/// The end of a lease that was renewed last as the second simulation begins.
fn lease_at_the_start() -> anyhow::Result<time::OffsetDateTime> {
    Ok(time::OffsetDateTime::from(epoch() + LATER) + time::Duration::try_from(LEASE)?)
}

/// The software of the node of the first simulation in the second: it gives its
/// leases back, all at once, when the old nodes have registered.
///
/// The first of these to register would be offered every shard otherwise.
async fn hand_over(store: InMemoryStore, releases: Releases) -> Result<(), Box<dyn Error>> {
    runs_as(releases.old);
    tokio::time::sleep(HAND_OVER.saturating_sub(elapsed())).await;
    for lease in store.list_bundle_leases().await? {
        let owner = lease
            .owner_node_id
            .context("a lease was given back before the handover")?;
        let given_back = store
            .relinquish_bundle(lease.bundle_id, owner, lease.epoch)
            .await?;
        if !matches!(given_back, LeaseOutcome::Acquired { .. }) {
            return Err(format!("shard {} had another owner", lease.bundle_id.0).into());
        }
    }
    std::future::pending().await
}

/// Whether the store has migrations that a node with data version `version`
/// doesn't know. Such a node ends as soon as it starts. The memory store has no
/// migrations to compare, so this stands in for the check.
async fn cannot_start(store: &InMemoryStore, version: DataVersion) -> bool {
    store
        .recorded_version()
        .await
        .is_some_and(|recorded| recorded > version)
}

/// The clock between the two simulations, which stands still.
#[derive(Debug)]
struct Stopped;

impl Clock for Stopped {
    fn now(&self) -> time::OffsetDateTime {
        (epoch() + LATER).into()
    }
}

/// The controllers in the order in which a node reaches them that reaches number
/// `first` first.
fn controllers_from(first: usize) -> [&'static str; 2] {
    let mut controllers = CONTROLLERS;
    controllers.rotate_left(first % CONTROLLERS.len());
    controllers
}

/// The placement of the fleet, for whoever has to know it.
pub(crate) fn placement() -> PlacementConfig {
    PlacementConfig {
        shard_count: SHARDS,
        bundle_count: SHARDS,
        partition_count: sized().partitions(),
        hash_version: 1,
    }
}

/// A [`Cluster`] with the measures of this fleet, for what a node's configuration
/// takes from one.
fn sized() -> Cluster {
    Cluster {
        shards: SHARDS,
        lease: LEASE,
        ..Cluster::default()
    }
}

/// One HTTP/2 connection from `host` to whichever controller its address leads
/// to when it is opened, with pings after `keep_alive`, if any.
///
/// Each time that the connection has broken, the next one can lead somewhere
/// else.
fn dial(
    fleet: &Fleet,
    host: &'static str,
    keep_alive: Option<(Duration, Duration)>,
) -> SharedHttp2Connection {
    let fleet = fleet.clone();
    let dialed = Arc::new(AtomicUsize::new(0));
    let connector = turmoil_connector_to(move |_| {
        let controller = fleet.controller(host, dialed.fetch_add(1, Ordering::Relaxed));
        async move {
            let controller = controller
                .ok_or_else(|| std::io::Error::other("the address leads to no controller"))?;
            TcpStream::connect(format!("{controller}:{CONTROLLER_PORT}")).await
        }
    });
    let authority = controller_endpoint()
        .parse()
        .expect("the controller endpoint is a valid URI");
    let mut builder = turmoil_connection();
    if let Some((interval, timeout)) = keep_alive {
        builder = builder
            .keep_alive_interval(interval)
            .keep_alive_timeout(timeout);
    }
    builder
        .lazy_with_connector(connector, authority)
        .shared(1024)
}

/// The host of a node with this release's code: a new one, or an old one that
/// isn't of 0.9.1.
#[derive(Clone)]
struct Node {
    host: &'static str,
    seed: u64,
    releases: Releases,
    /// Which of the two the node is of.
    version: DataVersion,
    store: InMemoryStore,
    /// The same store for whoever stands beside the node. The faults that are
    /// planned for the host don't hit there, and the calls aren't counted.
    without_faults: InMemoryStore,
    peer_file: std::path::PathBuf,
    stop: Arc<Notify>,
    starts: Arc<AtomicU64>,
    fleet: Fleet,
    journal: Journal,
    trace: Arc<Mutex<Trace>>,
}

impl Node {
    /// Run the node, and start it again when it couldn't start, as a platform
    /// does.
    async fn run(self) -> Result<(), Box<dyn Error>> {
        runs_as(self.version);
        let old = self.version == self.releases.old;
        if !old && !self.releases.begin_at_0_9_1() {
            tokio::time::sleep(NEW_NODES_JOIN.saturating_sub(elapsed())).await;
        }
        loop {
            if cannot_start(&self.without_faults, self.version).await {
                observe(&self.trace, format!("{} can't start any more", self.host));
                self.fleet.goes_down(self.host, elapsed());
                return std::future::pending().await;
            }
            let id = incarnation(
                self.seed,
                self.host,
                self.starts.fetch_add(1, Ordering::Relaxed),
            );
            self.fleet.runs(self.host, id);
            if old {
                self.journal.old_node_starts(id, self.host);
                let late = LateWrites {
                    host: self.host,
                    id,
                    store: self.without_faults.clone(),
                    new: self.releases.new,
                    journal: self.journal.clone(),
                    trace: Arc::clone(&self.trace),
                };
                tokio::spawn(late.repeat());
            }
            let served = serve_piped_node(
                self.store.clone(),
                sized().node_config(self.host, &self.peer_file)?,
                Some(dial(&self.fleet, self.host, Some(KEEP_ALIVE))),
                id,
                Arc::clone(&self.stop),
                || observe(&self.trace, format!("{} has started", self.host)),
            )
            .await;
            let Err(error) = served else {
                return Ok(());
            };
            observe(
                &self.trace,
                format!("{} exits and is started again: {error}", self.host),
            );
            tokio::time::sleep(RESTART_DELAY).await;
        }
    }
}
