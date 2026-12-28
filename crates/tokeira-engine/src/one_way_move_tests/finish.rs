//! From the last old heartbeat through the last read of the upgrade.
//! Only the work of the DSQL visibility pass and the older peers' refusal
//! of an unknown delivery phase are doubles. Nodes use their own edge,
//! ownership, outbound driver and controller connections over pipes.

use std::sync::{Mutex, OnceLock, Weak};

use async_trait::async_trait;
use prost::Message as _;
use tokeira_kernel::Command;
use tokeira_projection::{VisibilityPassOutcome, VisibilityPassReport};
use tokeira_runtime::TokeiraRuntime;
use tokeira_storage::{
    ChasmNodeRepository, CommitResult, ControlRepository, InMemoryChasmNodeStore, LeaseRepository,
    RunRepository, SharedForms, WorkerDeploymentRepository, dsql::codec, previous_release,
};
use tokeira_types::{IncarnationId, RunKey, data_version::DATA_VERSION};
use tokio::time::{interval_at, timeout};
use tokio_util::sync::CancellationToken;

use super::{
    fleet::{NewNode, lock},
    placement_cluster::PLACEMENT_INTERVAL,
    *,
};

mod activity;
mod calls;
mod control;
mod work;

use crate::storage_maintenance::ServingPass;
use control::{Block, Control, Log};
use work::Family;

const SECOND: Duration = Duration::from_secs(1);
const MINUTE: Duration = Duration::from_secs(60);
const HOUR: Duration = Duration::from_secs(3600);

#[async_trait]
trait Worker: Send + Sync {
    async fn submit(&self, key: RunKey, command: Command);
}

#[async_trait]
impl<R: RunRepository + 'static> Worker for TokeiraRuntime<R> {
    async fn submit(&self, key: RunKey, command: Command) {
        let result = self.submit(key, command).await.unwrap();
        assert!(matches!(result, CommitResult::Applied { .. }), "{result:?}");
    }
}

#[derive(Default, Debug)]
struct Pass {
    starts: Vec<(usize, Instant)>,
    reached: Vec<(usize, RunKey)>,
    cancelled: Vec<usize>,
    completions: usize,
    hold_first: bool,
}

#[derive(Clone)]
pub(crate) struct Probe {
    index: usize,
    store: InMemoryStore,
    roots: Arc<InMemoryChasmNodeStore>,
    worker: Arc<OnceLock<Weak<dyn Worker>>>,
    pass: Arc<Mutex<Pass>>,
}

tokio::task_local! {
    // Only construction of a node in this fleet supplies a pass. The
    // background task owns the observer after construction returns.
    static PROBE: Probe;
}

// Supply only the work of the pass. The engine decides which node runs
// it, when the gate opens and when the owner must stop.
pub(crate) enum TestPass {
    Dsql(ServingPass),
    Memory(Probe),
}

impl TestPass {
    pub(crate) fn run(
        &self,
        stop: CancellationToken,
        pages: tokio::sync::watch::Sender<u64>,
    ) -> std::pin::Pin<Box<dyn Future<Output = VisibilityPassReport> + Send>> {
        match self {
            Self::Dsql(pass) => Box::pin(pass.run(stop, pages)),
            Self::Memory(probe) => Box::pin(probe.clone().run(stop, pages)),
        }
    }
}

pub(crate) fn attach<R: RunRepository + LeaseRepository + 'static>(
    runtime: Arc<TokeiraRuntime<R>>,
    pass: Option<ServingPass>,
    roots: Arc<dyn ChasmNodeRepository>,
) -> (Option<TestPass>, Arc<dyn ChasmNodeRepository>) {
    let Ok(probe) = PROBE.try_with(Clone::clone) else {
        return (pass.map(TestPass::Dsql), roots);
    };
    assert!(pass.is_none());
    let worker: Arc<dyn Worker> = runtime;
    assert!(probe.worker.set(Arc::downgrade(&worker)).is_ok());
    let shared = probe.roots.clone();
    (Some(TestPass::Memory(probe)), shared)
}

impl Probe {
    async fn run(
        self,
        stop: CancellationToken,
        pages: tokio::sync::watch::Sender<u64>,
    ) -> VisibilityPassReport {
        let hold = {
            let mut pass = lock(&self.pass);
            pass.starts.push((self.index, Instant::now()));
            pass.hold_first && pass.starts.len() == 1
        };
        let mut runs = self
            .store
            .list_runs_for_namespace(tokeira_types::DEFAULT_NAMESPACE_ID)
            .await
            .unwrap();
        runs.sort();
        let position = lock(&self.pass).reached.len();
        for key in runs.into_iter().skip(position) {
            lock(&self.pass).reached.push((self.index, key));
            pages.send_modify(|count| *count += 1);
            if hold {
                stop.cancelled().await;
                lock(&self.pass).cancelled.push(self.index);
                return VisibilityPassReport {
                    outcome: VisibilityPassOutcome::Cancelled,
                    counts: Default::default(),
                };
            }
        }
        lock(&self.pass).completions += 1;
        VisibilityPassReport {
            outcome: VisibilityPassOutcome::Completed,
            counts: Default::default(),
        }
    }
}

struct Upgrade {
    fleet: Fleet,
    controllers: Vec<(Address, Arc<Controller>)>,
    control: Arc<Control>,
    probes: Vec<Probe>,
    roots: Arc<InMemoryChasmNodeStore>,
    pass: Arc<Mutex<Pass>>,
}

impl Upgrade {
    async fn new(previous: bool, controllers: usize) -> Self {
        let fleet = if previous {
            Fleet::of_previous_release().await
        } else {
            Fleet::of_this_release().await
        };
        let control = Arc::new(Control::default());
        let controllers = (0..controllers)
            .map(|_| {
                let address = Address::of_pipes();
                let controller = control.start(&fleet, &address);
                (address, controller)
            })
            .collect();
        Self {
            fleet,
            controllers,
            control,
            probes: vec![],
            roots: Arc::new(InMemoryChasmNodeStore::new()),
            pass: Arc::default(),
        }
    }

    async fn start(count: usize) -> Self {
        let mut u = Self::new(true, count).await;
        u.fleet.add_old_nodes(&u.controllers[0].0, 3).await;
        u.fleet.until_heard(3).await;
        for _ in 0..3 {
            u.add().await;
        }
        u
    }

    async fn add(&mut self) {
        let index = self.probes.len();
        let probe = Probe {
            index,
            store: self.fleet.store.clone(),
            roots: self.roots.clone(),
            worker: Arc::default(),
            pass: self.pass.clone(),
        };
        let address = &self.controllers.last().unwrap().0;
        PROBE
            .scope(probe.clone(), self.fleet.add_new_node(address))
            .await;
        self.probes.push(probe);
        if !self.fleet.old.is_empty() && !self.fleet.rows().finished {
            self.old_reads().await;
        }
    }

    async fn old_reads(&self) {
        let store = &self.fleet.store;
        let documents = store.namespace_documents().await;
        assert!(!documents.is_empty());
        for bytes in documents {
            let namespace = previous_release::decode_namespace(&bytes).unwrap();
            for deployment in store
                .list_all_for_namespace(namespace.namespace_id)
                .await
                .unwrap()
            {
                let bytes = codec::encode_worker_deployment(&deployment).unwrap();
                let read = previous_release::decode_worker_deployment(&bytes).unwrap();
                assert_eq!(
                    previous_release::encode_worker_deployment(&read).unwrap(),
                    bytes
                );
            }
        }
        for (key, root) in self.roots.scan_executions().await.unwrap() {
            let bytes = root.data.unwrap();
            let state = activity::ActivityState::decode(bytes.as_slice()).unwrap();
            assert_eq!(state.activity_id, key.business_id);
            // Reading alone passes over a field that 0.9.1 doesn't know, and
            // writing back drops it. That is allowed for what a worker's
            // pickup, a heartbeat, a failure and a start's links add (tags 42
            // to 47), whose loss the activity crate's `previous_release` tests.
            // None of these happens here, so nothing may be dropped.
            assert_eq!(state.encode_to_vec(), bytes, "{}", key.business_id);
        }
    }

    async fn moved(&self) {
        self.fleet.until_moved().await;
        self.waiting();
        self.old_reads().await;
    }

    fn waiting(&self) {
        assert!(!self.fleet.rows().finished);
        assert!(lock(&self.control.commits).is_empty());
        assert!(lock(&self.pass).starts.is_empty());
        for node in &self.fleet.new {
            assert_eq!(node.store.shared_forms().get(), SharedForms::Previous);
        }
    }

    async fn leave(&self, index: usize) -> Instant {
        self.old_reads().await;
        let fleet = &self.fleet;
        let id = fleet.old[index].node.id;
        fleet.end_old_node(index);
        fleet
            .until("the old node's last write", |fleet| {
                fleet
                    .rows()
                    .sightings
                    .iter()
                    .any(|r| r.node_id == id && !r.stream_open)
            })
            .await;
        self.old_reads().await;
        self.contact(id)
    }

    fn contact(&self, id: IncarnationId) -> Instant {
        let rows = self.fleet.rows();
        let row = rows.sightings.iter().find(|r| r.node_id == id).unwrap();
        Instant::now() - Duration::try_from(self.fleet.clock.now() - row.heard_at).unwrap()
    }

    async fn leave_all(&self) -> Instant {
        self.moved().await;
        // Leave enough time for both controllers to prove their own age
        // independently of the last node's two minutes of silence.
        self.leave(0).await;
        self.leave(1).await;
        at(self.fleet.new[0].started + 70 * SECOND).await;
        self.leave(2).await
    }

    async fn finish(&self, eligible: Instant) -> Instant {
        at(eligible - LOOK).await;
        self.waiting();
        timeout(
            PLACEMENT_INTERVAL + 2 * LOOK,
            self.fleet
                .until("the recorded finish", |f| f.rows().finished),
        )
        .await
        .expect("one placement interval");
        let commits = lock(&self.control.commits);
        assert_eq!(commits.len(), 1);
        let end = commits[0];
        assert!(
            (eligible..=eligible + PLACEMENT_INTERVAL).contains(&end),
            "{:?} after eligibility",
            end.saturating_duration_since(eligible)
        );
        end
    }

    async fn changed(&self, end: Instant) -> Instant {
        let all = |fleet: &Fleet| {
            fleet.new.iter().filter(|node| node.runs()).all(|node| {
                node.store.shared_forms().get() == SharedForms::Current
                    && matches!(
                        fleet.last_answer(node),
                        Some((_, ReadinessStatus::Ready, None))
                    )
            })
        };
        tokio::time::timeout_at(
            end + 5 * SECOND,
            self.fleet.until("all writers and readiness", all),
        )
        .await
        .unwrap();
        Instant::now()
    }

    fn owner(&self, shard: ShardId) -> usize {
        let owner = self.fleet.served_by(shard).unwrap();
        self.fleet.new.iter().position(|n| n.id == owner).unwrap()
    }

    fn reads(&self) -> Vec<usize> {
        self.fleet
            .new
            .iter()
            .map(|n| n.store.lease_calls(LeaseCall::ReadUpgrade))
            .collect()
    }
}

// The leases renew each second. Jump only between renewals, letting
// every ready writer and reader run before the next one.
async fn idle(duration: Duration) {
    for _ in 0..duration.as_secs() {
        tokio::time::advance(SECOND).await;
        tokio::task::yield_now().await;
    }
}

// Drive the same paused clock as the observer and the leases. A single
// advance across a heartbeat would manufacture an expiry.
async fn at(when: Instant) {
    if when > Instant::now() {
        interval_at(when, SECOND).tick().await;
    }
}

#[tokio::test(start_paused = true)]
async fn every_controller_restarts_before_the_end() {
    let mut u = Upgrade::start(2).await;
    let last = u.leave_all().await;
    at(last + MINUTE).await;
    for (_, controller) in &u.controllers {
        controller.stop().await;
    }
    let since = Instant::now();
    for (address, controller) in &mut u.controllers {
        *controller = u.control.start(&u.fleet, address);
    }
    let end = u.finish(since + 3 * MINUTE).await;
    u.changed(end).await;
}

#[tokio::test(start_paused = true)]
async fn an_upgrade_ends_by_itself() {
    let u = Upgrade::start(2).await;
    let f = &u.fleet;
    let earlier = work::Earlier::serve(f);
    u.all_calls(false).await;
    assert_eq!(u.roots.scan_executions().await.unwrap().len(), f.new.len());
    assert_eq!(
        f.store
            .list_all_for_namespace(tokeira_types::DEFAULT_NAMESPACE_ID)
            .await
            .unwrap()
            .len(),
        f.new.len()
    );

    // Hold the last old owner long enough for an exact start to meet it.
    f.old[2].next_release(placement_cluster::Trouble::Slow(8 * SECOND));
    f.until("the first sending shard", |f| {
        f.new.iter().any(|n| f.served_by(ShardId(0)) == Some(n.id))
    })
    .await;
    assert!(f.moved() < SHARDS);
    let mut families = Vec::new();
    for shard in every_shard() {
        f.until("a new parent owner", |f| {
            f.new.iter().any(|n| f.served_by(shard) == Some(n.id))
        })
        .await;
        let target = ShardId((shard.0 + 2) % SHARDS);
        let signal = (shard.0 == 1).then_some(ShardId(0));
        families.push(Family::begin(&u, shard, target, signal).await);
        u.old_reads().await;
    }
    assert!(!earlier.tries(ShardId(2)).is_empty());
    u.moved().await;
    u.all_calls(false).await;
    u.leave(0).await;
    u.all_calls(false).await;
    u.leave(1).await;
    at(f.new[0].started + 75 * SECOND).await;
    u.all_calls(false).await;
    let last = u.leave(2).await;
    at(last + 2 * MINUTE - 2 * LOOK).await;
    u.all_calls(false).await;
    let end = u.finish(last + 2 * MINUTE).await;
    let changed = u.changed(end).await;
    u.all_calls(true).await;
    assert!(end.elapsed() <= 5 * SECOND);
    let reads = u.reads();
    let owner = u.owner(ShardId(0));
    let began = {
        let pass = lock(&u.pass);
        assert_eq!(pass.starts.len(), 1);
        assert_eq!(pass.starts[0].0, owner);
        assert_eq!(pass.completions, 1);
        pass.starts[0].1
    };
    assert!(began >= end);
    fact(&format!(
        "last heartbeat to finish {:?}, finish to all nodes {:?}, finish to pass {:?}",
        end - last,
        changed - end,
        began - end
    ));
    idle(HOUR).await;
    assert_eq!(u.reads(), reads);
    assert_eq!(lock(&u.control.commits).as_slice(), &[end]);
    assert_eq!(lock(&u.pass).starts.len(), 1);
    let total = f.started_runs().await;
    assert_eq!(lock(&u.pass).reached.len(), total);
    assert_eq!(f.started_runs().await, 4 * SHARDS as usize);
    for family in &families {
        family.once(f).await;
    }
    work::signal(f, families[1].parent, families[0].parent).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_node_without_a_shard_holds_everything_back() {
    let (log, _guard) = Log::start();
    let u = Upgrade::start(1).await;
    u.moved().await;
    u.leave(0).await;
    u.leave(1).await;
    let since = Instant::now();
    u.all_calls(false).await;
    idle(HOUR).await;
    u.waiting();
    u.fleet.assert_new_nodes_have_every_shard();
    assert!(u.fleet.silences(since).is_empty());
    u.all_calls(false).await;
    assert!(log.count("no older node has been heard for two minutes") > 0);
    let last = u.leave(2).await;
    let end = u.finish(last + 2 * MINUTE).await;
    u.changed(end).await;
    u.all_calls(true).await;
}

#[tokio::test(start_paused = true)]
async fn a_failing_shard_a_free_shard_and_a_claim_hold_the_finish_back() {
    let u = Upgrade::start(1).await;
    let last = u.leave_all().await;
    at(last + MINUTE).await;
    for block in [Block::Failing, Block::Free, Block::Claim] {
        *lock(&u.control.block) = block;
        at(Instant::now() + 75 * SECOND).await;
        u.waiting();
    }
    // A free lease after the claim clears must restart the service minute.
    *lock(&u.control.block) = Block::Free;
    at(Instant::now() + 2 * PLACEMENT_INTERVAL).await;
    *lock(&u.control.block) = Block::None;
    let since = Instant::now();
    let end = u.finish(since + MINUTE).await;
    u.changed(end).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_node_whose_end_nobody_recorded() {
    let u = Upgrade::start(2).await;
    u.moved().await;
    u.leave(0).await;
    u.leave(1).await;
    let lost = &u.controllers[0].1;
    lost.end_passes();
    lost.store.plan_lease_fault(
        PlannedFault::next(
            LeaseCall::RecordSighting,
            CallFault::Hang { applied: false },
        )
        .until_lifted(),
    );
    let id = u.fleet.old[2].node.id;
    let last = u.contact(id);
    u.fleet.end_old_node(2);
    idle(18 * MINUTE).await;
    assert!(
        u.fleet
            .rows()
            .sightings
            .iter()
            .any(|r| r.node_id == id && r.stream_open)
    );
    let end = u.finish(last + 20 * MINUTE).await;
    u.changed(end).await;
}

/// The node that starts after the finish has the new forms from its first call,
/// if its start has read that the upgrade is finished. That read isn't shown
/// here. Only a start on DSQL makes one (`shared_forms_at_start`), and the
/// fixture gives each node what it would find. The storage crate's
/// `dsql_start_reads_each_state_of_an_upgrade` shows the read itself.
#[tokio::test(start_paused = true)]
async fn a_node_that_starts_during_and_after_the_finish() {
    let mut u = Upgrade::start(1).await;
    let last = u.leave_all().await;
    let eligible = last + 2 * MINUTE;
    at(eligible - SECOND).await;
    u.add().await;
    u.calls(3, false).await;
    let end = u.finish(eligible).await;
    u.add().await;
    u.calls(4, true).await;
    u.changed(end).await;
    u.calls(3, true).await;
    assert!(end.elapsed() <= 5 * SECOND);
}

#[tokio::test(start_paused = true)]
async fn a_node_that_cannot_read_the_store_keeps_the_older_form() {
    let u = Upgrade::start(1).await;
    let last = u.leave_all().await;
    let eligible = last + 2 * MINUTE;
    at(eligible - 10 * SECOND).await;
    let blocked = &u.fleet.new[0].store;
    let fault = PlannedFault::next(LeaseCall::ReadUpgrade, CallFault::Conflict).until_lifted();
    blocked.plan_lease_fault(fault.clone());
    let end = u.finish(eligible).await;
    at(end + 5 * SECOND).await;
    assert!(fault.has_hit());
    u.calls(0, false).await;
    u.calls(1, true).await;
    u.calls(2, true).await;
    at(eligible + 50 * SECOND).await;
    u.calls(0, false).await;
    u.read_new_writes().await;
    let reads = u.reads();
    fault.lift();
    timeout(
        5 * SECOND + LOOK,
        u.fleet.until("first good read", |_| {
            blocked.shared_forms().get() == SharedForms::Current
        }),
    )
    .await
    .unwrap();
    assert_eq!(u.reads()[0], reads[0] + 1);
    u.calls(0, true).await;
}

#[tokio::test(start_paused = true)]
async fn shard_0_moves_while_the_pass_runs() {
    let u = Upgrade::start(1).await;
    lock(&u.pass).hold_first = true;
    let last = u.leave_all().await;
    let end = u.finish(last + 2 * MINUTE).await;
    u.changed(end).await;
    let owner = u.owner(ShardId(0));
    assert_eq!(lock(&u.pass).reached.len(), 1);
    // The node gives its shards up and its process goes on. A process that
    // stops cancels the pass too, whatever becomes of the shard.
    let id = u.fleet.new[owner].id;
    assert!(u.controllers[0].1.state.mark_node_draining(id).await);
    u.fleet
        .until("pass resumed", |_| lock(&u.pass).completions == 1)
        .await;
    let next = u.owner(ShardId(0));
    assert_ne!(owner, next);
    let total = u.fleet.started_runs().await;
    let pass = lock(&u.pass);
    assert_eq!(pass.cancelled, [owner]);
    assert_eq!(
        pass.starts.iter().map(|s| s.0).collect::<Vec<_>>(),
        [owner, next]
    );
    assert_eq!(pass.reached.len(), total);
    assert_eq!(
        pass.reached
            .iter()
            .map(|r| r.1)
            .collect::<BTreeSet<_>>()
            .len(),
        total
    );
    assert_eq!(pass.reached[0].0, owner);
    assert!(pass.reached[1..].iter().all(|r| r.0 == next));
}

#[tokio::test(start_paused = true)]
async fn a_fleet_that_was_never_upgraded_notices_nothing() {
    let mut u = Upgrade::new(false, 1).await;
    let start = Instant::now();
    for index in 0..3 {
        u.add().await;
        u.calls(index, true).await;
    }
    u.fleet.until("all shards", |f| f.silent().is_empty()).await;
    assert!(start.elapsed() < MINUTE);
    at(start + 4 * MINUTE).await;
    // The memory stack asks about the migration prefix during construction
    // separately from the view task's single read.
    assert_eq!(u.reads(), [2; 3]);
    assert_eq!(
        u.controllers[0]
            .1
            .store
            .lease_calls(LeaseCall::FinishUpgrade),
        0
    );
}

#[tokio::test(start_paused = true)]
async fn the_finish_survives_a_lost_answer() {
    let (log, _guard) = Log::start();
    let u = Upgrade::start(1).await;
    *lock(&u.control.lose_reply) = true;
    let last = u.leave_all().await;
    let end = u.finish(last + 2 * MINUTE).await;
    let first = u.fleet.store.upgrade_time(DATA_VERSION).await.unwrap();
    assert_eq!(
        u.fleet.clock.now() - first,
        time::Duration::try_from(end.elapsed()).unwrap()
    );
    u.changed(end).await;
    at(end + 2 * MINUTE).await;
    assert_eq!(u.fleet.store.upgrade_time(DATA_VERSION).await, Some(first));
    assert!(!*lock(&u.control.lose_reply));
    assert_eq!(lock(&u.control.commits).as_slice(), &[end]);
    assert!(u.fleet.rows().finished);
    assert_eq!(log.count("could not record the end of the upgrade"), 1);
    assert_eq!(log.count("upgrade is finished"), 1);
    assert_eq!(
        u.controllers[0]
            .1
            .store
            .lease_calls(LeaseCall::FinishUpgrade),
        1
    );
    u.all_calls(true).await;
}

impl Upgrade {
    async fn read_new_writes(&self) {
        for document in self.fleet.store.namespace_documents().await {
            let ns = tokeira_storage::decode_namespace_document(&document).unwrap();
            for record in self
                .fleet
                .store
                .list_all_for_namespace(ns.namespace_id)
                .await
                .unwrap()
            {
                let bytes = codec::encode_worker_deployment(&record).unwrap();
                assert_eq!(codec::decode_worker_deployment(&bytes).unwrap(), record);
            }
        }
        for (key, root) in self.roots.scan_executions().await.unwrap() {
            let state =
                tokeira_chasm_activity::ActivityState::decode(root.data.unwrap().as_slice())
                    .unwrap();
            assert_eq!(state.activity_id, key.business_id);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn waiting_work_does_not_wait_for_the_last_shard() {
    let mut u = Upgrade::new(true, 1).await;
    let address = u.controllers[0].0.clone();
    let older = Address::of_pipes();
    // This node can renew its two leases but cannot hear a controller.
    // No previous controller can take a newly released shard back for it.
    u.fleet.add_old_node(&address, (0..9).map(ShardId)).await;
    u.fleet.add_old_node(&address, (9..30).map(ShardId)).await;
    u.fleet.add_old_node(&older, (30..32).map(ShardId)).await;
    u.fleet.until_heard(2).await;
    // 0.9.1 releases in order. The tenth release waits for six attempts
    // (initial, then after 2, 4, 8, 16 and 32 seconds), well before the next.
    u.fleet.old[1].next_release(placement_cluster::Trouble::Slow(85 * SECOND));
    u.fleet.old[1].next_release(placement_cluster::Trouble::Slow(6 * SECOND));
    let earlier = work::Earlier::serve(&u.fleet);
    for _ in 0..3 {
        u.add().await;
    }
    let f = &u.fleet;
    f.until("nine shards on this release", |f| {
        f.moved() == 9 && f.silent().is_empty()
    })
    .await;
    let to = ShardId(9);
    let family = Family::begin(&u, ShardId(0), to, None).await;
    f.until("six refusals", |_| earlier.tries(to).len() >= 6)
        .await;
    let tries = earlier.tries(to);
    for (i, pair) in tries.windows(2).enumerate() {
        assert!(pair[1] - pair[0] >= SECOND * (2 << i), "{tries:?}");
    }
    assert!(family.child(f).await.is_none());
    f.until("the receiver serves", |f| {
        f.new.iter().any(|n| f.served_by(to) == Some(n.id))
    })
    .await;
    assert_eq!(f.moved(), 10);
    let served = Instant::now();
    assert!(served - tries[5] < 59 * SECOND);
    timeout(5 * SECOND, async {
        while family.child(f).await.is_none() {
            f.look().await;
        }
    })
    .await
    .expect("the receiver's move must shorten the 64 second retry");
    fact(&format!(
        "tenth shard to child start {:?}",
        served.elapsed()
    ));
    f.until("two shards left", |f| f.moved() == 30).await;
    idle(HOUR).await;
    assert_eq!(
        f.old[2].node.owned(),
        BTreeSet::from([ShardId(30), ShardId(31)])
    );
    u.waiting();
    u.old_reads().await;
    family.once(f).await;
    older.lead_to(&u.controllers[0].1);
    u.moved().await;
    family.once(f).await;
}
