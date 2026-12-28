//! A node's takes, with the real runtime taking the shards.
//!
//! The runtime works on an in-memory store whose preparations, lease
//! statements, recovery reads and lease releases each wait until the test lets
//! them go, so a test chooses how far every take has come when a directive
//! arrives, a stream ends or the node stops.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex, RwLock},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use buffa::EnumValue;
use proptest::prelude::*;
use tokeira_proto::connect::tokeira::internal::controller::v1::{
    LastTake, NodeDrainState, RuntimeHeartbeat, TakeResult,
};
use tokeira_storage::{
    InMemoryStore, LeaseOutcome, LeaseRepository,
    test_hooks::{
        ResourceKey, StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook,
        StoreOutcome, TaskKey, in_task, repository::HookedRepository,
    },
};
use tokeira_types::{IncarnationId, NodeEndpoint, RandomIdentities, ShardEpoch, ShardId};
use tokio::{sync::oneshot, time::Instant};
use tokio_util::sync::CancellationToken;

use super::{
    ConnectionHeadroom, HeartbeatInputs, MembershipClient, MembershipConfig, MembershipEnd,
    MembershipShardLifecycle, TakeEnd,
    test_stream::{TestController, TestStream, outcomes_of, pass, settle},
};
use crate::{
    LaneConfig, NexusEndpointRegistry, NoopNexusHttpClient, RuntimeDrain, RuntimeDrainState,
    RuntimeShutdownHandle, SHARDS_RECOVERED_AT_ONCE, ShardOwner, TokeiraRuntime,
    construction::RuntimeConstruction,
};

type Runtime = TokeiraRuntime<HookedRepository<InMemoryStore>>;

/// Another node, which takes shards behind the back of the one under test.
const OTHER: &str = "another-node";
const HEARTBEAT: Duration = Duration::from_secs(5);
const SHORTEST_WAIT: Duration = Duration::from_secs(1);
const LONGEST_WAIT: Duration = Duration::from_secs(30);
/// As long as the store may be silent before a take gives up on it, or nearly.
const WITHIN_LIMIT: Duration = Duration::from_secs(3);

const SERVES: TakeResult = TakeResult::TAKE_RESULT_SERVES;
const FAILED: TakeResult = TakeResult::TAKE_RESULT_FAILED;
const REFUSED: TakeResult = TakeResult::TAKE_RESULT_REFUSED;

/// Where a take or a release waits for the test.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Point {
    /// What the store does before the first take of a release.
    Preparation,
    /// The lease statement, before it reaches the store.
    Statement,
    /// The first read of the recovery sweep.
    Sweep,
    /// The release of the lease, before it reaches the store.
    Release,
}

/// Holds the store calls of takes and releases until the test lets them go.
///
/// Its store is one that no node of this release has prepared yet. As DSQL
/// does, it refuses every lease statement until one take has prepared it.
#[derive(Debug)]
struct Gate {
    state: Mutex<GateState>,
}

#[derive(Debug)]
struct GateState {
    holds: BTreeSet<Point>,
    prepared: bool,
    waiting: BTreeMap<(ShardId, Point), oneshot::Sender<StoreDecision>>,
    reached: BTreeMap<(ShardId, Point), usize>,
    /// Releases of a shard that fail from now on, however often it is tried.
    refuses_release: BTreeSet<ShardId>,
    /// Shards whose latest release hasn't been applied.
    unreleased: BTreeSet<ShardId>,
}

impl Gate {
    fn new(holds: impl IntoIterator<Item = Point>) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(GateState {
                holds: holds.into_iter().collect(),
                prepared: false,
                waiting: BTreeMap::new(),
                reached: BTreeMap::new(),
                refuses_release: BTreeSet::new(),
                unreleased: BTreeSet::new(),
            }),
        })
    }

    /// The calls that wait now. One whose take has dropped it is gone.
    fn waiting(&self) -> Vec<(ShardId, Point)> {
        let mut state = self.state.lock().unwrap();
        state.waiting.retain(|_, waiting| !waiting.is_closed());
        state.waiting.keys().copied().collect()
    }

    fn reached(&self, shard: u32, point: Point) -> usize {
        let state = self.state.lock().unwrap();
        state
            .reached
            .get(&(ShardId(shard), point))
            .copied()
            .unwrap_or_default()
    }

    fn answer(&self, shard: ShardId, point: Point, decision: StoreDecision) {
        let waiting = self.state.lock().unwrap().waiting.remove(&(shard, point));
        waiting
            .unwrap_or_else(|| panic!("{point:?} of {shard:?} doesn't wait"))
            .send(decision)
            .unwrap_or_else(|_| panic!("{point:?} of {shard:?} was dropped"));
    }

    fn go(&self, shard: u32, point: Point) {
        self.answer(ShardId(shard), point, StoreDecision::Apply);
    }

    /// Refuse the call before it reaches the store.
    fn refuse(&self, shard: u32, point: Point) {
        self.answer(
            ShardId(shard),
            point,
            StoreDecision::Fault(StoreFault::TimeoutBeforeApply),
        );
    }

    fn refuse_releases(&self, shard: u32, refuse: bool) {
        let mut state = self.state.lock().unwrap();
        if refuse {
            state.refuses_release.insert(ShardId(shard));
        } else {
            state.refuses_release.remove(&ShardId(shard));
        }
    }

    /// Hold nothing from now on, and let everything go that waits.
    fn open(&self) {
        let waiting = {
            let mut state = self.state.lock().unwrap();
            state.holds.clear();
            state.refuses_release.clear();
            std::mem::take(&mut state.waiting)
        };
        for (_, waiting) in waiting {
            let _ = waiting.send(StoreDecision::Apply);
        }
    }
}

/// The point that a store call belongs to, and its shard.
fn point_of(call: &StoreCall) -> Option<(ShardId, Point)> {
    let point = match &*call.method {
        // It covers every shard and so names none. The take that asks is told
        // by its task.
        "prepare_to_take" => return Some((shard_of(&call.key.task), Point::Preparation)),
        "try_acquire_bundle" => Point::Statement,
        "list_recovery_candidates_for_shard" => Point::Sweep,
        "relinquish_bundle" => Point::Release,
        _ => return None,
    };
    let shard = call.resources.iter().find_map(|resource| match resource {
        ResourceKey::Shard(shard) => Some(*shard),
        _ => None,
    });
    Some((shard.expect("each of these calls names its shard"), point))
}

/// The name of a take's or a release's task, which says for which shard it is.
fn task_of(shard: ShardId, call: usize) -> TaskKey {
    TaskKey::root(format!("{}/{call}", shard.0))
}

fn shard_of(task: &TaskKey) -> ShardId {
    let (shard, _) = task.0[0]
        .label
        .split_once('/')
        .expect("only takes and releases prepare the store");
    ShardId(shard.parse().expect("a task's name begins with its shard"))
}

#[async_trait]
impl StoreHook for Gate {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        let Some((shard, point)) = point_of(call) else {
            return StoreDecision::Apply;
        };
        let decided = {
            let mut state = self.state.lock().unwrap();
            *state.reached.entry((shard, point)).or_default() += 1;
            if point == Point::Statement && !state.prepared {
                return StoreDecision::Fault(StoreFault::TimeoutBeforeApply);
            }
            if point == Point::Release {
                // Until it is applied. The node may give up waiting for that.
                state.unreleased.insert(shard);
                if state.refuses_release.contains(&shard) {
                    return StoreDecision::Fault(StoreFault::TimeoutBeforeApply);
                }
            }
            if !state.holds.contains(&point) {
                return StoreDecision::Apply;
            }
            let (decide, decided) = oneshot::channel();
            state.waiting.insert((shard, point), decide);
            decided
        };
        decided.await.expect("the test answers every call it holds")
    }

    fn after(&self, call: &StoreCall, completion: &StoreCompletion) {
        if completion.outcome != StoreOutcome::Applied {
            return;
        }
        let mut state = self.state.lock().unwrap();
        match point_of(call) {
            Some((_, Point::Preparation)) => state.prepared = true,
            Some((shard, Point::Release)) => {
                state.unreleased.remove(&shard);
            }
            _ => {}
        }
    }

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

/// The runtime under test. Gives each take and release the task identity that
/// the hooked store asks for, and watches which of them are under way.
#[derive(Debug)]
struct Watched {
    runtime: Arc<Runtime>,
    seen: Mutex<Seen>,
}

#[derive(Debug, Default)]
struct Seen {
    taking: BTreeSet<ShardId>,
    releasing: BTreeSet<ShardId>,
    /// How many takes have begun.
    begun: usize,
    calls: usize,
}

impl Seen {
    fn begin(&mut self, shard: ShardId, take: bool) -> TaskKey {
        assert!(
            !self.taking.contains(&shard) && !self.releasing.contains(&shard),
            "{shard:?} has two tasks"
        );
        if take {
            self.taking.insert(shard);
            self.begun += 1;
            assert!(self.taking.len() <= SHARDS_RECOVERED_AT_ONCE.get());
        } else {
            self.releasing.insert(shard);
        }
        self.calls += 1;
        task_of(shard, self.calls)
    }
}

#[async_trait]
impl MembershipShardLifecycle for Watched {
    async fn take_shard(&self, shard_id: ShardId, end: CancellationToken) -> TakeEnd {
        let key = self.seen.lock().unwrap().begin(shard_id, true);
        let taken = in_task(key, self.runtime.take_shard(shard_id, end)).await;
        self.seen.lock().unwrap().taking.remove(&shard_id);
        taken
    }

    async fn relinquish_shard(&self, shard_id: ShardId) -> Result<()> {
        let key = self.seen.lock().unwrap().begin(shard_id, false);
        let released = in_task(
            key,
            MembershipShardLifecycle::relinquish_shard(self.runtime.as_ref(), shard_id),
        )
        .await;
        self.seen.lock().unwrap().releasing.remove(&shard_id);
        released
    }

    fn heartbeat_inputs(
        &self,
        available_connections: u32,
        connection_rate_headroom: f32,
    ) -> HeartbeatInputs {
        self.runtime
            .heartbeat_inputs(available_connections, connection_rate_headroom)
    }
}

#[derive(Debug)]
struct NoHeadroom;

impl ConnectionHeadroom for NoHeadroom {
    fn available_connections(&self) -> u32 {
        0
    }
}

/// A node, the store it shares with [`OTHER`], and the controller that the test
/// plays.
struct Node {
    store: InMemoryStore,
    gate: Arc<Gate>,
    watched: Arc<Watched>,
    owner: Arc<RwLock<ShardOwner>>,
    drain: Arc<RuntimeDrain>,
    name: String,
    tasks: RuntimeShutdownHandle,
    controller: TestController,
}

impl Node {
    async fn start(shard_count: u32, gate: Arc<Gate>) -> Self {
        Self::start_on(
            InMemoryStore::with_shard_count(shard_count),
            shard_count,
            gate,
        )
        .await
    }

    async fn start_on(store: InMemoryStore, shard_count: u32, gate: Arc<Gate>) -> Self {
        let node_id = IncarnationId::new();
        let name = node_id.to_string();
        let endpoint = NodeEndpoint {
            host: "127.0.0.1".to_owned(),
            port: 7233,
        };
        let tasks = RuntimeShutdownHandle::manual();
        let repo = Arc::new(HookedRepository::new(
            store.clone(),
            Arc::clone(&gate) as Arc<dyn StoreHook>,
        ));
        let runtime = in_task(TaskKey::root("construction"), async {
            Arc::new(TokeiraRuntime::new_with_construction(
                repo,
                1,
                LaneConfig {
                    controller_managed_placement: true,
                    ..Default::default()
                },
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
                NexusEndpointRegistry::default(),
                Arc::new(NoopNexusHttpClient),
                Default::default(),
                shard_count,
                name.clone(),
                endpoint.as_authority(),
                false,
                None,
                tokeira_clock::system_clock(),
                RuntimeConstruction::manual(Arc::new(RandomIdentities), tasks.clone()),
            ))
        })
        .await;
        let owner = runtime.shard_ownership();
        let drain = runtime.runtime_drain();
        let watched = Arc::new(Watched {
            runtime,
            seen: Mutex::default(),
        });
        let client = MembershipClient::new(
            MembershipConfig {
                controller_endpoint: "http://127.0.0.1:7240".to_owned(),
                heartbeat_interval: HEARTBEAT,
                reconnect_base_delay: SHORTEST_WAIT,
                reconnect_max_delay: LONGEST_WAIT,
                node_id,
                node_endpoint: endpoint,
                zone: None,
                version: "test".to_owned(),
                build_id: "test".to_owned(),
            },
            Arc::clone(&watched) as Arc<dyn MembershipShardLifecycle>,
            Arc::clone(&owner),
            Arc::clone(&drain),
            Arc::new(NoHeadroom),
        );
        Self {
            store,
            gate,
            watched,
            owner,
            drain,
            name,
            tasks,
            controller: TestController::start(client),
        }
    }

    /// The owner that each shard's lease names, without the free ones.
    async fn holders(&self) -> BTreeMap<ShardId, String> {
        self.store
            .list_bundle_leases()
            .await
            .unwrap()
            .into_iter()
            .filter(|lease| !lease.is_free())
            .filter_map(|lease| Some((lease.bundle_id, lease.owner_node_id?)))
            .collect()
    }

    /// The shards whose lease names this node.
    async fn held(&self) -> Vec<u32> {
        self.holders()
            .await
            .into_iter()
            .filter(|(_, holder)| *holder == self.name)
            .map(|(shard, _)| shard.0)
            .collect()
    }

    fn owned(&self) -> BTreeSet<ShardId> {
        self.owner.read().unwrap().owned_shards().collect()
    }

    fn serving(&self) -> BTreeSet<ShardId> {
        self.owner.read().unwrap().active_shards().collect()
    }

    fn taking(&self) -> BTreeSet<ShardId> {
        self.watched.seen.lock().unwrap().taking.clone()
    }

    fn releasing(&self) -> BTreeSet<ShardId> {
        self.watched.seen.lock().unwrap().releasing.clone()
    }

    fn begun(&self) -> usize {
        self.watched.seen.lock().unwrap().begun
    }

    /// Take the shard's lease for [`OTHER`], whoever holds it.
    async fn lose(&self, shard: u32) {
        let shard = ShardId(shard);
        let held = self
            .store
            .list_bundle_leases()
            .await
            .unwrap()
            .into_iter()
            .find(|lease| lease.bundle_id == shard && !lease.is_free());
        if let Some(lease) = held {
            let released = self
                .store
                .relinquish_bundle(shard, lease.owner_node_id.unwrap(), lease.epoch)
                .await
                .unwrap();
            assert!(matches!(released, LeaseOutcome::Acquired { .. }));
        }
        let taken = self
            .store
            .try_acquire_bundle(shard, OTHER.to_owned(), "127.0.0.1:7234".to_owned())
            .await
            .unwrap();
        assert!(matches!(taken, LeaseOutcome::Acquired { .. }));
    }

    /// Release the shard's lease that [`OTHER`] holds.
    async fn give_back(&self, shard: u32) {
        let shard = ShardId(shard);
        let epoch: ShardEpoch = self
            .store
            .list_bundle_leases()
            .await
            .unwrap()
            .into_iter()
            .find(|lease| lease.bundle_id == shard)
            .expect("the other node holds the shard")
            .epoch;
        let released = self
            .store
            .relinquish_bundle(shard, OTHER.to_owned(), epoch)
            .await
            .unwrap();
        assert!(matches!(released, LeaseOutcome::Acquired { .. }));
    }

    /// End the client and the runtime's tasks.
    async fn end(self) {
        self.gate.open();
        self.controller.shutdown.cancel();
        let _ = self.controller.run.await;
        self.tasks.begin_shutdown();
    }
}

fn drain_state(heartbeat: &RuntimeHeartbeat) -> NodeDrainState {
    match heartbeat.drain_state {
        EnumValue::Known(state) => state,
        EnumValue::Unknown(state) => panic!("unknown drain state {state}"),
    }
}

/// The shard and result of each outcome.
fn results(outcomes: &[(u32, TakeResult, String)]) -> Vec<(u32, TakeResult)> {
    outcomes
        .iter()
        .map(|(shard, result, _)| (*shard, *result))
        .collect()
}

/// While ten sweeps wait for their first answers, heartbeats still list
/// both those takes and the ones waiting for a place.
#[tokio::test(start_paused = true)]
async fn sweeps_that_never_end_hold_up_nothing() {
    let gate = Gate::new([Point::Sweep]);
    let mut node = Node::start(12, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&(0..12).collect::<Vec<_>>(), &[]);
    settle().await;
    assert_eq!(node.taking(), (0..10).map(ShardId).collect());

    for _ in 0..5 {
        pass(HEARTBEAT).await;
        let heartbeats = stream.arrived().await;
        let last = heartbeats
            .last()
            .expect("a heartbeat leaves at each interval");
        assert_eq!(last.taking_bundles, (0..12).collect::<Vec<_>>());
        assert_eq!(last.owned_bundles, (0..10).collect::<Vec<_>>());
        assert!(last.serving_bundles.is_empty());
    }

    // One failure ends its own take and gives its place to the next.
    gate.refuse(4, Point::Sweep);
    let (outcomes, heartbeat) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(4, FAILED)]);
    assert_eq!(
        heartbeat.last_take,
        EnumValue::Known(LastTake::LAST_TAKE_FAILED)
    );
    settle().await;
    assert_eq!(
        node.taking(),
        (0..11).filter(|shard| *shard != 4).map(ShardId).collect()
    );
    gate.go(7, Point::Sweep);
    let (outcomes, heartbeat) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(7, SERVES)]);
    assert_eq!(heartbeat.serving_bundles, [7]);
    node.end().await;
}

/// The outcome answers the offer, also when the shard is gone again by the time
/// a stream can carry it.
#[tokio::test(start_paused = true)]
async fn an_outcome_is_reported_after_the_shard_is_lost_again() {
    let gate = Gate::new([Point::Sweep]);
    let mut node = Node::start(4, gate.clone()).await;
    let stream = node.controller.stream().await;
    stream.place(&[2], &[]);
    settle().await;
    stream.fail();
    settle().await;
    gate.go(2, Point::Sweep);
    settle().await;
    assert_eq!(node.serving(), [ShardId(2)].into());
    node.lose(2).await;

    // The renewer asks each second, and the next stream opens after one.
    let mut stream = node.controller.stream().await;
    let first = stream.heartbeat().await;
    assert_eq!(results(&outcomes_of(&first)), [(2, SERVES)]);
    pass(HEARTBEAT).await;
    let last = stream.arrived().await.pop().expect("a heartbeat");
    assert!(last.serving_bundles.is_empty());
    assert!(last.owned_bundles.is_empty());
    assert!(last.take_outcomes.is_empty());
    node.end().await;
}

/// The controller repeats an offer until it has seen the lease. A second take
/// would start the recovery over, and the shard would be silent meanwhile.
#[tokio::test(start_paused = true)]
async fn a_repeated_offer_of_a_serving_shard_leaves_it_alone() {
    let gate = Gate::new([]);
    let mut node = Node::start(4, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&[1], &[]);
    stream.outcomes(1).await;
    let before = node.owner.read().unwrap().acquisition(ShardId(1)).unwrap();
    let asked = [Point::Statement, Point::Sweep].map(|point| gate.reached(1, point));

    stream.place(&[1], &[]);
    let (outcomes, _) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(1, SERVES)]);
    let after = node.owner.read().unwrap().acquisition(ShardId(1)).unwrap();
    assert_eq!(after.generation, before.generation);
    assert!(!before.cancel.is_cancelled());
    assert_eq!(
        [Point::Statement, Point::Sweep].map(|point| gate.reached(1, point)),
        asked
    );
    node.end().await;
}

/// A drain that meets a take at each point it can have reached: the take ends,
/// its shard's lease is free, and the node isn't safe before both are true.
#[tokio::test(start_paused = true)]
async fn a_drain_ends_a_take_wherever_it_is() {
    #[derive(Clone, Copy, Debug)]
    enum Reached {
        Active,
        Waiting,
        Preparation,
        StatementGranted,
        StatementRejected,
        StatementFailed,
        Sweep,
    }
    for reached in [
        Reached::Active,
        Reached::Waiting,
        Reached::Preparation,
        Reached::StatementGranted,
        Reached::StatementRejected,
        Reached::StatementFailed,
        Reached::Sweep,
    ] {
        let gate = Gate::new(match reached {
            Reached::Active => vec![],
            Reached::Waiting | Reached::Sweep => vec![Point::Sweep],
            Reached::Preparation => vec![Point::Preparation],
            _ => vec![Point::Statement],
        });
        let mut node = Node::start(11, gate.clone()).await;
        let mut stream = node.controller.stream().await;
        if matches!(reached, Reached::StatementRejected) {
            node.lose(10).await;
        }
        if matches!(reached, Reached::Waiting) {
            stream.place(&(0..10).collect::<Vec<_>>(), &[]);
        }
        stream.place(&[10], &[]);
        settle().await;
        let begun = node.begun();
        stream.arrived().await;

        stream.drain();
        settle().await;
        let answered = match reached {
            Reached::Active | Reached::Waiting | Reached::Preparation | Reached::Sweep => {
                stream.arrived().await.pop().expect("a heartbeat")
            }
            // Only the answer of the statement says whether the node holds the
            // shard, so it waits for it.
            Reached::StatementGranted | Reached::StatementRejected | Reached::StatementFailed => {
                let heartbeat = stream.arrived().await.pop().expect("a heartbeat");
                assert_eq!(
                    drain_state(&heartbeat),
                    NodeDrainState::NODE_DRAIN_STATE_DRAINING
                );
                assert_eq!(heartbeat.taking_bundles, [10]);
                // The one outcome will answer this offer too.
                stream.place(&[10], &[]);
                pass(WITHIN_LIMIT).await;
                assert_eq!(node.drain.state(), RuntimeDrainState::Draining);
                for heartbeat in stream.arrived().await {
                    assert!(outcomes_of(&heartbeat).is_empty(), "{reached:?}");
                    assert_eq!(heartbeat.taking_bundles, [10]);
                }
                if matches!(reached, Reached::StatementFailed) {
                    gate.refuse(10, Point::Statement);
                } else {
                    gate.go(10, Point::Statement);
                }
                settle().await;
                let heartbeat = stream.arrived().await.pop().expect("a heartbeat");
                assert_eq!(
                    results(&outcomes_of(&heartbeat)),
                    [(
                        10,
                        if matches!(reached, Reached::StatementFailed) {
                            FAILED
                        } else {
                            REFUSED
                        }
                    )]
                );
                heartbeat
            }
        };
        assert_eq!(
            drain_state(&answered),
            NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE,
            "{reached:?}"
        );
        assert!(answered.taking_bundles.is_empty());
        assert!(node.held().await.is_empty(), "{reached:?}");
        assert!(node.owned().is_empty());

        // Every later offer is refused, and nothing begins.
        stream.place(&[3], &[]);
        let (outcomes, heartbeat) = stream.outcomes(1).await;
        assert_eq!(results(&outcomes), [(3, REFUSED)]);
        assert_eq!(
            drain_state(&heartbeat),
            NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE
        );
        assert_eq!(node.begun(), begun);
        if matches!(reached, Reached::Preparation) {
            assert_eq!(gate.reached(10, Point::Statement), 0);
        }
        if matches!(reached, Reached::StatementRejected) {
            assert_eq!(node.holders().await[&ShardId(10)], OTHER);
        }
        node.end().await;
    }
}

/// A shard whose release fails goes on serving, and the node tries again with
/// the next heartbeat.
#[tokio::test(start_paused = true)]
async fn a_release_that_fails_during_a_drain_is_tried_again() {
    let gate = Gate::new([]);
    let mut node = Node::start(4, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&[0, 1, 2], &[]);
    stream.outcomes(3).await;
    gate.refuse_releases(1, true);

    stream.drain();
    settle().await;
    let tried = gate.reached(1, Point::Release);
    assert_eq!(node.held().await, [1], "the others don't wait for it");
    assert_eq!(node.serving(), [ShardId(1)].into());
    assert_eq!(node.drain.state(), RuntimeDrainState::Draining);
    gate.refuse_releases(1, false);
    stream.arrived().await;
    settle().await;
    assert_eq!(gate.reached(1, Point::Release), tried);

    pass(HEARTBEAT).await;
    assert_eq!(gate.reached(1, Point::Release), tried + 1);
    assert!(node.held().await.is_empty());
    let last = stream.arrived().await.pop().expect("a heartbeat");
    assert_eq!(
        drain_state(&last),
        NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE
    );
    node.end().await;
}

/// The controller takes back a shard before the node serves it: one whose take
/// is under way, and one that still waits for a place.
#[tokio::test(start_paused = true)]
async fn relinquishing_a_shard_that_is_being_taken_ends_the_take() {
    let gate = Gate::new([Point::Sweep]);
    let mut node = Node::start(12, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&(0..11).collect::<Vec<_>>(), &[]);
    settle().await;

    stream.place(&[], &[3, 10]);
    let (mut outcomes, _) = stream.outcomes(2).await;
    outcomes.sort_unstable_by_key(|(shard, _, _)| *shard);
    assert_eq!(results(&outcomes), [(3, REFUSED), (10, REFUSED)]);
    settle().await;
    assert_eq!(
        node.held().await,
        (0..10).filter(|shard| *shard != 3).collect::<Vec<_>>()
    );
    assert_eq!(gate.reached(10, Point::Statement), 0);

    // The shard can be taken again.
    stream.place(&[3], &[]);
    settle().await;
    gate.go(3, Point::Sweep);
    let (outcomes, _) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(3, SERVES)]);
    node.end().await;
}

/// The path that a controller's offer takes prepares the store itself. Nothing
/// else on such a node does.
#[tokio::test(start_paused = true)]
async fn the_first_take_prepares_the_store() {
    let gate = Gate::new([Point::Preparation]);
    let node = Node::start(1, gate.clone()).await;
    let take = || {
        let watched = Arc::clone(&node.watched);
        tokio::spawn(async move {
            watched
                .take_shard(ShardId(0), CancellationToken::new())
                .await
        })
    };

    let failed = take();
    settle().await;
    gate.refuse(0, Point::Preparation);
    assert!(matches!(failed.await.unwrap(), TakeEnd::Failed(_)));
    assert_eq!(gate.reached(0, Point::Statement), 0);
    assert!(node.holders().await.is_empty());

    let taken = take();
    settle().await;
    gate.go(0, Point::Preparation);
    let taken = taken.await.unwrap();
    assert!(matches!(taken, TakeEnd::Serves), "{taken:?}");
    assert_eq!(node.held().await, [0]);
    node.end().await;
}

/// The first takes of a release wait while the store is prepared, which can take
/// a while and can be refused. No lease is asked for before it is done.
#[tokio::test(start_paused = true)]
async fn a_take_waits_for_the_stores_preparation_and_fails_with_it() {
    let gate = Gate::new([Point::Preparation]);
    let mut node = Node::start(4, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    // The next heartbeat then leaves while the takes still wait.
    pass(HEARTBEAT - WITHIN_LIMIT).await;
    stream.place(&[0, 1, 2], &[]);
    settle().await;
    stream.arrived().await;
    pass(WITHIN_LIMIT).await;
    let last = stream.arrived().await.pop().expect("a heartbeat");
    assert_eq!(last.taking_bundles, [0, 1, 2]);
    assert!(last.owned_bundles.is_empty());

    stream.place(&[], &[2]);
    let (outcomes, _) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(2, REFUSED)]);
    gate.refuse(0, Point::Preparation);
    let (outcomes, _) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(0, FAILED)]);
    assert!(!outcomes[0].2.is_empty(), "the controller learns why");
    assert!((0..3).all(|shard| gate.reached(shard, Point::Statement) == 0));
    gate.go(1, Point::Preparation);
    let (outcomes, _) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(1, SERVES)]);
    assert_eq!(node.held().await, [1]);

    // The next offer of the shard prepares the store afresh.
    stream.place(&[0], &[]);
    settle().await;
    gate.go(0, Point::Preparation);
    let (outcomes, _) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(0, SERVES)]);
    node.end().await;
}

/// A store that falls silent ends a take before the controller, which offers
/// every five seconds, comes back to the shard, and that offer begins afresh.
#[tokio::test(start_paused = true)]
async fn a_take_without_an_answer_fails_before_the_next_offer() {
    for silent in [Point::Preparation, Point::Statement] {
        let gate = Gate::new([silent]);
        let mut node = Node::start(4, gate.clone()).await;
        let mut stream = node.controller.stream().await;
        stream.place(&[1], &[]);
        settle().await;
        assert_eq!(gate.waiting(), [(ShardId(1), silent)]);
        pass(Duration::from_millis(4_900)).await;
        let (outcomes, heartbeat) = stream.outcomes(1).await;
        assert_eq!(results(&outcomes), [(1, FAILED)]);
        assert!(!outcomes[0].2.is_empty(), "the controller learns why");
        assert!(heartbeat.taking_bundles.is_empty());
        assert!(gate.waiting().is_empty(), "nobody waits for {silent:?}");

        stream.place(&[1], &[]);
        settle().await;
        gate.go(1, silent);
        let (outcomes, _) = stream.outcomes(1).await;
        assert_eq!(results(&outcomes), [(1, SERVES)]);
        assert_eq!(node.held().await, [1]);
        node.end().await;
    }
}

/// A release that the store doesn't answer is asked for again a second later,
/// because its shard is silent meanwhile.
#[tokio::test(start_paused = true)]
async fn a_release_without_an_answer_is_asked_for_again() {
    let gate = Gate::new([Point::Release]);
    let mut node = Node::start(4, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&[1], &[]);
    stream.outcomes(1).await;
    stream.place(&[], &[1]);
    settle().await;
    assert_eq!(gate.reached(1, Point::Release), 1);

    pass(Duration::from_millis(1_100)).await;
    assert_eq!(gate.reached(1, Point::Release), 2);
    gate.go(1, Point::Release);
    settle().await;
    assert!(node.held().await.is_empty());
    assert!(node.owned().is_empty());
    node.end().await;
}

/// The time that the preparation took isn't taken off the lease.
#[tokio::test(start_paused = true)]
async fn the_lease_deadline_runs_from_the_lease_statement() {
    let gate = Gate::new([Point::Preparation]);
    let store = InMemoryStore::with_shard_count(1).with_lease_duration(time::Duration::seconds(30));
    let mut node = Node::start_on(store, 1, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&[0], &[]);
    pass(WITHIN_LIMIT).await;
    let asked = Instant::now();
    gate.go(0, Point::Preparation);
    stream.outcomes(1).await;
    let acquisition = node.owner.read().unwrap().acquisition(ShardId(0)).unwrap();
    let deadline = acquisition.deadline.lock().unwrap().unwrap();
    assert_eq!(deadline - asked, Duration::from_secs(30));
    node.end().await;
}

/// The release of a relinquished shard is on its way when the controller offers
/// the shard again. The take waits for it, or it would refresh the lease that
/// the release then gives away.
#[tokio::test(start_paused = true)]
async fn an_offer_waits_for_the_release_of_its_shard() {
    let gate = Gate::new([Point::Release]);
    let mut node = Node::start(4, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&[1, 2], &[]);
    stream.outcomes(2).await;

    stream.place(&[], &[2, 1]);
    stream.place(&[1, 2, 3], &[]);
    let (outcomes, heartbeat) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(3, SERVES)]);
    assert_eq!(heartbeat.taking_bundles, [1, 2]);
    settle().await;
    assert_eq!(gate.waiting(), [(ShardId(2), Point::Release)]);
    gate.go(2, Point::Release);
    settle().await;
    assert_eq!(gate.waiting(), [(ShardId(1), Point::Release)]);
    gate.go(1, Point::Release);
    let (outcomes, _) = stream.outcomes(2).await;
    assert_eq!(results(&outcomes), [(2, SERVES), (1, SERVES)]);
    assert_eq!(node.held().await, [1, 2, 3]);
    node.end().await;
}

/// A controller that reads nothing blocks the client's sends, and only those.
#[tokio::test(start_paused = true)]
async fn a_blocked_send_holds_up_no_take() {
    let gate = Gate::new([Point::Sweep]);
    let mut node = Node::start(12, gate.clone()).await;
    let mut stream = node.controller.stream().await;
    stream.place(&(0..12).collect::<Vec<_>>(), &[]);
    pass(HEARTBEAT * 5).await;
    for shard in 0..12 {
        gate.go(shard, Point::Sweep);
        settle().await;
    }
    assert_eq!(node.serving(), (0..12).map(ShardId).collect());
    node.controller.stop.cancel();
    settle().await;
    assert!(node.held().await.is_empty());

    let (outcomes, _) = stream.outcomes(12).await;
    assert_eq!(outcomes.len(), 12);
    assert_eq!(node.controller.run.await.unwrap(), MembershipEnd::GaveUp);
    node.tasks.begin_shutdown();
}

/// What a generated case does next.
#[derive(Clone, Debug)]
enum Step {
    /// A directive with offers and relinquishments.
    Place(Vec<u32>, Vec<u32>),
    Drain,
    /// The stream ends, and one waiting store call goes on while the client
    /// waits to connect again.
    End(End, usize),
    /// The node is told to stop.
    Stop,
    /// One waiting store call goes on, or is refused.
    Go(usize, bool),
    /// A heartbeat interval passes.
    Interval,
    /// Another node takes the shard, or gives it back.
    Other(u32),
}

#[derive(Clone, Copy, Debug)]
enum End {
    Error,
    Clean,
    /// The controller falls silent, and the ping gives it up.
    Silent,
}

const SHARDS: u32 = 14;

fn step() -> impl Strategy<Value = Step> {
    let shards = |most| proptest::collection::vec(0..SHARDS, 0..most);
    prop_oneof![
        6 => (shards(14), shards(3)).prop_map(|(offer, relinquish)| Step::Place(offer, relinquish)),
        14 => (any::<usize>(), prop::bool::weighted(0.25)).prop_map(|(which, refuse)| Step::Go(which, refuse)),
        3 => Just(Step::Interval),
        3 => (prop_oneof![Just(End::Error), Just(End::Clean), Just(End::Silent)], any::<usize>())
            .prop_map(|(end, which)| Step::End(end, which)),
        2 => (0..SHARDS).prop_map(Step::Other),
        1 => Just(Step::Drain),
        1 => Just(Step::Stop),
    ]
}

/// What the controller knows and expects while a case runs.
struct Model {
    node: Node,
    /// `None` once the node has stopped without opening another.
    stream: Option<TestStream>,
    /// Offers that no outcome has answered yet.
    owed: BTreeSet<ShardId>,
    last_take: LastTake,
    /// Shards that the controller took back, until no release is under way.
    relinquished: BTreeSet<ShardId>,
    /// Shards that another node holds.
    others: BTreeSet<ShardId>,
    /// Whether a directive has arrived on the current stream.
    worked: bool,
    /// The wait before the next stream, if this one ends without working.
    wait: Duration,
    /// How many takes had begun when a drain or a stop did.
    begun_at_drain: Option<usize>,
}

impl Model {
    async fn start(hold_releases: bool) -> Self {
        let mut points = vec![Point::Preparation, Point::Statement, Point::Sweep];
        if hold_releases {
            points.push(Point::Release);
        }
        let mut node = Node::start(SHARDS, Gate::new(points)).await;
        let stream = node.controller.stream().await;
        let mut model = Self {
            node,
            stream: Some(stream),
            owed: BTreeSet::new(),
            last_take: LastTake::LAST_TAKE_NONE,
            relinquished: BTreeSet::new(),
            others: BTreeSet::new(),
            worked: false,
            wait: SHORTEST_WAIT,
            begun_at_drain: None,
        };
        settle().await;
        model.check().await;
        model
    }

    fn stream(&self) -> &TestStream {
        self.stream.as_ref().expect("the node is running")
    }

    fn stopped(&self) -> bool {
        self.node.controller.run.is_finished()
    }

    /// Let one waiting store call go on, if any waits.
    fn go(&self, which: usize, refuse: bool) {
        let waiting = self.node.gate.waiting();
        if waiting.is_empty() {
            return;
        }
        let (shard, point) = waiting[which % waiting.len()];
        if !refuse {
            self.node.gate.go(shard.0, point);
        } else if point == Point::Release {
            // Refuse this release for as long as this step lasts, however
            // often the node asks again at once.
            self.node.gate.refuse_releases(shard.0, true);
            self.node.gate.refuse(shard.0, point);
        } else {
            self.node.gate.refuse(shard.0, point);
        }
    }

    async fn step(&mut self, step: Step) {
        match step {
            Step::Place(offer, relinquish) => {
                self.owed.extend(offer.iter().copied().map(ShardId));
                self.relinquished
                    .extend(relinquish.iter().copied().map(ShardId));
                self.stream().place(&offer, &relinquish);
                self.worked = true;
            }
            Step::Drain => {
                self.stream().drain();
                self.worked = true;
                self.draining();
            }
            Step::Stop => {
                self.node.controller.stop.cancel();
                self.draining();
            }
            Step::Go(which, refuse) => self.go(which, refuse),
            Step::Interval => {
                self.read().await;
                pass(HEARTBEAT).await;
                assert!(
                    self.read().await > 0 || self.stopped(),
                    "a heartbeat leaves at each interval"
                );
                // Renewers ask each second, so by now each has learned of a loss.
                let held = self.node.held().await;
                for shard in self.node.serving() {
                    assert!(held.contains(&shard.0), "{shard:?} serves without a lease");
                }
            }
            Step::Other(shard) => {
                if self.others.remove(&ShardId(shard)) {
                    self.node.give_back(shard).await;
                } else {
                    self.node.lose(shard).await;
                    self.others.insert(ShardId(shard));
                }
            }
            Step::End(end, which) => self.end_stream(end, which).await,
        }
        settle().await;
        self.check().await;
        let mut gate = self.node.gate.state.lock().unwrap();
        gate.refuses_release.clear();
    }

    /// Note that a drain has begun. The takes that have begun by now are the
    /// last ones: a directive or a signal is obeyed before anything else ends.
    fn draining(&mut self) {
        self.begun_at_drain.get_or_insert(self.node.begun());
    }

    async fn end_stream(&mut self, end: End, which: usize) {
        if matches!(end, End::Silent) {
            // Nothing is read meanwhile, so the client's sends block.
            pass(Duration::from_secs(15)).await;
        }
        // The client counts an outcome as carried once it is queued, so one
        // that the stream's end drops is lost.
        self.read().await;
        if self.stopped() {
            return;
        }
        let taking = self.node.taking();
        let ended_at = Instant::now();
        let stream = self.stream.take().expect("the node is running");
        match end {
            End::Clean => drop(stream),
            End::Error | End::Silent => stream.fail(),
        }
        settle().await;
        assert_eq!(self.node.taking(), taking, "a stream's end ends no take");
        // The node's work goes on without a stream.
        self.go(which, false);
        if self.worked {
            self.wait = SHORTEST_WAIT;
        }
        let next = tokio::time::timeout(LONGEST_WAIT * 2, self.node.controller.next_stream());
        let Some(stream) = next.await.expect("the client connects again") else {
            // The node was stopping, and has finished before the wait was over.
            settle().await;
            assert!(self.stopped());
            return;
        };
        assert_eq!(stream.opened_at - ended_at, self.wait);
        self.stream = Some(stream);
        self.worked = false;
        self.wait = (self.wait * 2).min(LONGEST_WAIT);
    }

    /// Read what has arrived, and check it. Returns how many heartbeats.
    async fn read(&mut self) -> usize {
        let Some(stream) = &mut self.stream else {
            return 0;
        };
        let heartbeats = stream.arrived().await;
        for heartbeat in &heartbeats {
            for (shard, result, error) in outcomes_of(heartbeat) {
                self.owed.remove(&ShardId(shard));
                assert_eq!(result == FAILED, !error.is_empty());
                match result {
                    SERVES => self.last_take = LastTake::LAST_TAKE_SERVED,
                    FAILED => self.last_take = LastTake::LAST_TAKE_FAILED,
                    _ => {}
                }
            }
            assert_eq!(heartbeat.last_take, EnumValue::Known(self.last_take));
            assert!(
                heartbeat
                    .serving_bundles
                    .iter()
                    .all(|shard| heartbeat.owned_bundles.contains(shard))
            );
            if drain_state(heartbeat) == NodeDrainState::NODE_DRAIN_STATE_SAFE_TO_TERMINATE {
                assert!(heartbeat.owned_bundles.is_empty());
                assert!(heartbeat.taking_bundles.is_empty());
                assert!(self.node.owned().is_empty());
                assert!(self.node.taking().is_empty());
                assert!(self.node.releasing().is_empty());
            }
        }
        heartbeats.len()
    }

    async fn check(&mut self) {
        self.read().await;
        let taking = self.node.taking();
        let releasing = self.node.releasing();
        let owned = self.node.owned();
        if self.stopped() {
            assert!(
                self.node.controller.stop.is_cancelled(),
                "only a stop ends the client"
            );
            assert!(owned.is_empty() && taking.is_empty() && releasing.is_empty());
        } else {
            assert!(
                !self.stream().left(),
                "only the test ends a stream before the node stops"
            );
            // Each offer that isn't answered is being taken, unless all places
            // are in use or the shard's release goes first.
            assert!(taking.is_subset(&self.owed));
            if releasing.is_empty() {
                self.relinquished.clear();
            }
            if taking.len() < SHARDS_RECOVERED_AT_ONCE.get() {
                assert!(
                    self.owed
                        .difference(&taking)
                        .all(|shard| self.relinquished.contains(shard)),
                    "owed {:?}, taking {taking:?}",
                    self.owed
                );
            }
        }
        if let Some(begun) = self.begun_at_drain {
            assert_eq!(self.node.begun(), begun, "a take began during a drain");
        }
        // A lease names this node only while the node knows of it, unless its
        // release couldn't be written.
        let holders = self.node.holders().await;
        let unreleased = self.node.gate.state.lock().unwrap().unreleased.clone();
        for (shard, holder) in &holders {
            if *holder == self.node.name {
                assert!(
                    owned.contains(shard)
                        || taking.contains(shard)
                        || releasing.contains(shard)
                        || unreleased.contains(shard),
                    "{shard:?} is held without a use"
                );
            }
        }
        // No release gave away what another node holds.
        let others = holders
            .iter()
            .filter(|(_, holder)| *holder == OTHER)
            .map(|(shard, _)| *shard)
            .collect::<BTreeSet<_>>();
        assert_eq!(others, self.others);
    }

    /// Let everything end, and check that every offer was answered.
    async fn finish(mut self) {
        self.node.gate.open();
        // A release that failed is tried again after an interval. The client's
        // last sends wait until the earlier ones are read.
        for wait in [Duration::ZERO, HEARTBEAT, Duration::ZERO, Duration::ZERO] {
            pass(wait + Duration::from_millis(1)).await;
            self.check().await;
        }
        assert!(
            self.owed.is_empty() || self.stream.is_none(),
            "unanswered: {:?}",
            self.owed
        );
        assert_eq!(self.stopped(), self.node.controller.stop.is_cancelled());
        if self.begun_at_drain.is_some() {
            assert!(self.node.owned().is_empty());
            // Only a heartbeat works out the state, and a node that stops while
            // it has no stream sends none.
            assert!(
                self.stopped() || self.node.drain.state() == RuntimeDrainState::SafeToTerminate
            );
        }
        self.node.end().await;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    // Feature: online-upgrades, Property 18: A node takes its shards side by side
    #[test]
    fn a_node_takes_its_shards_side_by_side(
        hold_releases in any::<bool>(),
        steps in proptest::collection::vec(step(), 1..40),
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let mut model = Model::start(hold_releases).await;
            for step in steps {
                if model.stopped() {
                    break;
                }
                model.step(step).await;
            }
            model.finish().await;
        });
    }
}

#[tokio::test(start_paused = true)]
async fn a_stuck_sweep_asks_once_more_and_then_releases_the_lease_for_another_node() {
    let gate = Gate::new([Point::Sweep]);
    let mut first = Node::start(1, gate.clone()).await;
    let mut stream = first.controller.stream().await;
    stream.place(&[0], &[]);
    settle().await;
    for asked in 1..=2 {
        assert_eq!(gate.waiting(), [(ShardId(0), Point::Sweep)]);
        assert_eq!(gate.reached(0, Point::Sweep), asked);
        pass(Duration::from_secs(29)).await;
        assert_eq!(first.held().await, [0]);
        pass(Duration::from_secs(1)).await;
    }
    assert!(first.holders().await.is_empty());
    assert!(gate.waiting().is_empty());
    let (outcomes, _) = stream.outcomes(1).await;
    assert_eq!(results(&outcomes), [(0, FAILED)]);
    assert!(outcomes[0].2.contains("30s"), "{outcomes:?}");
    let mut second = Node::start_on(first.store.clone(), 1, Gate::new([])).await;
    let mut stream = second.controller.stream().await;
    stream.place(&[0], &[]);
    assert_eq!(results(&stream.outcomes(1).await.0), [(0, SERVES)]);
    assert_eq!(second.serving(), [ShardId(0)].into());
    first.end().await;
    second.end().await;
}
