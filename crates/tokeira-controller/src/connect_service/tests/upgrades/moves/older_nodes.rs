//! Free shards on nodes of 0.9.1. Such a node handles a directive inside the loop
//! that reads its stream and sends its heartbeats, one shard after another
//! (crates/tokeira-runtime/src/membership.rs:279-299,560-567 @ v0.9.1). On DSQL it
//! recovers a shard that it has already once more, because the store answers its
//! repeated take like a first one
//! (crates/tokeira-storage/src/dsql/run_repository/leases.rs:472-478 @ v0.9.1).

use std::collections::{BTreeMap, VecDeque};

use super::*;

const STEP: Duration = Duration::from_millis(50);

/// A 0.9.1 node, with everything that its connection holds for it.
struct Serial {
    id: IncarnationId,
    state: PlacementControllerState,
    leases: Arc<dyn LeaseRepository>,
    link: Option<(
        mpsc::Sender<ControllerDirective>,
        mpsc::Receiver<ControllerDirective>,
    )>,
    /// How long it recovers a shard.
    recovery: Duration,
    /// Its loop picks at random when a heartbeat is due and a directive waits.
    heartbeat_first: bool,
    /// The rest of the directive that it handles.
    named: VecDeque<ShardId>,
    busy_until: Instant,
    next_heartbeat: Instant,
    reconnect: (Instant, Duration),
    recovered: Vec<ShardId>,
    refusals: usize,
}

impl Serial {
    fn new(
        store: &Store,
        state: &PlacementControllerState,
        n: u128,
        recovery: Duration,
        heartbeat_first: bool,
    ) -> Self {
        let now = Instant::now();
        Self {
            id: IncarnationId(Uuid::from_u128(n)),
            state: state.clone(),
            leases: Arc::new(store.inner.previous_lease_repository()),
            link: None,
            recovery,
            heartbeat_first,
            named: VecDeque::new(),
            busy_until: now,
            next_heartbeat: now,
            reconnect: (now, Duration::from_secs(1)),
            recovered: Vec::new(),
            refusals: 0,
        }
    }

    async fn connect(&mut self) {
        // The transport of 0.9.1 keeps two megabytes for a slow reader, so the
        // channel of 16 in front of it never fills.
        let (tx, rx) = mpsc::channel(100_000);
        let registration = RuntimeRegistration {
            node_id: self.id,
            host: "node".into(),
            port: 1,
            zone: None,
            version: String::new(),
            build_id: String::new(),
            data_version: Default::default(),
            stream: 0,
        };
        let stream = self
            .state
            .publish_initial_directives(registration, tx.clone())
            .await
            .unwrap();
        self.state.start_writer(stream);
        self.link = Some((tx, rx));
        self.next_heartbeat = Instant::now();
    }

    /// Do what is due, up to the next thing that takes time.
    async fn step(&mut self) {
        while Instant::now() >= self.busy_until {
            if let Some(shard) = self.named.pop_front() {
                self.take(shard).await;
                continue;
            }
            let Some((tx, rx)) = &mut self.link else {
                if Instant::now() < self.reconnect.0 {
                    return;
                }
                self.connect().await;
                continue;
            };
            if Instant::now() >= self.next_heartbeat && (self.heartbeat_first || rx.is_empty()) {
                self.next_heartbeat = Instant::now() + NORMAL;
                let mut beat = RuntimeHeartbeat::empty();
                beat.owned_bundles = self.recovered.clone();
                self.state.heartbeat(self.id, tx, beat).await;
                continue;
            }
            match rx.try_recv() {
                Ok(ControllerDirective::DesiredPlacement(d)) => {
                    assert!(d.relinquish_bundles.is_empty());
                    self.named.extend(d.acquire_bundles);
                }
                Ok(ControllerDirective::Drain) => panic!("nobody drains a node here"),
                Err(_) => return,
            }
        }
    }

    async fn take(&mut self, shard: ShardId) {
        let taken = self
            .leases
            .try_acquire_bundle(shard, self.id.to_string(), "node:1".into())
            .await
            .unwrap();
        if !matches!(taken, LeaseOutcome::Rejected { .. }) {
            self.recovered.push(shard);
            self.busy_until = Instant::now() + self.recovery;
            return;
        }
        // The refusal ends the stream, with all that waits on it. The wait
        // before the next one doubles and never starts over
        // (crates/tokeira-runtime/src/membership.rs:205-224 @ v0.9.1).
        self.refusals += 1;
        self.named.clear();
        let (tx, _) = self.link.take().unwrap();
        self.state
            .membership
            .write()
            .await
            .mark_grace_period_for_stream(self.id, &tx);
        let wait = self.reconnect.1;
        self.reconnect = (
            Instant::now() + wait,
            (wait * 2).min(Duration::from_secs(30)),
        );
    }
}

struct Outcome {
    /// From the first pass until the last shard was recovered.
    lasted: Duration,
    times: BTreeMap<ShardId, usize>,
    shares: Vec<usize>,
    refusals: usize,
}

/// Let each controller, with `nodes` of its own, place `free` shards until all are
/// recovered and every node has been idle for a minute. Either a stopped node has
/// left them behind and each of the others serves one more, or nobody serves any.
async fn place(
    free: u32,
    serving: bool,
    controllers: usize,
    nodes: usize,
    recovery: Duration,
    heartbeat_first: bool,
) -> Outcome {
    let store = Store::new(true).await;
    let held = if serving { controllers * nodes } else { 0 };
    let shards = free + u32::try_from(held).unwrap();
    let states = (0..controllers)
        .map(|_| store.controller(shards).state)
        .collect::<Vec<_>>();
    let mut fleet = Vec::new();
    for (host, state) in states.iter().enumerate() {
        for i in 0..nodes {
            let n = (host * nodes + i) as u128 + 1;
            fleet.push(Serial::new(&store, state, n, recovery, heartbeat_first));
        }
    }
    for (shard, node) in (free..shards).zip(&fleet) {
        node.leases
            .try_acquire_bundle(ShardId(shard), node.id.to_string(), "node:1".into())
            .await
            .unwrap();
    }
    for node in &mut fleet {
        node.connect().await;
    }
    let start = Instant::now();
    let mut due = vec![start; controllers];
    let mut lasted = Duration::ZERO;
    let mut idle = Instant::now();
    while idle.elapsed() < Duration::from_secs(60) {
        assert!(start.elapsed() < Duration::from_secs(6 * 3600), "no end");
        for (state, due) in states.iter().zip(&mut due) {
            if Instant::now() >= *due {
                tick(state).await;
                *due = Instant::now() + state.placement_interval();
                let routes = state.watch_routes();
                let table = routes.borrow().clone().unwrap().table;
                assert_eq!(table.bundles.len(), shards as usize, "a shard has no route");
            }
        }
        for node in &mut fleet {
            node.step().await;
        }
        let taken = store.rows().await.leases.len();
        if taken < shards as usize || fleet.iter().any(|n| Instant::now() < n.busy_until) {
            idle = Instant::now();
            lasted = start.elapsed() + STEP;
        }
        advance(STEP).await;
    }
    let mut times = BTreeMap::new();
    for shard in fleet.iter().flat_map(|n| &n.recovered) {
        *times.entry(*shard).or_default() += 1;
    }
    Outcome {
        lasted,
        times,
        shares: fleet.iter().map(|n| n.recovered.len()).collect(),
        refusals: fleet.iter().map(|n| n.refusals).sum(),
    }
}

/// The shard on offer to the node, wherever it was offered.
async fn on_offer(node: &Peer) -> Option<u32> {
    let membership = node.state.membership.read().await;
    let (shard, _) = membership.get(node.id).unwrap().stream.older_offer();
    shard.map(|s| s.0)
}

#[tokio::test(start_paused = true)]
async fn the_shard_of_a_baseline_is_not_offered_again() {
    let store = Store::new(true).await;
    let state = store.controller(3).state;
    let mut node = Peer::connect(&store, &state, 1, true).await;
    let first = on_offer(&node).await.unwrap();
    for _ in 0..20 {
        tick(&state).await;
        assert!(node.offers().await.is_empty());
        advance(PASS).await;
    }
    node.take(first).await;
    // Busy with the first shard, the node has missed a heartbeat.
    advance(PASS).await;
    tick(&state).await;
    assert!(node.offers().await.is_empty());
    node.send().await;
    tick(&state).await;
    let next = node.offers().await;
    assert!(next.len() == 1 && next != [first]);
    tick(&state).await;
    assert!(node.offers().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn an_older_node_that_reads_on_without_taking_its_shard_gets_an_offer_again() {
    let store = Store::new(true).await;
    let state = store.controller(1).state;
    let mut node = Peer::connect(&store, &state, 1, true).await;
    // A claim takes the free shards from the allocator, not from the store.
    store.claim.store(true, SeqCst);
    tick(&state).await;
    assert!(node.offers().await.is_empty());
    store.claim.store(false, SeqCst);
    tick(&state).await;
    assert!(node.offers().await.is_empty());
    advance(NORMAL).await;
    node.send().await;
    tick(&state).await;
    assert_eq!(node.offers().await, [0]);
    node.send().await;
    tick(&state).await;
    assert!(node.offers().await.is_empty());
}

/// Give the older node leases that it had before it connects.
async fn hold(store: &Store, n: u128, shards: impl IntoIterator<Item = u32>) {
    let leases = store.inner.previous_lease_repository();
    let owner = IncarnationId(Uuid::from_u128(n)).to_string();
    for shard in shards {
        leases
            .try_acquire_bundle(ShardId(shard), owner.clone(), "node:1".into())
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn an_unclaimed_shard_reaches_the_other_older_node() {
    for blocked in [false, true] {
        let store = Store::new(true).await;
        let state = store.controller(2).state;
        // The node that never takes its shard has the fewest.
        hold(&store, 2, [1]).await;
        store.claim.store(blocked, SeqCst);
        let first = Peer::connect(&store, &state, 1, true).await;
        assert_eq!(on_offer(&first).await, (!blocked).then_some(0));
        let mut other = Peer::connect(&store, &state, 2, true).await;
        tick(&state).await;
        assert!(other.offers().await.is_empty());
        if blocked {
            store.claim.store(false, SeqCst);
            while let Ok(permit) = first.tx.try_reserve() {
                permit.send(ControllerDirective::DesiredPlacement(Default::default()));
            }
        }
        advance(NORMAL).await;
        first.send().await;
        other.send().await;
        tick(&state).await;
        assert_eq!(other.offers().await, [0]);
        other.take(0).await;
        tick(&state).await;
        assert_eq!(on_offer(&first).await, None);
        assert_eq!(on_offer(&other).await, None);
    }
}

#[tokio::test(start_paused = true)]
async fn an_older_node_that_takes_a_shard_is_forgiven_its_missed_offer() {
    let store = Store::new(true).await;
    let state = store.controller(4).state;
    hold(&store, 2, [1, 2, 3]).await;
    let mut node = Peer::connect(&store, &state, 1, true).await;
    assert_eq!(on_offer(&node).await, Some(0));
    advance(NORMAL).await;
    node.send().await;
    tick(&state).await;
    assert_eq!(node.offers().await, [0]);
    node.take(0).await;
    tick(&state).await;
    assert!(node.offers().await.is_empty());
    let mut other = Peer::connect(&store, &state, 2, true).await;
    other.release(2).await;
    tick(&state).await;
    assert_eq!(node.offers().await, [2]);
    assert!(other.offers().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_restarted_controller_reoffers_only_an_unclaimed_shard() {
    for taken in [false, true] {
        let store = Store::new(true).await;
        let state = store.controller(1).state;
        let mut old = Peer::connect(&store, &state, 1, true).await;
        assert_eq!(on_offer(&old).await, Some(0));
        if taken {
            old.take(0).await;
        }
        drop(old);
        drop(state);
        let restarted = store.controller(1).state;
        let mut next = Peer::connect(&store, &restarted, 1, true).await;
        assert_eq!(on_offer(&next).await, (!taken).then_some(0));
        tick(&restarted).await;
        assert!(next.offers().await.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn older_nodes_recover_more_than_32_shards_once_each() {
    let outcome = place(65, false, 1, 3, Duration::from_secs(7), true).await;
    assert_eq!(outcome.times.len(), 65);
    assert!(outcome.times.values().all(|&n| n == 1));
}

#[tokio::test(start_paused = true)]
async fn a_silent_older_node_loses_the_shard_on_offer_to_another() {
    let store = Store::new(true).await;
    let state = store.controller(1).state;
    let mut silent = Peer::connect(&store, &state, 1, true).await;
    assert_eq!(on_offer(&silent).await, Some(0));
    let mut other = Peer::connect(&store, &state, 2, true).await;
    for second in 0..=15 {
        tick(&state).await;
        let offers = other.offers().await;
        assert_eq!(offers.len(), usize::from(second == 15), "{second} s");
        advance(Duration::from_secs(1)).await;
        other.send().await;
    }
    while silent.rx.try_recv().is_ok() {}
    silent.send().await;
    tick(&state).await;
    assert!(silent.offers().await.is_empty());
    assert!(other.offers().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn two_controllers_give_older_nodes_every_free_shard_once() {
    for recovery in [Duration::from_millis(20), Duration::from_secs(7)] {
        for heartbeat_first in [true, false] {
            let outcome = place(22, true, 2, 2, recovery, heartbeat_first).await;
            let case = format!("{recovery:?}, heartbeat first: {heartbeat_first}");
            assert!(
                outcome.times.len() == 22 && outcome.times.values().all(|&n| n == 1),
                "{case}: {:?}",
                outcome.times
            );
            let limit = recovery * 6 + Duration::from_secs(10);
            assert!(outcome.lasted <= limit, "{case}: {:?}", outcome.lasted);
            // Two nodes have five shards of their own and two have six. Those
            // that are ready first can go for the last ones as well.
            assert!(outcome.refusals <= 2, "{case}: {}", outcome.refusals);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_restarted_fleet_of_older_nodes_gets_every_shard_once() {
    for nodes in [1, 2] {
        for recovery in [Duration::from_millis(20), Duration::from_secs(7)] {
            for heartbeat_first in [true, false] {
                let outcome = place(32, false, 2, nodes, recovery, heartbeat_first).await;
                let case = format!("{nodes}, {recovery:?}, heartbeat first: {heartbeat_first}");
                assert!(
                    outcome.times.len() == 32 && outcome.times.values().all(|&n| n == 1),
                    "{case}: {:?}",
                    outcome.times
                );
                // One shard more than its share for a node that waits to connect
                // again, and four passes in a second.
                let share = 32 / (2 * nodes);
                let limit = recovery * (share as u32 + 1) + Duration::from_secs(12);
                assert!(outcome.lasted <= limit, "{case}: {:?}", outcome.lasted);
                // Without a lease no controller knows of the other's nodes. So
                // both begin with the same shards, and may meet at the end.
                assert!(
                    outcome.refusals <= 4 * nodes,
                    "{case}: {}",
                    outcome.refusals
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_shard_waits_two_seconds_for_the_older_node_of_another_controller() {
    let store = Store::new(true).await;
    let state = store.controller(4).state;
    let leases = store.inner.previous_lease_repository();
    let [here, there] = [1, 2].map(|n| IncarnationId(Uuid::from_u128(n)));
    // The even numbers belong to the first node, the odd ones to the second.
    for (shard, owner) in [(0, here), (2, here), (3, there)] {
        leases
            .try_acquire_bundle(ShardId(shard), owner.to_string(), "node:1".into())
            .await
            .unwrap();
    }
    let mut node = Peer::connect(&store, &state, 1, true).await;
    for pass in 0..=8 {
        tick(&state).await;
        let expected = if pass == 8 { vec![1] } else { vec![] };
        assert_eq!(node.offers().await, expected, "pass {pass}");
        advance(PASS).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_older_node_is_late_after_one_of_its_heartbeat_intervals() {
    for (interval, expected) in [(5, vec![]), (20, vec![1])] {
        let store = Store::new(true).await;
        let mut state = store.controller(2).state;
        state.config.heartbeat_interval = time::Duration::seconds(interval);
        state.config.grace_interval = time::Duration::seconds(3 * interval);
        let leases = store.inner.previous_lease_repository();
        let [here, stopped] = [1, 2].map(|n| IncarnationId(Uuid::from_u128(n)).to_string());
        let mut epoch = ShardEpoch::ZERO;
        for (shard, owner) in [(0, here), (1, stopped.clone())] {
            let taken = leases
                .try_acquire_bundle(ShardId(shard), owner, "node:1".into())
                .await
                .unwrap();
            let LeaseOutcome::Acquired { epoch: at } = taken else {
                panic!("the shard is free")
            };
            epoch = at;
        }
        let mut node = Peer::connect(&store, &state, 1, true).await;
        tick(&state).await;
        assert!(node.offers().await.is_empty());
        advance(Duration::from_secs(6)).await;
        leases
            .relinquish_bundle(ShardId(1), stopped, epoch)
            .await
            .unwrap();
        tick(&state).await;
        assert_eq!(node.offers().await, expected, "{interval} s");
        node.send().await;
        tick(&state).await;
        let after = if interval == 5 { vec![1] } else { vec![] };
        assert_eq!(node.offers().await, after, "{interval} s");
    }
}

#[tokio::test(start_paused = true)]
async fn an_older_node_recovers_each_free_shard_once() {
    for (recovery, limit) in [
        (Duration::from_millis(20), Duration::from_secs(3)),
        (Duration::from_secs(7), Duration::from_secs(6 * 7 + 8)),
        (Duration::from_secs(24), Duration::from_secs(6 * 24 + 8)),
    ] {
        for heartbeat_first in [true, false] {
            let outcome = place(11, true, 1, 2, recovery, heartbeat_first).await;
            let case = format!("{recovery:?}, heartbeat first: {heartbeat_first}");
            assert!(
                outcome.times.len() == 11 && outcome.times.values().all(|&n| n == 1),
                "{case}: {:?}",
                outcome.times
            );
            assert!(
                outcome.shares.iter().all(|n| [5, 6].contains(n)),
                "{case}: {:?}",
                outcome.shares
            );
            assert_eq!(outcome.refusals, 0, "{case}");
            assert!(outcome.lasted <= limit, "{case}: {:?}", outcome.lasted);
        }
    }
}
