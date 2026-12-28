//! Drive lease commits, in-flight heartbeats and controller passes independently
//! against the same store. No transport or recovery task advances the test.

use super::*;
use crate::{
    ControllerDirective, DesiredPlacementDirective, NodeDrainState, RuntimeHeartbeat,
    RuntimeRegistration, membership::TakeOutcome,
};
use tokeira_storage::LastTake;
use tokeira_types::ShardId;
use tokio::time::timeout;
use uuid::Uuid;

mod finish;
mod fleet;
mod older_nodes;

const PASS: Duration = Duration::from_millis(250);
const NORMAL: Duration = Duration::from_secs(5);

struct Peer {
    id: IncarnationId,
    state: PlacementControllerState,
    tx: mpsc::Sender<ControllerDirective>,
    rx: mpsc::Receiver<ControllerDirective>,
    leases: Arc<dyn LeaseRepository>,
    beat: RuntimeHeartbeat,
}

impl Peer {
    async fn connect(
        store: &Arc<Store>,
        state: &PlacementControllerState,
        n: u128,
        old: bool,
    ) -> Self {
        let id = IncarnationId(Uuid::from_u128(n));
        let (tx, mut rx) = mpsc::channel(16);
        let stream = state
            .publish_initial_directives(
                RuntimeRegistration {
                    node_id: id,
                    host: "node".into(),
                    port: 1,
                    zone: None,
                    version: String::new(),
                    build_id: String::new(),
                    data_version: if old {
                        Default::default()
                    } else {
                        DATA_VERSION
                    },
                    stream: if old { 0 } else { 1 },
                },
                tx.clone(),
            )
            .await
            .unwrap();
        rx.try_recv().unwrap();
        state.start_writer(stream);
        let leases: Arc<dyn LeaseRepository> = if old {
            Arc::new(store.inner.previous_lease_repository())
        } else {
            Arc::new(store.inner.clone())
        };
        let peer = Self {
            id,
            state: state.clone(),
            tx,
            rx,
            leases,
            beat: RuntimeHeartbeat::empty(),
        };
        peer.send().await;
        store.places(id, if old { 0 } else { 10 }).await;
        peer
    }

    async fn send(&self) {
        self.arrive(self.beat.clone()).await;
    }

    async fn arrive(&self, beat: RuntimeHeartbeat) {
        self.state.heartbeat(self.id, &self.tx, beat).await;
    }

    async fn take(&mut self, shard: u32) {
        assert!(matches!(
            self.leases
                .try_acquire_bundle(ShardId(shard), self.id.to_string(), "node:1".into())
                .await
                .unwrap(),
            LeaseOutcome::Acquired { .. }
        ));
        self.beat.owned_bundles.push(ShardId(shard));
    }

    async fn release(&mut self, shard: u32) {
        let row = self
            .leases
            .list_bundle_leases()
            .await
            .unwrap()
            .into_iter()
            .find(|r| r.bundle_id == ShardId(shard))
            .unwrap();
        assert!(matches!(
            self.leases
                .relinquish_bundle(row.bundle_id, self.id.to_string(), row.epoch)
                .await
                .unwrap(),
            LeaseOutcome::Acquired { .. }
        ));
        self.beat.owned_bundles.retain(|s| s.0 != shard);
        self.beat.serving_bundles.retain(|s| s.0 != shard);
    }

    async fn outcome(&mut self, result: TakeOutcome) {
        match &result {
            TakeOutcome::Failed(..) => self.beat.last_take = LastTake::Failed,
            TakeOutcome::Serves(s) => {
                self.beat.last_take = LastTake::Served;
                self.beat.serving_bundles.push(*s);
            }
            TakeOutcome::Refused(_) => {}
        }
        self.beat.take_outcomes.push(result);
        self.send().await;
        self.beat.take_outcomes.clear();
    }

    async fn next(&mut self) -> DesiredPlacementDirective {
        let Some(ControllerDirective::DesiredPlacement(d)) =
            timeout(PASS, self.rx.recv()).await.unwrap()
        else {
            panic!("missing directive")
        };
        d
    }

    async fn asks(&mut self) -> Vec<u32> {
        let d = self.next().await;
        assert!(d.acquire_bundles.is_empty());
        d.relinquish_bundles.iter().map(|s| s.0).collect()
    }

    async fn offers(&mut self) -> Vec<u32> {
        let d = self.next().await;
        assert!(d.relinquish_bundles.is_empty());
        d.acquire_bundles.iter().map(|s| s.0).collect()
    }
}

fn other_controller(store: &Store) -> Arc<Store> {
    Arc::new(Store {
        inner: store.inner.clone(),
        ..Store::default()
    })
}

async fn pair(count: u32) -> (Arc<Store>, Peer, Peer) {
    let store = Store::new(true).await;
    let mut old = Peer::connect(&store, &store.controller(count).state, 10, true).await;
    for s in 0..count {
        old.take(s).await;
    }
    old.send().await;
    let new = Peer::connect(&store, &store.controller(count).state, 1, false).await;
    assert!(
        new.leases
            .try_acquire_bundle(ShardId(0), new.id.to_string(), "node:1".into())
            .await
            .unwrap_err()
            .to_string()
            .contains("prepare_to_take")
    );
    new.leases.prepare_to_take().await.unwrap();
    (store, old, new)
}

async fn tick(state: &PlacementControllerState) {
    timeout(PASS, state.publish_desired_placements())
        .await
        .unwrap()
        .unwrap();
}

async fn before_first_ask(owners: &mut [&mut Peer]) {
    for _ in 0..2 {
        tick(&owners[0].state).await;
        for owner in &mut *owners {
            assert!(owner.asks().await.is_empty());
        }
        advance(Duration::from_secs(3)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_place_is_gone_before_the_offer_leaves() {
    let (store, mut old, mut new) = pair(1).await;
    old.release(0).await;
    *store.hold_offer.lock().unwrap() = Some(new.id);
    tick(&new.state).await;
    assert!(new.rx.is_empty());
    timeout(PASS, store.held.notified()).await.unwrap();
    assert!(new.rx.is_empty());
    store.fail.store(true, SeqCst);
    store.release.notify_one();
    wait_until(async || !store.fail.load(SeqCst)).await;
    assert!(new.rx.is_empty());
    tick(&new.state).await;
    assert_eq!(new.offers().await, [0]);
    let rows = store.rows().await;
    let row = rows.sightings.iter().find(|r| r.node_id == new.id).unwrap();
    assert_eq!(row.places_free, 9);
    assert_eq!(row.offers, [ShardId(0)]);
}

#[tokio::test(start_paused = true)]
async fn one_place_left_and_two_controllers() {
    for commit in 0..3 {
        let (store, mut old, mut new) = pair(11).await;
        for s in 2..11 {
            old.release(s).await;
            new.take(s).await;
            new.beat.taking_bundles.push(ShardId(s));
        }
        new.beat.last_take = LastTake::Served;
        new.send().await;
        store.places(new.id, 1).await;
        let earlier = new.beat.clone();
        before_first_ask(&mut [&mut old]).await;
        tick(&old.state).await;
        assert_eq!(old.asks().await, [0]);
        old.release(0).await;
        tick(&new.state).await;
        assert_eq!(new.offers().await, [0]);
        new.arrive(earlier).await;
        for step in 0..3 {
            if commit == step {
                new.take(0).await;
            }
            if step == 0 {
                tick(&old.state).await;
                assert!(old.asks().await.is_empty());
            }
            if step == 1 {
                tick(&new.state).await;
                assert!(new.offers().await.is_empty());
            }
        }
        tick(&old.state).await;
        assert!(old.asks().await.is_empty());
        store.places(new.id, 0).await;
        new.outcome(TakeOutcome::Serves(ShardId(0))).await;
        store.places(new.id, 1).await;
        tick(&old.state).await;
        assert_eq!(old.asks().await, [1]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_shard_free_for_two_seconds_goes_to_whoever_has_a_place() {
    let (store, mut old, new) = pair(2).await;
    let mut other = Peer::connect(&store, &old.state, 2, false).await;
    old.release(0).await;
    tick(&old.state).await;
    assert!(other.offers().await.is_empty());
    let _ = old.asks().await;
    advance(Duration::from_secs(2)).await;
    tick(&old.state).await;
    assert_eq!(other.offers().await, [0]);
    assert!(old.asks().await.is_empty());
    tick(&old.state).await;
    assert!(other.offers().await.is_empty());
    assert!(old.asks().await.is_empty());
    assert!(new.rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_full_channel_holds_nobody_up() {
    let (store, mut old, new) = pair(2).await;
    let mut other = Peer::connect(&store, &old.state, 11, true).await;
    let _second = Peer::connect(&store, &new.state, 2, false).await;
    old.release(1).await;
    other.take(1).await;
    before_first_ask(&mut [&mut old, &mut other]).await;
    while old.tx.capacity() > 0 {
        old.tx
            .try_send(ControllerDirective::DesiredPlacement(Default::default()))
            .unwrap();
    }
    let start = Instant::now();
    for i in 0..4 {
        tick(&old.state).await;
        assert_eq!(other.asks().await, if i == 0 { vec![1] } else { vec![] });
        assert_eq!(old.state.placement_interval(), PASS);
        advance(PASS).await;
    }
    assert_eq!(start.elapsed(), Duration::from_secs(1));
    while old.rx.try_recv().is_ok() {}
    tick(&old.state).await;
    assert_eq!(old.asks().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_slow_reservation_holds_nobody_up() {
    let (store, mut old, mut new) = pair(2).await;
    let mut other = Peer::connect(&store, &new.state, 2, false).await;
    for s in 0..2 {
        old.release(s).await;
    }
    *store.hold_offer.lock().unwrap() = Some(new.id);
    tick(&new.state).await;
    timeout(PASS, store.held.notified()).await.unwrap();
    assert_eq!(other.offers().await, [1]);
    assert!(new.rx.is_empty());
    tick(&new.state).await;
    assert!(new.rx.is_empty());
    store.release.notify_one();
    assert_eq!(new.offers().await, [0]);
}

#[derive(Clone, Copy)]
enum Obstacle {
    Heartbeat,
    Reservation,
    Full,
}

async fn offer_around(obstacle: Obstacle) {
    let (store, mut old, mut first) = pair(2).await;
    let mut other = Peer::connect(&store, &first.state, 2, false).await;
    old.release(1).await;
    other.take(1).await;
    tick(&first.state).await;
    assert!(first.offers().await.is_empty());
    assert!(other.offers().await.is_empty());
    match obstacle {
        Obstacle::Heartbeat => {
            store.hold.store(true, SeqCst);
            first.send().await;
            wait_until(async || !store.hold.load(SeqCst)).await;
        }
        Obstacle::Reservation => *store.hold_offer.lock().unwrap() = Some(first.id),
        Obstacle::Full => {
            while first.tx.capacity() > 0 {
                first
                    .tx
                    .try_send(ControllerDirective::DesiredPlacement(Default::default()))
                    .unwrap();
            }
        }
    }
    old.release(0).await;
    let start = Instant::now();
    for step in 0..=8 {
        tick(&first.state).await;
        if step == 0 && matches!(obstacle, Obstacle::Reservation) {
            timeout(PASS, store.held.notified()).await.unwrap();
        }
        if step == 8 {
            assert_eq!(other.offers().await, [0]);
            assert_eq!(start.elapsed(), Duration::from_secs(2));
        } else {
            assert!(other.offers().await.is_empty());
            advance(PASS).await;
        }
    }
    wait_until(async || !first.state.reserving(first.id)).await;
    store.release.notify_waiters();
    store.places(first.id, 10).await;
    while !first.rx.is_empty() {
        assert!(first.offers().await.is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn another_place_after_two_seconds_waiting_for_a_heartbeat_write() {
    offer_around(Obstacle::Heartbeat).await;
}

#[tokio::test(start_paused = true)]
async fn another_place_after_two_seconds_waiting_for_a_reservation_write() {
    offer_around(Obstacle::Reservation).await;
}

#[tokio::test(start_paused = true)]
async fn another_place_after_two_seconds_with_a_full_channel() {
    offer_around(Obstacle::Full).await;
}

#[tokio::test(start_paused = true)]
async fn an_unsent_reservation_ranks_last_for_five_seconds() {
    for expired in [false, true] {
        let (store, mut old, mut first) = pair(2).await;
        let mut other = Peer::connect(&store, &first.state, 2, false).await;
        old.release(1).await;
        other.take(1).await;
        old.release(0).await;
        store.fail.store(true, SeqCst);
        tick(&first.state).await;
        assert!(other.offers().await.is_empty());
        wait_until(async || !first.state.reserving(first.id)).await;
        assert!(first.rx.is_empty());
        advance(if expired { NORMAL } else { NORMAL - PASS }).await;
        tick(&first.state).await;
        assert_eq!(first.offers().await, if expired { vec![0] } else { vec![] });
        assert_eq!(other.offers().await, if expired { vec![] } else { vec![0] });
    }
}

#[tokio::test(start_paused = true)]
async fn another_controller_can_offer_while_the_commit_reply_is_missing() {
    let (store, mut old, first) = pair(1).await;
    let mut other = Peer::connect(&store, &old.state, 2, false).await;
    old.release(0).await;
    tick(&old.state).await;
    assert!(other.offers().await.is_empty());
    advance(PASS).await;
    store.hold_reply.store(true, SeqCst);
    tick(&first.state).await;
    timeout(PASS, store.held.notified()).await.unwrap();
    store.places(first.id, 9).await;
    advance(Duration::from_secs(2) - PASS).await;
    tick(&old.state).await;
    assert_eq!(other.offers().await, [0]);
    assert!(first.state.reserving(first.id));
    assert!(first.rx.is_empty());
    advance(PASS).await;
    store.places(first.id, 10).await;
    assert!(first.rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_claim_seen_during_a_reservation_prevents_delivery() {
    let (store, mut old, new) = pair(2).await;
    old.release(0).await;
    store.hold_reply.store(true, SeqCst);
    tick(&new.state).await;
    timeout(PASS, store.held.notified()).await.unwrap();
    store.places(new.id, 9).await;

    store.claim.store(true, SeqCst);
    tick(&new.state).await;
    store.release.notify_one();
    store.places(new.id, 10).await;
    assert!(new.rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_lost_reservation_reply_repairs_the_row_without_sending() {
    let (store, mut old, mut new) = pair(1).await;
    old.release(0).await;
    store.lose_reply.store(true, SeqCst);
    tick(&new.state).await;
    wait_until(async || !store.lose_reply.load(SeqCst)).await;
    store.places(new.id, 10).await;
    assert!(
        store
            .rows()
            .await
            .sightings
            .iter()
            .all(|r| r.offers.is_empty())
    );
    assert!(new.rx.is_empty());
    tick(&new.state).await;
    assert_eq!(new.offers().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn idle_nodes_stay_visible_for_retries_after_the_move() {
    let (store, mut old, mut bad) = pair(1).await;
    old.release(0).await;
    bad.take(0).await;
    bad.release(0).await;
    bad.outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
        .await;
    store.places(bad.id, 1).await;
    tick(&bad.state).await;
    assert_eq!(bad.state.stage(), MoveStage::AllMoved);
    assert!(bad.offers().await.is_empty());
    let mut idle = Peer::connect(&store, &bad.state, 2, false).await;
    for t in 1..=16 {
        advance(Duration::from_secs(1)).await;
        if t % 5 == 1 {
            idle.send().await;
            bad.send().await;
        }
        tokio::task::yield_now().await;
    }
    advance(PASS).await;
    tick(&bad.state).await;
    assert_eq!(idle.offers().await, [0]);
    assert!(bad.offers().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn nobody_is_asked_before_the_recording() {
    let store = Store::new(true).await;
    let a = store.controller(2).state;
    let b = store.controller(2).state;
    let mut old_a = Peer::connect(&store, &a, 10, true).await;
    let mut old_b = Peer::connect(&store, &b, 11, true).await;
    old_a.take(0).await;
    old_b.take(1).await;
    let mut first = Peer::connect(&store, &a, 1, false).await;
    let mut second = Peer::connect(&store, &b, 2, false).await;
    for _ in 0..13 {
        for node in [&old_a, &old_b, &first, &second] {
            node.send().await;
        }
        for state in [&a, &b] {
            tick(state).await;
        }
        assert!(old_a.asks().await.is_empty());
        assert!(old_b.asks().await.is_empty());
        assert!(first.offers().await.is_empty());
        assert!(second.offers().await.is_empty());
        advance(NORMAL).await;
    }
    assert_eq!(a.stage(), MoveStage::Recording);
    first.leases.prepare_to_take().await.unwrap();
    old_b.state.membership.write().await.remove_node(old_b.id);
    let c = store.controller(2).state;
    old_b = Peer::connect(&store, &c, 11, true).await;
    for node in [&old_a, &first, &second] {
        node.send().await;
    }
    wait_until(async || {
        let rows = store.rows().await;
        rows.sightings.iter().all(|r| r.heard_at == rows.now)
    })
    .await;
    for _ in 0..2 {
        tick(&a).await;
        tick(&c).await;
        assert!(old_a.asks().await.is_empty());
        assert!(first.offers().await.is_empty());
        assert!(old_b.asks().await.is_empty());
        advance(Duration::from_secs(3)).await;
    }
    for state in [&a, &c] {
        tick(state).await;
    }
    assert_eq!(old_a.asks().await, [0]);
    assert_eq!(old_b.asks().await, [1]);
}

#[tokio::test(start_paused = true)]
async fn counts_that_fall_after_the_recording_stop_the_asks() {
    let (store, mut old, new) = pair(2).await;
    before_first_ask(&mut [&mut old]).await;
    tick(&old.state).await;
    assert_eq!(old.asks().await, [0]);
    new.state.membership.write().await.remove_node(new.id);
    store.places(new.id, 0).await;
    advance(Duration::from_secs(31)).await;
    old.send().await;
    old.release(0).await;
    tick(&old.state).await;
    assert_eq!(old.state.stage(), MoveStage::Waiting);
    assert_eq!(old.offers().await, [0]);
    old.take(0).await;
    let _back = Peer::connect(&store, &new.state, 2, false).await;
    before_first_ask(&mut [&mut old]).await;
    tick(&old.state).await;
    assert_eq!(old.asks().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_given_up_shard_is_offered_within_250_milliseconds() {
    let (_, mut old, mut new) = pair(1).await;
    tick(&new.state).await;
    assert!(new.offers().await.is_empty());
    old.release(0).await;
    let elapsed = new.state.placement_interval();
    assert!(elapsed <= PASS);
    advance(elapsed).await;
    tick(&new.state).await;
    assert_eq!(new.offers().await, [0]);
}

/// The next look is 250 milliseconds away at most. One right after the end of a
/// stream could ask for shards on behalf of a node whose stream ends next.
#[tokio::test(start_paused = true)]
async fn the_end_of_a_stream_wakes_nobody_during_a_move() {
    let (store, mut old, _new) = pair(1).await;
    let state = old.state.clone();
    let leaving = Node::join(&ConnectPlacementController::new(state.clone()), 1).await;
    store.places(leaving.id, 10).await;
    before_first_ask(&mut [&mut old]).await;
    tick(&state).await;
    assert_eq!(old.asks().await, [0]);
    while futures::poll!(Box::pin(state.place_returned())).is_ready() {}
    assert_eq!(state.placement_interval(), PASS);
    leaving.leave().await;
    assert!(futures::poll!(Box::pin(state.place_returned())).is_pending());
}

/// The pass has read the store before the node gave up its shards, and it is the last of
/// the fast ones.
#[tokio::test(start_paused = true)]
async fn the_end_of_a_stream_during_the_last_fast_pass_leads_to_one_more() {
    let (store, mut old, mut new) = pair(1).await;
    let state = old.state.clone();
    let leaving = Node::join(&ConnectPlacementController::new(state.clone()), 1).await;
    store.places(leaving.id, 10).await;
    before_first_ask(&mut [&mut old]).await;
    tick(&state).await;
    assert_eq!(old.asks().await, [0]);
    old.release(0).await;
    new.take(0).await;
    advance(NORMAL * 2 - PASS / 2).await;
    assert_eq!(state.placement_interval(), PASS);

    store.hold_read.store(true, SeqCst);
    let mut pass = Box::pin(state.publish_desired_placements());
    assert!(futures::poll!(&mut pass).is_pending());
    leaving.leave().await;
    advance(PASS).await;
    store.release.notify_one();
    pass.await.unwrap();
    assert_eq!(state.placement_interval(), PASS);
    tick(&state).await;
    assert_eq!(state.placement_interval(), NORMAL);
}

#[tokio::test(start_paused = true)]
async fn a_release_that_failed_is_asked_for_again() {
    let (store, mut old, new) = pair(1).await;
    before_first_ask(&mut [&mut old]).await;
    tick(&old.state).await;
    assert_eq!(old.asks().await, [0]);
    tick(&old.state).await;
    assert!(old.asks().await.is_empty());
    tick(&new.state).await;
    advance(NORMAL / 2).await;
    new.send().await;
    wait_until(async || {
        let rows = store.rows().await;
        rows.sightings
            .iter()
            .any(|r| r.node_id == new.id && r.heard_at == rows.now)
    })
    .await;
    tick(&old.state).await;
    assert!(old.asks().await.is_empty());
    advance(NORMAL / 2).await;
    tick(&old.state).await;
    assert_eq!(old.asks().await, [0]);
    old.state
        .membership
        .write()
        .await
        .mark_grace_period_for_stream(old.id, &old.tx);
    let mut again = Peer::connect(&store, &old.state, 10, true).await;
    tick(&again.state).await;
    assert_eq!(again.asks().await, [0]);
}

// A store on which one read fails after five seconds and the next one takes a
// second gives a controller a snapshot every six seconds, for as long as it is slow.
#[tokio::test(start_paused = true)]
async fn passes_six_seconds_apart_move_every_shard() {
    every_shard_moves_with_passes_apart(NORMAL, Duration::from_secs(6)).await;
}

#[tokio::test(start_paused = true)]
async fn passes_nine_seconds_apart_move_every_shard() {
    every_shard_moves_with_passes_apart(NORMAL, Duration::from_secs(9)).await;
}

#[tokio::test(start_paused = true)]
async fn slow_reads_and_a_normal_interval_of_one_second_move_every_shard() {
    every_shard_moves_with_passes_apart(Duration::from_secs(1), Duration::from_secs(6)).await;
}

async fn every_shard_moves_with_passes_apart(normal: Duration, apart: Duration) {
    const SHARDS: u32 = 3;
    let (store, mut old, mut new) = pair(SHARDS).await;
    for node in [&mut old, &mut new] {
        node.state = node.state.clone().with_placement_interval(normal);
    }
    let start = Instant::now();
    loop {
        let rows = store.rows().await;
        if UpgradeView::new(&rows, SHARDS).moved == SHARDS {
            break;
        }
        assert!(start.elapsed() < Duration::from_secs(60), "{rows:?}");
        heard_again(&store, [&old, &new]).await;
        tick(&old.state).await;
        for shard in old.asks().await {
            old.release(shard).await;
        }
        tick(&new.state).await;
        for shard in new.offers().await {
            new.take(shard).await;
            new.outcome(TakeOutcome::Serves(ShardId(shard))).await;
        }
        advance(apart).await;
    }
}

// A row that is ten seconds old promises no place any more.
async fn heard_again(store: &Store, nodes: [&Peer; 2]) {
    for node in nodes {
        node.send().await;
    }
    wait_until(async || {
        let rows = store.rows().await;
        let recent = rows.now - time::Duration::seconds(10);
        rows.sightings.iter().all(|row| row.heard_at > recent)
    })
    .await;
}

// The wait before a pass, a read that fails after five seconds and one that
// takes almost as long still belong to one head start. A longer gap doesn't.
#[tokio::test(start_paused = true)]
async fn only_a_gap_longer_than_two_slow_reads_starts_the_wait_before_asking_again() {
    let limit = PASS + NORMAL * 2;
    for (gap, asked) in [(limit - Duration::from_millis(1), vec![0]), (limit, vec![])] {
        let (store, mut old, new) = pair(1).await;
        tick(&old.state).await;
        assert!(old.asks().await.is_empty());
        advance(gap).await;
        heard_again(&store, [&old, &new]).await;
        tick(&old.state).await;
        assert_eq!(old.asks().await, asked, "after {gap:?}");
        // An unanswered ask is repeated by then, too.
        advance(NORMAL + Duration::from_secs(1)).await;
        tick(&old.state).await;
        assert_eq!(old.asks().await, [0]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_new_node_that_drains_gives_its_shards_to_the_others() {
    let (store, mut old, mut new) = pair(2).await;
    let mut other = Peer::connect(&store, &new.state, 2, false).await;
    old.release(0).await;
    tick(&new.state).await;
    assert_eq!(new.offers().await, [0]);
    assert!(other.offers().await.is_empty());
    new.take(0).await;
    new.beat.taking_bundles.push(ShardId(0));
    new.beat.drain_state = NodeDrainState::Draining;
    new.send().await;
    store.places(new.id, 0).await;
    new.release(0).await;
    new.beat.taking_bundles.clear();
    new.outcome(TakeOutcome::Refused(ShardId(0))).await;
    wait_until(async || {
        store
            .rows()
            .await
            .sightings
            .iter()
            .all(|r| r.offers.is_empty())
    })
    .await;
    tick(&new.state).await;
    assert_eq!(other.offers().await, [0]);
    assert!(new.rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn every_take_fails_on_one_node() {
    for successes in [0, 10] {
        let (store, mut old, mut bad) = pair(successes + 2).await;
        for s in 0..successes {
            old.release(s).await;
            bad.take(s).await;
            bad.outcome(TakeOutcome::Serves(ShardId(s))).await;
        }
        wait_until(async || {
            store
                .rows()
                .await
                .sightings
                .iter()
                .any(|r| r.node_id == bad.id && (successes == 0 || r.last_take == LastTake::Served))
        })
        .await;
        before_first_ask(&mut [&mut old]).await;
        tick(&old.state).await;
        let requested = old.asks().await;
        assert_eq!(
            requested,
            if successes == 0 {
                vec![0]
            } else {
                vec![10, 11]
            }
        );
        for s in &requested {
            old.release(*s).await;
        }
        tick(&bad.state).await;
        assert_eq!(bad.offers().await, requested);
        for s in &requested {
            bad.outcome(TakeOutcome::Failed(ShardId(*s), "disk".into()))
                .await;
        }
        store.places(bad.id, 1).await;
        let mut good = Peer::connect(&store, &bad.state, 2, false).await;
        tick(&bad.state).await;
        assert!(bad.offers().await.is_empty());
        assert_eq!(good.offers().await, requested);
        for s in requested {
            good.take(s).await;
            good.outcome(TakeOutcome::Serves(ShardId(s))).await;
        }
        wait_until(async || store.rows().await.failures.is_empty()).await;
        for s in 0..successes {
            bad.release(s).await;
        }
        if successes == 0 {
            old.release(1).await;
        }
        tick(&bad.state).await;
        let retries = bad.offers().await;
        assert!(retries.len() <= 1);
        for s in good.offers().await {
            good.take(s).await;
            good.outcome(TakeOutcome::Serves(ShardId(s))).await;
        }
        for s in retries {
            bad.outcome(TakeOutcome::Failed(ShardId(s), "disk".into()))
                .await;
            wait_until(async || {
                store
                    .rows()
                    .await
                    .failures
                    .iter()
                    .any(|f| f.shard == ShardId(s))
            })
            .await;
            tick(&bad.state).await;
            assert!(bad.offers().await.is_empty());
            assert_eq!(good.offers().await, [s]);
            good.take(s).await;
            good.outcome(TakeOutcome::Serves(ShardId(s))).await;
        }
        assert!(
            store
                .rows()
                .await
                .leases
                .iter()
                .all(|l| l.owner_node_id == Some(good.id.to_string()))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn one_shard_fails_on_every_node() {
    for marked in [false, true] {
        let (store, mut old, mut first) = pair(3).await;
        before_first_ask(&mut [&mut old]).await;
        tick(&old.state).await;
        assert_eq!(old.asks().await, [0]);
        old.release(0).await;
        tick(&first.state).await;
        assert_eq!(first.offers().await, [0]);
        if marked {
            first.take(0).await;
            first.release(0).await;
        }
        first
            .outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
            .await;
        store.places(first.id, 1).await;
        let mut second = Peer::connect(&store, &first.state, 2, false).await;
        advance(Duration::from_secs(1)).await;
        tick(&first.state).await;
        assert!(first.offers().await.is_empty());
        assert_eq!(second.offers().await, [0]);
        second
            .outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
            .await;
        store.places(second.id, 1).await;
        for sec in 1..=5 {
            advance(Duration::from_secs(1)).await;
            tick(&old.state).await;
            assert!(old.asks().await.is_empty());
            assert_eq!(
                store
                    .rows()
                    .await
                    .leases
                    .iter()
                    .filter(|l| l.owner_node_id == Some(old.id.to_string()))
                    .count(),
                2
            );
            tick(&first.state).await;
            assert_eq!(
                first.offers().await,
                if sec == 5 { vec![0] } else { vec![] }
            );
            assert!(second.offers().await.is_empty());
        }
        first.take(0).await;
        first.outcome(TakeOutcome::Serves(ShardId(0))).await;
        wait_until(async || store.rows().await.failures.is_empty()).await;
        tick(&old.state).await;
        assert_eq!(old.asks().await, [1, 2]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_stopping_node_releases_to_another_in_the_same_pass() {
    let (store, mut old, mut first) = pair(1).await;
    let mut second = Peer::connect(&store, &first.state, 2, false).await;
    old.release(0).await;
    first.take(0).await;
    first.send().await;
    tick(&first.state).await;
    assert!(first.offers().await.is_empty());
    assert!(second.offers().await.is_empty());
    while futures::poll!(Box::pin(first.state.place_returned())).is_ready() {}
    first.beat.drain_state = NodeDrainState::Draining;
    first.release(0).await;
    first.send().await;
    assert!(futures::poll!(Box::pin(first.state.place_returned())).is_ready());
    tick(&first.state).await;
    assert_eq!(second.offers().await, [0]);
    assert!(first.rx.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_full_channel_after_the_commit_returns_the_place() {
    let (store, mut old, mut new) = pair(1).await;
    old.release(0).await;
    *store.hold_offer.lock().unwrap() = Some(new.id);
    tick(&new.state).await;
    timeout(PASS, store.held.notified()).await.unwrap();
    while new.tx.capacity() > 0 {
        new.tx
            .try_send(ControllerDirective::DesiredPlacement(Default::default()))
            .unwrap();
    }
    let writes = store.writes.load(SeqCst);
    store.release.notify_one();
    wait_until(async || store.writes.load(SeqCst) > writes).await;
    store.places(new.id, 10).await;
    while !new.rx.is_empty() {
        assert!(new.offers().await.is_empty());
    }
    tick(&new.state).await;
    assert_eq!(new.offers().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_later_stream_fences_a_reservation_already_in_flight() {
    let (store, mut old, new) = pair(1).await;
    old.release(0).await;
    *store.hold_offer.lock().unwrap() = Some(new.id);
    tick(&new.state).await;
    timeout(PASS, store.held.notified()).await.unwrap();
    store
        .inner
        .record_sighting(
            &NodeSighting {
                stream_open: true,
                node_id: new.id,
                data_version: DATA_VERSION,
                stream: 2,
                endpoint: "node:2".into(),
                places_free: 10,
                offers: vec![],
                last_take: LastTake::None,
                heartbeat_age: Duration::ZERO,
            },
            &[],
        )
        .await
        .unwrap();
    store.release.notify_one();
    wait_until(async || store.superseded.load(SeqCst) > 0).await;
    tick(&new.state).await;
    assert!(new.rx.is_empty());
    store.places(new.id, 10).await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_shard_cannot_race_its_own_failure_report() {
    let (store, mut old, mut new) = pair(1).await;
    old.release(0).await;
    new.take(0).await;
    new.release(0).await;
    tick(&new.state).await;
    assert_eq!(new.state.stage(), MoveStage::AllMoved);
    assert_eq!(new.offers().await, [0]);
    store.places(new.id, 9).await;
    store.hold.store(true, SeqCst);
    new.outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
        .await;
    wait_until(async || !store.hold.load(SeqCst)).await;
    tick(&new.state).await;
    assert!(new.offers().await.is_empty());
    store.release.notify_one();
    store.places(new.id, 1).await;
}

#[tokio::test(start_paused = true)]
async fn an_overdue_offer_can_race_another_controller_without_a_failure() {
    let (store, mut old, mut first) = pair(1).await;
    let mut second = Peer::connect(&store, &old.state, 2, false).await;
    old.release(0).await;
    tick(&first.state).await;
    assert_eq!(first.offers().await, [0]);
    tick(&old.state).await;
    assert!(second.offers().await.is_empty());
    advance(Duration::from_secs(2)).await;
    tick(&old.state).await;
    assert_eq!(second.offers().await, [0]);
    first.take(0).await;
    assert!(matches!(
        second
            .leases
            .try_acquire_bundle(ShardId(0), second.id.to_string(), "node:2".into())
            .await
            .unwrap(),
        LeaseOutcome::Rejected { .. }
    ));
    second.outcome(TakeOutcome::Refused(ShardId(0))).await;
    first.outcome(TakeOutcome::Serves(ShardId(0))).await;
    store.places(second.id, 10).await;
    assert!(store.rows().await.failures.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failed_shard_without_an_offer_can_race_on_two_local_streams() {
    let (store, mut old, mut first) = pair(1).await;
    old.release(0).await;
    tick(&first.state).await;
    assert_eq!(first.offers().await, [0]);
    first
        .outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
        .await;
    store.places(first.id, 1).await;

    let other = other_controller(&store);
    let remote = Peer::connect(&other, &other.controller(1).state, 2, false).await;
    other.fail_read.store(true, SeqCst);
    advance(Duration::from_secs(7)).await;
    let mut second = Peer::connect(&store, &store.controller(1).state, 3, false).await;
    for seconds in [0, 5, 5, 5, 5, 5, 4] {
        advance(Duration::from_secs(seconds)).await;
        for node in [&remote, &first, &second] {
            node.send().await;
        }
        assert!(remote.state.publish_desired_placements().await.is_err());
        tick(&first.state).await;
        tick(&second.state).await;
        assert_eq!(first.state.planned_owners()[&ShardId(0)], remote.id);
        assert!(first.offers().await.is_empty());
        assert!(second.offers().await.is_empty());
    }
    // The untried node's controller misses its chance to offer first.
    // A later pass can still race the failed node's controller.
    for seconds in [1, 4] {
        advance(Duration::from_secs(seconds)).await;
        tick(&first.state).await;
        assert!(first.offers().await.is_empty());
    }
    advance(Duration::from_secs(1)).await;
    *store.hold_offer.lock().unwrap() = Some(first.id);
    tick(&first.state).await;
    timeout(PASS, store.held.notified()).await.unwrap();
    tick(&second.state).await;
    assert_eq!(second.offers().await, [0]);
    store.release.notify_one();
    assert_eq!(first.offers().await, [0]);
    first.take(0).await;
    assert!(matches!(
        second
            .leases
            .try_acquire_bundle(ShardId(0), second.id.to_string(), "node:2".into())
            .await
            .unwrap(),
        LeaseOutcome::Rejected { .. }
    ));
    second.outcome(TakeOutcome::Refused(ShardId(0))).await;
    store.places(second.id, 10).await;
    let rows = store.rows().await;
    assert_eq!(rows.failures.len(), 1);
    assert_eq!(rows.failures[0].node_id, first.id);
    assert_eq!(
        rows.sightings
            .iter()
            .find(|r| r.node_id == second.id)
            .unwrap()
            .last_take,
        LastTake::None
    );
    first.outcome(TakeOutcome::Serves(ShardId(0))).await;
    wait_until(async || store.rows().await.failures.is_empty()).await;
}

#[tokio::test(start_paused = true)]
async fn a_failure_wakes_the_move_after_the_place_is_published() {
    let (store, mut old, mut new) = pair(1).await;
    old.release(0).await;
    tick(&new.state).await;
    assert_eq!(new.offers().await, [0]);
    while futures::poll!(Box::pin(new.state.place_returned())).is_ready() {}
    new.outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
        .await;
    store.places(new.id, 1).await;
    assert!(futures::poll!(Box::pin(new.state.place_returned())).is_ready());
}

#[tokio::test(start_paused = true)]
async fn the_overdue_fallback_needs_recent_contact_too() {
    let (_, mut old, mut new) = pair(1).await;
    old.release(0).await;
    tick(&old.state).await;
    advance(Duration::from_secs(11)).await;
    tick(&new.state).await;
    assert!(new.offers().await.is_empty());
    advance(Duration::from_secs(2)).await;
    tick(&new.state).await;
    assert!(new.offers().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn the_last_service_report_still_clears_failures() {
    let (store, mut old, mut new) = pair(1).await;
    old.release(0).await;
    new.outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
        .await;
    store.places(new.id, 1).await;
    new.take(0).await;
    let stream = new
        .state
        .membership
        .read()
        .await
        .get(new.id)
        .unwrap()
        .stream
        .clone();
    let writer = stream.writer.lock().await;
    new.outcome(TakeOutcome::Serves(ShardId(0))).await;
    stream.end();
    drop(writer);
    new.state.finish_sightings().await;
    assert!(store.rows().await.failures.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_finished_store_waits_for_the_claim_after_the_lease_lapses() {
    let store = Store::expiring();
    let state = store.controller(1).state;
    store
        .inner
        .try_acquire_bundle(
            ShardId(0),
            IncarnationId::new().to_string(),
            "alone:1".into(),
        )
        .await
        .unwrap();
    store.claim.store(true, SeqCst);
    let mut peer = Peer::connect(&store, &state, 2, false).await;
    for _ in 0..8 {
        tick(&state).await;
        assert_eq!(state.stage(), MoveStage::Finished);
        assert!(peer.offers().await.is_empty());
        advance(NORMAL).await;
        peer.send().await;
    }
    store.claim.store(false, SeqCst);
    tick(&state).await;
    assert_eq!(peer.offers().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_committed_take_blocks_another_offer_until_the_lease_lapses() {
    for split in [false, true] {
        for release in [true, false] {
            let store = Store::expiring();
            let a = store.controller(1).state;
            let b = if split {
                store.controller(1).state
            } else {
                a.clone()
            };
            let mut first = Peer::connect(&store, &a, 1, false).await;
            tick(&a).await;
            assert_eq!(first.offers().await, [0]);
            first.take(0).await;
            first.beat.taking_bundles.push(ShardId(0));
            first.send().await;
            store.places(first.id, 9).await;
            let mut second = Peer::connect(&store, &b, 2, false).await;
            for t in 0..=6 {
                if t > 0 {
                    advance(NORMAL).await;
                    first.send().await;
                    second.send().await;
                }
                if split {
                    tick(&a).await;
                }
                tick(&b).await;
                assert!(first.offers().await.is_empty());
                assert_eq!(second.offers().await, if t == 6 { vec![0] } else { vec![] });
            }
            second.take(0).await;
            second.outcome(TakeOutcome::Serves(ShardId(0))).await;
            store.places(second.id, 10).await;
            let mut third = Peer::connect(&store, &a, 3, false).await;
            tick(&a).await;
            assert!(first.offers().await.is_empty());
            assert!(third.offers().await.is_empty());
            if release {
                second.release(0).await;
            }
            b.membership.write().await.remove_node(second.id);
            store.places(second.id, 0).await;
            for _ in 0..if release { 0 } else { 6 } {
                advance(NORMAL).await;
                first.send().await;
                third.send().await;
            }
            tick(&a).await;
            assert!(first.offers().await.is_empty());
            assert_eq!(third.offers().await, [0]);
            third.take(0).await;
            store.places(first.id, 9).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_takeover_in_progress_is_not_offered_to_a_third_node() {
    let store = Store::expiring();
    let state = store.controller(1).state;
    let mut first = Peer::connect(&store, &state, 1, false).await;
    first.take(0).await;
    let mut second = Peer::connect(&store, &state, 2, false).await;
    let mut third = Peer::connect(&store, &state, 3, false).await;
    for t in 0..=7 {
        tick(&state).await;
        assert!(first.offers().await.is_empty());
        assert_eq!(second.offers().await, if t == 6 { vec![0] } else { vec![] });
        assert!(third.offers().await.is_empty());
        advance(NORMAL).await;
        first.send().await;
        second.send().await;
        third.send().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_shard_waits_for_the_next_regular_pass() {
    let store = Store::new(false).await;
    let state = store.controller(3).state;
    let mut peer = Peer::connect(&store, &state, 1, false).await;
    peer.beat.last_take = LastTake::Failed;
    peer.send().await;
    store.places(peer.id, 1).await;
    tick(&state).await;
    for shard in 0..2 {
        assert_eq!(peer.offers().await, [shard]);
        peer.outcome(TakeOutcome::Refused(ShardId(shard))).await;
        state.place_returned().await;
        state.placement_after_wake().await.unwrap();
    }
    assert_eq!(peer.offers().await, [2]);
    peer.take(2).await;
    peer.outcome(TakeOutcome::Serves(ShardId(2))).await;
    state.placement_after_wake().await.unwrap();
    assert!(peer.offers().await.is_empty());
    advance(NORMAL).await;
    tick(&state).await;
    assert_eq!(peer.offers().await, [0, 1]);
}

#[tokio::test(start_paused = true)]
async fn returning_to_old_nodes_waits_five_seconds_for_an_unanswered_offer() {
    let store = Store::new(true).await;
    let state = store.controller(1).state;
    let mut new = Peer::connect(&store, &state, 1, false).await;
    tick(&state).await;
    assert_eq!(new.offers().await, [0]);
    store.places(new.id, 9).await;
    let mut old = Peer::connect(&store, &state, 2, true).await;
    for t in 0..=5 {
        tick(&state).await;
        assert!(new.offers().await.is_empty());
        assert_eq!(old.offers().await, if t == 5 { vec![0] } else { vec![] });
        advance(Duration::from_secs(1)).await;
        new.send().await;
        old.send().await;
    }
    assert!(!store.rows().await.recorded);
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_every_ten_seconds_cannot_renew_an_unanswered_offer() {
    let store = Store::new(true).await;
    let controller = store.controller(1);
    let state = controller.state.clone();
    let mut first = Peer::connect(&store, &state, 1, false).await;
    tick(&state).await;
    assert_eq!(first.offers().await, [0]);
    store.places(first.id, 9).await;
    tick(&state).await;
    assert!(first.offers().await.is_empty());
    let taking = pb::RuntimeHeartbeat {
        taking_bundles: vec![0],
        ..Default::default()
    };
    for stream in 2..=4 {
        advance(NORMAL * 2).await;
        state.membership.write().await.remove_node(first.id);
        store.places(first.id, 0).await;
        let mut replacement = Node::open(&controller, first.id, stream).await;
        replacement.send(taking.clone()).await;
        store.places(first.id, 9).await;
        let mut other = Peer::connect(&store, &state, u128::from(stream), false).await;
        tick(&state).await;
        assert!(replacement.next().await.is_empty());
        assert_eq!(other.offers().await, [0]);
        other.outcome(TakeOutcome::Refused(ShardId(0))).await;
        state.membership.write().await.remove_node(other.id);
        store.places(other.id, 0).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_free_shard_goes_to_another_node_after_five_seconds() {
    let (store, mut old, mut first) = pair(1).await;
    old.release(0).await;
    tick(&first.state).await;
    assert_eq!(first.offers().await, [0]);
    let mut other = Peer::connect(&store, &first.state, 2, false).await;
    for t in 0..=20 {
        tick(&first.state).await;
        assert!(first.offers().await.is_empty());
        assert_eq!(other.offers().await, if t == 20 { vec![0] } else { vec![] });
        advance(PASS).await;
    }
    store.places(first.id, 9).await;
}

#[tokio::test(start_paused = true)]
async fn the_next_offer_wakes_exactly_five_seconds_after_a_failed_take() {
    let store = Store::new(false).await;
    let state = store.controller(1).state;
    let mut peer = Peer::connect(&store, &state, 1, false).await;
    tick(&state).await;
    assert_eq!(peer.offers().await, [0]);
    advance(Duration::from_millis(10)).await;
    peer.outcome(TakeOutcome::Failed(ShardId(0), "disk".into()))
        .await;
    store.places(peer.id, 1).await;
    let failed = Instant::now();
    while futures::poll!(Box::pin(state.place_returned())).is_ready() {}
    advance(NORMAL - Duration::from_millis(10)).await;
    tick(&state).await;
    assert!(peer.offers().await.is_empty());
    let reads = store.reads.load(SeqCst);
    timeout(NORMAL, state.place_returned()).await.unwrap();
    assert_eq!(failed.elapsed(), NORMAL);
    state.placement_after_wake().await.unwrap();
    assert_eq!(peer.offers().await, [0]);
    assert_eq!(store.reads.load(SeqCst), reads + 1);
    assert!(
        timeout(NORMAL - Duration::from_millis(20), state.place_returned())
            .await
            .is_err()
    );
}
