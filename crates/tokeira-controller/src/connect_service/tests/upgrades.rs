//! Exercise the served membership reader and the store writer independently.
//! The store and the controller advance on the same paused clock.

use std::{
    sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use pb::{LastTake as Last, TakeResult as Taken};
use tokeira_storage::{
    ClaimHolder, FailedTake, GenerationAdvanceResult, MoveStage, NodeSighting, SightingWrite,
    StageSeen, UpgradeRows, UpgradeView, stage, tokio_store_clock,
};
use tokeira_types::GenerationCounter;
use tokio::{
    sync::Notify,
    time::{Instant, advance},
};

use super::*;

mod deadlines;
mod moves;
mod routes;

#[derive(Default)]
struct Store {
    inner: InMemoryStore,
    hold: AtomicBool,
    hold_offer: std::sync::Mutex<Option<IncarnationId>>,
    held: Notify,
    release: Notify,
    fail: AtomicBool,
    lose_reply: AtomicBool,
    hold_reply: AtomicBool,
    bad_write: AtomicBool,
    write_fault: AtomicBool,
    fail_read: AtomicBool,
    hold_read: AtomicBool,
    hold_finish: AtomicBool,
    fail_finish: AtomicBool,
    finish_calls: AtomicUsize,
    recorded: AtomicUsize,
    refuse_old: AtomicBool,
    generation_latency: AtomicBool,
    stall_generation_read: AtomicBool,
    stall_generation_write: AtomicBool,
    stall_clear: AtomicBool,
    stall_sweep: AtomicBool,
    claim: AtomicBool,
    unprepared: AtomicBool,
    reads: AtomicUsize,
    writes: AtomicUsize,
    sweeps: AtomicUsize,
    generations: AtomicUsize,
    superseded: AtomicUsize,
}

impl Store {
    fn expiring() -> Arc<Self> {
        Arc::new(Self {
            inner: InMemoryStore::default()
                .with_clock(tokio_store_clock())
                .with_lease_duration(time::Duration::seconds(30)),
            ..Self::default()
        })
    }

    async fn new(previous: bool) -> Arc<Self> {
        let store = Arc::new(Self {
            inner: InMemoryStore::default().with_clock(tokio_store_clock()),
            ..Self::default()
        });
        if previous {
            store.inner.make_previous_store().await;
        }
        store
    }

    fn controller(self: &Arc<Self>, shards: u32) -> ConnectPlacementController {
        ConnectPlacementController::new(PlacementControllerState::new(
            ControllerConfig {
                bundle_count: shards,
                shard_count: shards,
                ..ControllerConfig::default()
            },
            Arc::new(self.inner.clone()),
            self.clone(),
        ))
    }

    async fn rows(&self) -> UpgradeRows {
        self.inner.upgrade_rows().await.unwrap()
    }

    async fn places(&self, id: IncarnationId, count: u32) {
        wait_until(async || {
            self.rows()
                .await
                .sightings
                .iter()
                .any(|r| r.node_id == id && r.places_free == count)
        })
        .await;
    }
}

#[async_trait]
impl ControlRepository for Store {
    async fn record_upgrade_finished(&self) -> Result<tokeira_storage::FinishWrite> {
        self.finish_calls.fetch_add(1, SeqCst);
        if self.hold_finish.swap(false, SeqCst) {
            self.held.notify_one();
            self.release.notified().await;
        }
        anyhow::ensure!(!self.fail_finish.swap(false, SeqCst), "finish refused");
        let answer = self.inner.record_upgrade_finished().await?;
        if answer == tokeira_storage::FinishWrite::Recorded {
            self.recorded.fetch_add(1, SeqCst);
        }
        Ok(answer)
    }

    async fn upgrade_rows(&self) -> Result<UpgradeRows> {
        self.reads.fetch_add(1, SeqCst);
        anyhow::ensure!(!self.fail_read.load(SeqCst), "read failed");
        let mut rows = self.rows().await;
        if self.hold_read.swap(false, SeqCst) {
            self.release.notified().await;
        }
        if self.unprepared.load(SeqCst) {
            rows.prepared = false;
            rows.sightings.clear();
        }
        if self.claim.load(SeqCst) {
            rows.claim = Some(ClaimHolder {
                claim_name: "standalone",
                owner_id: "owner".into(),
                expires_at: rows.now + time::Duration::MINUTE,
                wait_until: rows.now + time::Duration::MINUTE,
            });
        }
        Ok(rows)
    }

    async fn record_sighting(
        &self,
        sighting: &NodeSighting,
        failures: &[FailedTake],
    ) -> Result<SightingWrite> {
        let entered = Instant::now();
        self.writes.fetch_add(1, SeqCst);
        anyhow::ensure!(
            !self.refuse_old.load(SeqCst) || sighting.data_version >= DATA_VERSION,
            "old sighting refused"
        );
        if !sighting.offers.is_empty()
            && self
                .hold_offer
                .lock()
                .unwrap()
                .take_if(|id| *id == sighting.node_id)
                .is_some()
        {
            self.held.notify_one();
            self.release.notified().await;
        }
        if self.hold.swap(false, SeqCst) {
            self.write_fault.store(true, SeqCst);
            self.release.notified().await;
        }
        if self.fail.swap(false, SeqCst) {
            self.write_fault.store(true, SeqCst);
            anyhow::bail!("write failed");
        }
        let mut report = sighting.clone();
        report.heartbeat_age += entered.elapsed();
        let row = |rows: UpgradeRows| {
            rows.sightings
                .into_iter()
                .find(|r| r.node_id == report.node_id)
        };
        let before = row(self.rows().await);
        let written = self.inner.record_sighting(&report, failures).await?;
        let Some(after) = row(self.rows().await) else {
            // The paused clock can skip the entire visible contact window.
            assert!(report.heartbeat_age > Duration::from_secs(300));
            return Ok(written);
        };
        if before
            .as_ref()
            .is_some_and(|r| r.heard_at > after.heard_at || r.stream > report.stream && *r != after)
        {
            self.bad_write.store(true, SeqCst);
        }
        if written == SightingWrite::LaterStream {
            self.superseded.fetch_add(1, SeqCst);
        }
        if self.hold_reply.swap(false, SeqCst) {
            self.held.notify_one();
            self.release.notified().await;
        }
        if self.lose_reply.swap(false, SeqCst) {
            self.write_fault.store(true, SeqCst);
            anyhow::bail!("reply lost");
        }
        Ok(written)
    }
    async fn clear_take_failures(&self, shard: ShardId, owner: IncarnationId) -> Result<()> {
        if self.stall_clear.swap(false, SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.clear_take_failures(shard, owner).await
    }
    async fn forget_old_sightings(&self) -> Result<()> {
        self.sweeps.fetch_add(1, SeqCst);
        if self.stall_sweep.swap(false, SeqCst) {
            std::future::pending::<()>().await;
        }
        self.inner.forget_old_sightings().await
    }
    async fn advance_generation(&self, _: GenerationCounter) -> Result<GenerationAdvanceResult> {
        self.generations.fetch_add(1, SeqCst);
        if self.stall_generation_write.swap(false, SeqCst) {
            std::future::pending::<()>().await;
        }
        anyhow::bail!("generation unavailable")
    }
    async fn current_generation(&self) -> Result<GenerationCounter> {
        if self.stall_generation_read.swap(false, SeqCst) {
            std::future::pending::<()>().await;
        }
        if self.generation_latency.load(SeqCst) {
            advance(Duration::from_millis(20)).await;
        }
        self.inner.current_generation().await
    }
}

struct Node {
    id: IncarnationId,
    requests: RequestSender,
    directives: ServiceStream<WireControllerDirective>,
    state: PlacementControllerState,
    sequence: u32,
}

impl Node {
    async fn open(controller: &ConnectPlacementController, id: IncarnationId, stream: u64) -> Self {
        Self::try_open(controller, id, stream).await.unwrap()
    }

    async fn try_open(
        controller: &ConnectPlacementController,
        id: IncarnationId,
        stream: u64,
    ) -> Result<Self, connectrpc::ConnectError> {
        let (requests, rx) = mpsc::channel(8);
        let registration = pb::RuntimeRegistration {
            node_id: id.to_string(),
            host: "127.0.0.1".into(),
            port: 7233,
            data_version: if stream == 0 { 0 } else { DATA_VERSION.0 },
            stream,
            ..Default::default()
        };
        let frame = pb::RuntimeMembershipRequest {
            request: Some(runtime_membership_request::Request::Registration(
                registration.into(),
            )),
            ..Default::default()
        };
        requests
            .try_send(Ok(StreamMessage::from_message(&frame)))
            .unwrap();
        let directives = controller
            .runtime_membership(RequestContext::default(), Box::pin(ReceiverStream::new(rx)))
            .await?
            .body;
        let mut node = Self {
            id,
            requests,
            directives,
            state: controller.state.clone(),
            sequence: 0,
        };
        let first = node.next().await;
        if stream != 0 {
            assert!(first.is_empty());
        }
        Ok(node)
    }

    async fn join(controller: &ConnectPlacementController, stream: u64) -> Self {
        let mut node = Self::open(controller, IncarnationId::new(), stream).await;
        node.send(pb::RuntimeHeartbeat::default()).await;
        node
    }

    /// End the stream, and wait until the controller has noticed it.
    async fn leave(mut self) {
        drop(self.requests);
        while let Some(Ok(_)) = self.directives.next().await {}
    }

    async fn send(&mut self, mut heartbeat: pb::RuntimeHeartbeat) {
        self.sequence += 1;
        heartbeat.owned_bundle_count = self.sequence;
        let frame = pb::RuntimeMembershipRequest {
            request: Some(runtime_membership_request::Request::Heartbeat(
                heartbeat.into(),
            )),
            ..Default::default()
        };
        self.requests
            .send(Ok(StreamMessage::from_message(&frame)))
            .await
            .unwrap();
        wait_until(async || {
            self.state
                .membership
                .read()
                .await
                .get(self.id)
                .unwrap()
                .heartbeat
                .owned_bundle_count
                == self.sequence
        })
        .await;
    }

    async fn next(&mut self) -> Vec<u32> {
        let desired = placement_of(self.directives.next().await.unwrap().unwrap());
        assert_eq!(desired.data_version, DATA_VERSION.0);
        assert!(desired.relinquish_bundles.is_empty());
        desired.acquire_bundles
    }

    async fn acquire(&self, store: &Store, shard: u32) {
        assert!(matches!(
            store
                .inner
                .try_acquire_bundle(ShardId(shard), self.id.to_string(), "127.0.0.1:7233".into())
                .await
                .unwrap(),
            LeaseOutcome::Acquired { .. }
        ));
    }

    async fn serve(&mut self, store: &Store, shard: u32) {
        self.acquire(store, shard).await;
        self.outcome(shard, Taken::TAKE_RESULT_SERVES).await;
    }

    async fn outcome(&mut self, shard: u32, result: Taken) {
        self.send(pb::RuntimeHeartbeat {
            last_take: EnumValue::Known(match result {
                Taken::TAKE_RESULT_FAILED => Last::LAST_TAKE_FAILED,
                Taken::TAKE_RESULT_SERVES => Last::LAST_TAKE_SERVED,
                _ => Last::LAST_TAKE_NONE,
            }),
            take_outcomes: vec![pb::TakeOutcome {
                bundle_id: shard,
                result: EnumValue::Known(result),
                error: "disk".into(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn healthy_shards_serve_before_a_failed_shard_is_retried() {
    let store = Store::new(false).await;
    let controller = store.controller(4);
    let mut node = Node::join(&controller, 1).await;
    node.outcome(0, Taken::TAKE_RESULT_FAILED).await;
    store.places(node.id, 1).await;
    let start = Instant::now();
    let state = &controller.state;
    state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [1]);
    node.serve(&store, 1).await;
    assert!(futures::poll!(Box::pin(state.place_returned())).is_ready());
    state.placement_after_wake().await.unwrap();
    assert_eq!(node.next().await, [2, 3]);
    for shard in [2, 3] {
        node.serve(&store, shard).await;
    }
    assert!(futures::poll!(Box::pin(state.place_returned())).is_ready());
    state.placement_after_wake().await.unwrap();
    assert!(node.next().await.is_empty());
    assert!(futures::poll!(Box::pin(state.place_returned())).is_pending());
    assert_eq!(start, Instant::now());
    advance(Duration::from_secs(5)).await;
    state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_store_that_fails_every_take_costs_one_snapshot_per_tick() {
    let store = Store::new(false).await;
    let controller = store.controller(4);
    let mut node = Node::join(&controller, 1).await;
    node.send(pb::RuntimeHeartbeat {
        last_take: EnumValue::Known(Last::LAST_TAKE_FAILED),
        ..Default::default()
    })
    .await;
    store.places(node.id, 1).await;
    let start = Instant::now();
    let reads = store.reads.load(SeqCst);
    let mut attempts = 0;
    for _ in 0..12 {
        advance(Duration::from_secs(5)).await;
        for pass in 0..2 {
            if pass == 0 {
                controller.state.placement_pass().await.unwrap();
            } else {
                controller.state.placement_after_wake().await.unwrap();
            }
            let offers = node.next().await;
            assert_eq!(offers.len(), 1);
            attempts += 1;
            node.outcome(offers[0], Taken::TAKE_RESULT_FAILED).await;
            if futures::poll!(Box::pin(controller.state.place_returned())).is_pending() {
                break;
            }
        }
    }
    assert_eq!(start.elapsed(), Duration::from_secs(60));
    assert_eq!((attempts, store.reads.load(SeqCst) - reads), (12, 12));
}

#[tokio::test(start_paused = true)]
async fn a_failed_shard_cannot_block_a_dead_nodes_shards() {
    let store = Store::expiring();
    let controller = store.controller(4);
    let mut lost = Node::join(&controller, 1).await;
    for shard in 1..4 {
        lost.serve(&store, shard).await;
    }
    let mut live = Node::join(&controller, 1).await;
    live.outcome(0, Taken::TAKE_RESULT_FAILED).await;
    store.places(live.id, 1).await;
    drop(lost);
    let state = &controller.state;
    for _ in 0..6 {
        advance(Duration::from_secs(5)).await;
        live.send(pb::RuntimeHeartbeat {
            last_take: EnumValue::Known(Last::LAST_TAKE_FAILED),
            ..Default::default()
        })
        .await;
    }
    state.placement_pass().await.unwrap();
    assert_eq!(live.next().await, [1]);
    live.serve(&store, 1).await;
    assert!(futures::poll!(Box::pin(state.place_returned())).is_ready());
    state.placement_after_wake().await.unwrap();
    let offers = live.next().await;
    // The failed shard has waited a full lease duration. Its retry
    // can use a spare place after both lapsed shards on this wake.
    assert_eq!(offers, [2, 3, 0]);
    for shard in offers {
        live.serve(&store, shard).await;
    }
    for lease in store.rows().await.leases {
        assert_eq!(lease.owner_node_id, Some(live.id.to_string()));
    }
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_take_cannot_hold_a_lapsed_lease() {
    let store = Store::expiring();
    let controller = store.controller(1);
    let state = &controller.state;
    let mut owner = Node::join(&controller, 1).await;
    state.placement_pass().await.unwrap();
    assert_eq!(owner.next().await, [0]);
    owner.acquire(&store, 0).await;
    let mut other = Node::join(&controller, 1).await;
    for tick in 1..=6 {
        advance(Duration::from_secs(5)).await;
        owner
            .send(pb::RuntimeHeartbeat {
                taking_bundles: vec![0],
                ..Default::default()
            })
            .await;
        other.send(pb::RuntimeHeartbeat::default()).await;
        state.placement_pass().await.unwrap();
        assert!(owner.next().await.is_empty());
        assert_eq!(other.next().await, if tick == 6 { vec![0] } else { vec![] });
    }
    state.placement_pass().await.unwrap();
    assert!(owner.next().await.is_empty());
    assert!(other.next().await.is_empty());
    other.serve(&store, 0).await;
    store.places(other.id, 10).await;
    store.places(owner.id, 9).await;
    owner.outcome(0, Taken::TAKE_RESULT_REFUSED).await;
    store.places(owner.id, 10).await;
    state.placement_pass().await.unwrap();
    assert!(owner.next().await.is_empty());
    assert!(other.next().await.is_empty());
    assert_eq!(
        store.rows().await.leases[0].owner_node_id,
        Some(other.id.to_string())
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_end_of_an_earlier_stream_changes_nothing() {
    let store = Store::new(false).await;
    let a = store.controller(1);
    let b = store.controller(1);
    let first = Node::join(&a, 1).await;
    store.places(first.id, 10).await;
    let mut second = Node::open(&b, first.id, 2).await;
    second
        .send(pb::RuntimeHeartbeat {
            taking_bundles: vec![0],
            ..Default::default()
        })
        .await;
    store.places(first.id, 9).await;
    let current = store.rows().await.sightings;
    drop(first);
    wait_until(async || store.superseded.load(SeqCst) == 1).await;
    assert_eq!(store.rows().await.sightings, current);
}

/// Their last heartbeats were lost with the connections, so the controller only
/// sees that the streams have ended. That alone frees no shard. The first end
/// wakes the loop, and the others lead to one more pass together.
#[tokio::test(start_paused = true)]
async fn nodes_that_leave_together_cost_two_passes_and_no_wait() {
    let store = Store::new(false).await;
    let controller = store.controller(4);
    let state = &controller.state;
    let mut live = Node::join(&controller, 1).await;
    store.places(live.id, 10).await;
    let mut leaving = Vec::new();
    for shard in 0..4 {
        let mut node = Node::join(&controller, 1).await;
        node.serve(&store, shard).await;
        store.places(node.id, 10).await;
        leaving.push(node);
    }
    state.placement_pass().await.unwrap();
    assert!(live.next().await.is_empty());
    while futures::poll!(Box::pin(state.place_returned())).is_ready() {}

    for lease in store.rows().await.leases {
        if lease.bundle_id == ShardId(3) {
            continue;
        }
        let owner = lease.owner_node_id.unwrap();
        store
            .inner
            .relinquish_bundle(lease.bundle_id, owner, lease.epoch)
            .await
            .unwrap();
    }
    let ids: Vec<_> = leaving.iter().map(|node| node.id).collect();
    let interval = state.placement_interval();
    assert_eq!(interval, Duration::from_secs(5));
    let (start, reads) = (Instant::now(), store.reads.load(SeqCst));
    drop(leaving);
    let woken = tokio::time::timeout(interval, state.place_returned()).await;
    assert!(woken.is_ok(), "the loop waits for its next regular tick");
    // A pass before that could offer them their own shards again.
    let membership = state.membership.read().await;
    let gone = |id: &IncarnationId| membership.directive_sender(*id).is_none();
    assert!(ids.iter().all(gone), "the loop wakes too early");
    drop(membership);
    state.placement_after_wake().await.unwrap();
    // The fourth node hasn't released its lease, which may still be renewed.
    assert_eq!(live.next().await, [0, 1, 2]);
    state.place_returned().await;
    state.placement_after_wake().await.unwrap();
    assert!(futures::poll!(Box::pin(state.place_returned())).is_pending());
    assert_eq!(store.reads.load(SeqCst) - reads, 2);
    assert_eq!(start, Instant::now());
}

#[tokio::test(start_paused = true)]
async fn a_held_store_does_not_stop_the_heartbeats() {
    let store = Store::new(false).await;
    store.hold.store(true, SeqCst);
    let controller = store.controller(8);
    let mut node = Node::open(&controller, IncarnationId::new(), 1).await;
    wait_until(async || store.writes.load(SeqCst) == 1).await;
    for step in 1..=5 {
        advance(Duration::from_millis(500)).await;
        node.send(pb::RuntimeHeartbeat {
            taking_bundles: (0..step).collect(),
            ..Default::default()
        })
        .await;
        let mut membership = controller.state.membership.write().await;
        membership.expire_silent_nodes(
            tokio::time::Instant::now(),
            Duration::from_secs(15),
            Duration::from_secs(30),
        );
        assert_eq!(membership.get(node.id).unwrap().membership_state, Active);
    }
    store.release.notify_one();
    store.places(node.id, 5).await;
    assert_eq!(store.writes.load(SeqCst), 2);
    assert_eq!(
        store.rows().await.sightings[0].offers,
        (0..5).map(ShardId).collect::<Vec<_>>()
    );
}

#[tokio::test(start_paused = true)]
async fn a_lone_owner_must_answer_before_retrying_its_lapsed_lease() {
    let store = Store::expiring();
    let controller = store.controller(1);
    let mut node = Node::join(&controller, 1).await;
    let state = &controller.state;
    state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [0]);
    node.acquire(&store, 0).await;
    state.placement_pass().await.unwrap();
    assert!(node.next().await.is_empty());
    for _ in 0..6 {
        advance(Duration::from_secs(5)).await;
        node.send(pb::RuntimeHeartbeat {
            taking_bundles: vec![0],
            ..Default::default()
        })
        .await;
    }
    state.placement_pass().await.unwrap();
    assert!(node.next().await.is_empty());
    store.places(node.id, 9).await;
    node.outcome(0, Taken::TAKE_RESULT_REFUSED).await;
    state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_refusal_still_wakes_after_a_failure() {
    let store = Store::new(false).await;
    let controller = store.controller(2);
    let mut node = Node::join(&controller, 1).await;
    node.outcome(0, Taken::TAKE_RESULT_FAILED).await;
    store.places(node.id, 1).await;
    let state = &controller.state;
    state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [1]);
    node.send(pb::RuntimeHeartbeat {
        last_take: EnumValue::Known(Last::LAST_TAKE_FAILED),
        take_outcomes: vec![pb::TakeOutcome {
            bundle_id: 1,
            result: EnumValue::Known(Taken::TAKE_RESULT_REFUSED),
            ..Default::default()
        }],
        ..Default::default()
    })
    .await;
    assert!(futures::poll!(Box::pin(state.place_returned())).is_ready());
}

#[tokio::test(start_paused = true)]
async fn a_failed_write_cannot_replace_a_newer_failure_of_the_same_shard() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    let mut node = Node::join(&controller, 1).await;
    store.places(node.id, 10).await;
    store.hold.store(true, SeqCst);
    store.fail.store(true, SeqCst);
    node.outcome(0, Taken::TAKE_RESULT_FAILED).await;
    wait_until(async || !store.hold.load(SeqCst)).await;
    node.send(pb::RuntimeHeartbeat {
        last_take: EnumValue::Known(Last::LAST_TAKE_FAILED),
        take_outcomes: vec![pb::TakeOutcome {
            bundle_id: 0,
            result: EnumValue::Known(Taken::TAKE_RESULT_FAILED),
            error: "network".into(),
            ..Default::default()
        }],
        ..Default::default()
    })
    .await;
    store.release.notify_one();
    store.places(node.id, 1).await;
    let failures = store.rows().await.failures;
    assert_eq!(failures.len(), 1);
    assert_eq!(failures[0].error, "network");
}

#[tokio::test(start_paused = true)]
async fn no_place_comes_back_without_its_failure() {
    let store = Store::new(false).await;
    let controller = store.controller(10);
    let mut node = Node::join(&controller, 1).await;
    controller.state.publish_desired_placements().await.unwrap();
    assert_eq!(node.next().await.len(), 10);
    store.places(node.id, 0).await;
    wait_until(async || store.rows().await.sightings[0].offers.len() == 10).await;
    store.fail.store(true, SeqCst);
    node.send(pb::RuntimeHeartbeat {
        last_take: EnumValue::Known(Last::LAST_TAKE_FAILED),
        take_outcomes: (0..10)
            .map(|bundle_id| pb::TakeOutcome {
                bundle_id,
                result: EnumValue::Known(if bundle_id == 9 {
                    Taken::TAKE_RESULT_FAILED
                } else {
                    Taken::TAKE_RESULT_REFUSED
                }),
                error: "disk".into(),
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    })
    .await;
    wait_until(async || !store.fail.load(SeqCst)).await;
    let before = store.rows().await;
    assert!(before.failures.is_empty());
    assert_eq!(before.sightings[0].places_free, 0);
    tokio::time::advance(Duration::from_secs(10)).await;
    store.places(node.id, 1).await;
    let after = store.rows().await;
    assert_eq!(after.failures.len(), 1);
    assert_eq!(after.failures[0].shard, ShardId(9));
    assert_eq!(after.failures[0].error, "disk");
    assert!(after.sightings[0].offers.is_empty());
    assert_eq!(after.sightings[0].last_take, LastTake::Failed);
    controller.state.publish_desired_placements().await.unwrap();
    assert_eq!(node.next().await.len(), 1);
    controller.state.publish_desired_placements().await.unwrap();
    assert!(node.next().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_failure_that_arrives_late_is_deleted_by_the_next_heartbeat() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    let mut first = Node::join(&controller, 1).await;
    let mut second = Node::join(&controller, 1).await;
    store.places(first.id, 10).await;
    store.places(second.id, 10).await;
    store
        .inner
        .try_acquire_bundle(ShardId(0), second.id.to_string(), "127.0.0.1:7233".into())
        .await
        .unwrap();
    first.outcome(0, Taken::TAKE_RESULT_FAILED).await;
    wait_until(async || !store.rows().await.failures.is_empty()).await;
    second.outcome(0, Taken::TAKE_RESULT_SERVES).await;
    wait_until(async || store.rows().await.failures.is_empty()).await;
    first.outcome(0, Taken::TAKE_RESULT_FAILED).await;
    wait_until(async || !store.rows().await.failures.is_empty()).await;
    controller.state.publish_desired_placements().await.unwrap();
    second
        .send(pb::RuntimeHeartbeat {
            serving_bundles: vec![0],
            last_take: EnumValue::Known(Last::LAST_TAKE_SERVED),
            ..Default::default()
        })
        .await;
    wait_until(async || store.rows().await.failures.is_empty()).await;
}

async fn pass(
    controller: &ConnectPlacementController,
    nodes: &mut [Node],
    old: usize,
    count: usize,
) {
    controller.state.publish_desired_placements().await.unwrap();
    let mut all = Vec::new();
    for (index, node) in nodes.iter_mut().enumerate() {
        let offers = node.next().await;
        if index < old {
            assert!(offers.is_empty());
        }
        all.extend(offers);
    }
    all.sort();
    assert_eq!(all, (0..count as u32).collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn free_shards_go_to_old_nodes_until_the_counts_are_even() {
    let store = Store::new(true).await;
    let controller = store.controller(4);
    let mut nodes = Vec::new();
    for stream in [0, 0, 0, 1, 1] {
        let node = Node::join(&controller, stream).await;
        store
            .places(node.id, if stream == 0 { 0 } else { 10 })
            .await;
        nodes.push(node);
    }
    let rows = store.rows().await;
    assert!(
        rows.sightings
            .iter()
            .filter(|r| r.stream == 0)
            .all(|r| r.data_version.0 == 0 && r.offers.is_empty())
    );
    for step in 0..=7 {
        if step == 1 {
            nodes.push(Node::join(&controller, 1).await);
            store.places(nodes[5].id, 10).await;
        }
        if step >= 2 {
            tokio::time::advance(Duration::from_secs(5)).await;
            for node in &mut nodes {
                node.send(pb::RuntimeHeartbeat::default()).await;
            }
        }
        controller.state.publish_desired_placements().await.unwrap();
        match (step, controller.state.stage()) {
            (0, MoveStage::Waiting)
            | (1..=6, MoveStage::Settling { .. })
            | (7, MoveStage::Recording) => (),
            pair => panic!("unexpected stage at {pair:?}"),
        }
        // Nobody takes the shard that came with the baseline. Two heartbeats
        // later each old node gets one again, and so on.
        let mut shards = Vec::new();
        for (index, node) in nodes.iter_mut().enumerate() {
            let offers = node.next().await;
            let expected = index < 3 && step >= 2 && step % 2 == 0;
            assert_eq!(offers.len(), usize::from(expected), "step {step}");
            shards.extend(offers);
        }
        let offers = shards.len();
        shards.sort();
        shards.dedup();
        assert_eq!(shards.len(), offers);
    }
    assert!(!store.rows().await.recorded);
    store.inner.prepare_to_take().await.unwrap();
    pass(&controller, &mut nodes, 3, 4).await;
    assert_eq!(controller.state.stage(), MoveStage::Moving);
}

#[tokio::test(start_paused = true)]
async fn after_the_first_mark_no_old_node_is_offered_a_shard() {
    let store = Store::new(true).await;
    let controller = store.controller(4);
    let mut nodes = [
        Node::join(&controller, 0).await,
        Node::join(&controller, 0).await,
        Node::join(&controller, 1).await,
    ];
    for node in &nodes[..2] {
        store.places(node.id, 0).await;
    }
    store.places(nodes[2].id, 10).await;
    store.inner.prepare_to_take().await.unwrap();
    let owner = nodes[2].id.to_string();
    let LeaseOutcome::Acquired { epoch } = store
        .inner
        .try_acquire_bundle(ShardId(0), owner.clone(), "127.0.0.1:7233".into())
        .await
        .unwrap()
    else {
        panic!()
    };
    store
        .inner
        .relinquish_bundle(ShardId(0), owner, epoch)
        .await
        .unwrap();
    pass(&controller, &mut nodes, 2, 4).await;
}

#[tokio::test(start_paused = true)]
async fn a_controller_that_starts_after_the_recording_moves_at_once() {
    let store = Store::new(true).await;
    store.inner.prepare_to_take().await.unwrap();
    let controller = store.controller(4);
    let mut nodes = [
        Node::join(&controller, 0).await,
        Node::join(&controller, 1).await,
    ];
    store.places(nodes[0].id, 0).await;
    store.places(nodes[1].id, 10).await;
    pass(&controller, &mut nodes, 1, 4).await;
}

#[tokio::test(start_paused = true)]
async fn without_old_nodes_nothing_waits_for_the_recording() {
    let store = Store::new(true).await;
    store.hold.store(true, SeqCst);
    let controller = store.controller(4);
    let state = &controller.state;
    let start = Instant::now();
    state.placement_pass().await.unwrap();
    let mut node = Node::join(&controller, 1).await;
    assert!(futures::poll!(Box::pin(state.place_returned())).is_ready());
    state.placement_after_wake().await.unwrap();
    assert!(node.next().await.is_empty());
    assert_eq!(state.stage(), MoveStage::Waiting);
    store.release.notify_one();
    wait_until(async || futures::poll!(Box::pin(state.place_returned())).is_ready()).await;
    state.placement_after_wake().await.unwrap();
    assert_eq!(node.next().await, [0, 1, 2, 3]);
    assert_eq!(start, Instant::now());
}

#[tokio::test(start_paused = true)]
async fn a_pass_overtaken_by_registration_keeps_its_wake() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    let state = &controller.state;
    state.placement_pass().await.unwrap();
    let mut first = Node::join(&controller, 1).await;
    assert!(futures::poll!(Box::pin(state.place_returned())).is_ready());
    store.hold_read.store(true, SeqCst);
    let mut pass = Box::pin(state.placement_after_wake());
    assert!(futures::poll!(&mut pass).is_pending());
    advance(Duration::from_millis(1)).await;
    let _second = Node::open(&controller, IncarnationId::new(), 1).await;
    store.release.notify_one();
    assert_eq!(pass.await.unwrap(), 0);
    assert!(futures::poll!(Box::pin(state.place_returned())).is_ready());
    state.placement_after_wake().await.unwrap();
    assert_eq!(first.next().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn generation_read_time_does_not_cost_the_next_tick() {
    let store = Store::new(false).await;
    store.generation_latency.store(true, SeqCst);
    let controller = store.controller(1);
    for tick in 1..=4 {
        controller.state.placement_pass().await.unwrap();
        assert_eq!(store.generations.load(SeqCst), tick);
        advance(Duration::from_millis(4980)).await;
    }
}

async fn blocked(store: Arc<Store>, for_old: usize) {
    let controller = store.controller(4);
    let mut old = Node::join(&controller, 0).await;
    // Two heartbeats end the offer that came with the baseline.
    old.send(pb::RuntimeHeartbeat::default()).await;
    let mut new = Node::join(&controller, 1).await;
    if !store.unprepared.load(SeqCst) {
        store.places(old.id, 0).await;
        store.places(new.id, 10).await;
    }
    controller.state.publish_desired_placements().await.unwrap();
    assert_eq!(old.next().await.len(), for_old);
    assert!(new.next().await.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_held_claim_keeps_old_and_new_nodes_empty() {
    for prepared in [false, true] {
        let store = Store::new(true).await;
        if prepared {
            store.inner.prepare_to_take().await.unwrap();
        } else {
            store.unprepared.store(true, SeqCst);
        }
        store.claim.store(true, SeqCst);
        blocked(store, 0).await;
    }
}

#[tokio::test(start_paused = true)]
async fn on_a_store_without_the_tables_old_nodes_get_the_free_shards() {
    let store = Store::new(true).await;
    store.unprepared.store(true, SeqCst);
    blocked(store.clone(), 1).await;
    assert_eq!(store.writes.load(SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn the_age_counts_the_wait_for_the_streams_lock() {
    let store = Store::new(false).await;
    let controller = store.controller(4);
    let mut node = Node::open(&controller, IncarnationId::new(), 1).await;
    store.places(node.id, 0).await;
    let stream = controller
        .state
        .membership
        .read()
        .await
        .get(node.id)
        .unwrap()
        .stream
        .clone();
    let guard = stream.writer.lock().await;
    tokio::time::advance(Duration::from_secs(1)).await;
    node.send(pb::RuntimeHeartbeat::default()).await;
    tokio::time::advance(Duration::from_secs(12)).await;
    drop(guard);
    store.places(node.id, 10).await;
    let rows = store.rows().await;
    assert_eq!(
        rows.now - rows.sightings[0].heard_at,
        time::Duration::seconds(12)
    );
    assert!(UpgradeView::new(&rows, 4).places_free.is_empty());
}

#[tokio::test(start_paused = true)]
async fn thirty_two_shards_reach_three_nodes_without_a_second_interval() {
    let store = Store::new(false).await;
    let controller = store.controller(32);
    let mut nodes = [
        Node::join(&controller, 1).await,
        Node::join(&controller, 1).await,
        Node::join(&controller, 1).await,
    ];
    let now = tokio::time::Instant::now();
    controller.state.placement_pass().await.unwrap();
    let mut shards = Vec::new();
    for (index, node) in nodes.iter_mut().enumerate() {
        let offered = node.next().await;
        assert_eq!(offered.len(), 10);
        if index != 0 {
            store
                .inner
                .try_acquire_bundle(
                    ShardId(offered[0]),
                    node.id.to_string(),
                    "127.0.0.1:7233".into(),
                )
                .await
                .unwrap();
            node.outcome(offered[0], Taken::TAKE_RESULT_SERVES).await;
        }
        shards.extend(offered);
    }
    assert!(futures::poll!(Box::pin(controller.state.place_returned())).is_ready());
    controller.state.placement_after_wake().await.unwrap();
    for node in &mut nodes {
        shards.extend(node.next().await);
    }
    shards.sort();
    assert_eq!(shards, (0..32u32).collect::<Vec<_>>());
    assert_eq!(now, tokio::time::Instant::now());
    assert_eq!(store.generations.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn a_failed_generation_write_places_all_the_same() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    let mut node = Node::join(&controller, 1).await;
    assert_eq!(controller.state.placement_pass().await.unwrap(), 1);
    assert_eq!(store.generations.load(SeqCst), 1);
    assert_eq!(node.next().await, [0]);
    tokio::time::advance(Duration::from_secs(5)).await;
    controller.state.placement_pass().await.unwrap();
    assert_eq!(store.generations.load(SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn a_failed_read_keeps_the_stage_and_sends_nothing() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    let mut node = Node::join(&controller, 1).await;
    store.fail_read.store(true, SeqCst);
    assert!(controller.state.placement_pass().await.is_err());
    assert_eq!(controller.state.stage(), MoveStage::Finished);
    assert!(futures::poll!(node.directives.next()).is_pending());
    assert_eq!(store.generations.load(SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn the_earlier_controller_stops_offering_on_later_stream() {
    let store = Store::new(false).await;
    let a = store.controller(2);
    let b = store.controller(2);
    let first = Node::join(&a, 1).await;
    store.places(first.id, 10).await;
    let mut second = Node::open(&b, first.id, 2).await;
    store.places(first.id, 0).await;
    second.send(pb::RuntimeHeartbeat::default()).await;
    store.places(first.id, 10).await;
    tokio::time::advance(Duration::from_secs(10)).await;
    wait_until(async || store.superseded.load(SeqCst) == 1).await;
    wait_until(async || first.requests.is_closed()).await;
    assert_eq!(a.state.publish_desired_placements().await.unwrap(), 0);
    tokio::time::advance(Duration::from_secs(10)).await;
    assert_eq!(store.superseded.load(SeqCst), 1);
}

#[tokio::test(start_paused = true)]
async fn only_closed_streams_are_forgotten_after_the_sighting_expires() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    let state = &controller.state;
    let gone = Node::join(&controller, 1).await;
    let id = gone.id;
    store.places(id, 10).await;
    let mut live = Node::join(&controller, 1).await;
    assert!(state.mark_node_draining(id).await);
    drop(gone);
    wait_until(async || state.membership.read().await.directive_sender(id).is_none()).await;
    advance(Duration::from_secs(301)).await;
    state.placement_pass().await.unwrap();
    assert!(state.membership.read().await.get(id).is_none());
    assert_eq!(
        state.describe_node_drain(id).await,
        Some(NodeDrainState::Draining)
    );
    live.send(pb::RuntimeHeartbeat::default()).await;
    state.placement_pass().await.unwrap();
    assert_eq!(live.next().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn idle_streams_refresh_every_ten_seconds_and_withdraw_on_drain_or_stop() {
    let store = Store::new(false).await;
    let controller = store.controller(4);
    let mut node = Node::join(&controller, 1).await;
    store.places(node.id, 10).await;
    let before = store.writes.load(SeqCst);
    for tick in 1..=12 {
        node.send(pb::RuntimeHeartbeat::default()).await;
        tokio::time::advance(Duration::from_secs(5)).await;
        wait_until(async || store.sweeps.load(SeqCst) >= tick / 2).await;
    }
    assert_eq!(store.writes.load(SeqCst) - before, 6);
    assert_eq!(store.sweeps.load(SeqCst), 6);
    assert!(controller.state.mark_node_draining(node.id).await);
    store.places(node.id, 0).await;
    let next = Node::join(&controller, 1).await;
    store.places(next.id, 10).await;
    controller.state.finish_sightings().await;
    assert!(
        store
            .rows()
            .await
            .sightings
            .iter()
            .all(|row| row.places_free == 0)
    );
}

#[tokio::test(start_paused = true)]
async fn all_final_writes_share_one_second() {
    let store = Store::new(false).await;
    let controller = store.controller(4);
    let first = Node::join(&controller, 1).await;
    let second = Node::join(&controller, 1).await;
    store.places(first.id, 10).await;
    store.places(second.id, 10).await;
    store.hold.store(true, SeqCst);
    let before = tokio::time::Instant::now();
    controller.state.finish_sightings().await;
    assert_eq!(before.elapsed(), Duration::from_secs(1));
    assert_eq!(
        store
            .rows()
            .await
            .sightings
            .iter()
            .filter(|row| row.places_free == 0)
            .count(),
        1
    );
}

#[tokio::test(start_paused = true)]
async fn controller_sightings_allow_recording_before_the_first_handover() {
    let store = Store::new(true).await;
    let controller = store.controller(2);
    let mut old = Node::join(&controller, 0).await;
    store.places(old.id, 0).await;
    let previous = store.inner.previous_lease_repository();
    let LeaseOutcome::Acquired { epoch } = previous
        .try_acquire_bundle(ShardId(1), old.id.to_string(), "127.0.0.1:7233".into())
        .await
        .unwrap()
    else {
        panic!("old node takes the lease");
    };
    let mut new = Node::join(&controller, 1).await;
    store.places(new.id, 10).await;
    let mut seen = StageSeen::default();
    let mut offers = Vec::new();
    for tick in 0..=6 {
        if tick > 0 {
            tokio::time::advance(Duration::from_secs(5)).await;
            old.send(pb::RuntimeHeartbeat::default()).await;
            new.send(pb::RuntimeHeartbeat::default()).await;
        }
        let rows = store.rows().await;
        let view = UpgradeView::new(&rows, 2);
        seen = StageSeen {
            stage: stage(&view, &seen, rows.now),
            old_nodes: view.old_nodes,
        };
        assert_eq!(view.old_nodes, 1);
        assert_eq!(view.new_nodes, 1);
        assert_eq!(view.moved, 0);
        assert!(!view.recorded);
        controller.state.publish_desired_placements().await.unwrap();
        assert_eq!(controller.state.stage(), seen.stage);
        offers.push(old.next().await);
        assert!(new.next().await.is_empty());
    }
    // Shard 0 came with the baseline. The old node sends heartbeats without
    // taking it, so it gets the offer again after every second one.
    let [none, again] = [vec![], vec![0]];
    assert_eq!(
        offers,
        [&none, &again, &none, &again, &none, &again, &none].map(Vec::clone)
    );
    assert_eq!(seen.stage, MoveStage::Recording);
    tokio::time::advance(Duration::from_secs(5)).await;
    new.send(pb::RuntimeHeartbeat::default()).await;
    wait_until(async || {
        let rows = store.rows().await;
        rows.sightings
            .iter()
            .any(|r| r.node_id == new.id && r.heard_at == rows.now)
    })
    .await;
    let rows = store.rows().await;
    let view = UpgradeView::new(&rows, 2);
    assert_eq!(stage(&view, &seen, rows.now), MoveStage::Recording);
    assert_eq!(view.places_free[&new.id.0], 10);
    new.state.leases.prepare_to_take().await.unwrap();
    assert!(store.rows().await.recorded);
    controller.state.publish_desired_placements().await.unwrap();
    assert!(old.next().await.is_empty());
    assert_eq!(new.next().await, [0]);
    assert!(matches!(
        previous
            .renew_bundle(
                ShardId(1),
                old.id.to_string(),
                epoch,
                "127.0.0.1:7233".into(),
                None
            )
            .await
            .unwrap(),
        LeaseOutcome::Renewed { .. }
    ));
}
