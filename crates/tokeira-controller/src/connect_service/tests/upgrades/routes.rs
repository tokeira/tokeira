//! In-process subscribers exercise the wire entries with the same replacement,
//! invalidation and generation checks as a node that can refuse a handover.

use std::collections::{HashMap, HashSet};

use buffa::Message;
use futures::FutureExt;
use proptest::prelude::*;
use tokeira_types::{BundleOwner, NodeEndpoint, RoutingDelta, RoutingSnapshot};
use tokio::runtime::Builder;
use uuid::Uuid;

use super::*;

const OLD: IncarnationId = IncarnationId(Uuid::from_u128(1));
const NEW: IncarnationId = IncarnationId(Uuid::from_u128(2));
const OTHER: IncarnationId = IncarnationId(Uuid::from_u128(3));

fn address(id: IncarnationId) -> String {
    format!("node-{}:7233", id.0.as_u128())
}

async fn take(repo: &dyn LeaseRepository, shard: u32, id: IncarnationId) -> ShardEpoch {
    let LeaseOutcome::Acquired { epoch } = repo
        .try_acquire_bundle(ShardId(shard), id.to_string(), address(id))
        .await
        .unwrap()
    else {
        panic!("take refused")
    };
    epoch
}

async fn release(repo: &dyn LeaseRepository, shard: u32, owner: BundleOwner) -> ShardEpoch {
    let LeaseOutcome::Acquired { epoch } = repo
        .relinquish_bundle(ShardId(shard), owner.node_id.to_string(), owner.epoch)
        .await
        .unwrap()
    else {
        panic!("release refused")
    };
    epoch
}

async fn sight(
    store: &Store,
    id: IncarnationId,
    places: u32,
    offers: Vec<ShardId>,
    failures: &[FailedTake],
) {
    let node = NodeSighting {
        stream_open: true,
        node_id: id,
        data_version: DATA_VERSION,
        stream: 1,
        endpoint: address(id),
        places_free: places,
        offers,
        last_take: if failures.is_empty() {
            LastTake::Served
        } else {
            LastTake::Failed
        },
        heartbeat_age: Duration::ZERO,
    };
    store.inner.record_sighting(&node, failures).await.unwrap();
}

async fn held(count: u32) -> Arc<Store> {
    let store = Store::new(true).await;
    let old = store.inner.previous_lease_repository();
    for s in 0..count {
        take(&old, s, OLD).await;
    }
    store.inner.prepare_to_take().await.unwrap();
    store
}

async fn pass(controller: &ConnectPlacementController) {
    controller.state.publish_desired_placements().await.unwrap();
}

pub(super) async fn subscribe(
    controller: &ConnectPlacementController,
) -> Result<ServiceStream<RoutingUpdate>, connectrpc::ConnectError> {
    let request =
        pb::OwnedSubscribeRoutingRequestView::from_owned(&pb::SubscribeRoutingRequest::default())
            .unwrap();
    controller
        .subscribe_routing(
            RequestContext::default(),
            ServiceRequest::from_parts(request.reborrow(), request.bytes()),
        )
        .await
        .map(|r| r.body)
}

async fn refresh(
    controller: &ConnectPlacementController,
    shard: u32,
) -> (BundleOwner, NodeEndpoint) {
    let request = pb::OwnedRefreshBundleRequestView::from_owned(&pb::RefreshBundleRequest {
        bundle_id: shard,
        ..Default::default()
    })
    .unwrap();
    let response = controller
        .refresh_bundle(
            RequestContext::default(),
            ServiceRequest::from_parts(request.reborrow(), request.bytes()),
        )
        .await
        .unwrap()
        .body;
    let (s, o) = bundle(&response.bundle);
    let (id, ep) = endpoint(&response.node);
    assert_eq!(s, ShardId(shard));
    assert_eq!(id, o.unwrap().node_id);
    (o.unwrap(), ep.unwrap())
}

fn bundle(entry: &BundleOwnershipEntry) -> (ShardId, Option<BundleOwner>) {
    let Some(bundle_ownership_entry::State::Owner(o)) = &entry.state else {
        panic!("lost shard {}", entry.bundle_id)
    };
    (
        ShardId(entry.bundle_id),
        Some(BundleOwner {
            node_id: o.owner_node_id.parse().unwrap(),
            epoch: ShardEpoch(o.epoch),
        }),
    )
}

fn endpoint(entry: &NodeEndpointEntry) -> (IncarnationId, Option<NodeEndpoint>) {
    let ep = match entry.state.as_ref().unwrap() {
        node_endpoint_entry::State::Endpoint(ep) => Some(NodeEndpoint {
            host: ep.host.clone(),
            port: ep.port.try_into().unwrap(),
        }),
        node_endpoint_entry::State::Removed(true) => None,
        _ => panic!("bad address entry"),
    };
    (entry.node_id.parse().unwrap(), ep)
}

struct Reader {
    stream: ServiceStream<RoutingUpdate>,
    snapshot: RoutingSnapshot,
    refused: HashSet<ShardId>,
}

impl Reader {
    async fn open(controller: &ConnectPlacementController) -> Self {
        let mut reader = Self {
            stream: subscribe(controller).await.unwrap(),
            snapshot: RoutingSnapshot::new(controller.state.placement_config_value()),
            refused: HashSet::new(),
        };
        reader.read(true).await;
        reader
    }

    async fn read(&mut self, first: bool) -> (usize, usize) {
        let update = tokio::time::timeout(Duration::from_secs(1), self.stream.next())
            .await
            .expect("missing update")
            .expect("clean end")
            .unwrap();
        let delta = match update.update.unwrap() {
            routing_update::Update::Full(full) => {
                assert!(first);
                assert_eq!(full.generation, 1);
                assert_eq!(
                    full.placement_config.bundle_count,
                    self.snapshot.placement_config.bundle_count
                );
                self.snapshot = RoutingSnapshot::new(self.snapshot.placement_config);
                self.refused.clear();
                RoutingDelta {
                    base_generation: GenerationCounter::ZERO,
                    generation: GenerationCounter(full.generation),
                    bundle_updates: full.bundles.iter().map(bundle).collect(),
                    node_updates: full.nodes.iter().map(endpoint).collect(),
                }
            }
            routing_update::Update::Delta(d) => {
                assert!(!first);
                assert_eq!(d.generation, self.snapshot.generation.next().0);
                RoutingDelta {
                    base_generation: GenerationCounter(d.base_generation),
                    generation: GenerationCounter(d.generation),
                    bundle_updates: d.bundle_updates.iter().map(bundle).collect(),
                    node_updates: d.node_updates.iter().map(endpoint).collect(),
                }
            }
        };
        let counts = (delta.bundle_updates.len(), delta.node_updates.len());
        for (s, _) in &delta.bundle_updates {
            self.refused.remove(s);
        }
        self.snapshot.apply_delta(delta).unwrap();
        counts
    }

    fn quiet(&mut self) {
        assert!(self.stream.next().now_or_never().is_none());
    }

    async fn unavailable(&mut self) {
        let error = tokio::time::timeout(Duration::from_secs(1), self.stream.next())
            .await
            .expect("controller kept an expired table open")
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Unavailable);
        assert!(self.stream.next().await.is_none());
    }

    fn refuse(&mut self, s: ShardId) {
        self.snapshot.execution_bundle_owners.remove(&s);
        self.refused.insert(s);
    }

    fn owner(&self, shard: u32) -> BundleOwner {
        self.snapshot.execution_bundle_owners[&ShardId(shard)]
    }

    fn check(&self, model: &HashMap<ShardId, BundleOwner>, between: &HashSet<ShardId>) {
        for (&s, &expected) in model {
            if let Some(owner) = self.snapshot.lookup_bundle_owner(s) {
                assert_eq!(*owner, expected);
                assert_eq!(
                    self.snapshot.node_endpoints[&owner.node_id].as_authority(),
                    address(owner.node_id)
                );
                if between.contains(&s) {
                    assert_ne!(owner.node_id, OLD);
                }
            } else {
                assert!(self.refused.contains(&s) && between.contains(&s));
            }
        }
    }
}

async fn move_during_read_outage(hang: bool) {
    let store = held(1).await;
    let isolated = Arc::new(Store {
        inner: store.inner.clone(),
        ..Store::default()
    });
    let a = isolated.controller(1);
    let b = store.controller(1);
    pass(&a).await;
    let accepted = Instant::now();
    let mut reader = Reader::open(&a).await;
    let old = reader.owner(0);
    let mut node = Node::join(&b, 1).await;
    store.places(node.id, 10).await;
    isolated.fail_read.store(!hang, SeqCst);
    for attempt in 1..=4 {
        reader.quiet();
        if hang {
            isolated.hold_read.store(true, SeqCst);
        } else {
            advance(Duration::from_secs(5)).await;
        }
        assert!(a.state.publish_desired_placements().await.is_err());
        assert_eq!(accepted.elapsed(), Duration::from_secs(5 * attempt));
        if attempt == 1 {
            release(&store.inner.previous_lease_repository(), 0, old).await;
            pass(&b).await;
            assert_eq!(node.next().await, [0]);
            node.serve(&store, 0).await;
            pass(&b).await;
        }
    }
    reader.unavailable().await;
    assert_eq!(accepted.elapsed(), Duration::from_secs(20));
    assert_eq!(reader.owner(0), old);
    isolated.hold_read.store(hang, SeqCst);
    let (refused, wake) = tokio::join!(subscribe(&a), a.state.placement_after_wake());
    assert!(wake.is_err());
    assert_eq!(refused.err().unwrap().code, ErrorCode::Unavailable);
    assert_eq!(accepted.elapsed(), Duration::from_secs(25));
    pass(&b).await;
    reader.stream = subscribe(&b).await.unwrap();
    reader.read(true).await;
    assert_eq!(reader.owner(0).node_id, node.id);
    assert!(reader.owner(0).epoch.0 > old.epoch.0);
}

#[tokio::test(start_paused = true)]
async fn a_reader_leaves_a_controller_whose_reads_fail() {
    move_during_read_outage(false).await;
}

#[tokio::test(start_paused = true)]
async fn a_reader_leaves_a_controller_whose_reads_time_out() {
    move_during_read_outage(true).await;
}

#[tokio::test(start_paused = true)]
async fn an_expired_table_cannot_reach_a_slow_reader_even_as_its_first_message() {
    let store = held(1).await;
    let mut c = store.controller(1);
    c.state = c.state.with_placement_interval(Duration::from_secs(1));
    pass(&c).await;
    let start = Instant::now();
    let mut slow = subscribe(&c).await.unwrap();
    let mut reader = Reader::open(&c).await;
    let ended = tokio::time::timeout(Duration::from_secs(21), reader.stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(ended.code, ErrorCode::Unavailable);
    assert_eq!(start.elapsed(), Duration::from_secs(20));
    assert_eq!(
        slow.next().await.unwrap().unwrap_err().code,
        ErrorCode::Unavailable
    );
}

#[tokio::test(start_paused = true)]
async fn two_failed_passes_then_an_unchanged_table_keep_the_stream_open() {
    let store = Store::new(false).await;
    let c = store.controller(1);
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    let passes = async {
        store.fail_read.store(true, SeqCst);
        for _ in 0..2 {
            advance(Duration::from_secs(5)).await;
            assert!(c.state.publish_desired_placements().await.is_err());
        }
        store.fail_read.store(false, SeqCst);
        advance(Duration::from_secs(5)).await;
        store.hold_read.store(true, SeqCst);
        let slow = async {
            wait_until(async || !store.hold_read.load(SeqCst)).await;
            advance(Duration::from_millis(4999)).await;
            store.release.notify_one();
        };
        tokio::join!(pass(&c), slow);
    };
    tokio::select! {
        biased;
        item = reader.stream.next() => panic!("lost the subscription: {item:?}"),
        () = passes => {}
    }
    advance(Duration::from_secs(19)).await;
    reader.quiet();
    take(&store.inner, 0, NEW).await;
    pass(&c).await;
    reader.read(false).await;
    assert_eq!(reader.owner(0).node_id, NEW);
}

#[tokio::test(start_paused = true)]
async fn a_store_outage_leaves_every_reader_its_routes() {
    let store = held(1).await;
    let a = store.controller(1);
    let b = store.controller(1);
    pass(&a).await;
    pass(&b).await;
    let mut readers = [Reader::open(&a).await, Reader::open(&b).await];
    let old = readers[0].owner(0);
    store.fail_read.store(true, SeqCst);
    for _ in 0..4 {
        advance(Duration::from_secs(5)).await;
        for c in [&a, &b] {
            assert!(c.state.publish_desired_placements().await.is_err());
        }
    }
    for reader in &mut readers {
        reader.unavailable().await;
        assert_eq!(reader.owner(0), old);
        assert!(reader.snapshot.lookup_node_endpoint(old.node_id).is_some());
    }
}

#[tokio::test(start_paused = true)]
async fn route_expiry_allows_three_normal_intervals_and_an_unchanged_pass_readmits() {
    let store = held(1).await;
    let mut c = store.controller(1);
    c.state = c.state.with_placement_interval(Duration::from_secs(7));
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    advance(Duration::from_secs(25)).await;
    reader.quiet();
    advance(Duration::from_secs(1)).await;
    reader.unavailable().await;
    let next = subscribe(&c);
    tokio::pin!(next);
    assert!(futures::poll!(&mut next).is_pending());
    advance(Duration::from_secs(1)).await;
    pass(&c).await;
    reader.stream = next.await.unwrap();
    reader.read(true).await;
    assert_eq!(reader.owner(0).node_id, OLD);
}

#[tokio::test(start_paused = true)]
async fn a_subscriber_gets_a_snapshot_and_then_changes() {
    let store = Store::new(false).await;
    let c = store.controller(1);
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    take(&store.inner, 0, NEW).await;
    pass(&c).await;
    assert_eq!(reader.read(false).await, (1, 1));
    assert_eq!(reader.snapshot.generation, GenerationCounter(2));
    advance(Duration::from_secs(3600)).await;
    pass(&c).await;
    reader.quiet();
}

#[tokio::test(start_paused = true)]
async fn a_subscription_wakes_a_pass_and_bounds_the_first_wait() {
    let store = Store::new(false).await;
    let c = store.controller(1);
    let started = Instant::now();
    assert_eq!(
        subscribe(&c).await.err().unwrap().code,
        ErrorCode::Unavailable
    );
    assert_eq!(started.elapsed(), Duration::from_secs(5));
    assert!(c.state.place_returned().now_or_never().is_some());
    let first = subscribe(&c);
    tokio::pin!(first);
    assert!(futures::poll!(&mut first).is_pending());
    c.state.place_returned().await;
    pass(&c).await;
    let mut stream = first.await.unwrap();
    assert!(stream.next().await.unwrap().is_ok());
    drop(stream);
    let _next = Reader::open(&c).await;
    assert!(c.state.place_returned().now_or_never().is_some());
}

#[tokio::test(start_paused = true)]
async fn a_shard_between_owners_names_the_next_one() {
    let store = held(8).await;
    let c = store.controller(8);
    sight(&store, NEW, 1, vec![], &[]).await;
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    let epoch = release(&store.inner.previous_lease_repository(), 7, reader.owner(7)).await;
    pass(&c).await;
    assert_eq!(reader.read(false).await, (1, 1));
    assert_eq!(
        reader.owner(7),
        BundleOwner {
            node_id: NEW,
            epoch
        }
    );
    let epoch = take(&store.inner, 7, NEW).await;
    pass(&c).await;
    assert_eq!(reader.read(false).await, (1, 0));
    assert_eq!(
        reader.owner(7),
        BundleOwner {
            node_id: NEW,
            epoch
        }
    );
}

#[tokio::test(start_paused = true)]
async fn a_shard_without_a_place_names_a_node_all_the_same() {
    let store = held(2).await;
    let c = store.controller(2);
    sight(&store, OTHER, 0, vec![], &[]).await;
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    release(&store.inner.previous_lease_repository(), 1, reader.owner(1)).await;
    pass(&c).await;
    reader.read(false).await;
    assert_eq!(reader.owner(1).node_id, OTHER);
    sight(&store, NEW, 0, vec![], &[]).await;
    pass(&c).await;
    reader.quiet();
}

#[tokio::test(start_paused = true)]
async fn the_next_owner_is_named_by_a_controller_that_does_not_hear_it() {
    let store = held(1).await;
    let a = store.controller(1);
    let b = store.controller(1);
    pass(&a).await;
    let mut reader = Reader::open(&a).await;
    let node = Node::join(&b, 1).await;
    store.places(node.id, 10).await;
    release(&store.inner.previous_lease_repository(), 0, reader.owner(0)).await;
    pass(&a).await;
    assert_eq!(reader.read(false).await, (1, 2));
    assert_eq!(reader.owner(0).node_id, node.id);
    assert_eq!(reader.snapshot.node_endpoints.len(), 1);
    assert_eq!(
        reader.snapshot.node_endpoints[&node.id].as_authority(),
        "127.0.0.1:7233"
    );
}

#[tokio::test(start_paused = true)]
async fn a_dropped_route_comes_back_with_the_take() {
    let store = Store::new(false).await;
    let c = store.controller(1);
    sight(&store, NEW, 0, vec![ShardId(0)], &[]).await;
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    assert_eq!(reader.owner(0).epoch, ShardEpoch::ZERO);
    reader.refuse(ShardId(0));
    let epoch = take(&store.inner, 0, NEW).await;
    pass(&c).await;
    assert_eq!(reader.read(false).await, (1, 0));
    assert_eq!(
        reader.owner(0),
        BundleOwner {
            node_id: NEW,
            epoch
        }
    );
}

#[tokio::test(start_paused = true)]
async fn two_subscribers_number_their_own_changes() {
    let store = held(10).await;
    let c = store.controller(10);
    pass(&c).await;
    let mut slow = Reader::open(&c).await;
    sight(&store, NEW, 10, vec![], &[]).await;
    let mut late = None;
    for s in 0..10 {
        if s == 4 {
            late = Some(Reader::open(&c).await);
        }
        release(&store.inner.previous_lease_repository(), s, slow.owner(s)).await;
        pass(&c).await;
        if let Some(reader) = &mut late {
            assert_eq!(reader.read(false).await.0, 1);
        }
    }
    assert_eq!(slow.read(false).await, (10, 2));
    slow.quiet();
    let late = late.unwrap();
    assert_eq!(late.snapshot.generation, GenerationCounter(7));
    assert_eq!(slow.snapshot.generation, GenerationCounter(2));
    assert_eq!(
        late.snapshot.execution_bundle_owners,
        slow.snapshot.execution_bundle_owners
    );
}

#[tokio::test(start_paused = true)]
async fn a_stopping_controller_ends_the_routing_stream_with_unavailable() {
    let (stop, signal) = watch::channel(false);
    let c = service().with_stop_signal(signal);
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    stop.send_replace(true);
    assert_eq!(
        reader.stream.next().await.unwrap().unwrap_err().code,
        ErrorCode::Unavailable
    );
    assert!(reader.stream.next().await.is_none());
    assert_eq!(
        subscribe(&c).await.err().unwrap().code,
        ErrorCode::Unavailable
    );
}

#[tokio::test(start_paused = true)]
async fn nobody_alive_sends_no_removal() {
    let store = Store::new(false).await;
    let c = store.controller(1);
    sight(&store, NEW, 1, vec![], &[]).await;
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    advance(Duration::from_secs(31)).await;
    pass(&c).await;
    reader.quiet();
    assert_eq!(Reader::open(&c).await.owner(0).node_id, NEW);
}

#[tokio::test(start_paused = true)]
async fn refresh_names_the_next_owner() {
    let store = held(1).await;
    let c = store.controller(1);
    sight(&store, NEW, 1, vec![], &[]).await;
    pass(&c).await;
    let epoch = release(
        &store.inner.previous_lease_repository(),
        0,
        Reader::open(&c).await.owner(0),
    )
    .await;
    assert_eq!(
        refresh(&c, 0).await,
        (
            BundleOwner {
                node_id: NEW,
                epoch
            },
            address(NEW).parse().unwrap()
        )
    );
}

#[tokio::test(start_paused = true)]
async fn refresh_reads_a_take_that_no_pass_has_seen() {
    let store = Store::new(false).await;
    let c = store.controller(1);
    sight(&store, NEW, 1, vec![], &[]).await;
    pass(&c).await;
    assert_eq!(refresh(&c, 0).await.0.node_id, NEW);
    let epoch = take(&store.inner, 0, OTHER).await;
    assert_eq!(
        refresh(&c, 0).await,
        (
            BundleOwner {
                node_id: OTHER,
                epoch
            },
            address(OTHER).parse().unwrap()
        )
    );
}

#[tokio::test(start_paused = true)]
async fn service_wakes_placement_until_the_take_is_visible() {
    let store = Store::new(false).await;
    let c = store.controller(1);
    let mut node = Node::join(&c, 1).await;
    store.places(node.id, 10).await;
    pass(&c).await;
    let _ = c.state.place_returned().now_or_never();
    node.acquire(&store, 0).await;
    let serving = pb::RuntimeHeartbeat {
        serving_bundles: vec![0],
        ..Default::default()
    };
    node.send(serving.clone()).await;
    assert!(c.state.place_returned().now_or_never().is_some());
    pass(&c).await;
    node.send(serving).await;
    assert!(c.state.place_returned().now_or_never().is_none());
}

#[tokio::test(start_paused = true)]
async fn a_lapsed_owner_precedes_a_node_that_failed_the_same_shard_twice() {
    let store = Store::expiring();
    let c = store.controller(1);
    take(&store.inner, 0, OLD).await;
    pass(&c).await;
    advance(Duration::from_secs(31)).await;
    let shard = ShardId(0);
    sight(&store, OLD, 1, vec![], &[]).await;
    sight(&store, NEW, 1, vec![], &[]).await;
    pass(&c).await;
    assert_eq!(c.state.planned_owners()[&shard], NEW);
    let failure = [FailedTake {
        shard,
        error: "disk".into(),
    }];
    sight(&store, NEW, 1, vec![], &failure).await;
    pass(&c).await;
    assert!(c.state.planned_owners().is_empty());
    advance(Duration::from_secs(5)).await;
    pass(&c).await;
    assert_eq!(c.state.planned_owners()[&shard], NEW);
    sight(&store, NEW, 1, vec![], &failure).await;
    pass(&c).await;
    advance(Duration::from_secs(5)).await;
    pass(&c).await;
    assert_eq!(c.state.planned_owners()[&shard], OLD);
    take(&store.inner, 0, OLD).await;
    store.inner.clear_take_failures(shard, OLD).await.unwrap();
    pass(&c).await;
    advance(Duration::from_secs(31)).await;
    sight(&store, OLD, 1, vec![], &[]).await;
    sight(&store, NEW, 1, vec![], &failure).await;
    pass(&c).await;
    advance(Duration::from_secs(5)).await;
    pass(&c).await;
    assert_eq!(c.state.planned_owners()[&shard], NEW);
}

#[tokio::test(start_paused = true)]
async fn a_failed_owner_cannot_keep_a_recovered_node_out() {
    let store = Store::expiring();
    let c = store.controller(1);
    take(&store.inner, 0, OLD).await;
    pass(&c).await;
    advance(Duration::from_secs(31)).await;
    let shard = ShardId(0);
    let failure = [FailedTake {
        shard,
        error: "lease request failed".into(),
    }];
    for (failed, next) in [(NEW, NEW), (NEW, OLD), (OLD, NEW)] {
        for node in [OLD, NEW] {
            let errors = if node == failed { &failure[..] } else { &[] };
            sight(&store, node, 1, vec![], errors).await;
        }
        pass(&c).await;
        advance(Duration::from_secs(5)).await;
        pass(&c).await;
        assert_eq!(c.state.planned_owners()[&shard], next);
    }
    take(&store.inner, 0, NEW).await;
    store.inner.clear_take_failures(shard, NEW).await.unwrap();
    assert!(store.rows().await.failures.is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_lapsed_owner_returns_only_after_a_renewal_or_take() {
    let store = Store::expiring();
    let c = store.controller(1);
    take(&store.inner, 0, OLD).await;
    pass(&c).await;
    let mut reader = Reader::open(&c).await;
    advance(Duration::from_secs(31)).await;
    sight(&store, NEW, 1, vec![], &[]).await;
    pass(&c).await;
    reader.read(false).await;
    assert_eq!(reader.owner(0).node_id, NEW);
    assert_eq!(refresh(&c, 0).await.0, reader.owner(0));
    take(&store.inner, 0, OTHER).await;
    assert_eq!(refresh(&c, 0).await.0.node_id, OTHER);
}

#[tokio::test(start_paused = true)]
async fn every_address_can_change_in_a_single_message() {
    let store = Store::new(false).await;
    let c = store.controller(512);
    for s in 0..512 {
        take(
            &store.inner,
            s,
            IncarnationId(Uuid::from_u128(1000 + s as u128)),
        )
        .await;
    }
    pass(&c).await;
    let mut stream = subscribe(&c).await.unwrap();
    let full = stream.next().await.unwrap().unwrap().encode_to_vec().len();
    for s in 0..512 {
        release(
            &store.inner,
            s,
            BundleOwner {
                node_id: IncarnationId(Uuid::from_u128(1000 + s as u128)),
                epoch: ShardEpoch(1),
            },
        )
        .await;
        take(
            &store.inner,
            s,
            IncarnationId(Uuid::from_u128(2000 + s as u128)),
        )
        .await;
    }
    pass(&c).await;
    let update = stream.next().await.unwrap().unwrap();
    let bytes = update.encode_to_vec().len();
    let Some(routing_update::Update::Delta(d)) = update.update else {
        panic!()
    };
    assert_eq!(d.bundle_updates.len(), 512);
    assert_eq!(d.node_updates.len(), 1024);
    // Pin the protobuf cost of changing every owner and retiring all
    // previous addresses at once, with four-digit node names.
    assert_eq!((full, bytes), (52_625, 74_118));
}

async fn trace(count: u32, events: Vec<u32>) {
    let store = held(count).await;
    let hosts = [store.controller(count), store.controller(count)];
    let old = store.inner.previous_lease_repository();
    let mut expected: HashMap<_, _> = (0..count)
        .map(|s| {
            (
                ShardId(s),
                BundleOwner {
                    node_id: OLD,
                    epoch: ShardEpoch(1),
                },
            )
        })
        .collect();
    let mut free = HashSet::new();
    let mut clients = Vec::new();
    for c in &hosts {
        pass(c).await;
        let reader = Reader::open(c).await;
        reader.check(&expected, &free);
        clients.push(reader);
    }
    for (i, word) in events.iter().enumerate() {
        let [which, action, reconnect, read] = word.to_le_bytes();
        let s = ShardId(u32::from(which) % count);
        let owner = expected[&s];
        let mut failed = None;
        let (node_id, epoch) = if free.remove(&s) {
            (owner.node_id, take(&store.inner, s.0, owner.node_id).await)
        } else {
            free.insert(s);
            if owner.node_id == OLD {
                let next = if action % 2 == 0 { NEW } else { OTHER };
                (next, release(&old, s.0, owner).await)
            } else {
                failed = Some(owner.node_id);
                let next = if owner.node_id == NEW { OTHER } else { NEW };
                (next, release(&store.inner, s.0, owner).await)
            }
        };
        expected.insert(s, BundleOwner { node_id, epoch });
        for id in [NEW, OTHER] {
            let offers = (0..count)
                .map(ShardId)
                .filter(|x| free.contains(x) && expected[x].node_id == id)
                .collect();
            let failures = if failed == Some(id) {
                vec![FailedTake {
                    shard: s,
                    error: "recovery failed".into(),
                }]
            } else {
                vec![]
            };
            sight(&store, id, 0, offers, &failures).await;
        }
        for host in &hosts {
            pass(host).await;
        }
        for (n, client) in clients.iter_mut().enumerate() {
            if reconnect & (1 << n) != 0 {
                *client = Reader::open(&hosts[usize::from(reconnect >> (n + 2)) % 2]).await;
            } else if n == 0 || read % 3 == 0 || i + 1 == events.len() {
                client.read(false).await;
            } else {
                continue;
            }
            client.check(&expected, &free);
            if free.contains(&s) && action & (2 << n) != 0 {
                client.refuse(s);
                client.check(&expected, &free);
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 128, ..ProptestConfig::default() })]
    // Feature: online-upgrades, Property 10: Routes always name someone during the move
    // After each accepted message, only a refused route awaiting its take may be absent.
    #[test]
    fn routes_always_name_someone_during_the_move(count in 1u32..=6, events in prop::collection::vec(any::<u32>(), 12..48)) {
        Builder::new_current_thread().enable_time().start_paused(true).build().unwrap().block_on(trace(count,events));
    }
}
