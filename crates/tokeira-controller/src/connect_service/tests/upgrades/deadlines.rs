//! A stalled store operation must release its caller while the other streams
//! continue to place shards on the same controller.

use super::*;
use tokeira_storage::BundleLease;
use tokio::time::timeout;

async fn bounded<T>(call: impl Future<Output = T>) -> T {
    let start = Instant::now();
    let result = timeout(Duration::from_secs(6), call).await.unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(5));
    result
}

#[tokio::test(start_paused = true)]
async fn a_stalled_snapshot_releases_the_pass() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    let mut node = Node::join(&controller, 1).await;
    store.hold_read.store(true, SeqCst);
    assert!(bounded(controller.state.placement_pass()).await.is_err());
    controller.state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_snapshot_releases_registration() {
    let store = Store::new(false).await;
    let controller = store.controller(1);
    store.hold_read.store(true, SeqCst);
    let (_sender, requests) = open_requests(IncarnationId::new());
    let registration = controller.runtime_membership(RequestContext::default(), requests);
    assert!(bounded(registration).await.is_err());
    let mut node = Node::join(&controller, 1).await;
    assert_eq!(controller.state.placement_pass().await.unwrap(), 1);
    assert_eq!(node.next().await, [0]);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_generation_read_or_write_releases_the_loop() {
    for read in [true, false] {
        let store = Store::new(false).await;
        let controller = store.controller(1);
        let mut node = Node::join(&controller, 1).await;
        store.stall_generation_read.store(read, SeqCst);
        store.stall_generation_write.store(!read, SeqCst);
        assert_eq!(bounded(controller.state.placement_pass()).await.unwrap(), 1);
        assert_eq!(node.next().await, [0]);
        node.outcome(0, Taken::TAKE_RESULT_REFUSED).await;
        controller.state.placement_pass().await.unwrap();
        assert_eq!(node.next().await, [0]);
        assert_eq!(store.generations.load(SeqCst), if read { 1 } else { 2 });
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_sighting_releases_its_writer() {
    let store = Store::new(false).await;
    store.hold.store(true, SeqCst);
    let controller = store.controller(2);
    let first = Node::join(&controller, 1).await;
    let second = Node::join(&controller, 1).await;
    store.places(second.id, 10).await;
    assert_eq!(store.rows().await.sightings.len(), 1);
    advance(Duration::from_secs(5)).await;
    store.places(first.id, 10).await;
    pass(&controller, &mut [first, second], 0, 2).await;
}

#[tokio::test(start_paused = true)]
async fn a_stalled_sweep_releases_its_writer() {
    let store = Store::new(false).await;
    let controller = store.controller(2);
    let mut node = Node::join(&controller, 1).await;
    store.places(node.id, 10).await;
    store.stall_sweep.store(true, SeqCst);
    advance(Duration::from_secs(10)).await;
    wait_until(async || store.sweeps.load(SeqCst) == 1).await;
    node.send(pb::RuntimeHeartbeat {
        taking_bundles: vec![0],
        ..Default::default()
    })
    .await;
    advance(Duration::from_secs(5)).await;
    store.places(node.id, 9).await;
    controller.state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [1]);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_delete_releases_its_writer_and_is_retried() {
    let store = Store::new(false).await;
    let controller = store.controller(2);
    let mut node = Node::join(&controller, 1).await;
    node.outcome(0, Taken::TAKE_RESULT_FAILED).await;
    store.places(node.id, 1).await;
    store.stall_clear.store(true, SeqCst);
    node.serve(&store, 0).await;
    wait_until(async || !store.stall_clear.load(SeqCst)).await;
    advance(Duration::from_secs(5)).await;
    tokio::task::yield_now().await;
    node.send(pb::RuntimeHeartbeat {
        serving_bundles: vec![0],
        last_take: EnumValue::Known(Last::LAST_TAKE_SERVED),
        ..Default::default()
    })
    .await;
    wait_until(async || store.rows().await.failures.is_empty()).await;
    controller.state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [1]);
}

#[derive(Default)]
struct StalledListing(AtomicBool);

#[async_trait]
impl LeaseRepository for StalledListing {
    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        if !self.0.swap(true, SeqCst) {
            std::future::pending::<()>().await;
        }
        Ok(vec![])
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        None
    }

    async fn prepare_to_take(&self) -> Result<()> {
        unreachable!()
    }

    async fn try_acquire_bundle(&self, _: ShardId, _: String, _: String) -> Result<LeaseOutcome> {
        unreachable!()
    }

    async fn renew_bundle(
        &self,
        _: ShardId,
        _: String,
        _: ShardEpoch,
        _: String,
        _: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        unreachable!()
    }

    async fn relinquish_bundle(
        &self,
        _: ShardId,
        _: String,
        _: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        unreachable!()
    }
}

#[tokio::test(start_paused = true)]
async fn a_stalled_listing_releases_refresh_without_blocking_subscriptions() {
    let store = Store::new(false).await;
    let mut controller = store.controller(1);
    controller.state.leases = Arc::new(StalledListing::default());
    controller.state.placement_pass().await.unwrap();
    let mut stream = super::routes::subscribe(&controller).await.unwrap();
    assert!(stream.next().await.unwrap().is_ok());
    let request =
        pb::OwnedRefreshBundleRequestView::from_owned(&pb::RefreshBundleRequest::default())
            .unwrap();
    let refresh = || {
        controller.refresh_bundle(
            RequestContext::default(),
            ServiceRequest::from_parts(request.reborrow(), request.bytes()),
        )
    };
    assert!(bounded(refresh()).await.is_err());
    refresh().await.unwrap();
    let mut node = Node::join(&controller, 1).await;
    controller.state.placement_pass().await.unwrap();
    assert_eq!(node.next().await, [0]);
}
