//! Drive old processes independently of the controllers and their storage
//! faults. A lost stream is not proof that the process has stopped.

use super::*;
use proptest::prelude::*;
use tokeira_storage::{BundleLease, LastTake};
use tokeira_types::ShardEpoch;
use tokio::runtime::Builder;

async fn served() -> (Arc<Store>, PlacementControllerState, Peer) {
    let store = Store::new(true).await;
    store.inner.prepare_to_take().await.unwrap();
    let state = store.controller(1).state;
    let mut node = Peer::connect(&store, &state, 1, false).await;
    node.take(0).await;
    node.outcome(TakeOutcome::Serves(ShardId(0))).await;
    (store, state, node)
}

#[tokio::test(start_paused = true)]
async fn a_controller_waits_three_minutes_after_its_start() {
    for restart in [false, true] {
        let (store, mut state, _node) = served().await;
        if restart {
            advance(Duration::from_secs(170)).await;
            state = store.controller(1).state;
        }
        tick(&state).await;
        advance(Duration::from_secs(179)).await;
        tick(&state).await;
        assert_eq!(store.finish_calls.load(SeqCst), 0);
        advance(Duration::from_secs(1)).await;
        tick(&state).await;
        assert!(store.rows().await.finished);
        assert_eq!(state.stage(), MoveStage::AllMoved);
        tick(&state).await;
        assert_eq!(state.stage(), MoveStage::Finished);
        assert_eq!(store.finish_calls.load(SeqCst), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn an_old_node_that_only_this_controller_knows_holds_it_back() {
    let (store, state, _node) = served().await;
    let old = Peer::connect(&store, &state, 2, true).await;
    tick(&state).await;
    advance(Duration::from_secs(180)).await;
    wait_until(async || {
        store
            .rows()
            .await
            .sightings
            .iter()
            .any(|row| row.node_id == old.id && !row.stream_open)
    })
    .await;
    store.refuse_old.store(true, SeqCst);
    store.hold_read.store(true, SeqCst);
    let mut pass = Box::pin(state.publish_desired_placements());
    assert!(futures::poll!(&mut pass).is_pending());
    let writes = store.writes.load(SeqCst);
    old.send().await;
    wait_until(async || store.writes.load(SeqCst) > writes).await;
    store.release.notify_one();
    pass.await.unwrap();
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    state
        .membership
        .write()
        .await
        .mark_grace_period_for_stream(old.id, &old.tx);
    advance(Duration::from_secs(119)).await;
    tick(&state).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    advance(Duration::from_secs(1)).await;
    tick(&state).await;
    assert!(store.rows().await.finished);
}

#[tokio::test(start_paused = true)]
async fn a_failed_record_stops_no_placement() {
    let (store, state, mut node) = served().await;
    tick(&state).await;
    assert!(node.offers().await.is_empty());
    advance(Duration::from_secs(180)).await;
    node.send().await;
    store.hold_finish.store(true, SeqCst);
    let start = Instant::now();
    let mut pass = Box::pin(state.publish_desired_placements());
    tokio::select! {
        () = store.held.notified() => {},
        result = &mut pass => panic!("pass ended before the finish: {result:?}"),
    }
    assert!(node.offers().await.is_empty());
    node.release(0).await;
    node.send().await;
    pass.await.unwrap();
    assert_eq!(start.elapsed(), NORMAL);
    tick(&state).await;
    assert_eq!(node.offers().await, [0]);
    node.take(0).await;
    node.outcome(TakeOutcome::Serves(ShardId(0))).await;
    store.places(node.id, 10).await;
    tick(&state).await;
    advance(Duration::from_secs(60)).await;
    store.fail_finish.store(true, SeqCst);
    tick(&state).await;
    assert!(!store.rows().await.finished);
    tick(&state).await;
    assert!(store.rows().await.finished);
    assert_eq!(store.finish_calls.load(SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn a_store_of_this_release_is_never_asked() {
    let store = Store::new(false).await;
    let state = store.controller(1).state;
    let mut node = Peer::connect(&store, &state, 1, false).await;
    node.take(0).await;
    for _ in 0..720 {
        advance(NORMAL).await;
        tick(&state).await;
    }
    assert_eq!(store.finish_calls.load(SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn an_open_offer_holds_the_finish_until_service() {
    let store = Store::new(true).await;
    store.inner.prepare_to_take().await.unwrap();
    let state = store.controller(1).state;
    advance(Duration::from_secs(180)).await;
    let mut node = Peer::connect(&store, &state, 1, false).await;
    tick(&state).await;
    assert_eq!(node.offers().await, [0]);
    store.places(node.id, 9).await;
    node.take(0).await;
    tick(&state).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    node.outcome(TakeOutcome::Serves(ShardId(0))).await;
    store.places(node.id, 10).await;
    tick(&state).await;
    advance(Duration::from_secs(59)).await;
    tick(&state).await;
    assert!(!store.rows().await.finished);
    advance(Duration::from_secs(1)).await;
    tick(&state).await;
    assert!(store.rows().await.finished);
}

async fn ready_to_finish() -> (Arc<Store>, PlacementControllerState, Peer) {
    let (store, judge, serving) = served().await;
    tick(&judge).await;
    advance(Duration::from_secs(180)).await;
    (store, judge, serving)
}

async fn close(old: Node, store: &Store) {
    drop(old.requests);
    wait_until(async || {
        store
            .rows()
            .await
            .sightings
            .iter()
            .any(|r| r.node_id == old.id && !r.stream_open)
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_controller_that_can_only_read_refuses_an_old_registration() {
    let (store, judge, _serving) = ready_to_finish().await;
    let other = other_controller(&store);
    let first = store.controller(1);
    let old = Node::join(&first, 0).await;
    let id = old.id;
    close(old, &store).await;
    let next = other.controller(1);
    other.refuse_old.store(true, SeqCst);
    advance(Duration::from_secs(65)).await;
    let refused = Node::try_open(&next, id, 0).await.err().unwrap();
    assert_eq!(refused.code, connectrpc::ErrorCode::Unavailable);
    assert!(next.state.membership.read().await.get(id).is_none());
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    other.refuse_old.store(false, SeqCst);
    other.hold.store(true, SeqCst);
    let before = Instant::now();
    let refused = Node::try_open(&next, id, 0).await.err().unwrap();
    assert_eq!(refused.code, connectrpc::ErrorCode::Unavailable);
    assert_eq!(before.elapsed(), NORMAL);
    other.refuse_old.store(true, SeqCst);
    other.unprepared.store(true, SeqCst);
    let _old = Node::open(&next, id, 0).await;
}

#[tokio::test(start_paused = true)]
async fn an_old_stream_without_a_row_ends_after_a_minute_of_failed_reads() {
    for prepared in [false, true] {
        let store = Store::new(true).await;
        let controller = store.controller(1);
        store.unprepared.store(true, SeqCst);
        let mut old = Node::join(&controller, 0).await;
        advance(Duration::from_secs(70)).await;
        old.send(pb::RuntimeHeartbeat::default()).await;
        tick(&controller.state).await;
        old.next().await;
        assert_eq!(store.writes.load(SeqCst), 0);

        store.fail_read.store(true, SeqCst);
        assert!(controller.state.publish_desired_placements().await.is_err());
        advance(Duration::from_secs(37)).await;
        store.fail_read.store(false, SeqCst);
        store.unprepared.store(!prepared, SeqCst);
        store.refuse_old.store(true, SeqCst);
        old.send(pb::RuntimeHeartbeat::default()).await;
        tick(&controller.state).await;
        old.next().await;
        store.fail_read.store(true, SeqCst);
        assert!(controller.state.publish_desired_placements().await.is_err());
        for seconds in [30, 29] {
            advance(Duration::from_secs(seconds)).await;
            old.send(pb::RuntimeHeartbeat::default()).await;
            assert!(controller.state.publish_desired_placements().await.is_err());
        }
        assert!(!old.requests.is_closed());
        assert!(store.rows().await.sightings.is_empty());
        assert_eq!(store.writes.load(SeqCst) > 0, prepared);
        advance(Duration::from_secs(1)).await;
        let error = timeout(PASS, old.directives.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap_err();
        assert_eq!(error.code, connectrpc::ErrorCode::Unavailable);
    }
}

#[tokio::test(start_paused = true)]
async fn an_old_stream_without_a_row_ends_after_a_minute_of_failed_writes() {
    let store = Store::new(true).await;
    let controller = store.controller(1);
    store.unprepared.store(true, SeqCst);
    let mut old = Node::join(&controller, 0).await;
    store.unprepared.store(false, SeqCst);
    store.refuse_old.store(true, SeqCst);
    tick(&controller.state).await;
    old.next().await;
    advance(Duration::from_secs(10)).await;
    wait_until(async || store.writes.load(SeqCst) > 0).await;
    for seconds in [30, 29] {
        advance(Duration::from_secs(seconds)).await;
        old.send(pb::RuntimeHeartbeat::default()).await;
        tick(&controller.state).await;
        old.next().await;
    }
    assert!(store.rows().await.sightings.is_empty());
    assert!(!old.requests.is_closed());
    store.refuse_old.store(false, SeqCst);
    store.hold.store(true, SeqCst);
    old.send(pb::RuntimeHeartbeat::default()).await;
    wait_until(async || store.write_fault.load(SeqCst)).await;
    advance(Duration::from_secs(1)).await;
    let error = timeout(PASS, old.directives.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, connectrpc::ErrorCode::Unavailable);
}

#[tokio::test(start_paused = true)]
async fn a_pending_first_write_cannot_extend_the_read_deadline() {
    let store = Store::new(true).await;
    let controller = store.controller(1);
    store.unprepared.store(true, SeqCst);
    let mut old = Node::join(&controller, 0).await;
    store.unprepared.store(false, SeqCst);
    tick(&controller.state).await;
    old.next().await;
    store.fail_read.store(true, SeqCst);
    assert!(controller.state.publish_desired_placements().await.is_err());
    store.hold.store(true, SeqCst);
    advance(Duration::from_secs(59)).await;
    wait_until(async || store.write_fault.load(SeqCst)).await;
    advance(Duration::from_secs(1)).await;
    let error = timeout(PASS, old.directives.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, connectrpc::ErrorCode::Unavailable);
}

#[tokio::test(start_paused = true)]
async fn a_recorded_old_stream_survives_a_minute_of_failed_reads() {
    for prepared in [false, true] {
        let store = Store::new(true).await;
        let controller = store.controller(1);
        store.unprepared.store(!prepared, SeqCst);
        let mut old = Node::join(&controller, 0).await;
        if !prepared {
            store.unprepared.store(false, SeqCst);
            tick(&controller.state).await;
            old.next().await;
            advance(Duration::from_secs(10)).await;
        }
        store.places(old.id, 0).await;
        store.refuse_old.store(true, SeqCst);
        store.fail_read.store(true, SeqCst);
        assert!(controller.state.publish_desired_placements().await.is_err());
        advance(Duration::from_secs(61)).await;
        wait_until(async || store.writes.load(SeqCst) >= 2 || old.requests.is_closed()).await;
        old.send(pb::RuntimeHeartbeat::default()).await;
    }
}

#[tokio::test(start_paused = true)]
async fn the_final_close_keeps_its_retry_across_the_stream_write_deadline() {
    let store = Store::new(true).await;
    let controller = store.controller(1);
    let mut old = Node::open(&controller, IncarnationId::new(), 0).await;
    store.refuse_old.store(true, SeqCst);
    advance(Duration::from_secs(10)).await;
    wait_until(async || store.writes.load(SeqCst) == 2).await;
    advance(Duration::from_millis(299_500)).await;
    wait_until(async || store.writes.load(SeqCst) == 3).await;
    old.send(pb::RuntimeHeartbeat::default()).await;
    wait_until(async || store.writes.load(SeqCst) == 4).await;
    store.refuse_old.store(false, SeqCst);
    store.fail.store(true, SeqCst);
    drop(old.requests);
    wait_until(async || store.write_fault.load(SeqCst)).await;
    advance(Duration::from_millis(500)).await;
    tokio::task::yield_now().await;
    advance(Duration::from_millis(500)).await;
    wait_until(async || store.writes.load(SeqCst) == 6).await;
    assert!(!store.rows().await.sightings[0].stream_open);
}

#[tokio::test(start_paused = true)]
async fn a_write_already_waiting_for_the_writer_closes_across_its_deadline() {
    let store = Store::new(true).await;
    let controller = store.controller(1);
    let old = Node::open(&controller, IncarnationId::new(), 0).await;
    let stream = controller
        .state
        .membership
        .read()
        .await
        .get(old.id)
        .unwrap()
        .stream
        .clone();
    store.refuse_old.store(true, SeqCst);
    advance(Duration::from_secs(10)).await;
    wait_until(async || store.writes.load(SeqCst) == 2).await;

    // The refresh has checked the deadline but can't snapshot the row until
    // the previous writer lets go. The peer leaves in that gap.
    let writer = stream.writer.lock().await;
    advance(Duration::from_millis(299_500)).await;
    stream.heartbeat(
        &RuntimeHeartbeat::empty(),
        Instant::now(),
        MoveStage::AllMoved,
        &Default::default(),
    );
    tokio::task::yield_now().await;
    stream.peer_left();
    stream.end();
    store.refuse_old.store(false, SeqCst);
    store.hold.store(true, SeqCst);
    drop(writer);
    wait_until(async || store.write_fault.load(SeqCst)).await;
    advance(Duration::from_millis(501)).await;
    tokio::task::yield_now().await;
    store.release.notify_one();
    wait_until(async || !store.rows().await.sightings[0].stream_open).await;
    // Dropping and repeating the pending write would hide the race.
    assert_eq!(store.writes.load(SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn the_final_close_retries_once_with_the_original_contact() {
    for fail_twice in [false, true] {
        let store = Store::new(true).await;
        let controller = store.controller(1);
        let old = Node::open(&controller, IncarnationId::new(), 0).await;
        let first = store.rows().await.sightings.remove(0);
        store.fail.store(true, SeqCst);
        drop(old.requests);
        wait_until(async || store.write_fault.load(SeqCst)).await;
        store.refuse_old.store(fail_twice, SeqCst);
        advance(Duration::from_millis(999)).await;
        assert_eq!(store.writes.load(SeqCst), 2);
        advance(Duration::from_millis(1)).await;
        wait_until(async || store.writes.load(SeqCst) == 3).await;
        advance(Duration::from_secs(10)).await;
        tokio::task::yield_now().await;
        assert_eq!(store.writes.load(SeqCst), 3);
        let last = store.rows().await.sightings.remove(0);
        assert_eq!(last.stream_open, fail_twice);
        assert_eq!(last.heard_at, first.heard_at);
    }
}

#[tokio::test(start_paused = true)]
async fn a_cut_leaves_time_for_two_failed_reconnects() {
    for seconds in [65, 95] {
        let (store, judge, _serving) = ready_to_finish().await;
        let controller = store.controller(1);
        let old = Node::join(&controller, 0).await;
        let id = old.id;
        old.requests
            .send(Err(connectrpc::ConnectError::internal("cut")))
            .await
            .unwrap();
        close(old, &store).await;
        advance(Duration::from_secs(seconds)).await;
        tick(&judge).await;
        assert_eq!(store.finish_calls.load(SeqCst), 0);
        let next = store.controller(1);
        let old = Node::open(&next, id, 0).await;
        assert!(
            store
                .rows()
                .await
                .sightings
                .iter()
                .any(|r| r.node_id == id && r.stream_open)
        );
        advance(Duration::from_secs(120 - seconds)).await;
        tick(&judge).await;
        assert_eq!(store.finish_calls.load(SeqCst), 0);
        close(old, &store).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_controller_that_cannot_write_must_send_the_node_to_register_again() {
    let (store, judge, _serving) = ready_to_finish().await;
    let other = other_controller(&store);
    let controller = other.controller(1);
    let mut old = Node::join(&controller, 0).await;
    other.places(old.id, 0).await;
    other.refuse_old.store(true, SeqCst);
    for _ in 0..59 {
        advance(NORMAL).await;
        old.send(pb::RuntimeHeartbeat::default()).await;
        tick(&judge).await;
        assert_eq!(store.finish_calls.load(SeqCst), 0);
    }
    assert!(!old.requests.is_closed());
    advance(Duration::from_secs(15)).await;
    let error = timeout(PASS, old.directives.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.code, connectrpc::ErrorCode::Unavailable);
    for _ in 0..27 {
        advance(Duration::from_secs(30)).await;
        let refused = Node::try_open(&controller, old.id, 0).await.err().unwrap();
        assert_eq!(refused.code, connectrpc::ErrorCode::Unavailable);
        tick(&judge).await;
        assert_eq!(store.finish_calls.load(SeqCst), 0);
    }
    advance(Duration::from_secs(20)).await;
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
}

#[tokio::test(start_paused = true)]
async fn a_controller_stop_leaves_time_for_a_failed_reconnect() {
    let (store, judge, _serving) = ready_to_finish().await;
    let (stop, stopping) = watch::channel(false);
    let controller = store.controller(1).with_stop_signal(stopping);
    let mut old = Node::join(&controller, 0).await;
    store.places(old.id, 0).await;
    stop.send_replace(true);
    let error = old.directives.next().await.unwrap().unwrap_err();
    assert_eq!(error.code, connectrpc::ErrorCode::Unavailable);
    controller.state.finish_sightings().await;
    advance(Duration::from_secs(65)).await;
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    let replacement = store.controller(1);
    let old = Node::open(&replacement, old.id, 0).await;
    wait_until(async || {
        let rows = store.rows().await;
        rows.sightings
            .iter()
            .any(|r| r.node_id == old.id && r.heard_at == rows.now)
    })
    .await;
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    close(old, &store).await;
    advance(Duration::from_secs(119)).await;
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    advance(Duration::from_secs(1)).await;
    tick(&judge).await;
    assert!(store.rows().await.finished);
}

// A node of this release is an old one in the next upgrade, whose finish then
// reads the row that a controller of this release has left.
#[tokio::test(start_paused = true)]
async fn a_controller_that_stops_leaves_the_row_of_any_node_open() {
    for (stream, places) in [(0, 0), (1, 10)] {
        let store = Store::new(true).await;
        let (stop, stopping) = watch::channel(false);
        let controller = store.controller(1).with_stop_signal(stopping);
        let node = Node::join(&controller, stream).await;
        store.places(node.id, places).await;
        stop.send_replace(true);
        controller.state.finish_sightings().await;
        let row = store.rows().await.sightings.remove(0);
        assert_eq!(row.places_free, 0);
        assert!(row.stream_open, "stream {stream} is closed");

        // The node itself closes it, on whichever controller it is by then.
        let next = store.controller(1);
        let node = Node::open(&next, node.id, 2 * stream).await;
        close(node, &store).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_controller_and_node_hold_the_end_for_twenty_minutes() {
    let (store, judge, _serving) = ready_to_finish().await;
    let id = IncarnationId::new();
    store.record_sighting(&report(id, true), &[]).await.unwrap();
    advance(Duration::from_secs(1199)).await;
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    advance(Duration::from_secs(1)).await;
    tick(&judge).await;
    assert!(store.rows().await.finished);
}

#[tokio::test(start_paused = true)]
async fn a_read_failure_breaks_the_minute_of_service() {
    let (store, judge, _serving) = ready_to_finish().await;
    store.fail_read.store(true, SeqCst);
    assert!(judge.publish_desired_placements().await.is_err());
    store.fail_read.store(false, SeqCst);
    tick(&judge).await;
    advance(Duration::from_secs(59)).await;
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    advance(Duration::from_secs(1)).await;
    tick(&judge).await;
    assert!(store.rows().await.finished);
}

#[tokio::test(start_paused = true)]
async fn a_gap_between_streams_during_recovery_is_not_service() {
    let lines = crate::service::reporting::Lines::default();
    let _guard = tracing::subscriber::set_default(lines.clone());
    let store = Store::new(true).await;
    store.inner.prepare_to_take().await.unwrap();
    let judge = store.controller(1).state;
    advance(Duration::from_secs(180)).await;
    let controller = store.controller(1);
    let mut node = Node::join(&controller, 1).await;
    node.acquire(&store, 0).await;
    let taking = pb::RuntimeHeartbeat {
        taking_bundles: vec![0],
        ..Default::default()
    };
    node.send(taking.clone()).await;
    store.places(node.id, 9).await;
    tick(&judge).await;
    drop(node.requests);
    store.places(node.id, 0).await;
    tick(&judge).await;
    advance(NORMAL).await;
    let mut node = Node::open(&controller, node.id, 2).await;
    wait_until(async || store.rows().await.sightings[0].stream == 2).await;
    tick(&judge).await;
    node.send(taking).await;
    store.places(node.id, 9).await;
    tick(&judge).await;
    assert_eq!(store.finish_calls.load(SeqCst), 0);
    lines.count(tracing::Level::INFO, "the older nodes can be removed", 0);
}

#[derive(Clone, Debug)]
struct Step {
    host: usize,
    restart: bool,
    wait: u64,
    cut: bool,
    stop: bool,
    refused: bool,
    marks: u8,
    free: u8,
    failed: u8,
    open: u8,
    claimed: bool,
}

fn step() -> impl Strategy<Value = Step> {
    let subset = || prop_oneof![3 => Just(0u8), 1 => 1u8..4];
    (
        0usize..2,
        prop::bool::weighted(0.15),
        prop_oneof![1u64..210, Just(65), Just(95), Just(119), Just(180)],
        prop::bool::weighted(0.30),
        prop::bool::weighted(0.08),
        any::<bool>(),
        0u8..4,
        subset(),
        subset(),
        subset(),
        prop::bool::weighted(0.25),
    )
        .prop_map(
            |(host, restart, wait, cut, stop, refused, marks, free, failed, open, claimed)| Step {
                host,
                restart,
                wait,
                cut,
                stop,
                refused,
                marks,
                free,
                failed,
                open,
                claimed,
            },
        )
}

fn report(node_id: IncarnationId, old: bool) -> NodeSighting {
    NodeSighting {
        stream_open: true,
        node_id,
        data_version: if old {
            Default::default()
        } else {
            DATA_VERSION
        },
        stream: u64::from(!old),
        endpoint: "node:1".into(),
        places_free: 0,
        offers: vec![],
        last_take: LastTake::None,
        heartbeat_age: Duration::ZERO,
    }
}

struct Process {
    id: IncarnationId,
    running: bool,
    stream: Option<(usize, Node)>,
    heard: Instant,
}

impl Process {
    async fn start(host: usize, controller: &ConnectPlacementController) -> Self {
        let node = Node::join(controller, 0).await;
        Self {
            id: node.id,
            running: true,
            stream: Some((host, node)),
            heard: Instant::now(),
        }
    }

    async fn cut(&mut self) {
        if let Some((_, node)) = self.stream.take() {
            node.leave().await;
        }
    }

    async fn heartbeat(&mut self) {
        if let Some((_, node)) = &mut self.stream {
            if node.requests.is_closed() {
                self.stream = None;
            } else {
                node.send(pb::RuntimeHeartbeat::default()).await;
                self.heard = Instant::now();
            }
        }
    }
}

async fn history(mut steps: Vec<Step>) {
    let store = Store::new(true).await;
    let hosts = [store.clone(), other_controller(&store)];
    let mut controllers = [hosts[0].controller(2), hosts[1].controller(2)];
    let mut started = [Instant::now(); 2];
    let mut processes = [
        Process::start(0, &controllers[0]).await,
        Process::start(1, &controllers[1]).await,
    ];
    let mut marked = 0;
    let mut finished = false;
    let mut last_unserved = Instant::now();
    let owner = IncarnationId(Uuid::from_u128(1));
    for host in [0, 1, 0] {
        steps.push(Step {
            host,
            wait: 1201,
            restart: false,
            cut: true,
            stop: true,
            refused: false,
            marks: 3,
            free: 0,
            failed: 0,
            open: 0,
            claimed: false,
        });
    }
    for step in steps {
        let i = step.host;
        hosts[i].refuse_old.store(step.refused, SeqCst);
        if step.restart {
            controllers[i].state.finish_sightings().await;
            for process in &mut processes {
                if process.stream.as_ref().is_some_and(|(host, _)| *host == i) {
                    process.stream = None;
                }
            }
            controllers[i] = hosts[i].controller(2);
            started[i] = Instant::now();
        }
        if step.cut || step.stop {
            processes[i].cut().await;
            processes[i].running &= !step.stop;
        }
        let mut remaining = step.wait;
        while remaining > 0 {
            let elapsed = if processes.iter().any(|p| p.stream.is_some()) {
                remaining.min(5)
            } else {
                remaining
            };
            advance(Duration::from_secs(elapsed)).await;
            remaining -= elapsed;
            tokio::task::yield_now().await;
            for process in &mut processes {
                process.heartbeat().await;
            }
        }
        for process in &mut processes {
            if process.running && process.stream.is_none() && !finished {
                match Node::try_open(&controllers[i], process.id, 0).await {
                    Ok(node) => {
                        assert!(!step.refused);
                        process.stream = Some((i, node));
                        process.heard = Instant::now();
                    }
                    Err(error) => {
                        assert!(step.refused);
                        assert_eq!(error.code, connectrpc::ErrorCode::Unavailable);
                    }
                }
            }
        }
        for host in &hosts {
            host.claim.store(step.claimed, SeqCst);
        }
        marked |= step.marks;
        let mut sighting = report(owner, false);
        let mut failures = vec![];
        let now = store.rows().await.now;
        for shard in [ShardId(0), ShardId(1)] {
            let bit = 1 << shard.0;
            store
                .inner
                .seed_lease(BundleLease {
                    bundle_id: shard,
                    epoch: ShardEpoch(1),
                    owner_node_id: (step.free & bit == 0).then(|| owner.to_string()),
                    node_endpoint: Some("node:1".into()),
                    lease_until: now + time::Duration::DAY,
                    data_version: if marked & bit == 0 {
                        Default::default()
                    } else {
                        DATA_VERSION
                    },
                })
                .await;
            if step.failed & bit != 0 {
                failures.push(FailedTake {
                    shard,
                    error: "disk".into(),
                });
            } else if step.free & bit == 0 {
                store.inner.clear_take_failures(shard, owner).await.unwrap();
            }
            if step.open & bit != 0 {
                sighting.offers.push(shard);
            }
        }
        store.record_sighting(&sighting, &failures).await.unwrap();
        let serving = marked == 3 && step.free == 0 && step.failed == 0 && step.open == 0;
        if !serving {
            last_unserved = Instant::now();
        }
        for judge in [i, 1 - i] {
            tick(&controllers[judge].state).await;
            let after = store.rows().await.finished;
            if !finished && after {
                assert!(serving && !step.claimed);
                assert!(started[judge].elapsed().as_secs() >= 180);
                assert!(last_unserved.elapsed().as_secs() >= 60);
                for process in &processes {
                    assert!(
                        !process.running || process.heard.elapsed().as_secs() >= 120,
                        "a running process was heard {:?} ago on {step:?}",
                        process.heard.elapsed()
                    );
                }
            }
            assert!(!finished || after);
            finished = after;
            assert_eq!(
                hosts
                    .iter()
                    .map(|host| host.recorded.load(SeqCst))
                    .sum::<usize>(),
                usize::from(finished)
            );
            assert_eq!(
                hosts
                    .iter()
                    .map(|host| host.finish_calls.load(SeqCst))
                    .sum::<usize>(),
                usize::from(finished)
            );
        }
    }
    assert!(finished);
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 128, max_shrink_iters: 32, ..ProptestConfig::default() })]
    // Feature: online-upgrades, Property 6: Shared data keeps its older form until both facts hold
    // No controller finishes while either controller still hears a running older process.
    #[test]
    fn only_the_first_eligible_pass_records_the_finish(steps in prop::collection::vec(step(),1..32)) {
        Builder::new_current_thread().enable_time().start_paused(true).build().unwrap().block_on(history(steps));
    }
}
