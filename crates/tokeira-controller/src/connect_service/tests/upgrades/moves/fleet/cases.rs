//! Hold the move at boundaries where one more observation changes the result.

use super::*;

async fn split(old: usize, new: usize, shards: u32) -> Fleet {
    let mut f = Fleet::new(old, new, 2, shards).await;
    for s in 0..shards {
        f.start_old(s, s as usize % old).await;
    }
    for i in 0..old + new {
        f.connect(i, usize::from(i >= old)).await;
    }
    f
}

async fn settle(f: &mut Fleet) {
    for i in f.old..f.nodes.len() {
        assert!(matches!(f.read(i).await, MoveStage::Settling { .. }));
    }
    f.advance(LEASE).await;
    for i in f.old..f.nodes.len() {
        assert_eq!(f.read(i).await, MoveStage::Recording);
    }
}

async fn run_for(f: &mut Fleet, duration: Duration, recover: bool) {
    let end = Instant::now() + duration;
    while Instant::now() < end {
        f.step(0, recover).await;
    }
}

async fn wait_for_asks(f: &mut Fleet) {
    let end = Instant::now() + NORMAL * 3;
    while f.nodes[..f.old].iter().all(|n| n.asked.is_empty()) {
        assert!(Instant::now() < end);
        f.step(0, false).await;
    }
}

async fn finish_move(f: &mut Fleet) {
    run_for(f, NORMAL * 3, true).await;
    assert!(f.lossless && f.given_up.is_empty());
    assert_eq!(f.view().await.moved, f.shards);
}

#[tokio::test(start_paused = true)]
async fn a_short_pause_keeps_the_start_of_the_wait_before_asking() {
    let mut f = Fleet::new(1, 1, 1, 1).await;
    let normal = Duration::from_secs(3);
    f.hosts[0] = f.store.controller(1).state.with_placement_interval(normal);
    f.start_old(0, 0).await;
    f.connect(0, 0).await;
    f.connect(1, 0).await;
    assert!(f.prepare(Write::Commit).await);
    f.step(0, false).await;
    run_for(&mut f, normal / 2, false).await;
    f.claim(true);
    run_for(&mut f, normal / 2, false).await;
    assert_eq!(f.hosts[0].stage(), MoveStage::Waiting);
    f.claim(false);
    run_for(&mut f, Duration::from_secs(1) - PASS, false).await;
    assert!(f.nodes[0].asked.is_empty());
    f.step(0, false).await;
    assert_eq!(f.nodes[0].asked, BTreeSet::from([ShardId(0)]));
}

#[tokio::test(start_paused = true)]
async fn a_pause_of_seven_seconds_starts_the_wait_before_asking_again() {
    let mut f = Fleet::new(1, 1, 1, 1).await;
    f.start_old(0, 0).await;
    f.connect(0, 0).await;
    f.connect(1, 0).await;
    assert!(f.prepare(Write::Commit).await);
    run_for(&mut f, NORMAL / 2, false).await;
    f.claim(true);
    run_for(&mut f, Duration::from_secs(7), false).await;
    assert_eq!(f.hosts[0].stage(), MoveStage::Waiting);
    f.claim(false);
    run_for(&mut f, NORMAL + Duration::from_secs(1), false).await;
    assert_eq!(f.hosts[0].stage(), MoveStage::Moving);
    assert!(f.nodes[0].asked.is_empty());
    f.step(0, false).await;
    assert_eq!(f.nodes[0].asked, BTreeSet::from([ShardId(0)]));
}

// An old node lets its shard go and takes it back between two passes of the
// controller of the new node. The recording comes six seconds later.
#[tokio::test(start_paused = true)]
async fn the_next_owners_controller_missed_the_work_before_the_recording() {
    let mut f = split(1, 1, 1).await;
    f.due[0] += PASS * 2;
    f.read(1).await;
    run_for(&mut f, LEASE + PASS, false).await;
    assert_eq!(f.due[1], Instant::now() + NORMAL);
    f.release(0, ShardId(0)).await;
    f.step(0, false).await;
    f.commit(0, ShardId(0)).await;
    run_for(&mut f, Duration::from_secs(6), false).await;
    assert_eq!(f.hosts[0].placement_interval(), PASS);
    assert_eq!(f.hosts[1].placement_interval(), NORMAL);
    assert!(f.record(1, Write::Commit).await);
    finish_move(&mut f).await;
}

#[tokio::test(start_paused = true)]
async fn recording_just_after_the_next_owners_controller_passed() {
    let mut f = split(1, 1, 24).await;
    f.due[0] += PASS * 2;
    f.read(1).await;
    run_for(&mut f, LEASE + PASS, false).await;
    assert_eq!(f.hosts[1].stage(), MoveStage::Recording);
    assert_eq!(f.due[1], Instant::now() + NORMAL);
    assert!(f.record(1, Write::Commit).await);
    finish_move(&mut f).await;
}

#[tokio::test(start_paused = true)]
async fn counts_recover_just_after_the_next_owners_controller_passed() {
    let mut f = Fleet::new(2, 2, 2, 24).await;
    for s in 0..f.shards {
        f.start_old(s, 0).await;
    }
    f.connect(0, 0).await;
    f.connect(2, 1).await;
    assert!(f.prepare(Write::Commit).await);
    f.connect(1, 0).await;
    f.due[0] += PASS * 2;
    f.step(0, false).await;
    assert_eq!(f.hosts[1].stage(), MoveStage::Waiting);
    assert_eq!(f.due[1], Instant::now() + NORMAL);
    f.connect(3, 0).await;
    finish_move(&mut f).await;
}

#[tokio::test(start_paused = true)]
async fn a_move_without_places_slows_down_until_a_node_joins() {
    let mut f = Fleet::new(1, 2, 2, 24).await;
    for s in 0..f.shards {
        f.start_old(s, 0).await;
    }
    f.connect(0, 0).await;
    f.connect(1, 1).await;
    assert!(f.prepare(Write::Commit).await);
    f.due[0] += PASS * 2;
    run_for(&mut f, NORMAL + RECONNECT, false).await;
    for host in &f.hosts {
        assert_eq!(host.placement_interval(), PASS);
    }
    assert!(f.hosts[1].mark_node_draining(id(1)).await);
    f.store.places(id(1), 0).await;
    run_for(&mut f, NORMAL * 2, false).await;
    for host in &f.hosts {
        assert_eq!(host.stage(), MoveStage::Moving);
        assert_eq!(host.placement_interval(), NORMAL);
    }
    let due = f.due.clone();
    run_for(&mut f, NORMAL, false).await;
    for (host, at) in due.iter().enumerate().take(f.hosts.len()) {
        assert_eq!(f.due[host], *at + NORMAL);
    }
    f.connect(2, 1).await;
    finish_move(&mut f).await;
}

#[tokio::test(start_paused = true)]
async fn the_controller_of_all_new_nodes_goes_silent() {
    let mut f = split(2, 2, 48).await;
    settle(&mut f).await;
    assert!(f.record(2, Write::Commit).await);
    wait_for_asks(&mut f).await;
    f.recover().await;
    f.pass(1).await;
    f.recover().await;
    assert_eq!(f.view().await.moved, 2);
    f.pass(0).await;
    f.restart(1, true).await;
    f.recover().await;
    assert_eq!(f.view().await.free.len(), 2 * PLACES);
    f.pass(0).await;
    for _ in 0..60 {
        f.step(0, false).await;
        assert!(f.view().await.free.len() <= 2 * PLACES);
        assert!(f.nodes[..2].iter().all(|n| n.asked.is_empty()));
    }
    f.converge().await;
    assert_eq!(f.view().await.moved, 48);
    assert!(
        f.nodes[2..]
            .iter()
            .all(|n| n.link.as_ref().unwrap().host == 0)
    );
}

#[tokio::test(start_paused = true)]
async fn an_older_controller_takes_a_failed_shard_back() {
    let mut f = split(1, 2, 3).await;
    settle(&mut f).await;
    f.record(1, Write::Commit).await;
    wait_for_asks(&mut f).await;
    f.release(0, ShardId(0)).await;
    f.pass(1).await;
    f.finish(
        1,
        ShardId(0),
        TakeOutcome::Failed(ShardId(0), "disk".into()),
    )
    .await;
    yield_now().await;
    assert_eq!(f.view().await.failing.len(), 1);
    f.connect(0, 2).await;
    f.legacy_pass().await;
    f.commit(0, ShardId(0)).await;
    assert!(f.view().await.failing.is_empty());
    assert_eq!(f.rows().await.failures.len(), 1);
    f.connect(0, 0).await;
    f.pass(0).await;
    assert!(!f.nodes[0].asked.is_empty());
    f.converge().await;
    assert_eq!(f.view().await.moved, 3);
}

// The controller reserves a third shard for a node that has two takes open, and one
// of those fails before the reservation is written. The offer goes out all the same,
// and after it the node is offered nothing while one of its takes is open.
#[tokio::test(start_paused = true)]
async fn a_place_reserved_before_a_failure_is_heard_stays_taken() {
    let [open, fails, reserved] = [1, 2, 3].map(ShardId);
    let mut f = Fleet::new(1, 1, 1, 4).await;
    for s in 0..f.shards {
        f.start_old(s, 0).await;
    }
    f.connect(0, 0).await;
    f.connect(1, 0).await;
    assert!(f.prepare(Write::Commit).await);
    wait_for_asks(&mut f).await;
    f.recover().await;
    f.pass(0).await;
    f.recover().await;
    assert_eq!(f.nodes[1].last, LastTake::Served);
    wait_for_asks(&mut f).await;
    for s in [open, fails] {
        f.release(0, s).await;
    }
    f.pass(0).await;
    for s in [open, fails] {
        f.commit(1, s).await;
    }

    *f.store.hold_offer.lock().unwrap() = Some(id(1));
    f.release(0, reserved).await;
    f.pass(0).await;
    timeout(PASS, f.store.held.notified()).await.unwrap();
    f.finish(1, fails, TakeOutcome::Failed(fails, "disk".into()))
        .await;
    f.store.release.notify_one();
    wait_until(async || !f.hosts[0].reserving(id(1))).await;
    f.pass(0).await;
    assert!(f.nodes[1].takes.keys().eq(&[open, reserved]));

    f.commit(1, reserved).await;
    f.finish(1, reserved, TakeOutcome::Failed(reserved, "disk".into()))
        .await;
    // Longer than a failed shard waits for its next try.
    run_for(&mut f, NORMAL * 2, false).await;
    assert!(f.nodes[1].takes.keys().eq(&[open]));
    f.finish(1, open, TakeOutcome::Serves(open)).await;
    f.converge().await;
    assert_eq!(f.view().await.moved, 4);
}

#[tokio::test(start_paused = true)]
async fn a_controller_restarts_in_the_middle() {
    let mut f = split(1, 1, 3).await;
    f.pass(0).await;
    f.advance(LEASE - RECONNECT).await;
    f.restart(0, false).await;
    f.connect(0, 0).await;
    f.pass(0).await;
    f.advance(RECONNECT).await;
    f.pass(0).await;
    assert!(matches!(f.hosts[0].stage(), MoveStage::Settling { .. }));
    f.advance(LEASE - RECONNECT).await;
    f.pass(0).await;
    assert_eq!(f.hosts[0].stage(), MoveStage::Recording);
    settle(&mut f).await;
    f.record(1, Write::Commit).await;
    f.restart(0, false).await;
    f.connect(0, 0).await;
    wait_for_asks(&mut f).await;
    assert_eq!(f.nodes[0].asked, BTreeSet::from([ShardId(0)]));
    f.recover().await;
    f.pass(1).await;
    f.recover().await;
    f.release(1, ShardId(0)).await;
    f.restart(0, false).await;
    f.connect(0, 0).await;
    f.pass(0).await;
    assert_eq!(f.hosts[0].stage(), MoveStage::Moving);
    assert!(f.nodes[0].takes.is_empty());
    f.converge().await;
}

#[tokio::test(start_paused = true)]
async fn the_node_that_recorded_is_lost_at_once() {
    for new in [4, 3] {
        let mut f = split(3, new, 18).await;
        settle(&mut f).await;
        f.record(3, Write::Commit).await;
        f.leave(3, false).await;
        // Until its last heartbeat expires the lost node still counts.
        f.advance(LEASE + RECONNECT).await;
        f.pass(0).await;
        if new == 3 {
            assert_eq!(f.hosts[0].stage(), MoveStage::Waiting);
            assert!(f.nodes[..3].iter().all(|n| n.asked.is_empty()));
            assert!(f.view().await.free.is_empty());
            f.connect(3, 1).await;
            f.pass(0).await;
        }
        wait_for_asks(&mut f).await;
        assert_eq!(f.hosts[0].stage(), MoveStage::Moving);
        assert_eq!(f.nodes[..3].iter().map(|n| n.asked.len()).sum::<usize>(), 3);
        f.converge().await;
        assert_eq!(f.records, 1);
    }
}

#[tokio::test(start_paused = true)]
async fn a_claim_comes_back_before_the_recording() {
    let mut f = split(1, 1, 2).await;
    settle(&mut f).await;
    f.claim(true);
    assert!(!f.record(1, Write::Commit).await);
    assert!(!f.rows().await.recorded);
    assert_eq!(f.read(1).await, MoveStage::Waiting);
    f.pass(0).await;
    assert_eq!(f.hosts[0].stage(), MoveStage::Waiting);
    f.claim(false);
    assert!(matches!(f.read(1).await, MoveStage::Settling { .. }));
    f.advance(LEASE - RECONNECT).await;
    assert!(matches!(f.read(1).await, MoveStage::Settling { .. }));
    f.advance(RECONNECT).await;
    assert_eq!(f.read(1).await, MoveStage::Recording);
    assert!(f.record(1, Write::Commit).await);
    f.converge().await;
}

#[tokio::test(start_paused = true)]
async fn the_last_new_node_is_lost() {
    let mut f = split(1, 1, 2).await;
    settle(&mut f).await;
    f.record(1, Write::Commit).await;
    wait_for_asks(&mut f).await;
    f.recover().await;
    f.pass(1).await;
    f.recover().await;
    f.leave(1, false).await;
    f.pass(0).await;
    f.advance(LEASE + RECONNECT).await;
    f.pass(0).await;
    assert_eq!(f.view().await.free, vec![ShardId(0)]);
    assert!(f.nodes[0].takes.is_empty());
    f.connect(1, 1).await;
    f.converge().await;
    assert_eq!(f.view().await.moved, 2);
}

#[tokio::test(start_paused = true)]
async fn counts_fall_before_the_first_mark() {
    let mut f = split(2, 2, 8).await;
    settle(&mut f).await;
    f.record(2, Write::Commit).await;
    wait_for_asks(&mut f).await;
    f.release(0, ShardId(0)).await;
    f.pass(1).await;
    assert_eq!(f.nodes[2].takes.len(), 1);
    let asks = [f.nodes[0].asked.clone(), f.nodes[1].asked.clone()];
    f.leave(2, false).await;
    f.advance(LEASE + RECONNECT).await;
    f.pass(1).await;
    f.pass(0).await;
    assert_eq!(f.view().await.moved, 0);
    assert_eq!(f.hosts[1].stage(), MoveStage::Waiting);
    assert!(f.nodes[3].takes.is_empty());
    assert_eq!([f.nodes[0].asked.clone(), f.nodes[1].asked.clone()], asks);
    f.connect(2, 1).await;
    f.converge().await;
}
