//! What a call is told that meets a shard while it moves between two nodes.
//!
//! The edge has already found the shard here when the call gets to the runtime. So the
//! call has to be refused as for a shard elsewhere, which the caller answers by trying
//! again, and never as a fault of the server.

use super::{
    poll_start_budget_tests::scheduled_activity,
    repair_tests::{Point, Repo},
    reply_after_move_tests::{idle_run_on, try_reset_past_the_first_task},
    *,
};
use crate::{NotShardOwner, discovery::QueueHomeProvider as _};
use tokio::time::Instant;

const WAIT: std::time::Duration = std::time::Duration::from_secs(5);

fn worker() -> WorkerIdentity {
    WorkerIdentity("worker".into())
}

#[tokio::test(start_paused = true)]
async fn an_activity_poll_without_a_home_is_told_at_once_to_come_back() {
    for taken_again in [false, true] {
        let (_, runtime, queue) = scheduled_activity().await;
        let home = runtime.discovery.1.local_home(&queue).unwrap().id;
        let epoch = if taken_again {
            let mut owner = runtime.shard_owner.write().unwrap();
            owner.record_acquired(home, ShardEpoch(9));
            ShardEpoch(9)
        } else {
            runtime.relinquish_shard(home).await;
            ShardEpoch::ZERO
        };
        let began = Instant::now();
        let refused = runtime
            .poll_activity_task(queue, worker(), WAIT)
            .await
            .unwrap_err();
        assert_eq!(
            refused.downcast_ref(),
            Some(&NotShardOwner::local(home, epoch)),
            "taken again: {taken_again}, {refused:?}"
        );
        assert_eq!(began.elapsed(), std::time::Duration::ZERO);
    }
}

// The run of the first offer doesn't exist, so the poll goes back to waiting, at a queue
// that has left meanwhile.
#[tokio::test(start_paused = true)]
async fn an_activity_poll_that_has_waited_ends_empty_when_its_home_has_left() {
    let (repo, runtime, queue) = scheduled_activity().await;
    let kept = runtime
        .poll_activity_task_offer(queue.clone(), worker(), WAIT)
        .await
        .unwrap()
        .expect("the scheduled activity");
    let mut without_run = kept.task.clone();
    without_run.run_key = RunKey::new();
    runtime
        .activity_broker
        .publish_activity_task(without_run, None)
        .await
        .unwrap();
    let home = runtime.discovery.1.local_home(&queue).unwrap().id;
    let (reads_the_run, go_on) = repo.pause(Point::Load);
    let began = Instant::now();
    let poll = runtime.poll_activity_task(queue, worker(), WAIT);
    let departure = async {
        reads_the_run.await.unwrap();
        runtime.relinquish_shard(home).await;
        go_on.send(()).unwrap();
    };
    let (answer, ()) = tokio::join!(poll, departure);
    assert!(answer.unwrap().is_none());
    assert_eq!(began.elapsed(), std::time::Duration::ZERO);
    drop(kept);
}

#[tokio::test(start_paused = true)]
async fn a_reset_whose_home_leaves_while_it_waits_is_told_to_come_back() {
    let (node, _, run) = idle_run_on(&Arc::new(Repo::default())).await;
    let home = node.active_shards()[0];
    let writer = crate::serving_gate::admit(&node.shard_owner, home)
        .await
        .unwrap();
    let mut reset = Box::pin(try_reset_past_the_first_task(&node, &run));
    assert!(
        tokio::time::timeout(WAIT, reset.as_mut()).await.is_err(),
        "a reset waits for the writers of its home"
    );
    node.relinquish_shard(home).await;
    let refused = reset.await.unwrap_err();
    assert!(refused.is::<NotShardOwner>(), "{refused:?}");
    drop(writer);
}
