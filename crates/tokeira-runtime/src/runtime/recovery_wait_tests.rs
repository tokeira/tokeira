//! Recovery on a node whose connections are all in use.
//!
//! The repairs wait in the production class admission, over connections that
//! the test hands out. The clock is paused, so every wait and every hold is
//! virtual.

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use async_trait::async_trait;
use tokeira_storage::{
    BundleLease, DbClass, InMemoryStore, LeaseOutcome, LeaseRepository, RunRepository, WriteFence,
    dsql::TestConnections,
};
use tokeira_types::{
    NamespaceId, QueueKey, ShardEpoch, ShardId, TaskKind, TaskQueueName, execution_home_bundle,
};
use tokio::{
    task::{JoinHandle, JoinSet},
    time::Instant,
};
use tokio_util::sync::CancellationToken;

use super::{
    TokeiraRuntime,
    repair_tests::{Point, Repo, runtime_of},
};
use crate::{
    membership::{MembershipShardLifecycle, TakeEnd},
    recovery::{RECOVERY_PAGE, SHARDS_RECOVERED_AT_ONCE},
};

const CONNECTIONS: usize = 10;

/// How long an operation keeps its connection. The node frees a hundred of them
/// in a second.
const HOLD: Duration = Duration::from_millis(100);

/// How long the store may take over one call of a recovery.
const ANSWER: Duration = Duration::from_secs(30);

#[async_trait]
impl LeaseRepository for Repo {
    async fn prepare_to_take(&self) -> anyhow::Result<()> {
        self.inner.prepare_to_take().await
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        self.inner.bundle_lease_duration()
    }

    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> anyhow::Result<LeaseOutcome> {
        self.inner
            .try_acquire_bundle(bundle, owner, node_endpoint)
            .await
    }

    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<Instant>,
    ) -> anyhow::Result<LeaseOutcome> {
        self.inner
            .renew_bundle(bundle, owner, epoch, node_endpoint, deadline)
            .await
    }

    async fn list_bundle_leases(&self) -> anyhow::Result<Vec<BundleLease>> {
        self.inner.list_bundle_leases().await
    }

    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> anyhow::Result<LeaseOutcome> {
        self.inner.relinquish_bundle(bundle, owner, epoch).await
    }
}

/// A node over `inner`, each of whose `shards` has `runs` open runs to repair.
async fn node(inner: InMemoryStore, shards: u32, runs: usize) -> Arc<TokeiraRuntime<Repo>> {
    let queue = QueueKey {
        namespace_id: NamespaceId::new(),
        task_queue: TaskQueueName("recovery".into()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let mut left = vec![runs; shards as usize];
    for index in 0.. {
        if left.iter().all(|left| *left == 0) {
            break;
        }
        let run = crate::discovery::tests::transition(&queue, index);
        let home = execution_home_bundle(
            run.next_state.namespace_id.0.as_bytes(),
            run.next_state.workflow_id.0.as_bytes(),
            shards,
        );
        let left = &mut left[home.0 as usize];
        if *left > 0 {
            *left -= 1;
            inner
                .commit_transition(run.next_state.run_key, run, WriteFence::Unfenced)
                .await
                .expect("the run is stored");
        }
    }
    let repo = Repo::behind(inner, TestConnections::holding(CONNECTIONS), HOLD);
    let node = runtime_of(Arc::new(repo), shards);
    let owner = node.owner_identity.clone();
    node.shard_owner
        .write()
        .expect("shard owner lock poisoned")
        .fence_writes(owner);
    node
}

fn take(node: &Arc<TokeiraRuntime<Repo>>, shard: u32) -> JoinHandle<TakeEnd> {
    let node = Arc::clone(node);
    tokio::spawn(async move {
        node.take_shard(ShardId(shard), CancellationToken::new())
            .await
    })
}

/// Everything that a node recovers at once, while each other class always has
/// an operation waiting.
#[tokio::test(start_paused = true)]
async fn a_recovery_outlasts_a_long_line_for_connections() {
    let shards = u32::try_from(SHARDS_RECOVERED_AT_ONCE.get()).expect("a few shards");
    let inner = InMemoryStore::with_shard_count(shards);
    let node = node(inner, shards, RECOVERY_PAGE).await;
    let mut flood = JoinSet::new();
    for class in [
        DbClass::Control,
        DbClass::Commit,
        DbClass::Read,
        DbClass::Projection,
    ] {
        for _ in 0..=CONNECTIONS {
            let node = Arc::clone(&node);
            flood.spawn(async move {
                loop {
                    let connections = node.repo.connections();
                    let permit = connections.admission().acquire(class, None).await;
                    let _permit = permit.expect("a full node refuses nobody");
                    tokio::time::sleep(HOLD).await;
                }
            });
        }
    }
    let takes: Vec<_> = (0..shards).map(|shard| take(&node, shard)).collect();
    for take in takes {
        let taken = take.await.expect("the take doesn't panic");
        assert!(matches!(taken, TakeEnd::Serves), "{taken:?}");
    }
    // Otherwise this test shows nothing.
    let longest = *node.repo.longest_wait.lock().unwrap();
    assert!(longest > ANSWER, "{longest:?}");
}

/// The lease is longer than the store may take over an answer, so that it shows
/// which of the two ends the wait.
#[tokio::test(start_paused = true)]
async fn a_recovery_waits_in_line_until_its_lease_ends() {
    let lease = ANSWER + Duration::from_secs(15);
    let inner = InMemoryStore::with_shard_count(1)
        .with_lease_duration(lease.try_into().expect("a short time"));
    inner.stall_lease_renewals();
    let node = node(inner, 1, 3).await;
    let connections = node.repo.connections();
    let mut held = Vec::new();
    for _ in 0..CONNECTIONS {
        let permit = connections.admission().acquire(DbClass::Read, None).await;
        held.push(permit.expect("a free connection"));
    }

    let began = Instant::now();
    let taken = take(&node, 0).await.expect("the take doesn't panic");
    assert!(matches!(taken, TakeEnd::Failed(_)), "{taken:?}");
    assert_eq!(began.elapsed(), lease);
    assert_eq!(connections.admission().waiting(DbClass::Maintenance), 0);
}

/// The renewer alone would keep the lease of a shard that serves nobody.
#[tokio::test(start_paused = true)]
async fn a_silent_store_ends_a_recovery_that_has_waited_in_line() {
    let node = node(InMemoryStore::with_shard_count(1), 1, 1).await;
    let connections = node.repo.connections();
    let mut held = Vec::new();
    for _ in 0..CONNECTIONS {
        let permit = connections.admission().acquire(DbClass::Read, None).await;
        held.push(permit.expect("a free connection"));
    }
    let (_asked, _silent) = node.repo.pause(Point::Repair);

    let began = Instant::now();
    let take = take(&node, 0);
    let line = 2 * ANSWER;
    tokio::time::sleep(line).await;
    assert!(!take.is_finished());
    held.clear();
    let taken = take.await.expect("the take doesn't panic");
    assert!(matches!(taken, TakeEnd::Failed(_)), "{taken:?}");
    assert_eq!(began.elapsed(), line + ANSWER);
}

/// A page of a hundred repairs. The connection of the first falls silent, and a
/// second one gets a connection before that shows. The others stand in line, and
/// a caller that has nothing to do with the shard stands behind them.
#[tokio::test(start_paused = true)]
async fn after_a_failed_repair_only_a_call_with_a_connection_goes_on() {
    let node = node(InMemoryStore::with_shard_count(1), 1, RECOVERY_PAGE).await;
    let connections = node.repo.connections();
    let in_line = || connections.admission().waiting(DbClass::Maintenance);
    let mut held = Vec::new();
    for _ in 0..CONNECTIONS {
        let permit = connections.admission().acquire(DbClass::Read, None).await;
        held.push(permit.expect("a free connection"));
    }
    let (asked, _silent) = node.repo.pause(Point::Repair);

    held.pop();
    let began = Instant::now();
    let take = take(&node, 0);
    asked.await.expect("the first repair has begun");
    assert_eq!(in_line(), 99);
    let behind = {
        let node = Arc::clone(&node);
        tokio::spawn(async move {
            let admission = node.repo.connections().admission();
            let permit = admission.acquire(DbClass::Maintenance, None).await;
            (began.elapsed(), permit.is_ok())
        })
    };
    let (second, work) = (Duration::from_secs(10), Duration::from_secs(25));
    tokio::time::sleep_until(began + second).await;
    node.repo.slow(Point::Repair, work);
    held.pop();

    let taken = take.await.expect("the take doesn't panic");
    assert!(matches!(taken, TakeEnd::Failed(_)), "{taken:?}");
    // The first one's failure ends the wait of those in line, and the second
    // one's call ends by itself. A further call would take longer.
    assert_eq!(began.elapsed(), second + HOLD + work);
    assert_eq!(in_line(), 0);
    // The connection of the first went to none of them.
    assert_eq!(behind.await.expect("it doesn't panic"), (ANSWER, true));
}

/// Three repairs have one connection between them, and it falls silent under
/// the second one. The first one meets a conflict before that and asks again, so
/// the failure that counts comes neither first nor last on its page.
#[tokio::test(start_paused = true)]
async fn a_failed_recovery_names_the_failure_and_not_the_repairs_it_ended() {
    let node = node(InMemoryStore::with_shard_count(1), 1, 3).await;
    let connections = node.repo.connections();
    let mut held = Vec::new();
    for _ in 0..CONNECTIONS {
        let permit = connections.admission().acquire(DbClass::Read, None).await;
        held.push(permit.expect("a free connection"));
    }
    node.repo.conflicts.store(1, Ordering::SeqCst);
    let (_asked, _silent) = node.repo.pause(Point::Repair);

    let began = Instant::now();
    let take = take(&node, 0);
    let line = 2 * ANSWER;
    tokio::time::sleep(line).await;
    held.pop();
    let taken = take.await.expect("the take doesn't panic");
    let TakeEnd::Failed(error) = taken else {
        panic!("a repair had no answer: {taken:?}");
    };
    let error = format!("{error:#}");
    assert!(error.contains("exceeded 30s"), "{error}");
    // The conflict and the silence. The others stand in line by then.
    assert_eq!(began.elapsed(), line + HOLD + ANSWER);
}

/// The lists only read, so nothing speaks against asking again.
#[tokio::test(start_paused = true)]
async fn a_recovery_asks_again_for_a_list_that_got_no_answer() {
    for list in [
        Point::Candidates,
        Point::Home,
        Point::ActivityHome,
        Point::BulkWrites,
    ] {
        let node = node(InMemoryStore::with_shard_count(1), 1, 1).await;
        let (_asked, _silent) = node.repo.pause(list);
        let began = Instant::now();
        let taken = take(&node, 0).await.expect("the take doesn't panic");
        assert!(matches!(taken, TakeEnd::Serves), "{list:?}: {taken:?}");
        let took = began.elapsed();
        assert!((ANSWER..2 * ANSWER).contains(&took), "{list:?}: {took:?}");
    }
}

/// The store itself may be silent, and then the shard has to be given up.
#[tokio::test(start_paused = true)]
async fn a_recovery_asks_for_a_list_only_twice() {
    let node = node(InMemoryStore::with_shard_count(1), 1, 1).await;
    node.repo.slow(Point::Candidates, 2 * ANSWER);
    let (_asked, _silent) = node.repo.pause(Point::Candidates);
    let began = Instant::now();
    let taken = take(&node, 0).await.expect("the take doesn't panic");
    assert!(matches!(taken, TakeEnd::Failed(_)), "{taken:?}");
    assert_eq!(began.elapsed(), 2 * ANSWER);
}
