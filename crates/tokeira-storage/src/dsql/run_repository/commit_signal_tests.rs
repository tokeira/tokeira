//! What each durable commit leaves in the measurements that start admission
//! reads.
//!
//! No database: the connection that these commits wait for never comes. That is
//! enough, because a commit is timed from its call, and the wait is where an
//! overloaded engine spends the time.

use std::{future::poll_fn, pin::Pin, task::Poll, time::Duration as StdDuration};

use tokeira_chasm::{ExecutionKey, LifecycleState, VersionedTransition};
use tokeira_observability::LatencyHistogram;
use tokio::sync::Notify;

use super::*;
use crate::{
    ChasmNodeRepository, CurrentRun, PreparationToken, StorageSignals,
    atomic_successors_test_support::pair, dsql::DsqlChasmNodeRepository,
    memory::successor_tests::fixture,
};

/// Every caller waits until it is let go, and then gets an error.
#[derive(Debug, Default)]
struct NoConnection {
    let_go: Notify,
}

#[async_trait]
impl DsqlConnectionAcquirer for NoConnection {
    async fn acquire(&self, _class: DbClass) -> Result<DsqlPermit> {
        self.let_go.notified().await;
        bail!("this test has no database")
    }
}

type Commit<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

fn commit<'a, T: Send + 'a>(work: impl Future<Output = Result<T>> + Send + 'a) -> Commit<'a> {
    Box::pin(async move { work.await.map(|_| ()) })
}

/// Poll `commit` once; it must still be waiting.
async fn waits(commit: &mut Commit<'_>) -> bool {
    poll_fn(|context| Poll::Ready(commit.as_mut().poll(context).is_pending())).await
}

fn ended(signals: &StorageSignals) -> [u64; LatencyHistogram::BUCKETS] {
    let mut counts = [0; LatencyHistogram::BUCKETS];
    signals.commit_time.drain_into(&mut counts);
    counts
}

fn under_way(signals: &StorageSignals) -> [u64; LatencyHistogram::BUCKETS] {
    let mut counts = [0; LatencyHistogram::BUCKETS];
    let now = tokio::time::Instant::now();
    signals.commit_time.add_under_way(now, &mut counts);
    counts
}

fn one_of(duration: StdDuration) -> [u64; LatencyHistogram::BUCKETS] {
    let mut counts = [0; LatencyHistogram::BUCKETS];
    LatencyHistogram::count_into(&mut counts, duration);
    counts
}

const NONE: [u64; LatencyHistogram::BUCKETS] = [0; LatencyHistogram::BUCKETS];

#[tokio::test(start_paused = true)]
async fn each_commit_is_timed_once_and_counts_while_it_waits() {
    let connection = Arc::new(NoConnection::default());
    let acquirer = Arc::clone(&connection) as Arc<dyn DsqlConnectionAcquirer>;
    let runs = DsqlRunRepository::new_with_acquirer(
        Arc::clone(&acquirer),
        4,
        16,
        CurrentExecutionConflictPolicy::Reject,
        Duration::seconds(30),
    )
    .unwrap();
    let signals = Arc::clone(&runs.signals);
    let activities = DsqlChasmNodeRepository::new_with_acquirer(acquirer, Arc::clone(&signals));

    let (_, state, close, start, first) = fixture(0, 0).await;
    let (closing, successor) = pair(&state, 0, Default::default(), Default::default(), None);
    let token = PreparationToken::new(&first.next_state, ShardId(0), b"manifest");
    let home = tokeira_types::execution_home_bundle(
        first.next_state.namespace_id.0.as_bytes(),
        first.next_state.workflow_id.0.as_bytes(),
        4,
    );
    let first_key = first.next_state.run_key;
    let id = || RunKey::new().0.to_string();
    let activity = ExecutionKey::new(id(), "activity", id());
    let current = CurrentRun {
        run_id: activity.run_id.clone(),
        request_id: "request".to_owned(),
        status: LifecycleState::Running,
        vt_epoch: VersionedTransition::default(),
    };
    let unfenced = || WriteFence::Unfenced;

    let commits: Vec<(&str, Commit<'_>)> = vec![
        (
            "a run's transition",
            commit(runs.commit_transition(first_key, first.clone(), unfenced())),
        ),
        (
            // It wraps the one above, and still counts once.
            "a run's transition for its home",
            commit(runs.commit_transition_for_bundle(first_key, home, first, unfenced())),
        ),
        (
            "a closing run with its successor",
            commit(runs.commit_transition_pair(
                state.run_key,
                closing,
                successor.next_state.run_key,
                successor,
                unfenced(),
            )),
        ),
        (
            "a closing run with a reservation",
            commit(runs.commit_successor_fallback(
                state.run_key,
                close,
                Box::new(start),
                unfenced(),
            )),
        ),
        (
            "the publication of a run written in parts",
            commit(runs.publish_prepared_run(token, unfenced())),
        ),
        (
            "a new activity",
            commit(activities.persist_new_execution(&activity, 1, Vec::new(), current, None)),
        ),
        (
            "an activity's change",
            commit(activities.persist_dirty(&activity, Vec::new())),
        ),
    ];
    let waited = StdDuration::from_secs(3);
    for (index, (what, mut commit)) in commits.into_iter().enumerate() {
        assert!(waits(&mut commit).await, "{what} waits for a connection");
        tokio::time::advance(waited).await;
        assert_eq!(under_way(&signals), one_of(waited), "{what}");
        assert_eq!(ended(&signals), NONE, "{what}");

        connection.let_go.notify_one();
        commit.await.expect_err("no database");
        assert_eq!(under_way(&signals), NONE, "{what}");
        assert_eq!(ended(&signals), one_of(waited), "{what}");
        let commits = index as u64 + 1;
        assert_eq!(signals.commits.load(Ordering::Relaxed), commits, "{what}");
        assert_eq!(
            signals.failed_commits.load(Ordering::Relaxed),
            commits,
            "{what}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_commit_that_is_given_up_leaves_its_time_and_no_outcome() {
    let signals = StorageSignals::default();
    let mut given_up = commit(measure_commit(
        &signals,
        std::future::pending::<Result<()>>(),
    ));
    assert!(waits(&mut given_up).await);
    let waited = StdDuration::from_secs(8);
    tokio::time::advance(waited).await;
    drop(given_up);
    assert_eq!(under_way(&signals), NONE);
    assert_eq!(ended(&signals), one_of(waited));
    assert_eq!(signals.commits.load(Ordering::Relaxed), 0);
    assert_eq!(signals.failed_commits.load(Ordering::Relaxed), 0);
}
