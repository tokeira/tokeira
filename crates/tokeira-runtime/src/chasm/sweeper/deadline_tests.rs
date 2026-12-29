//! Deadline delivery uses the same logical clock as timer arming.

use super::*;
use crate::{
    chasm::{
        OutboxRebuildScanner,
        test_support::{self as ts, ConflictingStore, Root, Work},
    },
    test_clock::TestClock,
};
use std::{
    future::Future,
    sync::atomic::{AtomicI64, Ordering},
    task::Poll,
};
use tokeira_chasm::{Component, archetype_id_for_fqn};
use tokeira_clock::Clock;
use tokeira_storage::InMemoryChasmNodeStore;
use tokio_util::sync::CancellationToken;

struct Observe(tokio::sync::mpsc::UnboundedSender<(ExecutionKey, i64)>);
#[async_trait]
impl TimeoutEvaluator for Observe {
    async fn evaluate_timeouts(
        &self,
        key: &ExecutionKey,
        now: i64,
    ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
        self.0.send((key.clone(), now)).unwrap();
        Ok(None)
    }
}

async fn deadline(arm_asleep: bool) {
    let clock = Arc::new(TestClock::new());
    let engine = ts::engine(
        Arc::new(InMemoryChasmNodeStore::new()),
        Arc::new(AtomicI64::new(0)),
        ts::sink(),
    );
    let clock_fn = clock.clone();
    let engine = Arc::new(
        Arc::try_unwrap(engine)
            .unwrap()
            .with_clock(Arc::new(move || {
                i64::try_from(clock_fn.now().unix_timestamp_nanos()).unwrap()
            })),
    );
    let key = ExecutionKey::new("ns", "activity", "run");
    ts::start(&engine, key.clone()).await;
    let due = engine.now() + 200_000_000;
    if !arm_asleep {
        ts::arm(&engine, &key, due);
    }
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sweeper = ChasmTimerSweeper::new(engine.clone())
        .with_evaluator(archetype_id_for_fqn(Root::FQN), Arc::new(Observe(sent)));
    let cancel = CancellationToken::new();
    let scan = sweeper.run(std::time::Duration::from_secs(3600), cancel.clone());
    tokio::pin!(scan);
    std::future::poll_fn(|cx| {
        assert!(scan.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    let check = async {
        if arm_asleep {
            ts::arm(&engine, &key, due);
        }
        let (observed, at) =
            tokio::time::timeout(std::time::Duration::from_secs(2), received.recv())
                .await
                .expect("armed deadline must wake sweeper")
                .unwrap();
        assert_eq!(observed, key);
        assert!(at >= due && at < due + 10_000_000);
        cancel.cancel();
    };
    tokio::join!(scan, check);
}

#[tokio::test(start_paused = true)]
async fn armed_before_sleep_fires_at_deadline() {
    deadline(false).await;
}

#[tokio::test(start_paused = true)]
async fn earlier_arm_wakes_sleeping_sweeper() {
    deadline(true).await;
}

#[tokio::test(start_paused = true)]
async fn due_selection_is_ordered_and_failed_entries_wait_for_full_pass() {
    let engine = ts::engine(
        Arc::new(InMemoryChasmNodeStore::new()),
        Arc::new(AtomicI64::new(100)),
        ts::sink(),
    );
    for i in 0..1000 {
        let future = ExecutionKey::new("ns", format!("future-{i}"), "run");
        ts::arm(&engine, &future, 500);
    }
    let early = ExecutionKey::new("ns", "z", "run");
    let late = ExecutionKey::new("ns", "a", "run");
    ts::arm(&engine, &late, 90);
    ts::arm(&engine, &early, 80);
    assert_eq!(
        engine.due_timers(100, false),
        [(early.clone(), 80), (late, 90)]
    );
    assert!(engine.due_timers(100, false).is_empty());
    assert_eq!(
        engine.timer_delay(100, std::time::Duration::from_secs(1)),
        std::time::Duration::from_nanos(400)
    );
    let inserted = ExecutionKey::new("ns", "inserted", "run");
    ts::arm(&engine, &inserted, 95);
    assert_eq!(engine.due_timers(100, false), [(inserted, 95)]);
    assert_eq!(engine.due_timers(100, true).len(), 3);
    ts::arm(&engine, &early, i64::MAX);
    assert!(
        engine.timer_delay(i64::MIN, std::time::Duration::from_secs(1))
            <= std::time::Duration::from_secs(1)
    );
}

/// Who announces the timer of an older state after a newer one is announced.
#[derive(Clone, Copy, Debug)]
enum Late {
    Update,
    Rebuild,
    Sweep,
}

// Each of them has its deadline, or that there is none, from a state that another update
// has replaced by the time it announces it. That update's timer is of use only if it
// fires in time.
#[tokio::test]
async fn an_older_announcement_leaves_a_newer_timer_alone() {
    let mut missed = Vec::new();
    for late in [Late::Update, Late::Rebuild, Late::Sweep] {
        for older in [Some(50), None] {
            let repo = Arc::new(ConflictingStore::default());
            let now = Arc::new(AtomicI64::new(0));
            let engine = ts::engine(repo.clone(), now.clone(), ts::sink());
            let key = ts::key(0);
            let run = ts::start(&engine, key.clone()).await;
            let sweeper = ChasmTimerSweeper::new(engine.clone());
            let timer = |token, deadline| Work::<false> {
                token,
                deadline,
                ..Default::default()
            };
            let staged: Vec<_> = older.map(|at| timer(5, at)).into_iter().collect();
            if !matches!(late, Late::Update) {
                ts::stage(&engine, &run, &staged).await;
            }
            if let Late::Sweep = late {
                ts::stage(&engine, &run, &[timer(1, 10)]).await;
                now.store(10, Ordering::SeqCst);
            }

            let (done, answer) = match late {
                Late::Rebuild => repo.held_read.hold(),
                Late::Update | Late::Sweep => repo.held_write.hold(),
            };
            let announces = async {
                match late {
                    Late::Update => ts::stage(&engine, &run, &staged).await,
                    Late::Rebuild => {
                        let sink = ts::sink();
                        let rebuild = OutboxRebuildScanner::new(repo.clone(), engine.clone(), sink);
                        let stats = rebuild.rebuild_once().await.unwrap();
                        assert_eq!((stats.scanned, stats.timers_armed), (1, 0), "{older:?}");
                    }
                    Late::Sweep => assert_eq!(sweeper.sweep_once().await, 1),
                }
            };
            tokio::join!(announces, async {
                done.await.unwrap();
                let useful = Work::<false> {
                    drop_at: 30,
                    ..timer(7, 20)
                };
                ts::stage(&engine, &run, &[useful]).await;
                answer.send(()).unwrap();
            });

            now.store(20, Ordering::SeqCst);
            sweeper.sweep_once().await;
            if ts::data(&engine, &key).await.pure.last() != Some(&7) {
                missed.push((late, older));
            }
            assert_eq!(engine.armed_timer(&key), older, "{late:?}");
        }
    }
    assert!(missed.is_empty(), "{missed:?}");
}

struct Failing(tokio::sync::mpsc::UnboundedSender<String>);
#[async_trait]
impl TimeoutEvaluator for Failing {
    async fn evaluate_timeouts(
        &self,
        key: &ExecutionKey,
        _: i64,
    ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
        self.0.send(key.business_id.clone()).unwrap();
        if key.business_id == "failed" {
            anyhow::bail!("evaluation unavailable");
        }
        Ok(None)
    }
}

#[tokio::test(start_paused = true)]
async fn failed_evaluation_survives_unrelated_wake_until_full_pass() {
    let clock = Arc::new(TestClock::new());
    let engine = ts::engine(
        Arc::new(InMemoryChasmNodeStore::new()),
        Arc::new(AtomicI64::new(0)),
        ts::sink(),
    );
    let clock_fn = clock.clone();
    let engine = Arc::new(
        Arc::try_unwrap(engine)
            .unwrap()
            .with_clock(Arc::new(move || {
                i64::try_from(clock_fn.now().unix_timestamp_nanos()).unwrap()
            })),
    );
    let failed = ExecutionKey::new("ns", "failed", "run");
    let other = ExecutionKey::new("ns", "other", "run");
    ts::start(&engine, failed.clone()).await;
    ts::start(&engine, other.clone()).await;
    ts::arm(&engine, &failed, engine.now());
    let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
    let sweeper = ChasmTimerSweeper::new(engine.clone())
        .with_evaluator(archetype_id_for_fqn(Root::FQN), Arc::new(Failing(sent)));
    let cancel = CancellationToken::new();
    let scan = sweeper.run(std::time::Duration::from_secs(3600), cancel.clone());
    let check = async {
        assert_eq!(received.recv().await.unwrap(), "failed");
        ts::arm(&engine, &other, engine.now() + 200_000_000);
        assert_eq!(received.recv().await.unwrap(), "other");
        assert!(received.try_recv().is_err());
        assert!(engine.armed_timer(&failed).is_some());
        tokio::time::advance(std::time::Duration::from_secs(3600)).await;
        assert_eq!(received.recv().await.unwrap(), "failed");
        cancel.cancel();
    };
    tokio::join!(scan, check);
}
