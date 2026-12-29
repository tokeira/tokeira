//! Fires due CHASM timers, starting them in deadline order with a stable execution
//! tie-break and evaluating up to `MAX_CONCURRENT_EVALUATIONS` executions at once.
//! Each archetype may retain an existing timeout evaluator; other roots execute
//! registered pure tasks under a fenced transition. The armed map is disposable and
//! rebuilt from state.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use async_trait::async_trait;
use tokeira_chasm::{ExecutionKey, VersionedTransition};
use tokio_util::sync::CancellationToken;

use super::ChasmEngine;

/// The most executions one pass evaluates at once.
///
/// An evaluation that fires a timeout commits a fenced transition, so a pass that
/// evaluated one execution at a time fired no faster than one commit after another:
/// about 60 timeouts a second at DSQL's commit latency. A burst of timeouts, such
/// as a stalled worker fleet's task timeouts, then drained over minutes, and each
/// timeout fired long after its deadline. v1.32.0 hands due timer tasks to a host
/// pool of 512 workers (`history.timerProcessorSchedulerWorkerCount`,
/// `common/dynamicconfig/constants.go`; `service/history/timer_queue_factory.go`
/// @ v1.32.0), so one slow timer never queues the others behind it.
///
/// The bound here is deliberately far lower than 512: each evaluation holds a
/// storage connection across its commit, and the sweeper shares the connection
/// pool with request transitions. 32 matches the outbound driver's in-flight
/// bound (`outbound/driver.rs`).
pub(crate) const MAX_CONCURRENT_EVALUATIONS: usize = 32;

/// Applies due timeouts for one execution. Implemented by the activity edge bridge
/// over the pure retry/timeout semantics; the sweeper drives it without knowing the
/// archetype.
#[async_trait]
pub trait TimeoutEvaluator: Send + Sync {
    /// Evaluate the execution at `now`, applying at most one timeout (or a
    /// retry-reschedule) under a single fenced transition. Returns the next timeout
    /// deadline to re-arm — `None` when the execution is terminal or has no timeout
    /// outstanding — with the version of the state that it was read from. The whole
    /// answer is `None` when the execution is gone. Idempotent and fenced: a
    /// not-actually-due or superseded evaluation is a no-op that still returns the next
    /// deadline.
    ///
    /// Version and deadline have to come from one read. A deadline that names an older
    /// version than its own gives way to the timer of a state that it has replaced.
    async fn evaluate_timeouts(
        &self,
        key: &ExecutionKey,
        now: i64,
    ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>>;
}

/// Fires armed root timers through registered handlers or an archetype's
/// existing [`TimeoutEvaluator`]. Holds no authoritative execution state.
pub struct ChasmTimerSweeper {
    engine: Arc<ChasmEngine>,
    evaluators: HashMap<u32, Arc<dyn TimeoutEvaluator>>,
}

// Manual impl: composed of trait objects with no `Debug` bound.
impl std::fmt::Debug for ChasmTimerSweeper {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChasmTimerSweeper").finish_non_exhaustive()
    }
}

impl ChasmTimerSweeper {
    /// Build a sweeper that executes registered pure handlers by default.
    pub fn new(engine: Arc<ChasmEngine>) -> Self {
        Self {
            engine,
            evaluators: HashMap::new(),
        }
    }

    /// Preserve an archetype's existing evaluator instead of invoking its pure
    /// handlers. The activity evaluator retains its timeout precedence rules.
    pub fn with_evaluator(
        mut self,
        archetype_id: u32,
        evaluator: Arc<dyn TimeoutEvaluator>,
    ) -> Self {
        self.evaluators.insert(archetype_id, evaluator);
        self
    }

    /// Evaluate armed timers at their deadlines; `interval` is the reconciliation
    /// backstop for failed evaluations. Arming an earlier timer interrupts the wait.
    /// Logical time comes only from the engine's clock, while Tokio owns the sleep.
    pub async fn run(&self, interval: std::time::Duration, cancel: CancellationToken) {
        let mut pass = ChasmSweepPass::new(interval, self.engine.now());
        loop {
            let delay = pass.plan(self);
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = self.engine.timer_wake.notify.notified() => continue,
                _ = tokio::time::sleep(delay) => {}
            }
            pass.run_until(&cancel, self).await;
        }
    }

    /// Retain the same reconciliation deadline used by the autonomous driver.
    #[cfg(feature = "test-support")]
    pub fn manual_pass(&self, interval: std::time::Duration) -> ChasmSweepPass {
        ChasmSweepPass::new(interval, self.engine.now())
    }

    /// The next deadline, with the version of the state that has it. `None` if there is no
    /// such execution.
    async fn evaluate(
        &self,
        key: &ExecutionKey,
        now: i64,
    ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
        let Some(root) = self.engine.root_node(key).await? else {
            return Ok(None);
        };
        match self.evaluators.get(&root.metadata.component_type_id) {
            Some(evaluator) => evaluator.evaluate_timeouts(key, now).await,
            None => Ok(self.engine.execute_due_pure_tasks(key, now).await?),
        }
    }

    /// One sweep pass at the engine's current logical time: fire every due armed
    /// timeout and re-arm to its next deadline. Returns how many executions were
    /// evaluated successfully (due this pass). A single evaluation error is logged
    /// and skipped, and evaluations run concurrently, so a failing or slow
    /// execution never holds back the others' evaluations. The pass itself still
    /// ends only when its slowest evaluation does.
    pub async fn sweep_once(&self) -> usize {
        self.sweep_at(self.engine.now(), true, &CancellationToken::new())
            .await
    }

    /// Once `stop` fires no other evaluation begins, since any number of them can
    /// be due. Those under way are waited for, because each may be committing.
    async fn sweep_at(&self, now: i64, full: bool, stop: &CancellationToken) -> usize {
        // Only selected executions are copied; no lock crosses an await. The
        // selection holds each execution once, and the next pass starts only after
        // this one ends, so two evaluations of one execution never overlap.
        let mut due = self.engine.due_timers(now, full).into_iter();
        let mut running = Vec::with_capacity(MAX_CONCURRENT_EVALUATIONS);
        let mut evaluated = 0usize;
        // The evaluations are polled inside this future rather than spawned. They
        // stay inside the sweeper's task and its runtime shutdown boundary, which
        // joins that task and not tasks it would spawn, and they can borrow the
        // sweeper. Each wake polls at most MAX_CONCURRENT_EVALUATIONS futures.
        std::future::poll_fn(|cx: &mut Context<'_>| {
            loop {
                // Start in selection order, deadline then execution key, so the
                // earliest deadlines are the first to fire.
                while running.len() < MAX_CONCURRENT_EVALUATIONS
                    && !stop.is_cancelled()
                    && let Some((key, _)) = due.next()
                {
                    running.push(Box::pin(self.fire(key, now)));
                }
                if running.is_empty() {
                    return Poll::Ready(());
                }
                let before = running.len();
                running.retain_mut(|evaluation: &mut Pin<Box<_>>| {
                    match evaluation.as_mut().poll(cx) {
                        Poll::Ready(fired) => {
                            evaluated += usize::from(fired);
                            false
                        }
                        Poll::Pending => true,
                    }
                });
                // Nothing finished: every pending evaluation has registered this
                // task's waker, so wait. Otherwise refill the freed slots now.
                if running.len() == before {
                    return Poll::Pending;
                }
            }
        })
        .await;
        evaluated
    }

    /// Evaluate one execution and re-arm it, reporting whether the evaluation held.
    async fn fire(&self, key: ExecutionKey, now: i64) -> bool {
        match self.evaluate(&key, now).await {
            Ok(Some((version, next))) => {
                // An evaluator derives its deadline from the state. It takes the place of
                // the one that the same state's timer tasks gave, which can be too early
                // (Property 4: derived). The state can also be that of a commit whose
                // answer is still on its way. Nothing else times that one until then.
                self.engine.arm_timer(&key, version, next);
                true
            }
            Ok(None) => {
                self.engine.drop_timer(&key);
                true
            }
            Err(error) => {
                tracing::warn!(?error, ?key, "chasm timeout evaluation failed");
                false
            }
        }
    }
}

/// Retained deadline bookkeeping shared by the driver and explicit passes.
/// A full reconciliation occurs only when its original deadline is due.
// The driver uses this state privately; only test-support re-exports its public handle.
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
#[derive(Debug)]
pub struct ChasmSweepPass {
    full: crate::deadline_wake::FullPass,
}

fn wall(now: i64) -> time::OffsetDateTime {
    time::OffsetDateTime::from_unix_timestamp_nanos(i128::from(now))
        .expect("i64 nanoseconds are representable")
}

// Public methods are reachable externally only through the feature-gated re-export.
#[cfg_attr(not(feature = "test-support"), allow(unreachable_pub))]
impl ChasmSweepPass {
    fn new(interval: std::time::Duration, now: i64) -> Self {
        Self {
            full: crate::deadline_wake::FullPass::new(interval, wall(now)),
        }
    }

    /// Register the same planned wait as the loop, without waiting or scanning.
    pub fn plan(&mut self, sweeper: &ChasmTimerSweeper) -> std::time::Duration {
        let now = sweeper.engine.now();
        let wake = &sweeper.engine.timer_wake;
        let revision = wake.begin_plan();
        // Bound monotonic waits without changing the logical reconciliation deadline.
        let delay = sweeper.engine.timer_delay(
            now,
            self.full
                .remaining(wall(now))
                .min(std::time::Duration::from_secs(86_400)),
        );
        wake.plan(wall(now), revision, delay)
    }

    /// Mark scan start and evaluate exactly the driver's due/full selection.
    #[cfg(any(test, feature = "test-support"))]
    pub async fn run_once(&mut self, sweeper: &ChasmTimerSweeper) -> usize {
        self.run_until(&CancellationToken::new(), sweeper).await
    }

    async fn run_until(&mut self, stop: &CancellationToken, sweeper: &ChasmTimerSweeper) -> usize {
        let now = sweeper.engine.now();
        sweeper.engine.timer_wake.start_scan(wall(now));
        sweeper
            .sweep_at(now, self.full.start(wall(now)), stop)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicI64, AtomicUsize, Ordering},
    };

    use async_trait::async_trait;
    use tokeira_chasm::ExecutionKey;
    use tokeira_storage::InMemoryChasmNodeStore;

    use super::*;
    use crate::chasm::test_support::{self, Root};
    use tokeira_chasm::{Component, archetype_id_for_fqn};

    /// The version of a run that has had no transition since its start.
    const STARTED: VersionedTransition = VersionedTransition::new(0, 1);

    /// Records the keys it was asked to evaluate; re-arms to a fixed next deadline.
    #[derive(Default)]
    struct RecordingEvaluator {
        seen: Mutex<Vec<ExecutionKey>>,
        next: Option<i64>,
    }

    #[async_trait]
    impl TimeoutEvaluator for RecordingEvaluator {
        async fn evaluate_timeouts(
            &self,
            key: &ExecutionKey,
            _now: i64,
        ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
            self.seen
                .lock()
                .expect("seen lock poisoned")
                .push(key.clone());
            Ok(Some((STARTED, self.next)))
        }
    }

    fn engine(now: Arc<AtomicI64>) -> Arc<ChasmEngine> {
        crate::chasm::test_support::engine(
            Arc::new(InMemoryChasmNodeStore::new()),
            now,
            crate::chasm::test_support::sink(),
        )
    }

    #[tokio::test]
    async fn fires_only_due_timers_and_rearms() {
        let now = Arc::new(AtomicI64::new(100));
        let engine = engine(now.clone());
        let due = ExecutionKey::new("ns", "due", "run");
        let future = ExecutionKey::new("ns", "future", "run");
        test_support::start(&engine, due.clone()).await;
        test_support::start(&engine, future.clone()).await;
        test_support::arm(&engine, &due, 50); // already past
        test_support::arm(&engine, &future, 500); // not yet

        let evaluator = Arc::new(RecordingEvaluator {
            next: Some(900),
            ..RecordingEvaluator::default()
        });
        let sweeper = ChasmTimerSweeper::new(engine.clone())
            .with_evaluator(archetype_id_for_fqn(Root::FQN), evaluator.clone());

        assert_eq!(sweeper.sweep_once().await, 1);
        let seen = evaluator.seen.lock().expect("seen lock poisoned").clone();
        assert_eq!(seen, vec![due.clone()], "only the due timer fires");
        // The due timer is re-armed to the evaluator's next deadline; the future one
        // is untouched.
        assert_eq!(engine.armed_timer(&due), Some(900));
        assert_eq!(engine.armed_timer(&future), Some(500));
    }

    struct AlwaysFails(std::sync::atomic::AtomicUsize);
    #[async_trait]
    impl TimeoutEvaluator for AlwaysFails {
        async fn evaluate_timeouts(
            &self,
            _: &ExecutionKey,
            _: i64,
        ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            anyhow::bail!("evaluation unavailable")
        }
    }

    #[tokio::test]
    async fn retained_pass_retries_failed_timers_only_at_full_deadline() {
        let now = Arc::new(AtomicI64::new(100));
        let engine = engine(now.clone());
        let key = ExecutionKey::new("ns", "failed", "run");
        test_support::start(&engine, key.clone()).await;
        test_support::arm(&engine, &key, 100);
        let evaluator = Arc::new(AlwaysFails(std::sync::atomic::AtomicUsize::new(0)));
        let sweeper = ChasmTimerSweeper::new(engine)
            .with_evaluator(archetype_id_for_fqn(Root::FQN), evaluator.clone());
        let mut pass = ChasmSweepPass::new(std::time::Duration::from_nanos(200), 100);
        pass.plan(&sweeper);
        pass.run_once(&sweeper).await;
        pass.plan(&sweeper);
        pass.run_once(&sweeper).await;
        assert_eq!(evaluator.0.load(std::sync::atomic::Ordering::SeqCst), 1);
        now.store(300, std::sync::atomic::Ordering::SeqCst);
        pass.plan(&sweeper);
        pass.run_once(&sweeper).await;
        assert_eq!(evaluator.0.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    /// Holds each evaluation until every party is evaluating, then answers each
    /// execution with its own next deadline.
    struct Rendezvous {
        barrier: tokio::sync::Barrier,
        next: HashMap<ExecutionKey, i64>,
    }

    #[async_trait]
    impl TimeoutEvaluator for Rendezvous {
        async fn evaluate_timeouts(
            &self,
            key: &ExecutionKey,
            _now: i64,
        ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
            self.barrier.wait().await;
            Ok(Some((STARTED, self.next.get(key).copied())))
        }
    }

    // A due execution's evaluation runs while the others' are still running, and
    // each execution is re-armed from its own evaluation.
    #[tokio::test]
    async fn evaluates_due_executions_concurrently_and_rearms_each() {
        let engine = engine(Arc::new(AtomicI64::new(100)));
        let keys: Vec<_> = (0..4).map(test_support::key).collect();
        for (deadline, key) in (10..).zip(&keys) {
            test_support::start(&engine, key.clone()).await;
            test_support::arm(&engine, key, deadline);
        }
        let evaluator = Arc::new(Rendezvous {
            barrier: tokio::sync::Barrier::new(keys.len()),
            next: keys.iter().cloned().zip(1_000..).collect(),
        });
        let sweeper = ChasmTimerSweeper::new(engine.clone())
            .with_evaluator(archetype_id_for_fqn(Root::FQN), evaluator);

        // Evaluated one at a time, the first evaluation would wait at the barrier
        // for the others forever.
        let swept = tokio::time::timeout(std::time::Duration::from_secs(30), sweeper.sweep_once())
            .await
            .expect("due executions are evaluated concurrently");
        assert_eq!(swept, keys.len());
        for (next, key) in (1_000..).zip(&keys) {
            assert_eq!(engine.armed_timer(key), Some(next));
        }
    }

    /// Counts evaluations in flight; each yields once so a pass's evaluations overlap.
    #[derive(Default)]
    struct InFlight {
        current: AtomicUsize,
        peak: AtomicUsize,
        done: AtomicUsize,
    }

    #[async_trait]
    impl TimeoutEvaluator for InFlight {
        async fn evaluate_timeouts(
            &self,
            _key: &ExecutionKey,
            _now: i64,
        ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
            let current = self.current.fetch_add(1, Ordering::SeqCst) + 1;
            self.peak.fetch_max(current, Ordering::SeqCst);
            tokio::task::yield_now().await;
            self.current.fetch_sub(1, Ordering::SeqCst);
            self.done.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
    }

    // A pass never evaluates more than the bound at once, and still evaluates every
    // due execution.
    #[tokio::test]
    async fn bounds_concurrent_evaluations() {
        let engine = engine(Arc::new(AtomicI64::new(100)));
        let due = MAX_CONCURRENT_EVALUATIONS + 8;
        for key in (0..due).map(test_support::key) {
            test_support::start(&engine, key.clone()).await;
            test_support::arm(&engine, &key, 50);
        }
        let evaluator = Arc::new(InFlight::default());
        let sweeper = ChasmTimerSweeper::new(engine)
            .with_evaluator(archetype_id_for_fqn(Root::FQN), evaluator.clone());

        assert_eq!(sweeper.sweep_once().await, due);
        assert_eq!(evaluator.done.load(Ordering::SeqCst), due);
        assert_eq!(
            evaluator.peak.load(Ordering::SeqCst),
            MAX_CONCURRENT_EVALUATIONS
        );
    }

    /// The engine ends while the first execution is evaluated.
    struct EndsEngine {
        engine: CancellationToken,
        evaluated: AtomicUsize,
    }

    #[async_trait]
    impl TimeoutEvaluator for EndsEngine {
        async fn evaluate_timeouts(
            &self,
            _: &ExecutionKey,
            _: i64,
        ) -> anyhow::Result<Option<(VersionedTransition, Option<i64>)>> {
            self.engine.cancel();
            tokio::task::yield_now().await;
            self.evaluated.fetch_add(1, Ordering::SeqCst);
            Ok(None)
        }
    }

    // An engine that ends finishes the evaluations it has begun and begins none of
    // the others that are due.
    #[tokio::test(start_paused = true)]
    async fn a_pass_ends_with_its_engine() {
        let engine = engine(Arc::new(AtomicI64::new(100)));
        for key in (0..MAX_CONCURRENT_EVALUATIONS + 8).map(test_support::key) {
            test_support::start(&engine, key.clone()).await;
            test_support::arm(&engine, &key, 50);
        }
        let ended = CancellationToken::new();
        let evaluator = Arc::new(EndsEngine {
            engine: ended.clone(),
            evaluated: AtomicUsize::new(0),
        });
        let sweeper = ChasmTimerSweeper::new(engine)
            .with_evaluator(archetype_id_for_fqn(Root::FQN), evaluator.clone());

        sweeper.run(std::time::Duration::from_secs(1), ended).await;
        assert_eq!(
            evaluator.evaluated.load(Ordering::SeqCst),
            MAX_CONCURRENT_EVALUATIONS
        );
    }

    #[tokio::test]
    async fn clears_timer_when_evaluator_returns_none() {
        let now = Arc::new(AtomicI64::new(100));
        let engine = engine(now.clone());
        let key = ExecutionKey::new("ns", "act", "run");
        test_support::start(&engine, key.clone()).await;
        test_support::arm(&engine, &key, 10);
        let evaluator = Arc::new(RecordingEvaluator::default()); // next = None
        let sweeper = ChasmTimerSweeper::new(engine.clone())
            .with_evaluator(archetype_id_for_fqn(Root::FQN), evaluator);
        sweeper.sweep_once().await;
        assert_eq!(engine.armed_timer(&key), None, "terminal clears the timer");
    }
}

#[cfg(test)]
mod properties {
    use super::ChasmTimerSweeper;
    use crate::chasm::test_support::{self as ts, Work};
    use proptest::prelude::*;
    use std::sync::{
        Arc,
        atomic::{AtomicI64, Ordering},
    };
    use tokeira_storage::InMemoryChasmNodeStore;

    // Feature: chasm-extension-archetypes, Property 3: pure-task execution model
    // Only due, currently valid tasks execute, once, in deadline/id order.
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn pure_tasks_follow_clock_model(tasks in prop::collection::vec((1i64..80, 0i64..100), 0..24), increments in prop::collection::vec(0i64..20, 1..15)) {
            ts::runtime().block_on(async {
                let now = Arc::new(AtomicI64::new(0));
                let engine = ts::engine(Arc::new(InMemoryChasmNodeStore::new()), now.clone(), ts::sink());
                let key = ts::key(0);
                let reference = ts::start(&engine, key.clone()).await;
                let tasks: Vec<_> = tasks.iter().enumerate().map(|(i, &(deadline, drop_at))| Work::<false> { token: i as u32, deadline, drop_at, ..Default::default() }).collect();
                ts::stage(&engine, &reference, &tasks).await;
                let sweeper = ChasmTimerSweeper::new(engine.clone());
                let mut held = tasks.clone();
                let mut expected = Vec::new();
                let mut time = 0;
                for delta in increments.into_iter().chain([200]) {
                    time += delta;
                    now.store(time, Ordering::SeqCst);
                    let due = held.iter().any(|t| t.deadline <= time);
                    if due {
                        let mut ready: Vec<_> = held.iter().filter(|t| t.deadline <= time).collect();
                        ready.sort_by_key(|t| (t.deadline, t.token));
                        expected.extend(ready.into_iter().filter(|t| ts::valid(t.drop_at, time)).map(|t| t.token));
                        held.retain(|t| t.deadline > time && ts::valid(t.drop_at, time));
                    }
                    prop_assert_eq!(sweeper.sweep_once().await, usize::from(due));
                    prop_assert_eq!(ts::data(&engine, &key).await.pure, expected.clone());
                    prop_assert_eq!(engine.armed_timer(&key), held.iter().map(|t| t.deadline).min());
                    prop_assert_eq!(sweeper.sweep_once().await, 0);
                }
                Ok(())
            })?;
        }
    }
}

#[cfg(test)]
mod deadline_tests;
