//! Exercise the handoff from a schedule's tick or signal to its executor
//! with the clock and the first workflow start under test control.

use super::*;
use crate::test_clock::TestClock;
use tokeira_clock::Clock;

struct Fixture {
    store: Arc<ScheduleStore>,
    runtime: Arc<TokeiraRuntime<InMemoryStore>>,
    clock: Arc<TestClock>,
    key: ScheduleKey,
}

impl Fixture {
    fn new(interval: i64, policy: OverlapPolicy) -> Self {
        let clock = Arc::new(TestClock::new());
        let runtime = Arc::new(make_runtime(Arc::new(
            InMemoryStore::default().with_clock(clock.clone()),
        )));
        let store = Arc::new(ScheduleStore::new());
        let mut entry = sample_entry("executor");
        entry.info = ScheduleInfo::new(clock.now());
        entry.spec.intervals[0].interval = Duration::seconds(interval);
        entry.policies.catchup_window = Duration::seconds(10);
        entry.policies.overlap_policy = policy;
        entry.state.limited_actions = true;
        entry.state.remaining_actions = 20;
        let key = keys(&entry);
        store.create(entry).unwrap();
        Self {
            store,
            runtime,
            clock,
            key,
        }
    }

    fn read(&self) -> ScheduleEntry {
        self.store.describe(self.key.0, &self.key.1).unwrap()
    }

    async fn tick(&self, seconds: u64) {
        let last = self.clock.now();
        tokio::time::advance(StdDuration::from_secs(seconds)).await;
        evaluate_all_schedules(&self.store, &self.runtime, last, self.clock.now()).await;
    }

    async fn receipt(&self) -> ScheduleDispatch {
        self.store
            .dispatch_elapsed(&self.runtime, self.key.0, &self.key.1, self.clock.now())
            .await
            .unwrap()
    }

    async fn stop(mut self) {
        shutdown(Arc::get_mut(&mut self.runtime).unwrap()).await;
    }
}

#[tokio::test(start_paused = true)]
async fn busy_ticks_keep_one_batch_and_trim_the_overdue_range_on_resumption() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    let start = f.clock.now();
    let executor = f.read().info.search.executor;
    let (started, release) = f.store.hold_next_start();
    f.tick(1).await;
    started.notified().await;
    for _ in 0..14 {
        f.tick(1).await;
        assert!(executor.busy());
        assert_eq!(executor.waiting_batches(), 0);
        assert_eq!(
            f.read().info.search.last_tick,
            Some(start + Duration::SECOND)
        );
    }
    release.notify_one();
    executor.settle().await;
    f.tick(1).await;
    executor.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.missed_catchup_window, 4);
    assert_eq!(entry.info.action_count, 12);
    assert_eq!(entry.state.remaining_actions, 8);
    assert_eq!(entry.info.last_processed, start + Duration::seconds(16));
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_expired_signal_time_costs_no_action_on_the_next_tick() {
    let f = Fixture::new(20, OverlapPolicy::AllowAll);
    tokio::time::advance(StdDuration::from_secs(20)).await;
    let signal = f
        .store
        .pause_and_unpause(f.key.0, &f.key.1, None, None, f.clock.now())
        .unwrap();
    assert_eq!(signal.info.due_before_change.len(), 1);
    f.tick(11).await;
    signal.info.search.executor.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.missed_catchup_window, 1);
    assert_eq!(entry.info.action_count, 0);
    assert_eq!(entry.state.remaining_actions, 20);
    assert_eq!(entry.conflict_token, signal.conflict_token);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_miss_at_claim_returns_an_advance_charge() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    let mut entry = f.read();
    entry.charge_actions(1);
    let charged = entry.clone();
    let due = f.clock.now();
    tokio::time::advance(StdDuration::from_secs(11)).await;
    assert!(
        entry
            .claim_action(&charged, due, None, ActionOrigin::Spec, f.clock.now(), true,)
            .is_none()
    );
    assert_eq!(entry.info.missed_catchup_window, 1);
    assert_eq!(entry.state.remaining_actions, 20);
    assert_eq!(entry.conflict_token, charged.conflict_token);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_intervening_manual_start_returns_the_charge_to_the_admitting_limit() {
    for policy in [
        OverlapPolicy::Skip,
        OverlapPolicy::BufferOne,
        OverlapPolicy::BufferAll,
    ] {
        for replace in [false, true] {
            let f = Fixture::new(1, policy);
            let manual = f.clock.now();
            tokio::time::advance(StdDuration::from_secs(1)).await;
            let dispatch = f.receipt().await;
            let admitted = f.read();
            assert_eq!(admitted.state.remaining_actions, 19);
            trigger_schedule_action(
                &f.store,
                &f.runtime,
                f.key.0,
                &f.key.1,
                manual,
                f.clock.now(),
                true,
            )
            .await
            .unwrap();
            if replace {
                let mut replacement = f.read();
                replacement.state.remaining_actions = 7;
                f.store.replace(replacement, false, f.clock.now()).unwrap();
            }
            dispatch.finish().await;
            let entry = f.read();
            assert_eq!(entry.info.action_count, 1);
            assert_eq!(
                entry.info.overlap_skipped,
                i64::from(policy == OverlapPolicy::Skip)
            );
            assert_eq!(
                entry.info.buffer_size,
                i64::from(policy != OverlapPolicy::Skip)
            );
            if replace {
                assert_eq!(entry.state.remaining_actions, 7);
                assert_eq!(admitted.info.search.retired_remaining(), 20);
            } else {
                assert_eq!(entry.state.remaining_actions, 20);
                assert_eq!(entry.conflict_token, admitted.conflict_token);
            }
            f.stop().await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_paused_signal_time_needs_no_executor() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    tokio::time::advance(StdDuration::from_secs(1)).await;
    let paused = f
        .store
        .pause_and_unpause(f.key.0, &f.key.1, Some("hold".into()), None, f.clock.now())
        .unwrap();
    assert_eq!(paused.info.due_before_change.len(), 1);
    f.tick(1).await;
    assert!(!paused.info.search.executor.busy());
    assert!(f.read().info.due_before_change.is_empty());
    assert_eq!(f.read().state.remaining_actions, 20);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn engine_shutdown_abandons_the_held_start_and_discards_queued_work() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    let executor = f.read().info.search.executor;
    let (started, _release) = f.store.hold_next_start();
    f.tick(1).await;
    started.notified().await;
    let cancel = CancellationToken::new();
    let engine = run_schedule_engine(
        f.store.clone(),
        f.runtime.clone(),
        ScheduleEngineConfig {
            tick_interval: StdDuration::from_secs(60),
        },
        cancel.clone(),
    );
    tokio::time::advance(StdDuration::from_secs(1)).await;
    let queued = f.receipt().await;
    assert_eq!(executor.waiting_batches(), 1);
    cancel.cancel();
    engine.await.unwrap();
    assert!(!executor.busy());
    assert_eq!(executor.waiting_batches(), 0);
    queued.assert_finish_logs(tracing::Level::DEBUG).await;
    assert_eq!(f.read().info.action_count, 0);
    f.stop().await;
}
