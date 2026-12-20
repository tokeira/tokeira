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
        let runtime = Arc::new(clocked_runtime(clock.clone()));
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

    fn signal(&self, patch: SchedulePatch) -> ScheduleDispatch {
        self.store
            .submit_change(
                &self.runtime,
                self.key.0,
                &self.key.1,
                ScheduleChange::Patch(patch),
                self.clock.now(),
            )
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
        assert!(f.read().info.pending.is_none());
        assert_eq!(
            f.read().info.search.last_tick,
            Some(start + Duration::SECOND)
        );
    }
    release.notify_one();
    executor.settle().await;
    let resumed = f.read();
    assert_eq!(resumed.info.missed_catchup_window, 3);
    assert_eq!(resumed.info.action_count, 12);
    assert_eq!(resumed.info.last_processed, start + Duration::seconds(15));
    f.tick(1).await;
    executor.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.missed_catchup_window, 3);
    assert_eq!(entry.info.action_count, 13);
    assert_eq!(entry.state.remaining_actions, 7);
    assert_eq!(entry.info.last_processed, start + Duration::seconds(16));
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_signal_time_survives_the_window_while_another_action_runs() {
    let f = Fixture::new(20, OverlapPolicy::BufferOne);
    let executor = f.read().info.search.executor;
    f.tick(20).await;
    executor.settle().await;
    tokio::time::advance(StdDuration::from_secs(20)).await;
    let due = f.clock.now();
    let signal = f
        .store
        .pause_and_unpause(f.key.0, &f.key.1, None, None, due)
        .unwrap();
    assert_eq!(signal.info.due_before_change, [unjittered(due)]);
    f.tick(11).await;
    executor.settle().await;
    let waiting = f.read();
    assert_eq!(waiting.info.missed_catchup_window, 0);
    assert_eq!(waiting.info.buffer_size, 1);
    assert_eq!(waiting.info.buffered_actions[0].nominal_time, due);
    assert_eq!(waiting.state.remaining_actions, 19);
    assert_eq!(waiting.conflict_token, signal.conflict_token);

    terminate_workflows(
        &f.runtime,
        &waiting.info.running_workflows,
        RequestContext::unattributed(f.clock.now()),
    )
    .await;
    f.tick(1).await;
    executor.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.missed_catchup_window, 0);
    assert_eq!(entry.info.buffer_size, 0);
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.recent_actions[1].schedule_time, due);
    assert_eq!(entry.state.remaining_actions, 18);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_shorter_window_does_not_expire_a_time_admitted_at_the_boundary() {
    let f = Fixture::new(20, OverlapPolicy::AllowAll);
    let mut entry = f.read();
    entry.policies.catchup_window = Duration::seconds(15);
    f.store.replace(entry, false, f.clock.now()).unwrap();
    let due = f.clock.now() + Duration::seconds(20);
    tokio::time::advance(StdDuration::from_secs(35)).await;
    let mut replacement = f.read();
    replacement.policies.catchup_window = Duration::seconds(10);
    let updated = f.store.replace(replacement, false, f.clock.now()).unwrap();
    assert_eq!(updated.info.due_before_change, [unjittered(due)]);
    f.tick(1).await;
    updated.info.search.executor.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.missed_catchup_window, 0);
    assert_eq!(entry.info.action_count, 1);
    assert_eq!(entry.info.recent_actions[0].schedule_time, due);
    assert_eq!(entry.state.remaining_actions, 19);
    f.stop().await;
}

// The existing buffer and newly elapsed times share the same bound.
// service/worker/scheduler/workflow.go:212,1354-1367 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn elapsed_times_and_triggers_share_the_buffer_limit() {
    let f = Fixture::new(1, OverlapPolicy::BufferAll);
    f.tick(1).await;
    f.read().info.search.executor.settle().await;
    let mut replacement = f.read();
    replacement.policies.catchup_window = Duration::hours(1);
    f.store.replace(replacement, false, f.clock.now()).unwrap();
    tokio::time::advance(StdDuration::from_secs(1001)).await;
    f.signal(SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            overlap_policy: None,
            scheduled_time: None,
        }),
        ..Default::default()
    })
    .finish()
    .await;
    let entry = f.read();
    assert_eq!(entry.info.buffer_size, 1000);
    assert_eq!(entry.info.buffer_dropped, 2);
    assert_eq!(entry.state.remaining_actions, 19);
    assert!(
        entry
            .info
            .buffered_actions
            .iter()
            .all(|action| !action.manual)
    );
    f.stop().await;
}

// A pause during the first selected start cannot undo the other
// selections made at the same catchup cutoff.
// service/worker/scheduler/workflow.go:305-335,363-368,1408-1434 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_pause_during_the_first_catchup_start_waits_for_the_whole_pass() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    let (started, release) = f.store.hold_next_start();
    f.tick(1).await;
    started.notified().await;
    tokio::time::advance(StdDuration::from_secs(3)).await;
    let pending = f.signal(SchedulePatch::default());
    let (again, resume) = f.store.hold_next_start();
    release.notify_one();
    again.notified().await;
    tokio::time::advance(StdDuration::from_secs(1)).await;
    drop(f.signal(SchedulePatch {
        pause: Some("hold".into()),
        ..Default::default()
    }));
    assert!(!f.read().state.paused);
    assert_eq!(f.read().state.remaining_actions, 16);
    resume.notify_one();
    pending.finish().await;
    let entry = f.read();
    assert!(entry.state.paused);
    assert_eq!(entry.info.action_count, 4);
    assert_eq!(entry.state.remaining_actions, 16);
    f.stop().await;
}

// Backfills run against the replacement after the patch and update.
// service/worker/scheduler/workflow.go:325-335,363-368,847-870,1088-1099 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_backfill_uses_the_replacement_in_bounded_passes() {
    let f = Fixture::new(30, OverlapPolicy::AllowAll);
    let start = f.clock.now() - Duration::seconds(12);
    let (started, release) = f.store.hold_next_start();
    f.tick(10).await;
    started.notified().await;
    let pending = f.signal(SchedulePatch {
        backfill_request: vec![BackfillRequest {
            start_time: start + Duration::SECOND,
            end_time: start + Duration::seconds(11),
            overlap_policy: None,
        }],
        ..Default::default()
    });
    let mut replacement = f.read();
    replacement.spec.intervals[0].interval = Duration::SECOND;
    replacement.state.paused = true;
    drop(
        f.store
            .submit_change(
                &f.runtime,
                f.key.0,
                &f.key.1,
                ScheduleChange::Update {
                    replacement: Box::new(replacement),
                    replace_attributes: false,
                },
                f.clock.now(),
            )
            .unwrap(),
    );
    release.notify_one();
    pending.finish().await;
    let entry = f.read();
    assert_eq!(entry.info.action_count, 11);
    assert_eq!(
        entry.info.recent_actions[0].schedule_time,
        start + Duration::SECOND
    );
    assert_eq!(entry.info.backfills.len(), 1);
    f.tick(1).await;
    entry.info.search.executor.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.action_count, 12);
    assert_eq!(
        entry.info.recent_actions.last().unwrap().schedule_time,
        start + Duration::seconds(11)
    );
    assert!(entry.info.backfills.is_empty());
    assert_eq!(entry.state.remaining_actions, 19);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn engine_shutdown_abandons_the_held_start_and_wakes_observers() {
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
    let queued = f.signal(SchedulePatch::default());
    assert!(f.read().info.pending.is_some());
    cancel.cancel();
    engine.await.unwrap();
    assert!(!executor.busy());
    assert!(f.read().info.pending.is_some());
    queued.assert_finish_logs(tracing::Level::DEBUG).await;
    assert_eq!(f.read().info.action_count, 0);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn each_selected_start_reads_the_clock_after_its_own_permit() {
    let f = Fixture::new(10, OverlapPolicy::AllowAll);
    let (started, release) = f.store.hold_next_start();
    f.tick(20).await;
    started.notified().await;
    let (again, resume) = f.store.hold_next_start();
    tokio::time::advance(StdDuration::from_secs(2)).await;
    let first = f.clock.now();
    release.notify_one();
    again.notified().await;
    tokio::time::advance(StdDuration::from_secs(3)).await;
    let second = f.clock.now();
    resume.notify_one();
    f.read().info.search.executor.settle().await;
    let info = f.read().info;
    assert_eq!(info.action_count, 2);
    for (action, expected) in info.recent_actions.iter().zip([first, second]) {
        let workflow = action.start_workflow_result.as_ref().unwrap();
        let LoadedRun::Existing(run) = f.runtime.repo().load_run(workflow.run_key).await.unwrap()
        else {
            panic!("scheduled run")
        };
        assert_eq!(run.started_at, expected);
        assert_eq!(action.actual_time, expected);
    }
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_backfill_reuses_a_closed_nominal_id_but_never_an_open_one() {
    let f = Fixture::new(10, OverlapPolicy::Skip);
    let mut entry = f.read();
    entry.policies.keep_original_workflow_id = true;
    entry.spec.jitter = Some(Duration::seconds(8));
    f.store.replace(entry, false, f.clock.now()).unwrap();
    f.tick(18).await;
    f.read().info.search.executor.settle().await;
    let first = f.read();
    let due = first.info.recent_actions[0].schedule_time;
    let backfill = || {
        f.signal(SchedulePatch {
            backfill_request: vec![BackfillRequest {
                start_time: first.info.create_time + Duration::seconds(10),
                end_time: due + Duration::SECOND,
                overlap_policy: Some(OverlapPolicy::AllowAll),
            }],
            ..Default::default()
        })
    };
    backfill().finish().await;
    assert_eq!(f.read().info.recent_actions, first.info.recent_actions);
    assert_eq!(f.read().info.action_count, 1);
    terminate_workflows(
        &f.runtime,
        &first.info.running_workflows,
        RequestContext::unattributed(f.clock.now()),
    )
    .await;
    backfill().finish().await;
    let second = f.read();
    assert_eq!(second.info.action_count, 2);
    assert_eq!(second.info.recent_actions[1].schedule_time, due);
    assert_eq!(second.state.remaining_actions, 19);
    let original = &first.info.running_workflows[0];
    let replay = second.info.recent_actions[1]
        .start_workflow_result
        .as_ref()
        .unwrap();
    assert_ne!(original.run_id, replay.run_id);
    assert_eq!(original.workflow_id, replay.workflow_id);
    assert_eq!(replay.workflow_id.0, "wf-2023-11-14T22:13:30Z");
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_trigger_uses_its_requested_second_and_an_automatic_duplicate_is_refused() {
    let f = Fixture::new(10, OverlapPolicy::Skip);
    let due = f.clock.now() + Duration::seconds(10);
    f.signal(SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            scheduled_time: Some(due + Duration::milliseconds(999)),
            overlap_policy: None,
        }),
        ..Default::default()
    })
    .finish()
    .await;
    let first = f.read();
    assert_eq!(
        first.info.running_workflows[0].workflow_id.0,
        "wf-2023-11-14T22:13:30Z"
    );
    terminate_workflows(
        &f.runtime,
        &first.info.running_workflows,
        RequestContext::unattributed(f.clock.now()),
    )
    .await;
    f.tick(10).await;
    first.info.search.executor.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.action_count, 1);
    assert_eq!(entry.info.recent_actions.len(), 1);
    assert_eq!(
        entry.info.recent_actions[0].schedule_time,
        due + Duration::milliseconds(999)
    );
    assert_eq!(entry.state.remaining_actions, 19);
    assert!(entry.info.running_workflows.is_empty());
    f.signal(SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            scheduled_time: Some(time::macros::datetime!(0001-01-01 0:00 UTC)),
            overlap_policy: None,
        }),
        ..Default::default()
    })
    .finish()
    .await;
    let replay = f.read();
    assert_eq!(replay.info.action_count, 2);
    assert_eq!(replay.info.recent_actions[1].schedule_time, due);
    assert_eq!(
        replay.info.running_workflows[0].workflow_id,
        first.info.running_workflows[0].workflow_id
    );
    assert_ne!(
        replay.info.running_workflows[0].run_id,
        first.info.running_workflows[0].run_id
    );
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_idle_wake_skips_refresh_and_the_next_start_sees_a_finished_run() {
    let f = Fixture::new(10, OverlapPolicy::Skip);
    f.tick(10).await;
    let executor = f.read().info.search.executor;
    executor.settle().await;
    let running = f.read().info.running_workflows;
    let before = search::probe::RUN_READS.get();
    f.tick(1).await;
    executor.settle().await;
    f.signal(SchedulePatch::default()).finish().await;
    assert_eq!(search::probe::RUN_READS.get(), before);
    terminate_workflows(
        &f.runtime,
        &running,
        RequestContext::unattributed(f.clock.now()),
    )
    .await;
    f.tick(9).await;
    executor.settle().await;
    let info = f.read().info;
    assert_eq!(search::probe::RUN_READS.get(), before + 1);
    assert_eq!(info.action_count, 2);
    assert_eq!(info.overlap_skipped, 0);
    assert_ne!(info.running_workflows, running);
    f.stop().await;
}
