//! A pass from the wake that begins it to the next rest, with the clock and the
//! first workflow start under test control.

use super::*;
use crate::{
    schedule::in_flight::{new_request_id, schedule_request_context},
    test_clock::TestClock,
};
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
        let runtime = clocked_runtime(clock.clone());
        let store = Arc::new(ScheduleStore::with_clock(clock.clone()));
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

    async fn waiting() -> Self {
        let f = Self::new(10, OverlapPolicy::BufferOne);
        for _ in 0..2 {
            f.tick(10).await;
            f.store.settle().await;
        }
        assert_eq!(f.read().info.buffer_size, 1);
        f
    }

    /// Close the run that a start waits for, and expect the start `after` that.
    async fn close_and_expect_release(self, after: Duration) {
        let waiting = self.read();
        let (started, release) = self.store.hold_next_start();
        complete_next_task(
            &self.runtime,
            self.key.0,
            &start_of(&waiting).task_queue,
            |_| tokeira_kernel::WorkflowCommand::FailWorkflow {
                failure: failure_payload("finished"),
            },
        )
        .await;
        let closed = self.clock.now();
        started.notified().await;
        assert_eq!(self.clock.now() - closed, after);
        release.notify_one();
        self.store.settle().await;
        let info = self.read().info;
        assert_eq!(info.action_count, 2);
        assert_eq!(info.buffer_size, 0);
        assert_eq!(
            info.recent_actions[0].start_workflow_status,
            WorkflowExecutionStatus::Failed
        );
        self.stop().await;
    }

    async fn tick(&self, seconds: u64) {
        tokio::time::advance(StdDuration::from_secs(seconds)).await;
        evaluate_all_schedules(&self.store, &self.runtime, self.clock.now()).await;
    }

    fn signal(&self, patch: SchedulePatch) -> Accepted {
        self.store
            .submit_change(
                &self.runtime,
                self.key.0,
                &self.key.1,
                ScheduleChange::Patch(patch),
                "",
                self.clock.now(),
            )
            .unwrap()
    }

    async fn stop(self) {
        self.store.delete(self.key.0, &self.key.1).unwrap();
        finish(&self.store, self.runtime).await;
    }
}

#[tokio::test(start_paused = true)]
async fn busy_ticks_keep_one_batch_and_trim_the_overdue_range_on_resumption() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    let start = f.clock.now();
    let (started, release) = f.store.hold_next_start();
    f.tick(1).await;
    started.notified().await;
    for _ in 0..14 {
        f.tick(1).await;
        assert!(f.store.busy());
        assert!(!f.store.has_requests(&f.key));
        assert_eq!(
            f.read().info.search.last_tick,
            Some(start + Duration::SECOND)
        );
    }
    release.notify_one();
    f.store.settle().await;
    let resumed = f.read();
    assert_eq!(resumed.info.missed_catchup_window, 3);
    assert_eq!(resumed.info.action_count, 12);
    assert_eq!(resumed.info.last_processed, start + Duration::seconds(15));
    f.tick(1).await;
    f.store.settle().await;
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
    f.tick(20).await;
    f.store.settle().await;
    tokio::time::advance(StdDuration::from_secs(20)).await;
    let due = f.clock.now();
    let signal = f
        .store
        .pause_and_unpause(f.key.0, &f.key.1, None, None, due)
        .unwrap();
    assert_eq!(signal.info.due_before_change, [unjittered(due)]);
    f.tick(11).await;
    f.store.settle().await;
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
    f.store.settle().await;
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
    f.store.settle().await;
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
    f.store.settle().await;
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
    // A reader sees the pause at once. The pass hasn't taken it.
    assert!(f.read().state.paused);
    let stored = f.store.load(&f.key).unwrap();
    assert!(!stored.record.definition.state.paused);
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
                "",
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
    f.store.settle().await;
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
async fn backfills_check_half_capacity_between_ranges_and_skip_blocked_searches() {
    let f = Fixture::new(1, OverlapPolicy::BufferAll);
    f.tick(1).await;
    f.store.settle().await;
    let end = f.clock.now() - Duration::MINUTE;
    let range = BackfillRequest {
        start_time: end - Duration::seconds(19),
        end_time: end,
        overlap_policy: None,
    };
    let waiting = BufferedAction {
        nominal_time: end,
        schedule_time: end,
        overlap_policy_override: None,
        manual: true,
    };
    let first = BackfillRequest {
        start_time: end - Duration::seconds(11),
        end_time: end - Duration::seconds(6),
        overlap_policy: None,
    };
    let second = BackfillRequest {
        start_time: end - Duration::seconds(5),
        end_time: end,
        overlap_policy: None,
    };
    f.store
        .record(f.key.0, &f.key.1, |entry| {
            entry.info.buffered_actions.resize(495, waiting.clone());
        })
        .unwrap();
    f.signal(SchedulePatch {
        backfill_request: vec![first, second.clone()],
        ..Default::default()
    })
    .finish()
    .await;
    let stopped = f.read().info;
    assert_eq!(stopped.buffer_size, 501);
    assert_eq!(stopped.backfills.len(), 1);
    assert_eq!(
        stopped.backfills.front(),
        Some(&BackfillRequest {
            start_time: second.start_time - Duration::MILLISECOND + Duration::NANOSECOND,
            ..second
        })
    );
    f.store
        .record(f.key.0, &f.key.1, |entry| {
            entry.info.buffered_actions.truncate(495);
        })
        .unwrap();
    f.signal(SchedulePatch::default()).finish().await;
    let resumed = f.read().info;
    assert_eq!(resumed.buffer_size, 501);
    assert!(resumed.backfills.is_empty());
    for i in 0..6 {
        assert_eq!(
            resumed.buffered_actions[495 + i].schedule_time,
            second.start_time + Duration::seconds(i as i64)
        );
    }

    f.store
        .record(f.key.0, &f.key.1, |entry| {
            entry.info.buffered_actions.clear();
            entry.info.buffered_actions.resize(499, waiting.clone());
        })
        .unwrap();
    f.signal(SchedulePatch {
        backfill_request: vec![range.clone()],
        ..Default::default()
    })
    .finish()
    .await;
    let info = f.read().info;
    assert_eq!(info.buffer_size, 509);
    assert_eq!(
        info.buffered_actions[508].schedule_time,
        end - Duration::seconds(10)
    );
    let mut permits = Vec::new();
    while let Ok(permit) = f.store.search_permits.clone().try_acquire_owned() {
        permits.push(permit);
    }
    f.store
        .record(f.key.0, &f.key.1, |entry| {
            entry.info.buffered_actions.truncate(500);
        })
        .unwrap();
    let pending = f.signal(SchedulePatch {
        backfill_request: vec![range; 1_000],
        ..Default::default()
    });
    // A half-full buffer needs no search permit, so all is applied and stored before the
    // pass asks for one, to find the next time.
    f.store.wait_for_search().await;
    let full = f.read().info;
    assert_eq!(full.backfills.len(), 1_000);
    assert_eq!(full.backfills.front(), info.backfills.front());
    assert_eq!(full.buffer_dropped, 1);
    assert_eq!(full.buffer_size, 500);
    drop(permits);
    pending.finish().await;

    f.store
        .record(f.key.0, &f.key.1, |entry| {
            entry.info.buffered_actions.resize(1_000, waiting);
        })
        .unwrap();
    for (index, policy) in [
        OverlapPolicy::AllowAll,
        OverlapPolicy::BufferOne,
        OverlapPolicy::BufferAll,
        OverlapPolicy::Skip,
        OverlapPolicy::CancelOther,
        OverlapPolicy::TerminateOther,
    ]
    .into_iter()
    .enumerate()
    {
        f.signal(SchedulePatch {
            trigger_immediately: Some(TriggerImmediately {
                overlap_policy: Some(policy),
                scheduled_time: None,
            }),
            ..Default::default()
        })
        .finish()
        .await;
        let entry = f.read();
        assert_eq!(entry.info.buffer_size, 1_000);
        assert_eq!(entry.info.buffer_dropped, 2 + index as i64, "{policy:?}");
        assert_eq!(entry.info.overlap_skipped, 0);
    }
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn only_the_first_backfill_holds_retention_until_its_one_second_wake() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    f.store
        .record(f.key.0, &f.key.1, |entry| {
            entry.state.remaining_actions = 0;
        })
        .unwrap();
    let end = f.clock.now() - Duration::MINUTE;
    let range = BackfillRequest {
        start_time: end - Duration::seconds(9),
        end_time: end,
        overlap_policy: None,
    };
    f.signal(SchedulePatch {
        backfill_request: vec![range.clone()],
        ..Default::default()
    })
    .finish()
    .await;
    let finished = f.clock.now();
    let expired = finished + SCHEDULE_RETENTION;
    assert_eq!(f.read().info.action_count, 10);
    assert_eq!(
        f.read().next_wake(),
        NextWake::At(finished + Duration::SECOND)
    );
    tokio::time::advance(StdDuration::from_millis(999)).await;
    tick_and_settle(&f.store, &f.runtime, finished, f.clock.now()).await;
    assert_eq!(f.read().info.backfills.len(), 1);
    tokio::time::advance(StdDuration::from_millis(1)).await;
    tick_and_settle(&f.store, &f.runtime, finished, f.clock.now()).await;
    let entry = f.read();
    assert!(entry.info.backfills.is_empty());
    assert_eq!(entry.info.last_processed, f.clock.now());
    assert_eq!(entry.info.action_count, 10);
    assert_eq!(entry.next_wake(), NextWake::Expires(expired));
    f.store
        .record(f.key.0, &f.key.1, |entry| {
            entry.info.backfills.push_back(BackfillRequest {
                overlap_policy: Some(OverlapPolicy::Skip),
                ..range.clone()
            });
            entry.info.backfills.push_back(range);
        })
        .unwrap();
    assert_eq!(f.read().next_wake(), NextWake::Expires(expired));
    tokio::time::advance((expired - f.clock.now()).unsigned_abs()).await;
    tick_and_settle(&f.store, &f.runtime, finished, expired).await;
    assert!(f.store.describe(f.key.0, &f.key.1).is_err());
    finish(&f.store, f.runtime).await;
}

#[tokio::test(start_paused = true)]
async fn allow_all_backfills_wake_between_driver_ticks() {
    let f = Fixture::new(60, OverlapPolicy::Skip);
    let cancel = CancellationToken::new();
    let engine = run_schedule_engine(
        &f.store,
        &f.runtime,
        ScheduleEngineConfig {
            tick_interval: StdDuration::from_secs(60),
        },
        cancel.clone(),
    );
    tokio::time::advance(StdDuration::from_secs(1)).await;
    let end = f.clock.now() - Duration::MINUTE;
    f.signal(SchedulePatch {
        backfill_request: vec![BackfillRequest {
            start_time: end - Duration::minutes(11),
            end_time: end,
            overlap_policy: Some(OverlapPolicy::AllowAll),
        }],
        ..Default::default()
    })
    .finish()
    .await;
    let finished = f.clock.now();
    let (started, release) = f.store.hold_next_start();
    tokio::time::timeout(StdDuration::from_secs(2), started.notified())
        .await
        .expect("the backfill gets its own timer");
    assert_eq!(f.clock.now() - finished, Duration::SECOND);
    release.notify_one();
    f.store.settle().await;
    assert_eq!(f.read().info.action_count, 11);
    assert!(f.read().info.backfills.is_empty());
    cancel.cancel();
    engine.await.unwrap();
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_stopping_driver_abandons_the_held_start_and_gives_up_the_lease() {
    let f = Fixture::new(1, OverlapPolicy::AllowAll);
    let (started, _release) = f.store.hold_next_start();
    f.tick(1).await;
    started.notified().await;
    let cancel = CancellationToken::new();
    let engine = run_schedule_engine(
        &f.store,
        &f.runtime,
        ScheduleEngineConfig {
            tick_interval: StdDuration::from_secs(60),
        },
        cancel.clone(),
    );
    tokio::time::advance(StdDuration::from_secs(1)).await;
    drop(f.signal(SchedulePatch::default()));
    assert!(f.store.has_requests(&f.key));
    cancel.cancel();
    engine.await.unwrap();
    assert!(!f.store.busy());
    assert!(f.store.has_requests(&f.key));
    // The next owner finds the decided start and the request, and it finds them at once.
    let head = f.store.load(&f.key).unwrap().head;
    assert!(!head.lease.is_held(head.store_time));
    assert_eq!(head.wake_at, Some(f.clock.now()));
    assert_eq!(f.read().info.starting.len(), 1);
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
    f.store.settle().await;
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
    f.store.settle().await;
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
    f.store.settle().await;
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
    f.store.settle().await;
    let running = f.read().info.running_workflows;
    let before = search::probe::RUN_READS.get();
    f.tick(1).await;
    f.store.settle().await;
    f.signal(SchedulePatch::default()).finish().await;
    assert_eq!(search::probe::RUN_READS.get(), before);
    terminate_workflows(
        &f.runtime,
        &running,
        RequestContext::unattributed(f.clock.now()),
    )
    .await;
    f.tick(9).await;
    f.store.settle().await;
    let info = f.read().info;
    assert_eq!(search::probe::RUN_READS.get(), before + 1);
    assert_eq!(info.action_count, 2);
    assert_eq!(info.overlap_skipped, 0);
    assert_ne!(info.running_workflows, running);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn overlap_follows_a_continuation_and_leaves_a_reused_id_alone() {
    let f = Fixture::new(10, OverlapPolicy::CancelOther);
    f.tick(10).await;
    f.store.settle().await;
    let first = f.read();
    let targets = &first.info.running_workflows;
    let original = &targets[0];
    let queue = &start_of(&first).task_queue;
    continue_scheduled_run(&f.runtime, f.key.0, queue).await;
    let request = || {
        let id = new_request_id(f.runtime.identities().as_ref());
        schedule_request_context(f.clock.now(), id, &first)
    };
    let latest = || async {
        let key = f
            .runtime
            .repo()
            .find_latest_run(f.key.0, &original.workflow_id)
            .await
            .unwrap()
            .unwrap();
        let LoadedRun::Existing(state) = f.runtime.repo().load_run(key).await.unwrap() else {
            panic!("missing current run");
        };
        state
    };
    assert_ne!(latest().await.run_id, original.run_id);
    cancel_workflows(&f.runtime, targets, request()).await;
    assert!(latest().await.cancel_requested);
    terminate_workflows(&f.runtime, targets, request()).await;
    assert_eq!(latest().await.status, ExecutionStatus::Terminated);
    f.signal(SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            scheduled_time: Some(first.info.recent_actions[0].schedule_time),
            overlap_policy: None,
        }),
        ..Default::default()
    })
    .finish()
    .await;
    let reused = latest().await;
    assert_ne!(reused.first_run(), original.run_id);
    assert!(reused.status.is_open());
    let closed = load_chain_latest_run(&f.runtime, original)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(closed.status, ExecutionStatus::Terminated);
    cancel_workflows(&f.runtime, targets, request()).await;
    terminate_workflows(&f.runtime, targets, request()).await;
    assert_eq!(latest().await, reused);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_waiting_start_wakes_on_the_last_run_without_a_tick() {
    let f = Fixture::waiting().await;
    let waiting = f.read();
    let queue = &start_of(&waiting).task_queue;
    continue_scheduled_run(&f.runtime, f.key.0, queue).await;
    assert_eq!(f.read().info.action_count, 1);
    f.close_and_expect_release(Duration::ZERO).await;
}

/// 0.9.1 recorded the chain's first run as the original run of each run that continues it.
#[tokio::test(start_paused = true)]
async fn a_schedule_knows_its_chain_by_the_rows_of_either_release() {
    let f = Fixture::waiting().await;
    let waiting = f.read();
    let started = &waiting.info.running_workflows[0];
    let mut run = load_chain_latest_run(&f.runtime, started)
        .await
        .unwrap()
        .unwrap();
    let (first, later) = (started.run_id, RunId::new());
    for (run_id, named_first, original) in [
        (first, Some(first), first),
        (later, Some(first), later),
        (later, Some(first), first),
        (later, None, first),
    ] {
        run.run_id = run_id;
        run.first_execution_run_id = named_first;
        run.original_execution_run_id = Some(original);
        assert_eq!(run.first_run(), first, "{named_first:?} {original:?}");
    }
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_earlier_watch_cannot_end_a_new_one_on_the_same_chain() {
    let f = Fixture::waiting().await;
    let waiting = f.read();
    let running = load_chain_latest_run(&f.runtime, &waiting.info.running_workflows[0])
        .await
        .unwrap()
        .unwrap();
    let watchers = &f.runtime.schedule_watchers;
    let chain = &waiting.info.running_workflows[0];
    let earlier = watchers.watch(chain);
    let told = watchers.watch(chain);
    drop(earlier);
    watchers.closed(&running);
    told.closed().await;
    let later = watchers.watch(chain);
    drop(told);
    watchers.closed(&running);
    later.closed().await;
    drop(later);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_notification_that_finds_the_chain_open_renews_the_watch() {
    let f = Fixture::waiting().await;
    let waiting = f.read();
    let original = &waiting.info.running_workflows[0];
    let task = f
        .runtime
        .poll_workflow_task(
            tokeira_types::QueueKey {
                namespace_id: f.key.0,
                task_queue: start_of(&waiting).task_queue.clone(),
                task_kind: tokeira_types::TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            tokeira_types::WorkerIdentity("worker".into()),
            StdDuration::from_secs(5),
        )
        .await
        .unwrap()
        .unwrap();
    let base = task.token.run_key;
    let fork_event_id = task.token.started_event_id + 1;
    f.runtime
        .complete_workflow_task(task_completion(task.token, vec![]))
        .await
        .unwrap();
    let now = f.clock.now();
    let new_run_id = RunId::new();
    f.runtime
        .reset_workflow(
            ExecutionRef {
                namespace_id: f.key.0,
                workflow_id: original.workflow_id.clone(),
                run_id: Some(original.run_id),
            },
            tokeira_kernel::ResetRequest {
                fork_event_id,
                new_run_id,
                reapply_exclude_signal: false,
                reapply_exclude_update: false,
                reapply_exclude_nexus: false,
                reapply_exclude_all: false,
                post_reset_options: Vec::new(),
                expected_current_run_key: None,
                reason: "reset".into(),
                request: RequestContext::unattributed(now),
                now,
            },
        )
        .await
        .unwrap();
    let LoadedRun::Existing(base) = f.runtime.repo().load_run(base).await.unwrap() else {
        panic!("missing reset base");
    };
    assert_eq!(base.status, ExecutionStatus::Terminated);
    let reset = load_chain_latest_run(&f.runtime, original)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reset.run_id, new_run_id);
    assert!(reset.is_open());

    // Reset publishes outside the lane and sends no close. Inject a
    // notification here to exercise a wake that finds the chain open.
    let before = search::probe::RUN_READS.get();
    f.runtime.schedule_watchers.closed(&base);
    while search::probe::RUN_READS.get() == before {
        tokio::task::yield_now().await;
    }
    f.store.settle().await;
    assert_eq!(f.read().info.buffer_size, 1);
    f.close_and_expect_release(Duration::ZERO).await;
}

#[tokio::test(start_paused = true)]
async fn a_failed_chain_read_on_wake_is_repeated_within_a_second() {
    let f = Fixture::waiting().await;
    search::probe::FAIL_RUN_READ.set(true);
    f.close_and_expect_release(Duration::SECOND).await;
    assert!(!search::probe::FAIL_RUN_READ.get());
}

#[tokio::test(start_paused = true)]
async fn a_pass_picks_up_a_close_that_came_during_it() {
    let f = Fixture::waiting().await;
    let waiting = f.read();
    let mut permits = Vec::new();
    while let Ok(permit) = f.store.search_permits.clone().try_acquire_owned() {
        permits.push(permit);
    }
    // This interval contains no match. A newly admitted start would
    // refresh the running set independently of the watch.
    let pending = f.signal(SchedulePatch {
        backfill_request: vec![BackfillRequest {
            start_time: f.clock.now() - Duration::seconds(4),
            end_time: f.clock.now() - Duration::seconds(2),
            overlap_policy: None,
        }],
        ..Default::default()
    });
    f.store.wait_for_search().await;
    terminate_workflows(
        &f.runtime,
        &waiting.info.running_workflows,
        RequestContext::unattributed(f.clock.now()),
    )
    .await;
    assert!(f.store.busy());
    drop(permits);
    pending.finish().await;
    let info = f.read().info;
    assert_eq!(info.action_count, 2);
    assert_eq!(info.buffer_size, 0);
    assert_eq!(
        info.recent_actions[1].schedule_time,
        waiting.info.buffered_actions[0].schedule_time
    );
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn skip_observes_a_close_during_the_search_permit_wait() {
    let f = Fixture::new(10, OverlapPolicy::Skip);
    f.tick(10).await;
    f.store.settle().await;
    let running = f.read().info.running_workflows;
    let mut permits = Vec::new();
    while let Ok(permit) = f.store.search_permits.clone().try_acquire_owned() {
        permits.push(permit);
    }
    let pending = f.signal(SchedulePatch {
        backfill_request: vec![BackfillRequest {
            start_time: f.clock.now() - Duration::seconds(11),
            end_time: f.clock.now() - Duration::seconds(9),
            overlap_policy: None,
        }],
        ..Default::default()
    });
    f.store.wait_for_search().await;
    terminate_workflows(
        &f.runtime,
        &running,
        RequestContext::unattributed(f.clock.now()),
    )
    .await;
    drop(permits);
    pending.finish().await;
    let info = f.read().info;
    assert_eq!(info.overlap_skipped, 0);
    assert_eq!(info.action_count, 2);
    assert_ne!(info.running_workflows, running);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn terminate_other_observes_a_close_before_the_watch_is_armed() {
    let f = Fixture::new(10, OverlapPolicy::TerminateOther);
    f.tick(10).await;
    f.store.settle().await;
    continue_scheduled_run(&f.runtime, f.key.0, &start_of(&f.read()).task_queue).await;
    f.tick(10).await;
    f.store.settle().await;
    let info = f.read().info;
    assert_eq!(
        info.recent_actions[0].start_workflow_status,
        WorkflowExecutionStatus::Terminated
    );
    assert_eq!(info.action_count, 2);
    assert_eq!(info.buffer_size, 0);
    f.stop().await;
}
