//! Starts, cancels and terminates that fail, lose their answer or outlive
//! their driver, and requests that arrive twice.

use tokeira_clock::Clock;
use tokeira_kernel::{WorkflowCommand, WorkflowState};

use super::{search_limit::Logs, *};
use crate::{
    outbound::test_repository::{
        Repository,
        RequestFault::{self, LoseReply, NotOwner, Refuse},
    },
    schedule::store::default_search_bound,
    test_clock::TestClock,
};

struct Fixture {
    store: Arc<ScheduleStore>,
    runtime: Arc<TokeiraRuntime<Repository>>,
    clock: Arc<TestClock>,
    key: ScheduleKey,
}

struct Driver(CancellationToken, tokio::task::JoinHandle<()>);

impl Driver {
    async fn stop(self) {
        self.0.cancel();
        self.1.await.unwrap();
    }
}

fn trigger() -> SchedulePatch {
    SchedulePatch {
        trigger_immediately: Some(TriggerImmediately {
            overlap_policy: None,
            scheduled_time: None,
        }),
        ..Default::default()
    }
}

impl Fixture {
    async fn evaluate(&self) {
        evaluate_all_schedules(&self.store, &self.runtime, self.clock.now()).await;
    }

    fn submit(&self, change: ScheduleChange, request_id: &str) -> Result<Accepted, ScheduleError> {
        let (namespace, id) = &self.key;
        let now = self.clock.now();
        self.store
            .submit_change(&self.runtime, *namespace, id, change, request_id, now)
    }

    async fn create(
        &self,
        entry: ScheduleEntry,
        request_id: &str,
        patch: Option<SchedulePatch>,
    ) -> Result<Vec<u8>, ScheduleError> {
        self.store
            .submit_create(&self.runtime, entry, patch, request_id)
            .await
    }
}

impl Fixture {
    fn new(interval: i64, policy: OverlapPolicy, edit: impl FnOnce(&mut ScheduleEntry)) -> Self {
        let clock = Arc::new(TestClock::new());
        let repo = Repository::over(InMemoryStore::default().with_clock(clock.clone()));
        let runtime = runtime_over(Arc::new(repo), clock.clone());
        let store = Arc::new(ScheduleStore::with_clock(clock.clone()));
        let mut entry = sample_entry("in-flight");
        entry.info = ScheduleInfo::new(clock.now());
        entry.spec.intervals[0].interval = Duration::seconds(interval);
        entry.policies.catchup_window = Duration::seconds(10);
        entry.policies.overlap_policy = policy;
        entry.state.limited_actions = true;
        entry.state.remaining_actions = 20;
        edit(&mut entry);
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

    fn fault(&self, faults: impl IntoIterator<Item = Option<RequestFault>>) {
        let repo = self.runtime.repo();
        repo.requests.lock().unwrap().clear();
        *repo.request_faults.lock().unwrap() = faults.into_iter().collect();
    }

    /// The request IDs that reached a commit, and the seconds between them.
    fn attempts(&self) -> (Vec<RequestId>, Vec<u64>) {
        let repo = self.runtime.repo();
        let requests = repo.requests.lock().unwrap();
        let ids = requests.iter().map(|(id, _)| id.clone()).collect();
        let gaps = requests
            .windows(2)
            .map(|pair| (pair[1].1 - pair[0].1).as_secs());
        (ids, gaps.collect())
    }

    /// Let everything ready run, without moving the clock, until `count`
    /// requests have reached a commit.
    async fn attempted(&self, count: usize) {
        while self.attempts().0.len() < count {
            tokio::task::yield_now().await;
        }
        for _ in 0..20 {
            tokio::task::yield_now().await;
        }
    }

    async fn tick(&self, seconds: u64) {
        tokio::time::advance(StdDuration::from_secs(seconds)).await;
        self.evaluate().await;
    }

    async fn settle(&self) {
        self.store.settle().await;
    }

    async fn patch(&self, patch: SchedulePatch, request_id: &str) {
        self.submit(ScheduleChange::Patch(patch), request_id)
            .unwrap()
            .finish()
            .await;
    }

    fn drive(&self) -> Driver {
        let cancel = CancellationToken::new();
        let engine = run_schedule_engine(
            &self.store,
            &self.runtime,
            ScheduleEngineConfig::default(),
            cancel.clone(),
        );
        Driver(cancel, engine)
    }

    /// Give a running driver one tick a second.
    async fn pass(&self, seconds: u64) {
        for _ in 0..seconds {
            tokio::time::advance(StdDuration::from_secs(1)).await;
            for _ in 0..5 {
                tokio::task::yield_now().await;
            }
            self.settle().await;
        }
    }

    async fn runs(&self) -> Vec<WorkflowState> {
        let repo = self.runtime.repo();
        let mut runs = Vec::new();
        for key in repo.list_runs_for_namespace(self.key.0).await.unwrap() {
            let LoadedRun::Existing(state) = repo.load_run(key).await.unwrap() else {
                panic!("listed run")
            };
            runs.push(state);
        }
        runs.sort_by(|a, b| a.workflow_id.0.cmp(&b.workflow_id.0));
        runs
    }

    async fn stop(self) {
        let _ = self.store.delete(self.key.0, &self.key.1);
        finish(&self.store, self.runtime).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_whose_reply_is_lost_is_found_again_and_makes_one_run() {
    let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
    f.fault([Some(LoseReply)]);
    f.tick(10).await;
    f.settle().await;
    let entry = f.read();
    let runs = f.runs().await;
    assert_eq!(runs.len(), 1);
    assert_eq!(entry.info.action_count, 1);
    assert_eq!(entry.info.running_workflows[0].run_id, runs[0].run_id);
    assert_eq!(entry.state.remaining_actions, 19);
    f.stop().await;
}

// The current run no longer records the first run's request ID, and a
// manual start may reuse a closed ID. Only the lookup by request ID can
// tell that the first attempt succeeded.
#[tokio::test(start_paused = true)]
async fn a_manual_start_whose_run_already_continued_and_closed_is_not_repeated() {
    let f = Fixture::new(3600, OverlapPolicy::Skip, |_| {});
    let queue = start_of(&f.read()).task_queue.clone();
    f.fault([Some(LoseReply)]);
    let pending = f
        .submit(ScheduleChange::Patch(trigger()), "trigger")
        .unwrap();
    f.attempted(1).await;
    continue_scheduled_run(&f.runtime, f.key.0, &queue).await;
    complete_next_task(&f.runtime, f.key.0, &queue, |_| {
        WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        }
    })
    .await;
    pending.finish().await;
    let runs = f.runs().await;
    assert_eq!(runs.len(), 2, "one run and its continuation");
    let entry = f.read();
    assert_eq!(entry.info.action_count, 1);
    let started = entry.info.recent_actions[0]
        .start_workflow_result
        .as_ref()
        .unwrap();
    assert!(
        runs.iter().any(
            |run| run.run_id == started.run_id && run.status == ExecutionStatus::ContinuedAsNew
        )
    );
    f.stop().await;
}

// service/worker/scheduler/workflow.go:182-194 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_start_outlives_two_storage_failures_with_one_request_id() {
    let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
    f.fault([Some(Refuse), Some(Refuse)]);
    f.tick(10).await;
    f.settle().await;
    let (ids, gaps) = f.attempts();
    assert_eq!(gaps, [1, 2]);
    assert!(ids.iter().all(|id| *id == ids[0]));
    assert_eq!(f.runs().await.len(), 1);
    let entry = f.read();
    assert_eq!(entry.info.action_count, 1);
    assert_eq!(entry.state.remaining_actions, 19);
    f.stop().await;
}

// The last attempt is the last one that can begin before the deadline: 60 s
// for a manual start, and the rest of the catchup window for an automatic
// one, from 5 s to an hour (service/worker/scheduler/workflow.go:1483-1496
// @ v1.32.0). The start is held for 20 s first, which the deadline ignores
// except to find how much of the window is left.
#[tokio::test(start_paused = true)]
async fn a_start_gives_up_at_its_deadline() {
    for (manual, window, attempts, last) in [
        (true, 10, 6, 31),
        (false, 28, 4, 7),
        (false, 10, 3, 3),
        (false, 365 * 86_400, 65, 3543),
    ] {
        let f = Fixture::new(7200, OverlapPolicy::Skip, |entry| {
            entry.policies.catchup_window = Duration::seconds(window);
        });
        let due = 7200 - f.clock.now().unix_timestamp().rem_euclid(7200);
        f.fault(std::iter::repeat_n(Some(Refuse), 100));
        let (held, release) = f.store.hold_next_start();
        if manual {
            drop(
                f.submit(ScheduleChange::Patch(trigger()), "trigger")
                    .unwrap(),
            );
        } else {
            f.tick(due as u64).await;
        }
        held.notified().await;
        tokio::time::advance(StdDuration::from_secs(20)).await;
        release.notify_one();
        f.store.settle().await;
        let (ids, gaps) = f.attempts();
        assert_eq!(ids.len(), attempts, "manual {manual}, window {window}");
        assert_eq!(gaps.iter().sum::<u64>(), last);
        assert!(ids.iter().all(|id| *id == ids[0]));
        let entry = f.read();
        assert_eq!(entry.info.action_count, 0);
        assert_eq!(entry.info.buffer_size, 0);
        assert_eq!(entry.state.remaining_actions, 20 - i64::from(!manual));
        assert!(f.runs().await.is_empty());
        f.stop().await;
    }
}

/// The home can be lost between the check of who owns it and the write.
#[tokio::test(start_paused = true)]
async fn a_request_that_loses_its_home_on_the_way_is_sent_again() {
    for policy in [OverlapPolicy::CancelOther, OverlapPolicy::TerminateOther] {
        let f = Fixture::new(10, policy, |_| {});
        for runs in [1, 2] {
            f.fault([Some(NotOwner)]);
            f.tick(10).await;
            f.settle().await;
            let (ids, gaps) = f.attempts();
            assert_eq!(gaps[0], 1);
            assert_eq!(ids[0], ids[1]);
            let first = &f.runs().await[0];
            assert_eq!(
                first.is_open(),
                runs == 1 || policy == OverlapPolicy::CancelOther
            );
            assert_eq!(first.cancel_requested, runs == 2 && first.is_open());
        }
        f.stop().await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_failed_stop_is_sent_again_and_the_waiting_start_follows_the_close() {
    for policy in [OverlapPolicy::CancelOther, OverlapPolicy::TerminateOther] {
        let f = Fixture::new(10, policy, |_| {});
        f.tick(10).await;
        f.settle().await;
        let running = f.read().info.running_workflows;
        f.fault([Some(Refuse)]);
        f.tick(10).await;
        f.settle().await;
        let (ids, gaps) = f.attempts();
        assert_eq!(gaps[0], 1);
        assert_eq!(ids[0], ids[1]);
        if policy == OverlapPolicy::CancelOther {
            assert!(f.runs().await[0].cancel_requested);
            assert_eq!(f.read().info.buffer_size, 1);
            let queue = start_of(&f.read()).task_queue.clone();
            let (started, release) = f.store.hold_next_start();
            complete_next_task(&f.runtime, f.key.0, &queue, |_| {
                WorkflowCommand::CompleteWorkflow {
                    result: Payloads::default(),
                }
            })
            .await;
            started.notified().await;
            release.notify_one();
            f.settle().await;
        }
        let info = f.read().info;
        assert_eq!(info.action_count, 2);
        assert_eq!(info.buffer_size, 0);
        assert_ne!(info.running_workflows, running);
        f.stop().await;
    }
}

// The second request finds the run already closed by the first.
#[tokio::test(start_paused = true)]
async fn a_terminate_whose_reply_is_lost_is_not_reported_as_a_failure() {
    let f = Fixture::new(10, OverlapPolicy::TerminateOther, |_| {});
    f.tick(10).await;
    f.settle().await;
    f.fault([Some(LoseReply)]);
    let (logs, _guard) = Logs::capture();
    f.tick(10).await;
    f.settle().await;
    let text = logs.text();
    assert!(!text.contains("could not stop"), "{text}");
    let info = f.read().info;
    assert_eq!(info.action_count, 2);
    assert_eq!(info.running_workflows.len(), 1);
    let runs = f.runs().await;
    assert_eq!(runs.iter().filter(|run| run.is_open()).count(), 1);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn changes_received_during_a_retry_leave_the_start_as_it_was_decided() {
    let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
    let original = start_of(&f.read()).workflow_type.clone();
    f.fault([Some(Refuse)]);
    f.tick(10).await;
    f.attempted(1).await;
    let mut replacement = f.read();
    replacement.conflict_token = Vec::new();
    start_of_mut(&mut replacement).workflow_type = WorkflowType("replacement".into());
    drop(
        f.submit(
            ScheduleChange::Update {
                replacement: Box::new(replacement),
                replace_attributes: false,
            },
            "update",
        )
        .unwrap(),
    );
    drop(
        f.submit(
            ScheduleChange::Patch(SchedulePatch {
                pause: Some("hold".into()),
                ..Default::default()
            }),
            "pause",
        )
        .unwrap(),
    );
    // A reader sees both at once, the pause after the update. The start doesn't.
    let waiting = f.read();
    assert!(waiting.state.paused);
    assert_eq!(start_of(&waiting).workflow_type.0, "replacement");
    f.settle().await;
    let runs = f.runs().await;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].workflow_type, original);
    let entry = f.read();
    assert_eq!(entry.info.action_count, 1);
    assert!(entry.state.paused);
    assert_eq!(start_of(&entry).workflow_type.0, "replacement");
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn each_start_is_recorded_while_a_later_one_waits() {
    // Another second falls due during the wait. Allow only the first three.
    let f = Fixture::new(1, OverlapPolicy::AllowAll, |entry| {
        entry.state.remaining_actions = 3;
    });
    f.fault([None, Some(Refuse)]);
    f.tick(3).await;
    f.attempted(1).await;
    // The namespace's next start takes its turn a thirtieth of a second on.
    tokio::time::advance(StdDuration::from_millis(50)).await;
    f.attempted(2).await;
    assert_eq!(f.read().info.action_count, 0);
    // The outcome of the first is stored after a second, and the second one waits longer.
    tokio::time::advance(StdDuration::from_millis(960)).await;
    f.attempted(2).await;
    assert!(f.store.busy());
    assert_eq!(f.read().info.action_count, 1);
    f.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.action_count, 3);
    let times: Vec<_> = entry
        .info
        .recent_actions
        .iter()
        .map(|action| action.schedule_time)
        .collect();
    assert!(times.is_sorted());
    assert_eq!(entry.state.remaining_actions, 0);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn deleting_a_schedule_ends_its_retries_at_once() {
    let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
    f.fault(std::iter::repeat_n(Some(Refuse), 100));
    f.tick(10).await;
    f.attempted(1).await;
    assert!(f.store.busy());
    let deleted = f.clock.now();
    f.store.delete(f.key.0, &f.key.1).unwrap();
    f.store.settle().await;
    assert_eq!(f.clock.now(), deleted);
    assert_eq!(f.attempts().0.len(), 1);
    f.stop().await;
}

// The walk of a long gap and a backfill both need a search permit. Neither
// may hold up the end of a schedule that nobody has any more.
#[tokio::test(start_paused = true)]
async fn deleting_a_schedule_ends_its_wait_for_a_search_permit() {
    for backfill in [false, true] {
        let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
        let _permits = Arc::clone(&f.store.search_permits)
            .acquire_many_owned(default_search_bound() as u32)
            .await
            .unwrap();
        let mut pending = None;
        if backfill {
            let patch = SchedulePatch {
                backfill_request: vec![BackfillRequest {
                    start_time: f.clock.now() - Duration::HOUR,
                    end_time: f.clock.now(),
                    overlap_policy: Some(OverlapPolicy::BufferAll),
                }],
                ..Default::default()
            };
            pending = Some(f.submit(ScheduleChange::Patch(patch), "backfill").unwrap());
        } else {
            f.tick(3600).await;
        }
        f.store.wait_for_search().await;
        assert!(f.store.busy());
        f.store.delete(f.key.0, &f.key.1).unwrap();
        let ended = async {
            f.store.settle().await;
            if let Some(pending) = pending {
                pending.finish().await;
            }
        };
        let ended = tokio::time::timeout(StdDuration::from_secs(1), ended).await;
        assert!(ended.is_ok(), "backfill {backfill}");
        f.stop().await;
    }
}

// service/worker/scheduler/workflow.go:1522,1532 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_started_run_carries_the_schedulers_identity_and_priority() {
    let urgent = tokeira_kernel::Priority {
        priority_key: 1,
        fairness_key: "tenant".into(),
        fairness_weight: 2.0,
    };
    let f = Fixture::new(10, OverlapPolicy::Skip, |entry| {
        start_of_mut(entry).priority = Some(urgent.clone());
    });
    f.tick(10).await;
    f.settle().await;
    let run = f.read().info.running_workflows[0].run_key;
    let history = f.runtime.repo().read_history(run, 0, 1).await.unwrap();
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        identity, priority, ..
    } = &history[0].kind
    else {
        panic!("the first event starts the run")
    };
    assert_eq!(identity, "temporal-scheduler-default-in-flight");
    assert_eq!(priority.as_ref(), Some(&urgent));
    f.stop().await;
}

// service/frontend/workflow_handler.go:678 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn an_invalid_priority_refuses_each_start_and_is_never_retried() {
    let f = Fixture::new(10, OverlapPolicy::Skip, |entry| {
        start_of_mut(entry).priority = Some(tokeira_kernel::Priority {
            priority_key: -1,
            fairness_key: String::new(),
            fairness_weight: 0.0,
        });
    });
    for remaining in [19, 18] {
        f.tick(10).await;
        let sent = f.clock.now();
        f.settle().await;
        assert_eq!(f.clock.now(), sent);
        assert_eq!(f.read().state.remaining_actions, remaining);
    }
    assert_eq!(f.read().info.action_count, 0);
    assert!(f.attempts().0.is_empty());
    f.stop().await;
}

// The scheduler logs such a start and shows nothing of it. The second policy's default maximum
// wraps below zero (service/frontend/workflow_handler.go:625,
// service/worker/scheduler/workflow.go:1413-1430 and
// common/retrypolicy/retry_policy.go:89-95,114-122 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_invalid_retry_policy_refuses_each_start_and_is_never_retried() {
    for (initial_interval, backoff_coefficient) in
        [(Duration::ZERO, 0.5), (Duration::seconds(100_000_000), 2.0)]
    {
        let f = Fixture::new(10, OverlapPolicy::Skip, |entry| {
            start_of_mut(entry).retry_policy = Some(tokeira_types::RetryPolicy {
                initial_interval,
                backoff_coefficient,
                maximum_interval: None,
                maximum_attempts: 0,
                non_retryable_error_types: Vec::new(),
            });
        });
        for remaining in [19, 18] {
            f.tick(10).await;
            let sent = f.clock.now();
            f.settle().await;
            assert_eq!(f.clock.now(), sent);
            assert_eq!(f.read().state.remaining_actions, remaining);
        }
        let info = f.read().info;
        assert_eq!(info.action_count, 0);
        assert_eq!(info.recent_actions, []);
        assert_eq!(info.running_workflows, []);
        assert!(f.attempts().0.is_empty());
        f.stop().await;
    }
}

// A wake applies what it finds, the patch and then the update, before it looks at the action
// (service/worker/scheduler/workflow.go:312-335,1088-1099,1390-1394 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_trigger_without_an_action_is_dropped_unless_an_update_brings_one_in_time() {
    let mut action = ScheduleAction::default();
    let f = Fixture::new(10, OverlapPolicy::Skip, |entry| {
        std::mem::swap(&mut entry.action, &mut action);
    });
    f.patch(trigger(), "alone").await;
    f.tick(10).await;
    f.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.buffered_actions, []);
    assert_eq!(
        (entry.info.action_count, entry.info.overlap_skipped),
        (0, 0)
    );
    assert_eq!(entry.state.remaining_actions, 20);

    drop(f.submit(ScheduleChange::Patch(trigger()), "with").unwrap());
    let mut replacement = f.read();
    replacement.conflict_token = Vec::new();
    replacement.action = action;
    let update = ScheduleChange::Update {
        replacement: Box::new(replacement),
        replace_attributes: false,
    };
    drop(f.submit(update, "update").unwrap());
    f.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.action_count, 1);
    assert_eq!(entry.state.remaining_actions, 20);
    assert_eq!(f.runs().await.len(), 1);
    f.stop().await;
}

// A wake takes ten times of a backfill and leaves the rest for later wakes, whether or not
// there is an action (service/worker/scheduler/workflow.go:363-368,847-872,1390-1394 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn the_rest_of_a_backfill_starts_once_an_update_brings_the_action() {
    let mut action = ScheduleAction::default();
    let f = Fixture::new(10, OverlapPolicy::AllowAll, |entry| {
        std::mem::swap(&mut entry.action, &mut action);
    });
    let end = f.clock.now() - Duration::SECOND;
    let twelve_times = SchedulePatch {
        backfill_request: vec![BackfillRequest {
            start_time: end - Duration::minutes(2),
            end_time: end,
            overlap_policy: None,
        }],
        ..Default::default()
    };
    f.patch(twelve_times, "backfill").await;
    let mut replacement = f.read();
    assert_eq!(replacement.info.action_count, 0);
    assert_eq!(replacement.info.backfills.len(), 1);

    replacement.conflict_token = Vec::new();
    replacement.action = action;
    let update = ScheduleChange::Update {
        replacement: Box::new(replacement),
        replace_attributes: false,
    };
    drop(f.submit(update, "update").unwrap());
    f.settle().await;
    let entry = f.read();
    assert_eq!(entry.info.action_count, 2);
    assert!(entry.info.backfills.is_empty());
    assert_eq!(f.runs().await.len(), 2);
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn no_observer_sees_a_new_schedule_without_its_initial_patch() {
    let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
    let mut entry = f.read();
    entry.schedule_id = ScheduleId("patched".into());
    let (namespace, id) = keys(&entry);
    let patch = SchedulePatch {
        pause: Some("from the start".into()),
        ..trigger()
    };
    let token = f.create(entry, "create", Some(patch)).await.unwrap();
    assert_eq!(token, encode_token(1));
    // No task has run since.
    assert!(f.store.has_requests(&(namespace, id.clone())));
    let created = f.store.describe(namespace, &id).unwrap();
    assert!(created.state.paused);
    assert_eq!(created.info.action_count, 0);
    f.settle().await;
    let created = f.store.describe(namespace, &id).unwrap();
    assert!(created.state.paused);
    assert_eq!(created.info.action_count, 1);
    assert_eq!(created.conflict_token, encode_token(2));
    f.store.delete(namespace, &id).unwrap();
    f.stop().await;
}

// service/history/api/startworkflow/api.go:338-359 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_repeated_create_answers_with_the_first_token_and_changes_nothing() {
    let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
    let mut entry = f.read();
    entry.schedule_id = ScheduleId("twice".into());
    let (namespace, id) = keys(&entry);
    let create = async |request_id: &str| {
        let created = f.create(entry.clone(), request_id, Some(trigger()));
        created.await
    };
    let read = || f.store.describe(namespace, &id).unwrap();
    let token = create("create").await.unwrap();
    f.settle().await;
    f.store
        .pause_and_unpause(namespace, &id, Some("held".into()), None, f.clock.now())
        .unwrap();
    let before = read();
    assert_eq!(create("create").await, Ok(token));
    f.settle().await;
    assert_eq!(read(), before);
    for unknown in ["another", ""] {
        let created = create(unknown).await;
        assert_eq!(created, Err(ScheduleError::AlreadyExists));
    }
    f.store.delete(namespace, &id).unwrap();
    f.stop().await;
}

// service/history/api/signalworkflow/api.go:45-56 and
// service/history/api/startworkflow/api.go:338-359 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_deleted_schedule_still_answers_the_requests_it_accepted() {
    let f = Fixture::new(3600, OverlapPolicy::AllowAll, |_| {});
    let mut entry = f.read();
    entry.schedule_id = ScheduleId("gone".into());
    let (namespace, id) = keys(&entry);
    let create = async |request_id: &str| f.create(entry.clone(), request_id, None).await;
    let read = || f.store.describe(namespace, &id);
    let send = |change, request_id: &str| {
        f.store
            .submit_change(
                &f.runtime,
                namespace,
                &id,
                change,
                request_id,
                f.clock.now(),
            )
            .map(drop)
    };
    let patch = |request_id: &str| send(ScheduleChange::Patch(trigger()), request_id);
    let update = |request_id: &str| {
        send(
            ScheduleChange::Update {
                replacement: Box::new(entry.clone()),
                replace_attributes: false,
            },
            request_id,
        )
    };
    let token = create("create").await.unwrap();
    patch("patch").unwrap();
    update("update").unwrap();
    f.settle().await;
    f.store.delete(namespace, &id).unwrap();

    assert_eq!(create("create").await, Ok(token.clone()));
    assert_eq!(patch("patch"), Ok(()));
    assert_eq!(update("update"), Ok(()));
    assert_eq!(read(), Err(ScheduleError::NotFound));
    for unknown in ["another", "create", ""] {
        assert_eq!(patch(unknown), Err(ScheduleError::NotFound));
        assert_eq!(update(unknown), Err(ScheduleError::NotFound));
    }

    // A schedule created under the ID since then has accepted none of them.
    tokio::time::advance(StdDuration::from_secs(1)).await;
    create("again").await.unwrap();
    assert_eq!(create("create").await, Err(ScheduleError::AlreadyExists));
    patch("patch").unwrap();
    f.settle().await;
    assert_eq!(read().unwrap().info.action_count, 1);
    tokio::time::advance(StdDuration::from_secs(400)).await;
    f.store.delete(namespace, &id).unwrap();

    // The first deletion's ten minutes end before the second's.
    tokio::time::advance(StdDuration::from_secs(400)).await;
    let mut other = f.read();
    other.schedule_id = ScheduleId("other".into());
    let (_, other_id) = keys(&other);
    f.create(other, "create", None).await.unwrap();
    f.store.delete(namespace, &other_id).unwrap();
    assert_eq!(create("again").await, Ok(token));
    assert_eq!(read(), Err(ScheduleError::NotFound));
    tokio::time::advance(StdDuration::from_secs(200)).await;
    assert_eq!(patch("patch"), Err(ScheduleError::NotFound));
    create("again").await.unwrap();
    read().unwrap();
    f.stop().await;
}

// service/history/api/signalworkflow/api.go:45,88 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_repeated_change_is_acknowledged_once_applied() {
    let f = Fixture::new(3600, OverlapPolicy::AllowAll, |_| {});
    for (id, starts) in [("a", 1), ("a", 1), ("b", 2), ("", 3), ("", 4), ("a", 4)] {
        // Two starts in one second would share a workflow ID.
        tokio::time::advance(StdDuration::from_secs(1)).await;
        f.patch(trigger(), id).await;
        assert_eq!(f.read().info.action_count, starts, "after {id:?}");
    }
    let mut replacement = f.read();
    replacement.state.notes = "updated".into();
    let update = || ScheduleChange::Update {
        replacement: Box::new(replacement.clone()),
        replace_attributes: false,
    };
    f.submit(update(), "update").unwrap().finish().await;
    let updated = f.read();
    assert_ne!(updated.conflict_token, replacement.conflict_token);
    tokio::time::advance(StdDuration::from_secs(1)).await;
    // The caller of the first copy never saw its answer. Its own token is
    // out of date only because that copy was applied.
    f.submit(update(), "update").unwrap().finish().await;
    assert_eq!(f.read(), updated);
    assert_eq!(f.read().info.update_time, updated.info.update_time);
    assert_eq!(
        f.submit(update(), "another").unwrap_err(),
        ScheduleError::StaleConflictToken
    );
    f.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_restarted_driver_runs_what_it_missed_and_counts_the_rest() {
    let f = Fixture::new(60, OverlapPolicy::AllowAll, |entry| {
        entry.policies.catchup_window = Duration::minutes(10);
        entry.state.limited_actions = false;
    });
    let driver = f.drive();
    // The clock starts 40 s before a whole minute.
    f.pass(50).await;
    driver.stop().await;
    assert_eq!(f.read().info.action_count, 1);
    tokio::time::advance(StdDuration::from_secs(3600)).await;
    let driver = f.drive();
    f.pass(2).await;
    driver.stop().await;
    let info = f.read().info;
    assert_eq!(info.missed_catchup_window, 50);
    assert_eq!(info.action_count, 11);
    let mut started: Vec<_> = f
        .runs()
        .await
        .into_iter()
        .map(|run| run.workflow_id)
        .collect();
    started.sort_by(|a, b| a.0.cmp(&b.0));
    started.dedup();
    assert_eq!(started.len(), 11);
    f.stop().await;
}

// v1.32.0 walks again from the last time it admitted, so each wake that
// finds another miss counts the earlier ones once more
// (service/worker/scheduler/workflow.go:319-320,708,725-734 @ v1.32.0). The
// counter therefore depends on how often a driver ran. Nothing else does.
#[tokio::test(start_paused = true)]
async fn a_missed_time_is_counted_at_each_wake_until_one_is_admitted() {
    let mut ends = Vec::new();
    // The clock starts at 22:13:20. The schedule is due on the hour.
    for (minutes, missed) in [
        // 23:00 and 00:00 are both late at 00:30.
        (&[137][..], [2, 4, 5]),
        // 23:00 is late at 23:30, and counted again with 00:00 at 00:30.
        (&[77, 60][..], [3, 5, 6]),
    ] {
        let f = Fixture::new(3600, OverlapPolicy::AllowAll, |entry| {
            entry.policies.catchup_window = Duration::minutes(10);
        });
        let begun = f.clock.now();
        // Run a new driver for two seconds, `minutes` later.
        let run = async |minutes: u64| {
            tokio::time::advance(StdDuration::from_secs(minutes * 60 - 2)).await;
            let driver = f.drive();
            f.pass(2).await;
            driver.stop().await;
            f.read().info
        };
        let mut info = f.read().info;
        for minutes in minutes {
            info = run(*minutes).await;
        }
        assert_eq!(info.missed_catchup_window, missed[0]);
        assert_eq!(info.last_processed, begun);
        assert_eq!(info.action_count, 0);
        // 01:00 starts at 01:05. That wake counts both misses again, and
        // moves the position past them.
        let info = run(35).await;
        assert_eq!(info.missed_catchup_window, missed[1]);
        assert_eq!(info.action_count, 1);
        // Only 02:00 is late at 02:30.
        let info = run(85).await;
        assert_eq!(info.missed_catchup_window, missed[2]);
        assert_eq!(info.action_count, 1);
        ends.push((
            info.last_processed,
            info.buffer_dropped,
            info.buffer_size,
            info.search.wakeup,
            info.recent_actions[0].schedule_time,
        ));
        f.stop().await;
    }
    assert_eq!(ends[0], ends[1]);
}

#[tokio::test(start_paused = true)]
async fn a_restarted_driver_finishes_the_start_its_predecessor_sent() {
    for (fault, manual) in [(LoseReply, false), (Refuse, false), (LoseReply, true)] {
        let f = Fixture::new(10, OverlapPolicy::Skip, |_| {});
        let driver = f.drive();
        f.fault([Some(fault)]);
        if manual {
            drop(
                f.submit(ScheduleChange::Patch(trigger()), "trigger")
                    .unwrap(),
            );
        } else {
            for _ in 0..10 {
                tokio::time::advance(StdDuration::from_secs(1)).await;
                tokio::task::yield_now().await;
            }
        }
        f.attempted(1).await;
        let sent = f.attempts().0;
        // An accepted change waits behind the start across the restart.
        drop(
            f.submit(
                ScheduleChange::Patch(SchedulePatch {
                    pause: Some("later".into()),
                    ..Default::default()
                }),
                "pause",
            )
            .unwrap(),
        );
        driver.stop().await;
        let stopped = f.read();
        assert_eq!(stopped.info.action_count, 0);
        assert_eq!(stopped.info.starting.len(), 1);
        assert!(f.store.has_requests(&f.key));
        tokio::time::advance(StdDuration::from_secs(20)).await;
        let driver = f.drive();
        f.pass(2).await;
        driver.stop().await;
        let entry = f.read();
        let runs = f.runs().await;
        assert_eq!(runs.len(), 1, "{fault:?}");
        assert_eq!(entry.info.action_count, 1);
        assert_eq!(entry.info.running_workflows[0].run_id, runs[0].run_id);
        assert_eq!(entry.state.remaining_actions, 20 - i64::from(!manual));
        assert!(entry.state.paused);
        assert!(f.attempts().0.iter().all(|id| *id == sent[0]));
        f.stop().await;
    }
}

#[test]
fn a_year_of_seconds_returns_no_more_times_than_the_buffer_holds() {
    let mut entry = sample_entry("gap");
    entry.spec.intervals[0].interval = Duration::SECOND;
    entry.policies.catchup_window = Duration::HOUR;
    entry.info.buffered_actions = (0..10)
        .map(|_| BufferedAction {
            nominal_time: entry.info.create_time,
            schedule_time: entry.info.create_time,
            overlap_policy_override: None,
            manual: false,
        })
        .collect();
    let now = entry.info.create_time + Duration::days(365);
    let (_, matches) = entry.window(now, Wake::Timer);
    assert_eq!(matches.times.len(), 990);
    assert_eq!(matches.times[0].scheduled, now - Duration::HOUR);
    assert_eq!(matches.missed, 365 * 86_400 - 3601);
    assert_eq!(matches.dropped, 3601 - 990);
    assert_eq!(matches.last_due, Some(now));
    assert_eq!(matches.missed_prefix.len(), SCHEDULE_DESCRIBE_ACTION_COUNT);
}

// The driver goes on serving other schedules while one of them waits for
// its turn to walk an hour's outage.
#[tokio::test(start_paused = true)]
async fn an_outage_is_walked_once_and_never_by_the_driver() {
    let f = Fixture::new(60, OverlapPolicy::AllowAll, |entry| {
        entry.policies.catchup_window = Duration::minutes(10);
    });
    let mut other = f.read();
    other.schedule_id = ScheduleId("other".into());
    start_of_mut(&mut other).workflow_id = WorkflowId("other".into());
    other.info = ScheduleInfo::new(f.clock.now() + Duration::seconds(3570));
    let (_, other_id) = keys(&other);
    f.store.create(other).unwrap();
    let permits = Arc::clone(&f.store.search_permits)
        .acquire_many_owned(default_search_bound() as u32)
        .await
        .unwrap();
    f.tick(3600).await;
    f.store.wait_for_search().await;
    // The other one's start is stored after a second, because it waits for a search too.
    f.attempted(1).await;
    f.tick(1).await;
    f.attempted(1).await;
    let other = f.store.describe(f.key.0, &other_id).unwrap();
    assert_eq!(other.info.action_count, 1);
    assert!(f.store.busy());
    assert_eq!(f.read().info.missed_catchup_window, 0);
    drop(permits);
    f.settle().await;
    let info = f.read().info;
    assert_eq!(info.missed_catchup_window, 50);
    assert_eq!(info.action_count, 10);
    f.tick(1).await;
    f.settle().await;
    assert_eq!(f.read().info.missed_catchup_window, 50);
    f.store.delete(f.key.0, &other_id).unwrap();
    f.stop().await;
}

// A client repeats a request soon after the first copy, so a schedule that
// changes all day remembers only the latest.
#[tokio::test(start_paused = true)]
async fn a_schedule_remembers_its_last_64_requests() {
    let f = Fixture::new(3600, OverlapPolicy::Skip, |_| {});
    let pause = |note: usize| SchedulePatch {
        pause: Some(note.to_string()),
        ..Default::default()
    };
    for n in 0..=64 {
        f.patch(pause(n), &n.to_string()).await;
    }
    f.patch(pause(100), "1").await;
    assert_eq!(f.read().state.notes, "64");
    f.patch(pause(100), "0").await;
    assert_eq!(f.read().state.notes, "100");
    f.stop().await;
}
