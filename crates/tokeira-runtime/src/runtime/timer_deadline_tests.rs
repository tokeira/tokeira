//! Durable timer deadlines through real lane commits and storage listings.

use std::future::Future;

use super::{
    repair_tests::{Point, Repo},
    *,
};
use crate::test_clock::TestClock;
use tokeira_storage::InMemoryStore;

pub(super) async fn fixture() -> (Arc<InMemoryStore>, TokeiraRuntime<InMemoryStore>) {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let store = Arc::new(InMemoryStore::default().with_clock(clock.clone()));
    let runtime = fixture_on(store.clone(), clock).await;
    (store, runtime)
}

pub(super) async fn fixture_on<R: RunRepository + 'static>(
    store: Arc<R>,
    clock: Arc<dyn Clock>,
) -> TokeiraRuntime<R> {
    let mut runtime = running(store, clock);
    activity_deadline_tests::stop_scanners(&mut runtime).await;
    runtime
}

/// A runtime with every background loop running, as production starts it.
fn running<R: RunRepository + 'static>(store: Arc<R>, clock: Arc<dyn Clock>) -> TokeiraRuntime<R> {
    TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        store,
        1,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        1,
        "owner".into(),
        "node".into(),
        true,
        None,
        clock,
    )
}

// A timer read that never answers does not hold the join of the runtime's own
// background tasks. No other loop's store call is parked here.
#[tokio::test(start_paused = true)]
async fn a_parked_timer_read_does_not_hold_the_runtimes_join() {
    let repo = Arc::new(Repo::default());
    let (reading, _parked) = repo.pause(Point::TimerPage);
    let runtime = running(repo, Arc::new(TestClock::new()));
    reading.await.unwrap();
    let shutdown = runtime.shutdown_handle();
    shutdown.begin_shutdown();
    shutdown
        .wait(std::time::Instant::now() + std::time::Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(shutdown.remaining_tasks(), 0);
}

pub(super) fn start<R: RunRepository + 'static>(
    runtime: &TokeiraRuntime<R>,
    delayed: bool,
) -> StartRequest {
    let mut request = tests::sample_start_request(None, None);
    request.run_key = RunKey::derive(request.namespace_id, &request.workflow_id, request.run_id);
    request.now = runtime.clock.now();
    request.request.received_at = request.now;
    request.workflow_start_delay = delayed.then_some(Duration::milliseconds(200));
    request
}

/// How long after it was set the timer of most tests is due.
const DELAY: std::time::Duration = std::time::Duration::from_millis(200);

/// One timer that the scanner submitted.
struct Fired {
    run: RunKey,
    due: OffsetDateTime,
    /// The runtime's clock when the command was submitted. The command itself has the
    /// time at which the look began, however long the store then took.
    at: OffsetDateTime,
}

impl Fired {
    /// The run, once it is checked that the timer came as soon as it was due. Tokio's
    /// clock wakes at whole milliseconds.
    fn on_time(self) -> RunKey {
        let late = self.at - self.due;
        assert!(
            (Duration::ZERO..Duration::milliseconds(2)).contains(&late),
            "the timer came {late} after it was due"
        );
        self.run
    }
}

/// What a scanner reads and submits.
struct Looks {
    found: tokio::sync::mpsc::UnboundedReceiver<usize>,
    fired: tokio::sync::mpsc::UnboundedReceiver<Fired>,
}

/// How much later than expected a look or a timer may come.
const MARGIN: std::time::Duration = std::time::Duration::from_millis(5);

impl Looks {
    /// Wait for the end of the next listing, which has to come by `by`. Without that bound
    /// the hourly look would do for one that nobody caused. Returns how many timers it
    /// found.
    async fn next(&mut self, by: tokio::time::Instant) -> usize {
        tokio::time::timeout_at(by + MARGIN, self.found.recv())
            .await
            .expect("the scanner looks in time")
            .expect("the scanner runs")
    }

    /// The next timer that fires. It was set at `set`, or after, and is due `after` that
    /// at the latest.
    async fn fired(&mut self, set: tokio::time::Instant, after: std::time::Duration) -> Fired {
        tokio::time::timeout_at(set + after + MARGIN, self.fired.recv())
            .await
            .expect("the timer fires soon after it is due")
            .expect("the scanner runs")
    }
}

/// A scanner that looks at everything only once an hour. A timer that it isn't told of is
/// an hour late.
fn hourly_scanner<'a>(
    runtime: &'a TokeiraRuntime<Repo>,
    store: &Arc<Repo>,
    cancel: &CancellationToken,
) -> (impl Future<Output = ()> + use<'a>, Looks) {
    let (sent, fired) = tokio::sync::mpsc::unbounded_channel();
    let (listed, found) = tokio::sync::mpsc::unbounded_channel();
    *store.timers_found.lock().unwrap() = Some(listed);
    let scanner = crate::scanner::run_timer_scanner_with_submit(
        store.clone(),
        runtime.shard_owner.clone(),
        TimerScannerConfig {
            scan_interval: std::time::Duration::from_secs(3600),
            max_timers_per_scan: 100,
        },
        cancel.clone(),
        runtime.clock.clone(),
        runtime.lanes.len(),
        move |timer, now| {
            let sent = sent.clone();
            async move {
                let (run, due) = (timer.run_key, timer.fire_at);
                let at = runtime.clock.now();
                runtime
                    .submit(run, crate::scanner::command_for_due_timer(timer, now))
                    .await?;
                sent.send(Fired { run, due, at }).unwrap();
                Ok(())
            }
        },
    );
    (scanner, Looks { found, fired })
}

/// Run the scanner until its first look is over. A timer that is written later is one
/// that this look can't have seen. Returns how many timers it found.
async fn first_look(
    scanner: std::pin::Pin<&mut impl Future<Output = ()>>,
    looks: &mut Looks,
) -> usize {
    tokio::select! {
        () = scanner => panic!("the scanner ended"),
        found = looks.next(tokio::time::Instant::now()) => found,
    }
}

async fn timer_deadline(insert_asleep: bool, delayed: bool, lost_answer: bool) {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let store = Arc::new(Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    let runtime = fixture_on(store.clone(), clock).await;
    // The next commit is applied, and its caller gets an error.
    let lose_answer = || *store.fail.lock().unwrap() = lost_answer.then_some(Point::Committed);
    let request = start(&runtime, delayed);
    let run = request.run_key;
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    // Returns a time from before the timer was set.
    let install = async {
        let set = tokio::time::Instant::now();
        if delayed {
            lose_answer();
            let started = runtime.start_workflow(request).await;
            assert_eq!(started.is_err(), lost_answer);
        } else {
            runtime.start_workflow(request).await.unwrap();
            let task = runtime
                .poll_workflow_task(
                    queue.clone(),
                    WorkerIdentity("worker".into()),
                    std::time::Duration::from_secs(1),
                )
                .await
                .unwrap()
                .unwrap();
            let mut complete = completion_inline_tests::completion(&task, false);
            complete.now = runtime.clock.now();
            complete.request.received_at = complete.now;
            complete.commands = vec![WorkflowCommand::StartTimer {
                timer_id: "deadline".into(),
                fire_at: complete.now + DELAY,
            }];
            lose_answer();
            let completed = runtime.complete_workflow_task(complete).await;
            assert_eq!(completed.is_err(), lost_answer);
        }
        set
    };
    let (earlier, later) = if insert_asleep {
        (None, Some(install))
    } else {
        (Some(install.await), None)
    };
    let cancel = CancellationToken::new();
    let (scanner, mut looks) = hourly_scanner(&runtime, &store, &cancel);
    tokio::pin!(scanner);
    let found = first_look(scanner.as_mut(), &mut looks).await;
    assert_eq!(found, usize::from(!insert_asleep));
    let receive = async {
        let set = match later {
            Some(install) => install.await,
            None => earlier.expect("the timer was set before the first look"),
        };
        assert_eq!(looks.fired(set, DELAY).await.on_time(), run);
        let task = runtime
            .poll_workflow_task(
                queue.clone(),
                WorkerIdentity("next".into()),
                std::time::Duration::from_secs(2),
            )
            .await
            .unwrap()
            .expect("the timer gives the run a task");
        assert_eq!(task.run_key, run);
        let history = store.read_history_to_end(run, 0).await.unwrap();
        if !delayed {
            assert!(
                history
                    .iter()
                    .any(|event| matches!(event.kind, HistoryEventKind::TimerFired { .. }))
            );
        }
        cancel.cancel();
    };
    tokio::join!(scanner, receive);
    discovery_tests::stop(&runtime).await;
}

#[tokio::test(start_paused = true)]
async fn timer_tracked_before_sleep_fires_at_deadline() {
    Box::pin(timer_deadline(false, false, false)).await;
}

#[tokio::test(start_paused = true)]
async fn timer_committed_while_asleep_fires_at_deadline() {
    Box::pin(timer_deadline(true, false, false)).await;
}

#[tokio::test(start_paused = true)]
async fn start_delay_committed_while_asleep_fires_at_deadline() {
    Box::pin(timer_deadline(true, true, false)).await;
}

// The store has the timer, and only the commit that wrote it knows of it.
#[tokio::test(start_paused = true)]
async fn a_timer_fires_at_its_deadline_although_its_commit_answered_with_an_error() {
    Box::pin(timer_deadline(true, false, true)).await;
}

#[tokio::test(start_paused = true)]
async fn a_start_delay_ends_at_its_deadline_although_the_start_answered_with_an_error() {
    Box::pin(timer_deadline(true, true, true)).await;
}

async fn retry_delivery(pause: bool) {
    let (store, runtime) = fixture().await;
    let runtime = runtime.with_activity_eager_execution(true);
    let request = start(&runtime, false);
    let run = request.run_key;
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    runtime.start_workflow(request).await.unwrap();
    let first = runtime
        .poll_workflow_task(
            queue.clone(),
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    let mut completion = completion_inline_tests::completion(&first, false);
    completion.now = runtime.clock.now();
    completion.request.received_at = completion.now;
    let mut activity = completion_eager_tests::schedule("retry", true);
    if let WorkflowCommand::ScheduleActivity {
        retry_policy: Some(policy),
        ..
    } = &mut activity
    {
        policy.initial_interval = Duration::milliseconds(300);
    }
    completion.commands = vec![
        activity,
        WorkflowCommand::StartTimer {
            timer_id: "later".into(),
            fire_at: completion.now + Duration::milliseconds(500),
        },
    ];
    let task = runtime
        .complete_workflow_task_with_result(completion)
        .await
        .unwrap()
        .activity_tasks
        .pop()
        .unwrap();
    runtime
        .fail_activity_task(
            task.token,
            Payload::new(Vec::new()),
            crate::retry::ActivityFailure::Other,
            None,
            None,
            RequestContext::unattributed(runtime.clock.now()),
        )
        .await
        .unwrap();
    let LoadedRun::Existing(state) = store.load_run(run).await.unwrap() else {
        panic!("run")
    };
    let activity = &state.activities["retry"];
    let offer = super::activity::activity_dispatch_task(run, &state, activity);
    let attempt =
        crate::outbound::driver::Attempt::capture(&runtime.shard_owner, ShardId(0)).unwrap();
    // A stale scan observation cannot retire the obligation before the deps'
    // clock reaches it, including after a wall-clock correction.
    assert!(
        !super::activity::evaluate_activity_eligibility(
            &runtime.activity_retry_deps(),
            &offer,
            activity.current_attempt_scheduled_at.unwrap(),
            &attempt,
            crate::activity_delivery::ActivityDeliverySource::Eligibility,
        )
        .await
        .unwrap()
    );
    if pause {
        store
            .create_workflow_rule(
                queue.namespace_id,
                tokeira_types::WorkflowRuleRecord {
                    id: "pause-retry".into(),
                    create_time: runtime.clock.now(),
                    created_by_identity: "test".into(),
                    description: String::new(),
                    trigger: tokeira_types::WorkflowRuleTrigger::ActivityStart {
                        predicate: "ActivityType = 'eager-type'".into(),
                    },
                    visibility_query: String::new(),
                    actions: vec![tokeira_types::WorkflowRuleAction::ActivityPause],
                    expiration_time: None,
                },
                10,
            )
            .await
            .unwrap();
    }
    let cancel = CancellationToken::new();
    let timers = run_timer_scanner(
        store.clone(),
        runtime.lanes.clone(),
        runtime.lanes.len(),
        runtime.shard_owner.clone(),
        TimerScannerConfig {
            scan_interval: std::time::Duration::from_secs(3600),
            max_timers_per_scan: 100,
        },
        cancel.clone(),
        runtime.clock.clone(),
    );
    let activities = crate::activity_timeout::run_activity_timeout_scanner(
        runtime.activity_retry_deps(),
        runtime.lanes.clone(),
        runtime.lanes.len(),
        ActivityTimeoutScannerConfig {
            scan_interval: std::time::Duration::from_secs(3600),
            ..Default::default()
        },
        cancel.clone(),
    );
    let driver = async {
        let activity_queue = QueueKey {
            task_kind: TaskKind::Activity,
            task_queue: TaskQueueName("activities".into()),
            ..queue.clone()
        };
        // No discovery demand is registered: only the eligibility wake can supply
        // this broker poll. This is stronger than a long discovery interval.
        let offer = runtime
            .activity_broker
            .poll_activity_offer_for_worker(
                &activity_queue,
                &WorkerIdentity("retry-worker".into()),
                std::time::Duration::from_secs(2),
            )
            .await
            .unwrap();
        if pause {
            assert!(offer.is_none());
            let LoadedRun::Existing(state) = store.load_run(run).await.unwrap() else {
                panic!("run")
            };
            assert!(state.activities["retry"].pause_info.is_some());
            cancel.cancel();
            return;
        }
        let offer = offer.expect("backoff must publish locally without discovery");
        let task = runtime
            .start_activity_task_offer(offer, WorkerIdentity("retry-worker".into()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(task.attempt, 2);
        runtime
            .complete_activity_task(
                task.token,
                Payloads::default(),
                None,
                RequestContext::unattributed(runtime.clock.now()),
            )
            .await
            .unwrap();
        let next = runtime
            .poll_workflow_task(
                queue,
                WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap()
            .unwrap();
        let mut complete = completion_inline_tests::completion(&next, false);
        complete.now = runtime.clock.now();
        complete.request.received_at = complete.now;
        complete.commands = vec![WorkflowCommand::CompleteWorkflow {
            result: Payloads::default(),
        }];
        runtime.complete_workflow_task(complete).await.unwrap();
        let history = store.read_history_to_end(run, 0).await.unwrap();
        assert!(matches!(
            history.last().unwrap().kind,
            HistoryEventKind::WorkflowExecutionCompleted { .. }
        ));
        assert!(
            !history
                .iter()
                .any(|e| matches!(e.kind, HistoryEventKind::TimerFired { .. }))
        );
        cancel.cancel();
    };
    tokio::join!(timers, activities, driver);
    discovery_tests::stop(&runtime).await;
}

#[tokio::test(start_paused = true)]
async fn retry_delivery_closes_before_user_timer_without_discovery() {
    Box::pin(retry_delivery(false)).await;
}

#[tokio::test(start_paused = true)]
async fn retry_pause_rule_publishes_nothing() {
    Box::pin(retry_delivery(true)).await;
}

/// What goes wrong, once each, after the store has done its part.
#[derive(Clone, Copy, Debug, Default)]
struct Trouble {
    /// The publication of a prepared run answers with an error.
    publication_lost: bool,
    /// The answer at this point is an error.
    lost: Option<Point>,
    /// The answer at this point comes only after the timer has fired.
    late: Option<Point>,
}

impl Trouble {
    /// Set it up. The late answer comes when the returned value is told to come. Recovery
    /// comes to nothing from now on, so that it can't make up for a call that says
    /// nothing of its timers.
    fn arm(self, store: &Repo) -> LateAnswer {
        store
            .hold_recovery
            .store(true, std::sync::atomic::Ordering::SeqCst);
        store
            .lose_publication_reply
            .store(self.publication_lost, std::sync::atomic::Ordering::SeqCst);
        *store.fail.lock().unwrap() = self.lost;
        LateAnswer(self.late.map(|point| store.pause(point)))
    }
}

struct LateAnswer(
    Option<(
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    )>,
);

impl LateAnswer {
    /// Let the answer come, once it is checked that it was waited for until now.
    fn come(self) {
        if let Some((mut awaited, answer)) = self.0 {
            awaited.try_recv().expect("the answer is waited for");
            answer.send(()).expect("the answer is waited for");
        }
    }
}

async fn successor_deadline(kind: u8, prepared: bool, trouble: Trouble) {
    let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
    let store = Arc::new(repair_tests::Repo::with_inner(
        InMemoryStore::default().with_clock(clock.clone()),
    ));
    store
        .refuse_pair
        .store(prepared, std::sync::atomic::Ordering::SeqCst);
    let runtime = fixture_on(store.clone(), clock).await;
    let mut request = start(&runtime, false);
    if kind == 1 {
        request.retry_policy = Some(RetryPolicy {
            initial_interval: Duration::milliseconds(200),
            backoff_coefficient: 1.0,
            maximum_interval: None,
            maximum_attempts: 2,
            non_retryable_error_types: Vec::new(),
        });
    }
    if kind == 2 {
        request.cron_schedule = Some("@every 1s".into());
    }
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    runtime.start_workflow(request.clone()).await.unwrap();
    let first = runtime
        .poll_workflow_task(
            queue.clone(),
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    let cancel = CancellationToken::new();
    let (scanner, mut looks) = hourly_scanner(&runtime, &store, &cancel);
    tokio::pin!(scanner);
    assert_eq!(first_look(scanner.as_mut(), &mut looks).await, 0);
    let check = async {
        let mut complete = completion_inline_tests::completion(&first, false);
        complete.now = runtime.clock.now();
        complete.request.received_at = complete.now;
        complete.commands = vec![match kind {
            0 => WorkflowCommand::ContinueAsNew {
                inherit_build_id: false,
                new_run_id: RunId::new(),
                workflow_type: request.workflow_type.clone(),
                task_queue: request.task_queue.clone(),
                input: request.input.clone(),
                memo: request.memo.clone(),
                search_attributes: request.search_attributes.clone(),
                workflow_execution_timeout: request.workflow_execution_timeout,
                workflow_run_timeout: request.workflow_run_timeout,
                workflow_task_timeout: request.workflow_task_timeout,
                retry_policy: None,
                header: None,
                initial_versioning_behavior: Default::default(),
                successor_versioning_info: None,
            },
            1 => WorkflowCommand::FailWorkflow {
                failure: Payload::new(Vec::new()),
            },
            _ => WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            },
        }];
        let late = trouble.arm(&store);
        // A run that follows another starts at least this long after it, also when the
        // retry policy or the cron schedule asks for less.
        let wait = std::time::Duration::from_secs(1);
        let set = tokio::time::Instant::now();
        let completed = runtime.complete_workflow_task(complete).await;
        assert_eq!(completed.is_err(), trouble.lost == Some(Point::Committed));
        let run = looks.fired(set, wait).await.on_time();
        late.come();
        assert_ne!(run, first.run_key);
        let next = runtime
            .poll_workflow_task(
                queue,
                WorkerIdentity("successor".into()),
                std::time::Duration::from_secs(3),
            )
            .await
            .unwrap()
            .expect("the end of the wait gives the next run a task");
        assert_eq!(next.run_key, run);
        let LoadedRun::Existing(state) = store.load_run(next.run_key).await.unwrap() else {
            panic!("run")
        };
        assert!(state.workflow_start_delay.is_some());
        assert!(runtime.clock.now() < first.started_time + Duration::seconds(3));
        assert_eq!(*store.fail.lock().unwrap(), None, "the answer was lost");
        cancel.cancel();
    };
    tokio::join!(scanner, check);
    discovery_tests::stop(&runtime).await;
}

#[tokio::test(start_paused = true)]
async fn successor_backoffs_wake_from_atomic_commits() {
    for kind in 0..3 {
        Box::pin(successor_deadline(kind, false, Trouble::default())).await;
    }
}

#[tokio::test(start_paused = true)]
async fn prepared_successor_backoffs_wake_after_visibility() {
    for kind in 0..3 {
        Box::pin(successor_deadline(kind, true, Trouble::default())).await;
    }
}

#[tokio::test(start_paused = true)]
async fn successor_backoffs_wake_although_the_closing_commit_answered_with_an_error() {
    let trouble = Trouble {
        lost: Some(Point::Committed),
        ..Trouble::default()
    };
    for kind in 0..3 {
        Box::pin(successor_deadline(kind, false, trouble)).await;
    }
}

/// How the publication of a prepared run and its cleanup can go. The timers can be
/// listed from the publication on, so none of it may make them late.
fn publication_troubles() -> [Trouble; 4] {
    let none = Trouble::default();
    [
        none,
        Trouble {
            // No cleanup follows: only recovery would do it.
            publication_lost: true,
            ..none
        },
        Trouble {
            lost: Some(Point::Completed),
            ..none
        },
        Trouble {
            late: Some(Point::Completed),
            ..none
        },
    ]
}

#[tokio::test(start_paused = true)]
async fn prepared_successor_backoffs_wake_however_the_publication_ends() {
    for trouble in publication_troubles() {
        Box::pin(successor_deadline(0, true, trouble)).await;
    }
}

/// A run that set a timer in its first task and gave it up in its second. A reset to the
/// second task brings the timer back, and only what the reset or its recovery announces
/// can wake the scanner for it.
struct GivenUp {
    store: Arc<Repo>,
    runtime: TokeiraRuntime<Repo>,
    execution: ExecutionRef,
    /// The start of the first task, before the timer.
    before: i64,
    /// The start of the second task, after the timer.
    after: i64,
}

impl GivenUp {
    async fn new() -> Self {
        let clock: Arc<dyn Clock> = Arc::new(TestClock::new());
        let store = Arc::new(Repo::with_inner(
            InMemoryStore::default().with_clock(clock.clone()),
        ));
        let runtime = fixture_on(store.clone(), clock).await;
        let request = start(&runtime, false);
        let queue = QueueKey {
            namespace_id: request.namespace_id,
            task_queue: request.task_queue.clone(),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        runtime.start_workflow(request.clone()).await.unwrap();
        let first = runtime
            .poll_workflow_task(
                queue,
                WorkerIdentity("worker".into()),
                std::time::Duration::from_secs(1),
            )
            .await
            .unwrap()
            .unwrap();
        let mut complete = completion_inline_tests::completion(&first, true);
        complete.force_new_workflow_task = true;
        complete.now = runtime.clock.now();
        complete.request.received_at = complete.now;
        complete.commands = vec![WorkflowCommand::StartTimer {
            timer_id: "preserved".into(),
            fire_at: complete.now + DELAY,
        }];
        let second = runtime
            .complete_workflow_task_with_result(complete)
            .await
            .unwrap()
            .workflow_task
            .unwrap();
        let mut complete = completion_inline_tests::completion(&second, false);
        complete.now = runtime.clock.now();
        complete.request.received_at = complete.now;
        complete.commands = vec![WorkflowCommand::CancelTimer {
            timer_id: "preserved".into(),
        }];
        runtime.complete_workflow_task(complete).await.unwrap();
        runtime
            .shard_owner
            .read()
            .unwrap()
            .timer_wake
            .take_changed();
        Self {
            store,
            runtime,
            execution: ExecutionRef {
                namespace_id: request.namespace_id,
                workflow_id: request.workflow_id,
                run_id: Some(request.run_id),
            },
            before: first.token.started_event_id,
            after: second.token.started_event_id,
        }
    }

    /// Reset the run to the task that began with `event`. Each call is the same request.
    async fn reset(&self, event: i64) -> Result<ResetWorkflowResult> {
        let now = self.runtime.clock.now();
        let request = tokeira_kernel::ResetRequest {
            fork_event_id: event,
            new_run_id: RunId::new(),
            reapply_exclude_signal: false,
            reapply_exclude_update: false,
            reapply_exclude_nexus: false,
            reapply_exclude_all: false,
            post_reset_options: Vec::new(),
            expected_current_run_key: None,
            reason: "reset".into(),
            request: RequestContext::unattributed(now),
            now,
        };
        Box::pin(self.runtime.reset_workflow(self.execution.clone(), request)).await
    }

    /// Make `check` beside a scanner that has looked and found nothing.
    async fn beside_a_scanner(&self, check: impl AsyncFnOnce(&mut Looks)) {
        let cancel = CancellationToken::new();
        let (scanner, mut looks) = hourly_scanner(&self.runtime, &self.store, &cancel);
        tokio::pin!(scanner);
        assert_eq!(first_look(scanner.as_mut(), &mut looks).await, 0);
        let check = Box::pin(async {
            check(&mut looks).await;
            cancel.cancel();
        });
        tokio::join!(scanner, check);
        discovery_tests::stop(&self.runtime).await;
    }

    /// `run` is the one that the reset made, and has its timer behind it.
    async fn assert_timer_fired(&self, run: RunKey) {
        let latest = self
            .store
            .find_latest_run(self.execution.namespace_id, &self.execution.workflow_id)
            .await;
        assert_eq!(latest.unwrap(), Some(run));
        let history = self.store.read_history_to_end(run, 0).await.unwrap();
        assert!(
            history
                .iter()
                .any(|event| matches!(event.kind, HistoryEventKind::TimerFired { .. }))
        );
    }
}

#[tokio::test(start_paused = true)]
async fn a_reset_wakes_its_preserved_timer_however_the_publication_ends() {
    for trouble in publication_troubles() {
        let given_up = GivenUp::new().await;
        let check = given_up.beside_a_scanner(async |looks| {
            let late = trouble.arm(&given_up.store);
            let set = tokio::time::Instant::now();
            let (reset, run) = tokio::join!(given_up.reset(given_up.after), async {
                let run = looks.fired(set, DELAY).await.on_time();
                late.come();
                run
            });
            assert_eq!(
                reset.is_err(),
                trouble.publication_lost || trouble.lost.is_some()
            );
            given_up.assert_timer_fired(run).await;
        });
        Box::pin(check).await;
    }
}

// The store keeps the first of two runs that are prepared for one request. So the second
// call publishes a run that isn't the one it made, and that has a timer which its own
// lacks. The first call has failed and says nothing any more.
#[tokio::test(start_paused = true)]
async fn a_reset_wakes_for_the_timers_of_the_run_that_it_published() {
    let given_up = GivenUp::new().await;
    let store = &given_up.store;
    let check = given_up.beside_a_scanner(async |looks| {
        Trouble::default().arm(store).come();
        let set = tokio::time::Instant::now();
        let (preparing, prepare) = store.pause(Point::Prepare);
        let (second, ()) = tokio::join!(given_up.reset(given_up.before), async {
            preparing.await.unwrap();
            *store.fail.lock().unwrap() = Some(Point::Prepared);
            let first = given_up.reset(given_up.after).await;
            first.expect_err("the answer to the preparation was lost");
            prepare.send(()).unwrap();
        });
        let run = looks.fired(set, DELAY).await.on_time();
        assert_eq!(second.unwrap().successor_run_key, run);
        given_up.assert_timer_fired(run).await;
    });
    Box::pin(check).await;
}

// The publication's error came before its commit, so the look at the due time found
// nothing. Only the recovery of the run can tell the scanner now.
#[tokio::test(start_paused = true)]
async fn a_recovered_run_tells_of_its_timers_before_its_cleanup() {
    let given_up = GivenUp::new().await;
    let store = &given_up.store;
    let check = given_up.beside_a_scanner(async |looks| {
        *store.fail.lock().unwrap() = Some(Point::Publish);
        let set = tokio::time::Instant::now();
        let reset = given_up.reset(given_up.after).await;
        reset.expect_err("the publication was stopped");
        let stopped = store.stopped_publication.lock().unwrap().take();
        let (token, fence) = stopped.expect("the publication was stopped");
        let found = looks.next(set + DELAY).await;
        assert_eq!(found, 0, "the look at the due time");

        let cleanup = LateAnswer(Some(store.pause(Point::Completed)));
        let published = tokio::time::Instant::now();
        store
            .inner
            .publish_prepared_run(token, fence)
            .await
            .unwrap();
        // With one shard, recovery reads each of its lists every 100 ms, an empty one too.
        let recovered = std::time::Duration::from_millis(100);
        let run = looks.fired(published, recovered).await.run;
        cleanup.come();
        given_up.assert_timer_fired(run).await;
    });
    Box::pin(check).await;
}

#[tokio::test(start_paused = true)]
async fn captured_timer_listing_cannot_fire_replacement_early() {
    let (store, runtime) = fixture().await;
    let request = start(&runtime, false);
    let run = request.run_key;
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    runtime.start_workflow(request).await.unwrap();
    let first = runtime
        .poll_workflow_task(
            queue,
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    let mut complete = completion_inline_tests::completion(&first, true);
    complete.force_new_workflow_task = true;
    complete.now = runtime.clock.now();
    complete.request.received_at = complete.now;
    complete.commands = vec![WorkflowCommand::StartTimer {
        timer_id: "reused".into(),
        fire_at: complete.now + Duration::milliseconds(200),
    }];
    let next = runtime
        .complete_workflow_task_with_result(complete)
        .await
        .unwrap()
        .workflow_task
        .unwrap();
    tokio::time::advance(std::time::Duration::from_millis(200)).await;
    let fired_at = runtime.clock.now();
    let captured = store
        .list_due_timers_for_shard(ShardId(0), fired_at, None, 100)
        .await
        .unwrap()
        .found
        .pop()
        .unwrap();
    let replacement_at = fired_at + Duration::seconds(1);
    let mut replace = completion_inline_tests::completion(&next, false);
    replace.now = runtime.clock.now();
    replace.request.received_at = replace.now;
    replace.commands = vec![
        WorkflowCommand::CancelTimer {
            timer_id: "reused".into(),
        },
        WorkflowCommand::StartTimer {
            timer_id: "reused".into(),
            fire_at: replacement_at,
        },
    ];
    runtime.complete_workflow_task(replace).await.unwrap();
    let before = store.load_run(run).await.unwrap();
    let history_before = store.read_history_to_end(run, 0).await.unwrap();
    let submitted = runtime
        .submit(
            run,
            crate::scanner::command_for_due_timer(captured.clone(), fired_at),
        )
        .await;
    assert!(
        submitted.is_err(),
        "captured listing must not fire a replacement timer early"
    );
    let error = submitted.unwrap_err();
    assert!(
        matches!(error.downcast_ref::<crate::lane::KernelRejected>(),
        Some(crate::lane::KernelRejected(tokeira_kernel::Reject::UnknownTimer(id))) if id == "reused")
    );
    assert!(
        !crate::scanner::settle_failed_due_timer(
            store.as_ref(),
            Some(ShardId(0)),
            &captured,
            &error
        )
        .await
    );
    assert_eq!(store.load_run(run).await.unwrap(), before);
    assert_eq!(
        store.read_history_to_end(run, 0).await.unwrap(),
        history_before
    );
    let rows = store
        .list_due_timers_for_shard(ShardId(0), replacement_at, None, 100)
        .await
        .unwrap()
        .found;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].fire_at, replacement_at);
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    crate::scanner::scan_due_timers_once_for_shard(
        store.as_ref(),
        ShardId(0),
        &TimerScannerConfig::default(),
        runtime.clock.now(),
        |due, now| {
            let runtime = &runtime;
            async move {
                runtime
                    .submit(run, crate::scanner::command_for_due_timer(due, now))
                    .await
                    .map(|_| ())
            }
        },
    )
    .await;
    let history = store.read_history_to_end(run, 0).await.unwrap();
    let fired: Vec<_> = history
        .iter()
        .filter(|event| {
            matches!(&event.kind,
        HistoryEventKind::TimerFired { timer_id, .. } if timer_id == "reused")
        })
        .collect();
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].happened_at, replacement_at);
    let LoadedRun::Existing(state) = store.load_run(run).await.unwrap() else {
        panic!("run");
    };
    assert!(!state.timers.contains_key("reused"));
    assert!(
        store
            .list_due_timers_for_shard(ShardId(0), replacement_at, None, 100)
            .await
            .unwrap()
            .found
            .is_empty()
    );
    discovery_tests::stop(&runtime).await;
}

#[tokio::test(start_paused = true)]
async fn microsecond_timer_row_fires_current_timer_once() {
    let (store, runtime) = fixture().await;
    let request = start(&runtime, false);
    let run = request.run_key;
    let queue = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    runtime.start_workflow(request).await.unwrap();
    let first = runtime
        .poll_workflow_task(
            queue,
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .unwrap();
    let mut complete = completion_inline_tests::completion(&first, false);
    complete.now = runtime.clock.now();
    complete.request.received_at = complete.now;
    let fire_at = complete.now + Duration::milliseconds(200) + Duration::nanoseconds(789);
    complete.commands = vec![WorkflowCommand::StartTimer {
        timer_id: "precision".into(),
        fire_at,
    }];
    runtime.complete_workflow_task(complete).await.unwrap();
    let mut row = store
        .list_due_timers_for_shard(ShardId(0), fire_at, None, 100)
        .await
        .unwrap()
        .found
        .pop()
        .unwrap();
    assert_eq!(row.fire_at, fire_at);
    // DSQL's dispatch timestamp retains microseconds while the run keeps nanoseconds.
    row.fire_at = fire_at
        .replace_nanosecond(fire_at.nanosecond() / 1_000 * 1_000)
        .unwrap();
    assert!(row.fire_at < fire_at);
    tokio::time::advance(std::time::Duration::try_from(row.fire_at - runtime.clock.now()).unwrap())
        .await;
    let fired_at = runtime.clock.now();
    assert_eq!(fired_at, row.fire_at);
    runtime
        .submit(
            run,
            crate::scanner::command_for_due_timer(row.clone(), fired_at),
        )
        .await
        .expect("a current timer must fire at its microsecond row timestamp");
    let history = store.read_history_to_end(run, 0).await.unwrap();
    let fired: Vec<_> = history
        .iter()
        .filter(|event| {
            matches!(&event.kind,
        HistoryEventKind::TimerFired { timer_id, .. } if timer_id == "precision")
        })
        .collect();
    assert_eq!(fired.len(), 1);
    assert_eq!(fired[0].happened_at, fired_at);
    let after = store.load_run(run).await.unwrap();
    let LoadedRun::Existing(state) = &after else {
        panic!("run");
    };
    assert!(!state.timers.contains_key("precision"));
    assert!(
        store
            .list_due_timers_for_shard(ShardId(0), fire_at, None, 100)
            .await
            .unwrap()
            .found
            .is_empty()
    );
    let duplicate = runtime
        .submit(run, crate::scanner::command_for_due_timer(row, fired_at))
        .await
        .unwrap_err();
    assert!(
        matches!(duplicate.downcast_ref::<crate::lane::KernelRejected>(),
        Some(crate::lane::KernelRejected(tokeira_kernel::Reject::UnknownTimer(id))) if id == "precision")
    );
    assert_eq!(store.load_run(run).await.unwrap(), after);
    assert_eq!(store.read_history_to_end(run, 0).await.unwrap(), history);
    discovery_tests::stop(&runtime).await;
}
