//! What becomes of the workflows if the server ends, and if the store can't be reached for a while.

use std::cmp::Reverse;

use tokeira_kernel::WORKFLOW_START_DELAY_TIMER_ID;
use tokeira_runtime::{UpdateWaitPolicy, WorkflowClosing, retry::ActivityFailure};
use tokeira_types::Uuid;
use tokio::{
    runtime::Handle,
    task::{JoinSet, yield_now},
};

use super::*;
use crate::{
    matching::queue_id,
    testing::workflows::{complete_workflow, payload, schedule_activity, signal, start_request},
};

/// The queue of a workflow whose tasks don't stand behind those of others.
const OWN_QUEUE: &str = "own-queue";

impl Server {
    /// Start a workflow that has a second to do its work in.
    async fn begin_with_a_second(&self, workflow_id: &str) {
        let start = StartRequest {
            workflow_run_timeout: Some(time::Duration::seconds(1)),
            ..start_request(workflow_id, RUN, self.now())
        };
        self.send(start).await.unwrap();
    }

    /// Start [`WORKFLOW`], which waits for nothing but its end in `timeout`.
    async fn begin_with_an_end(&self, timeout: time::Duration) {
        let start = StartRequest {
            workflow_run_timeout: Some(timeout),
            task_queue: TaskQueueName(OWN_QUEUE.into()),
            ..self.start_request()
        };
        self.send(start).await.unwrap();
        self.own_task().await;
        self.complete(Vec::new()).await;
    }

    async fn own_task(&self) -> StartedWorkflowTask {
        task_of(self.poll_at(OWN_QUEUE, Duration::from_secs(2)).await)
    }
}

async fn a_restart_brings_everything_back(tail: TailBound) {
    let server = Server::of(tail);
    server.begin().await;
    server.task().await;
    let timer = WorkflowCommand::StartTimer {
        timer_id: "t1".into(),
        fire_at: server.now() + time::Duration::seconds(60),
    };
    server.complete(vec![schedule_activity(), timer]).await;
    let waits = start_request("waits-for-a-worker", RUN, server.now());
    server.send(waits).await.unwrap();

    let runs = [WORKFLOW, "waits-for-a-worker"].map(|id| run_key(id, RUN));
    let all = async |server: &Server| {
        let mut all = Vec::new();
        for run in runs {
            let history = server.history(run, 0, usize::MAX).await.unwrap();
            all.push((server.load_run(run).await.unwrap(), history));
        }
        all
    };
    let before = all(&server).await;
    let server = server.restarted().await;
    assert_eq!(all(&server).await, before);

    assert_eq!(server.task().await.run_key, runs[1]);
    let terminate = server.terminate_request("terminate");
    server.terminate(runs[1], terminate).await.unwrap();
    assert_eq!(server.activity_task().await.unwrap().run_key, runs[0]);
    // The timer that was set before the restart.
    time_passes(Duration::from_secs(60)).await;
    assert_eq!(server.task().await.run_key, runs[0]);
    let events = server.kinds().await;
    assert!(events.iter().any(|it| it == "TimerFired"), "{events:?}");
}

#[tokio::test(start_paused = true)]
async fn a_restart_changes_nothing_and_brings_back_what_waits() {
    for tail in TAILS {
        a_restart_brings_everything_back(tail).await;
    }
}

// The kernel keeps a run's delayed first task as a timer with this name. A workflow can give the
// same one to a timer of its own, and v1.32.0 takes any that isn't empty (`validateTimerScheduleAttributes`,
// `command_attr_validator.go:141-163`, `timer_queue_active_task_executor.go:142-188 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_timer_can_have_the_name_of_the_start_delay() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let timer = WorkflowCommand::StartTimer {
        timer_id: WORKFLOW_START_DELAY_TIMER_ID.into(),
        fire_at: server.now() + time::Duration::seconds(1),
    };
    server.complete(vec![timer]).await;
    let server = server.restarted().await;
    server.task().await;
    let fired = ["TimerFired", "WorkflowTaskScheduled", "WorkflowTaskStarted"];
    assert_eq!(server.kinds().await[5..], fired);
}

// Many tasks can wait at a start. Some of the runs have a deadline as well, the last one the
// earliest, and some of the tasks have come with one append.
async fn tasks_come_back_in_order(tail: TailBound) {
    let server = Server::of(tail);
    let mut ids = ids_in(log_of(WORKFLOW), 21);
    let live = ids.pop().unwrap();
    let (alone, together) = ids.split_at_mut(10);
    // So the order of the runs is another one than that of their tasks.
    together.sort_by_key(|id| Reverse(run_key(id, RUN)));
    let start = |id: &str, minutes: Option<i64>| StartRequest {
        workflow_run_timeout: minutes.map(time::Duration::minutes),
        ..start_request(id, RUN, server.now())
    };
    for (n, id) in (0..).zip(&*alone) {
        let ends = (n % 3 == 2).then_some(60 - n);
        server.send(start(id, ends)).await.unwrap();
        time_passes(Duration::from_millis(100)).await;
    }
    server.takes_time.store(true, Ordering::Relaxed);
    let mut sent = JoinSet::new();
    for id in &*together {
        let (fast, start) = (server.fast.clone(), start(id, None));
        sent.spawn(async move { fast.start(start, None, None).await.unwrap() });
        time_passes(Duration::from_millis(1)).await;
    }
    assert_eq!(sent.join_all().await.len(), together.len());
    // Its task is still the oldest.
    let signal = signal_request("late", server.now());
    server.signal(run_key(&ids[0], RUN), signal).await.unwrap();
    let server = server.restarted().await;
    server.ready().await.unwrap();
    // This one comes while the others are still on their way back.
    let start = start_request(&live, RUN, server.now());
    server.send(start).await.unwrap();
    ids.push(live);
    server.hands_out(QUEUE, TaskKind::Workflow, ids.len()).await;
    for id in &ids {
        assert_eq!(server.task().await.workflow_id.0, *id);
    }
}

#[tokio::test(start_paused = true)]
async fn the_tasks_that_have_waited_the_longest_come_first_after_a_restart() {
    for tail in TAILS {
        tasks_come_back_in_order(tail).await;
    }
}

// A run can have several tasks, and other runs can have added theirs between them.
async fn activities_come_back_in_order(tail: TailBound) {
    let server = Server::of(tail);
    let schedules = async |id: &str, activity: &str| {
        let mut command = schedule_activity();
        if let WorkflowCommand::ScheduleActivity { activity_id, .. } = &mut command {
            *activity_id = activity.into();
        }
        server.complete_run(run_key(id, RUN), vec![command]).await;
        time_passes(Duration::from_millis(100)).await;
    };
    let ids = ids_in(log_of(WORKFLOW), 3);
    for (id, activity) in ids.iter().zip(["again", "first", "second"]) {
        let start = start_request(id, RUN, server.now());
        server.send(start).await.unwrap();
        schedules(id, activity).await;
        if activity == "again" {
            let started = server.activity_task().await.unwrap();
            let failed = server.fail_activity(
                Attempt::Token(started.token),
                payload("boom"),
                ActivityFailure::default(),
                None,
                Some(worker()),
                request("fail", server.now()),
            );
            failed.await.unwrap();
        }
    }
    let signal = signal_request("nudge", server.now());
    server.signal(run_key(&ids[1], RUN), signal).await.unwrap();
    schedules(&ids[1], "third").await;
    // The second attempt is due after a second.
    server.hands_out(QUEUE, TaskKind::Activity, 3).await;
    time_passes(Duration::from_secs(1)).await;
    server.hands_out(QUEUE, TaskKind::Activity, 4).await;

    let server = server.restarted().await;
    server.ready().await.unwrap();
    server.hands_out(QUEUE, TaskKind::Activity, 4).await;
    let ages = server.task_queue_stats(&queue_of(QUEUE, TaskKind::Activity), false);
    let oldest = ages.values().map(|band| band.oldest_age).max();
    assert!(oldest > Some(Duration::from_secs(1)), "{oldest:?}");
    for activity in ["first", "second", "third", "again"] {
        let started = server.activity_task().await.unwrap();
        assert_eq!(started.activity_id, activity);
    }
}

#[tokio::test(start_paused = true)]
async fn the_activities_of_all_runs_come_back_in_the_order_in_which_they_were_added() {
    for tail in TAILS {
        activities_come_back_in_order(tail).await;
    }
}

// Nobody asks for it, and hundreds have waited longer.
#[tokio::test(start_paused = true)]
async fn a_deadline_that_passed_while_no_server_ran_is_done_at_once() {
    let server = Server::new();
    let day = time::Duration::days(1);
    server.begin_others(log_of(WORKFLOW), 200, day).await;
    server.begin_with_an_end(time::Duration::seconds(5)).await;
    let run = run_key(WORKFLOW, RUN);
    server.logs().shut_down().await;
    let Server { store, clock, .. } = server;
    tokio::time::advance(Duration::from_secs(3600)).await;

    let server = Server::on(store, clock);
    let mut history = server.waits.receiver(run, 4).await;
    server.ready().await.unwrap();
    let began = Instant::now();
    history.changed().await.unwrap();
    assert_eq!(server.status().await, ExecutionStatus::TimedOut);
    assert_eq!(began.elapsed(), Duration::ZERO);
}

// How soon the first deadline is done doesn't depend on how many others there are. The clock stands
// still meanwhile, so this counts how often everybody else had a turn.
#[tokio::test(start_paused = true)]
async fn the_first_deadline_and_the_first_task_wait_for_no_other_workflow() {
    for others in [10, 200] {
        let server = Server::new();
        let waits = start_request("waits-for-a-worker", RUN, server.now());
        server.send(waits).await.unwrap();
        let soon = time::Duration::seconds(5);
        server.begin_with_an_end(soon).await;
        for log in 0..LOGS {
            let day = time::Duration::days(1);
            server.begin_others(log, others, day).await;
        }
        server.logs().shut_down().await;
        let Server { store, clock, .. } = server;
        tokio::time::advance(Duration::from_secs(3600)).await;

        let server = Server::on(store, clock);
        server.ready().await.unwrap();
        let has_a_task = || server.waiting(QUEUE, TaskKind::Workflow) == 1;
        let mut waited = 0;
        while server.status().await == ExecutionStatus::Running || !has_a_task() {
            waited += 1;
            assert!(waited < 100, "{others} others in each log were first");
            yield_now().await;
        }
        if others > 100 {
            let through = server.waiting(OTHERS, TaskKind::Workflow);
            assert!(through < others * usize::from(LOGS));
        }
    }
}

// Each of them gets a job of its own, and everybody else has a turn while they begin.
#[tokio::test(start_paused = true)]
async fn deadlines_that_are_due_together_begin_a_few_at_a_time() {
    let server = Server::new();
    let mut runs = Vec::new();
    for log in 0..LOGS {
        let soon = time::Duration::seconds(5);
        runs.extend(server.begin_others(log, 50, soon).await);
    }
    turns().await;
    let tasks = || Handle::current().metrics().num_alive_tasks();
    let (mut before, mut most) = (tasks(), 0);
    tokio::time::advance(Duration::from_secs(5)).await;
    for run in runs {
        for turn in 0.. {
            most = most.max(tasks().saturating_sub(before));
            before = tasks();
            let status = server.state_of(run).await.status;
            if status == ExecutionStatus::TimedOut {
                break;
            }
            assert!(turn < 10_000, "a deadline is never done");
            yield_now().await;
        }
    }
    // Those that have their turn begin a task for their change as well.
    assert!((1..=64).contains(&most), "{most} began at once");
}

// A start doesn't wait until all runs have their deadlines and tasks back, so a call can come
// before that. It is answered as after it, and what it changes counts.
#[tokio::test(start_paused = true)]
async fn a_run_answers_before_it_is_back_as_it_does_afterwards() {
    let server = Server::new();
    // Sooner than anything that this one waits for.
    let sooner = time::Duration::seconds(4);
    server.begin_others(log_of(WORKFLOW), 200, sooner).await;
    server.begin_with_an_end(time::Duration::seconds(60)).await;
    let run = run_key(WORKFLOW, RUN);
    let admits = async |update_id| {
        let call = UpdateCall {
            policy: UpdateWaitPolicy::Admitted,
            ..server.update_call(update_id)
        };
        server.update(run, call).await.unwrap();
    };
    admits("accepted").await;
    server.own_task().await;
    let accept = server.accept("accepted").await;
    server.complete(vec![accept]).await;
    admits("admitted").await;
    let server = server.restarted().await;
    let run_id = RunId(Uuid::from_u128(RUN));
    let key = execution_key(NAMESPACE_ID, &WorkflowId(WORKFLOW.into()), run_id);
    let seen = async || {
        let mut updates = Vec::new();
        for update_id in ["accepted", "admitted"] {
            let (policy, now) = (UpdateWaitPolicy::Admitted, Duration::ZERO);
            let update = server.wait_for_update(run, update_id, policy, now).await;
            updates.push(update.map_err(|error| error.to_string()));
        }
        let history = server.history(run, 0, usize::MAX).await.unwrap();
        (server.load_run(run).await.unwrap(), history, updates)
    };
    let is_back = || server.engine.armed_timer(&key).is_some();

    server.ready().await.unwrap();
    let before = seen().await;
    assert!(!is_back());
    assert!(before.0.as_ref().unwrap().0.admitted_updates.is_empty());
    assert!(
        before.2[0].is_ok() && before.2[1].is_err(),
        "{:?}",
        before.2
    );
    while !is_back() {
        yield_now().await;
    }
    assert_eq!(seen().await, before);

    // The next server gets a signal before the run is back.
    let server = server.restarted().await;
    server.ready().await.unwrap();
    server.nudge("nudge").await;
    let answered = server.run().await;
    assert!(answered.pending_workflow_task.is_some());
    server.own_task().await;
    // No time has passed until now.
    time_passes(Duration::from_secs(59)).await;
    assert_eq!(server.status().await, ExecutionStatus::Running);
    server.times_out(WORKFLOW).await;
}

// v1.32.0 knows only in memory that a run is about to close (`workflowCloseAttempted`,
// `mutable_state_impl.go @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_restart_forgets_what_v1_32_0_has_only_in_memory() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    server.nudge("signal-1").await;
    let closes = async |server: &Server| server.try_complete(vec![complete_workflow()]).await;
    closes(&server).await.unwrap_err();
    server.task().await;
    let new = || signal_request("signal-2", server.now());
    let run = run_key(WORKFLOW, RUN);
    let error = server.signal(run, new()).await.unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");

    let signal = new();
    let events = server.kinds().await;
    let server = server.restarted().await;
    assert_eq!(server.kinds().await, events);
    server.signal(run, signal).await.unwrap();
    // The worker still has its task, and the signal comes first now.
    closes(&server).await.unwrap_err();
    server.task().await;
    closes(&server).await.unwrap();
}

// Nothing here looks at the store or at a clock without a reason.
#[tokio::test(start_paused = true)]
async fn an_idle_fast_path_doesnt_call_the_store() {
    let server = Server::new();
    server.begin_and_wait().await;
    let server = server.restarted().await;
    server.ready().await.unwrap();
    turns().await;
    let calls = server.calls.load(Ordering::Relaxed);
    time_passes(Duration::from_secs(12 * 60 * 60)).await;
    assert_eq!(server.calls.load(Ordering::Relaxed), calls);
    server.nudge("nudge").await;
    // An append is one call.
    assert_eq!(server.calls.load(Ordering::Relaxed), calls + 1);
}

// Everything that falls due during an outage is done after it, and nobody hears of it before.
#[tokio::test(start_paused = true)]
async fn deadlines_that_fall_due_while_the_store_is_away_are_done_after_that() {
    let server = Server::new();
    let ids: Vec<_> = (0..40).map(|n| format!("workflow-{n}")).collect();
    for id in &ids {
        server.begin_with_a_second(id).await;
    }
    server.log_down.store(EVERY_LOG, Ordering::Relaxed);
    let history = server.waits.receiver(run_key(&ids[0], RUN), 2).await;
    // Nobody knows whether these appends came through, so their callers wait. What comes to the
    // same logs after them is refused.
    let mut in_doubt = JoinSet::new();
    for id in &ids {
        let start = start_request(&format!("other-{id}"), RUN, server.now());
        let fast = server.fast.clone();
        in_doubt.spawn(async move { fast.start(start, None, None).await.unwrap() });
    }
    time_passes(Duration::from_secs(600)).await;
    assert!(in_doubt.try_join_next().is_none());
    for id in &ids {
        let status = server.state_of(run_key(id, RUN)).await.status;
        assert_eq!(status, ExecutionStatus::Running);
    }
    assert!(!history.has_changed().unwrap());

    server.log_down.store(LOGS, Ordering::Relaxed);
    // The longest pause of a deadline is five seconds, and so is the one of the writer.
    let all = async {
        for id in &ids {
            server.times_out(id).await;
        }
    };
    let in_time = timeout(Duration::from_secs(11), all).await;
    assert!(in_time.is_ok(), "some have waited for too long");
    assert!(history.has_changed().unwrap());
    assert_eq!(in_doubt.join_all().await.len(), ids.len());
}

impl Server {
    /// The run of `workflow_id` ends because its time is over, and that is known within ten
    /// seconds.
    async fn times_out(&self, workflow_id: &str) {
        let run = run_key(workflow_id, RUN);
        let ends = async {
            loop {
                let state = self.state_of(run).await;
                if !state.is_open() {
                    return state.status;
                }
                let mut history = self.waits.receiver(run, state.last_event_id).await;
                history.changed().await.unwrap();
            }
        };
        let status = timeout(Duration::from_secs(10), ends).await;
        let status = status.expect("nobody has heard of the end");
        assert_eq!(status, ExecutionStatus::TimedOut, "{workflow_id}");
    }
}

// The answer to the first append gets lost, and the log can't be read either. So nobody knows for
// how long the deadlines in it wait. There are more of them than are done at once.
#[tokio::test(start_paused = true)]
async fn a_deadline_that_is_in_doubt_holds_up_none_of_another_log() {
    let server = Server::new();
    let (away, there) = (ids_in(0, 40), ids_in(1, 1));
    for id in &away {
        server.begin_with_a_second(id).await;
    }
    time_passes(Duration::from_millis(500)).await;
    server.begin_with_a_second(&there[0]).await;
    server.log_down.store(0, Ordering::Relaxed);
    server.times_out(&there[0]).await;
    for id in &away {
        let status = server.state_of(run_key(id, RUN)).await.status;
        assert_eq!(status, ExecutionStatus::Running);
    }
    server.log_down.store(LOGS, Ordering::Relaxed);
    server.times_out(away.last().unwrap()).await;
}

// These runs have called others, and don't end before they know how that went. The runs that they
// have called are in a log that is away.
#[tokio::test(start_paused = true)]
async fn a_run_that_can_not_end_yet_holds_up_no_deadline_of_its_own_log() {
    let server = Server::new();
    let (target, callers) = (ids_in(0, 1), ids_in(1, 41));
    let (last, callers) = callers.split_last().unwrap();
    let start = start_request(&target[0], RUN, server.now());
    server.send(start).await.unwrap();
    server.task().await;
    server.log_down.store(0, Ordering::Relaxed);
    for id in callers {
        server.begin_with_a_second(id).await;
        let run = run_key(id, RUN);
        server
            .complete_run(run, vec![signal(&target[0], None, false)])
            .await;
    }
    time_passes(Duration::from_millis(500)).await;
    server.begin_with_a_second(last).await;
    server.times_out(last).await;
    let status = server.state_of(run_key(&callers[0], RUN)).await.status;
    assert_eq!(status, ExecutionStatus::Running);
    server.log_down.store(LOGS, Ordering::Relaxed);
    server.times_out(&callers[0]).await;
}

// As above, and the activity of the run goes on. Each of its heartbeats is a change of a run whose
// end is overdue.
#[tokio::test(start_paused = true)]
async fn a_run_that_can_not_end_yet_waits_for_its_end_only_once() {
    let server = Server::new();
    let (target, callers) = (ids_in(0, 1), ids_in(1, 2));
    let [caller, other] = [0, 1].map(|n| run_key(&callers[n], RUN));
    let start = start_request(&target[0], RUN, server.now());
    server.send(start).await.unwrap();
    server.task().await;
    server.log_down.store(0, Ordering::Relaxed);
    server.begin_with_a_second(&callers[0]).await;
    let calls = vec![signal(&target[0], None, false), schedule_activity()];
    server.complete_run(caller, calls).await;
    let activity = server.activity_task().await.unwrap();
    // The end is overdue, and its job waits for the call to the target.
    sleep(Duration::from_millis(1_500)).await;
    server.has_under_way(&callers[0], 2).await;
    let goes_on = async || {
        for _ in 0..20 {
            let attempt = Attempt::Token(activity.token.clone());
            let progress = Some(payloads("progress"));
            let heard = server.record_heartbeat(attempt, progress, None).await;
            heard.unwrap();
            turns().await;
            assert_eq!(server.jobs.of(caller), (1, 1), "one job, the first one");
        }
        assert!(server.state_of(caller).await.is_open());
    };
    goes_on().await;
    // Now the end is refused, and tried again after a while.
    sleep(Duration::from_secs(9)).await;
    goes_on().await;

    server.begin_with_a_second(&callers[1]).await;
    server.times_out(&callers[1]).await;
    assert!(server.state_of(caller).await.is_open());
    server.log_down.store(LOGS, Ordering::Relaxed);
    server.times_out(&callers[0]).await;
    nothing_follows().await;
    for run in [caller, other] {
        assert_eq!(server.count_of(run, "WorkflowExecutionTimedOut").await, 1);
    }
    assert_eq!(server.jobs.of(caller), (1, 0), "it has ended with the run");
}

// The store has the change, and its answer gets lost. The writer reads the log, finds what it has
// written, and the change counts with everything that belongs to it. Nobody restarts the server or
// calls it again for that run.
#[tokio::test(start_paused = true)]
async fn a_deadline_that_was_stored_without_an_answer_is_kept() {
    let loses_the_next_answer = |server: &Server| {
        assert!(!server.loses_only_an_answer.swap(true, Ordering::Relaxed));
        server.calls.load(Ordering::Relaxed)
    };
    // The write was sent once, its answer got lost, and then the log was read.
    let has_read_the_log = |server: &Server, before: usize| {
        assert!(!server.loses_only_an_answer.load(Ordering::Relaxed));
        assert_eq!(server.calls.load(Ordering::Relaxed), before + 2);
    };
    // The event that the deadline has brought came at that time.
    let comes = async |server: &Server, kind: &str, began: OffsetDateTime, after: i64| {
        server.has(run_key(WORKFLOW, RUN), kind).await;
        let kinds = server.kinds().await;
        let found = kinds.iter().rposition(|it| it == kind).unwrap();
        let event = server.event(run_key(WORKFLOW, RUN), found as i64 + 1).await;
        let late = event.happened_at - began - time::Duration::seconds(after);
        assert!(
            !late.is_negative() && late <= time::Duration::milliseconds(2),
            "{kind} came {late} too late"
        );
    };

    // The start of a workflow task, which has ten seconds.
    let server = Server::new();
    server.begin().await;
    let calls = loses_the_next_answer(&server);
    server.task().await;
    has_read_the_log(&server, calls);
    let began = server.now();
    comes(&server, "WorkflowTaskTimedOut", began, 10).await;

    // The start of an activity, which has thirty seconds and one attempt.
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let mut activity = schedule_activity();
    if let WorkflowCommand::ScheduleActivity { retry_policy, .. } = &mut activity {
        *retry_policy = None;
    }
    server.complete(vec![activity]).await;
    let calls = loses_the_next_answer(&server);
    server.activity_task().await.unwrap();
    has_read_the_log(&server, calls);
    let began = server.now();
    comes(&server, "ActivityTaskTimedOut", began, 30).await;

    // A new workflow, which has a second.
    let server = Server::new();
    server.ready().await.unwrap();
    let calls = loses_the_next_answer(&server);
    server.begin_with_a_second(WORKFLOW).await;
    // It has asked for the row of its workflow ID before that.
    has_read_the_log(&server, calls + 1);
    let began = server.now();
    comes(&server, "WorkflowExecutionTimedOut", began, 1).await;
}

// The client goes away while its start is on its way to the store. The start counts all the same,
// and so does what follows from it.
#[tokio::test(start_paused = true)]
async fn a_start_counts_also_if_its_client_has_gone() {
    let server = Server::new();
    server.ready().await.unwrap();
    server.log_down.store(EVERY_LOG, Ordering::Relaxed);
    let (fast, start) = (server.fast.clone(), server.start_request());
    let client = tokio::spawn(async move { fast.start(start, None, None).await });
    turns().await;
    assert_eq!(server.logs().sent(log_of(WORKFLOW)), 1);
    let run = run_key(WORKFLOW, RUN);
    assert!(server.load_run(run).await.unwrap().is_none());
    client.abort();
    assert!(client.await.unwrap_err().is_cancelled());
    server.log_down.store(LOGS, Ordering::Relaxed);
    assert_eq!(server.task().await.run_key, run);
}

// The client goes away while its signal still waits for an append of its log. So the signal isn't
// made, and the workflow is free for the next one.
#[tokio::test(start_paused = true)]
async fn a_signal_whose_client_has_gone_before_it_was_sent_is_not_made() {
    let server = Server::new();
    let ids = ids_in(0, 2);
    for id in &ids {
        let start = start_request(id, RUN, server.now());
        server.send(start).await.unwrap();
    }
    let send = |id: &str, request: &str| {
        let (fast, run) = (server.fast.clone(), run_key(id, RUN));
        let signal = signal_request(request, server.now());
        tokio::spawn(async move { fast.signal(run, signal).await })
    };
    server.down.store(true, Ordering::Relaxed);
    let calls = server.calls.load(Ordering::Relaxed);
    let first = send(&ids[0], "first");
    server.calls_after(calls).await;
    let sent = server.logs().sent(0);
    let gone = send(&ids[1], "gone");
    server.sends_after(0, sent).await;
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());
    server.down.store(false, Ordering::Relaxed);
    first.await.unwrap().unwrap();
    let last = send(&ids[1], "last");
    last.await.unwrap().unwrap();
    assert_eq!(server.state_of(run_key(&ids[1], RUN)).await.signal_count, 1);
}

#[tokio::test(start_paused = true)]
async fn a_server_that_stops_says_so_to_everybody_who_waits() {
    let server = Server::new();
    server.ready().await.unwrap();
    let fast = server.fast.clone();
    let poll = tokio::spawn(async move {
        let queue = queue_of(QUEUE, TaskKind::Workflow);
        let (wait, never) = (Duration::from_secs(60), std::future::pending());
        fast.poll_workflow_task(&queue, false, worker(), wait, never)
            .await
    });
    let queue = queue_id(&queue_of(QUEUE, TaskKind::Workflow));
    soon("the poll", || server.matching.has_poller(&queue)).await;
    let began = Instant::now();
    server.logs().shut_down().await;
    let polled = poll.await.unwrap().map(drop);
    let started = server.send(server.start_request()).await.map(drop);
    for answer in [polled, started] {
        let error = answer.unwrap_err();
        let status = error.downcast_ref::<tonic::Status>().unwrap();
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
    }
    assert_eq!(began.elapsed(), Duration::ZERO);
}
