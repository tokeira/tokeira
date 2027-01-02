//! How a poll gets a task, and that no task is lost if its worker goes away, if its start is refused
//! or if the store doesn't answer.

use std::{future::poll_fn, pin::pin, task::Poll};

use tokeira_runtime::scope_poll_match;
use tokeira_types::{BuildId, DeploymentId};
use tokio::task::yield_now;

use super::*;
use crate::testing::workflows::{schedule_activity, start_request};

impl Server {
    /// The run is sticky for a worker that polls its own queue, and nobody has a task of it.
    async fn begin_sticky(&self, window: Duration) {
        self.begin().await;
        self.task().await;
        self.sticky_worker_polls().await;
        self.complete_sticky(window).await;
    }

    /// How many tasks wait in a queue.
    pub(super) fn waiting(&self, queue: &str, kind: TaskKind) -> usize {
        let stats = self.task_queue_stats(&queue_of(queue, kind), false);
        stats.values().map(|band| band.count).sum()
    }

    /// Give the server turns until so many tasks wait in a queue. That takes it no step of the
    /// store and no time of a paused clock, so only real time can end this if some are lost.
    pub(super) async fn hands_out(&self, queue: &str, kind: TaskKind, tasks: usize) {
        let begun = std::time::Instant::now();
        while self.waiting(queue, kind) < tasks {
            assert!(
                begun.elapsed() < Duration::from_secs(60),
                "{} of {tasks} tasks never come",
                tasks - self.waiting(queue, kind)
            );
            yield_now().await;
        }
    }
}

// `matching_engine.go:701-714 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_sticky_poll_gets_nothing_from_the_normal_queue() {
    let server = Server::new();
    server.begin().await;
    server.sticky_worker_polls().await;
    assert!(!server.task().await.is_sticky_match);
}

#[tokio::test(start_paused = true)]
async fn the_next_task_of_a_sticky_run_goes_to_its_worker() {
    let server = Server::new();
    server.begin().await;
    let first = server.task().await;
    server.sticky_worker_polls().await;
    server.complete_sticky(Duration::from_secs(10)).await;
    server.nudge("nudge").await;
    let task = task_of(server.poll_at(STICKY, Duration::from_secs(5)).await);
    assert!(task.is_sticky_match);
    assert_eq!(task.previous_started_event_id, first.token.started_event_id);
    assert!(server.is_sticky().await);
}

// `StickyWorkerUnavailable`, `transfer_queue_active_task_executor.go:343-370`,
// `recordworkflowtaskstarted/api.go:114-136 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn without_a_sticky_worker_the_task_goes_to_the_normal_queue() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    server.complete_sticky(Duration::from_secs(10)).await;
    server.nudge("nudge").await;
    assert!(server.is_sticky().await, "until a worker starts the task");
    assert!(!server.task().await.is_sticky_match);
    assert!(!server.is_sticky().await);
}

// The task was in the queue of the sticky worker. The next server knows of no poll there, so another
// worker gets the task at once and not only when its time in that queue is over
// (`matching_engine.go:597-603`, `transfer_queue_active_task_executor.go:347-370 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn the_task_of_a_sticky_run_goes_to_the_normal_queue_after_a_restart() {
    let server = Server::new();
    server.begin_sticky(Duration::from_secs(60)).await;
    server.nudge("nudge").await;
    server.hands_out(STICKY, TaskKind::Workflow, 1).await;
    let server = server.restarted().await;
    assert!(server.is_sticky().await);
    assert!(!server.task().await.is_sticky_match);
    assert!(!server.is_sticky().await);
    let timed_out = server.count_of(run_key(WORKFLOW, RUN), "WorkflowTaskTimedOut");
    assert_eq!(timed_out.await, 0);
}

// `ObsoleteMatchingTask`, `recordworkflowtaskstarted/api.go:138-149 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_task_that_a_reset_leaves_in_the_sticky_queue_times_out_to_the_normal_one() {
    let server = Server::new();
    server.begin_sticky(Duration::from_secs(1)).await;
    server.nudge("nudge").await;
    let run = run_key(WORKFLOW, RUN);
    server.reset_sticky_task_queue(run).await.unwrap();
    assert!(!server.is_sticky().await);
    let sticky = server.poll_at(STICKY, Duration::from_millis(300)).await;
    assert!(sticky.is_none(), "{sticky:?}");
    assert!(!server.task().await.is_sticky_match);
    let events = server.kinds().await;
    assert!(events.iter().any(|it| it == "WorkflowTaskTimedOut"));
}

// `resetstickytaskqueue/api.go:34-45 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn the_end_of_a_stickiness_changes_only_a_run_that_has_one() {
    let server = Server::new();
    server.begin_and_wait().await;
    let run = run_key(WORKFLOW, RUN);
    let before = server.run().await;
    server.reset_sticky_task_queue(run).await.unwrap();
    assert_eq!(server.run().await, before);
    let terminate = server.terminate_request("terminate");
    server.terminate(run, terminate).await.unwrap();
    let error = server.reset_sticky_task_queue(run).await.unwrap_err();
    assert!(is_closed(&error, ExecutionStatus::Terminated), "{error:?}");
}

// `workflow_handler.go:3051-3061 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn the_tasks_of_a_worker_that_shuts_down_go_to_the_normal_queue() {
    let server = Server::new();
    server.begin_sticky(Duration::from_secs(30)).await;
    server.unload_sticky_task_queue(NAMESPACE_ID, STICKY);
    server.nudge("nudge").await;
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    assert!(!server.task().await.is_sticky_match);
    assert!(!server.is_sticky().await);
}

// A queue without versions can't answer a worker that has one.
#[tokio::test(start_paused = true)]
async fn a_poll_with_a_version_is_refused() {
    let server = Server::new();
    server.begin().await;
    let versioned = |task_kind| QueueKey {
        deployment: Some(DeploymentId("deployment".into())),
        build_id: Some(BuildId("v1".into())),
        ..queue_of(QUEUE, task_kind)
    };
    let (wait, never) = (Duration::from_secs(2), std::future::pending);
    let workflows = versioned(TaskKind::Workflow);
    let polled = server.poll_workflow_task(&workflows, false, worker(), wait, never());
    let error = polled.await.unwrap_err();
    assert!(lacks(&error, "worker versioning"), "{error:?}");
    let activities = versioned(TaskKind::Activity);
    let polled = server.poll_activity_task(&activities, worker(), wait, never());
    let error = polled.await.unwrap_err();
    assert!(lacks(&error, "worker versioning"), "{error:?}");
}

// `completeTask`, `pri_task_reader.go:111 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_task_that_no_poll_waited_for_counts_as_waiting_until_it_has_started() {
    let server = Server::new();
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 0);
    server.begin().await;
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    let poll_started = Instant::now();
    tokio::time::advance(Duration::from_secs(1)).await;
    let (_, matched) = scope_poll_match(None, server.task()).await;
    let queue = queue_of(QUEUE, TaskKind::Workflow);
    let matched = matched.expect("the poll has got a task");
    let decision = server.poller_scaling_decision(&queue, &matched, poll_started, 1);
    assert_eq!(decision, Some(-1));
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 0);
}

// Only the root partition can ask for one more poller because of a queue's rates, and a sticky
// queue has just one partition (`physical_task_queue_manager.go:922-934 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_sticky_queue_asks_for_pollers_by_its_rates() {
    let server = Server::new();
    let ids = [WORKFLOW, "another-workflow"];
    for id in ids {
        let start = start_request(id, RUN, server.now());
        server.send(start).await.unwrap();
        server.task().await;
    }
    server.sticky_worker_polls().await;
    for id in ids {
        let run = run_key(id, RUN);
        let req = WorkflowTaskCompletedRequest {
            sticky: Some(sticky(Duration::from_secs(30))),
            ..completion(&server.state_of(run).await, Vec::new(), server.now())
        };
        server.answer(req).await.unwrap();
        let nudge = signal_request("nudge", server.now());
        server.signal(run, nudge).await.unwrap();
    }
    // A rate needs some time to be one.
    tokio::time::advance(Duration::from_millis(100)).await;
    let poll_started = Instant::now();
    let polled = server.poll_at(STICKY, Duration::from_secs(2));
    let (task, matched) = scope_poll_match(None, polled).await;
    assert!(task_of(task).is_sticky_match);
    let queue = queue_of(STICKY, TaskKind::Workflow);
    let matched = matched.expect("the poll has got a task");
    let decision = server.poller_scaling_decision(&queue, &matched, poll_started, 1);
    assert_eq!(decision, Some(1));
}

// Another part of the server can end a poll's wait, and then no task is lost.
#[tokio::test(start_paused = true)]
async fn a_poll_that_leaves_early_takes_no_task_with_it() {
    let server = Server::new();
    let poll = async || {
        let queue = queue_of(QUEUE, TaskKind::Activity);
        let (wait, leaves) = (Duration::from_secs(60), std::future::ready(()));
        let polled = server.poll_activity_task(&queue, worker(), wait, leaves);
        polled.await.unwrap()
    };
    assert!(poll().await.is_none());
    server.begin().await;
    server.task().await;
    server.complete(vec![schedule_activity()]).await;
    assert!(poll().await.is_some(), "a task that is there goes first");
}

// The poll has waited for the fast path to open, and its time was over before anybody looked at it
// again. The task is for the next one, which wants only what is there.
#[tokio::test(start_paused = true)]
async fn a_poll_that_waited_for_the_opening_takes_nothing_after_its_time() {
    for kind in [TaskKind::Workflow, TaskKind::Activity] {
        let server = Server::new();
        server.begin().await;
        if kind == TaskKind::Activity {
            server.task().await;
            server.complete(vec![schedule_activity()]).await;
        }
        let server = server.restarted().await;
        server.down.store(true, Ordering::Relaxed);
        let gets_a_task = async |wait| {
            let (queue, never) = (queue_of(QUEUE, kind), std::future::pending());
            match kind {
                TaskKind::Activity => {
                    let polled = server.poll_activity_task(&queue, worker(), wait, never);
                    polled.await.unwrap().is_some()
                }
                _ => server.poll_at(QUEUE, wait).await.is_some(),
            }
        };
        let mut late = pin!(gets_a_task(Duration::from_secs(1)));
        let waits = poll_fn(|cx| Poll::Ready(late.as_mut().poll(cx).is_pending()));
        assert!(waits.await);
        server.down.store(false, Ordering::Relaxed);
        server.ready().await.unwrap();
        server.hands_out(QUEUE, kind, 1).await;
        tokio::time::advance(Duration::from_millis(1_100)).await;
        assert!(!late.await);
        assert_eq!(server.waiting(QUEUE, kind), 1);
        assert!(gets_a_task(Duration::ZERO).await);
    }
}

// The worker goes away while its task starts. The start is carried out, and its timeout brings the
// task back.
#[tokio::test(start_paused = true)]
async fn a_task_comes_back_if_its_worker_goes_away_while_it_starts() {
    let server = Server::new();
    server.begin().await;
    let fast = server.fast.clone();
    server.down.store(true, Ordering::Relaxed);
    let poll = tokio::spawn(async move {
        let queue = queue_of(QUEUE, TaskKind::Workflow);
        let (wait, never) = (Duration::from_secs(60), std::future::pending());
        fast.poll_workflow_task(&queue, false, worker(), wait, never)
            .await
    });
    turns().await;
    poll.abort();
    assert!(poll.await.unwrap_err().is_cancelled());
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    server.down.store(false, Ordering::Relaxed);
    assert_eq!(server.task_after_its_timeout().await.token.attempt, 2);
    let events = server.kinds().await;
    let (started, timed_out) = ("WorkflowTaskStarted", "WorkflowTaskTimedOut");
    assert_eq!(events[2..4], [started, timed_out]);
}

// The worker stays, and the store doesn't answer. The start is on its way, so it goes on, but the
// worker is told that there is nothing, a second after the end of its wait at most
// (`returnEmptyTaskTimeBudget`, `physical_task_queue_manager.go:41 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_poll_ends_in_time_although_its_task_is_starting() {
    let server = Server::new();
    server.begin().await;
    server.down.store(true, Ordering::Relaxed);
    let began = Instant::now();
    let polled = server.poll_at(QUEUE, Duration::from_secs(1)).await;
    assert!(polled.is_none());
    assert_eq!(began.elapsed(), Duration::from_secs(2));
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    server.down.store(false, Ordering::Relaxed);
    assert_eq!(server.task_after_its_timeout().await.token.attempt, 2);

    server.complete(vec![schedule_activity()]).await;
    server.down.store(true, Ordering::Relaxed);
    let began = Instant::now();
    assert!(server.activity_task().await.is_none());
    assert_eq!(began.elapsed(), Duration::from_secs(5));
}

// The start still waits for another append of its log when the worker's time is over. So it isn't
// made, and the next worker gets the task.
#[tokio::test(start_paused = true)]
async fn a_start_that_was_never_sent_is_not_made_after_the_end_of_its_poll() {
    let server = Server::new();
    server.begin().await;
    server.log_down.store(EVERY_LOG, Ordering::Relaxed);
    let other = start_request(&ids_in(log_of(WORKFLOW), 1)[0], RUN, server.now());
    let fast = server.fast.clone();
    let other = tokio::spawn(async move { fast.start(other, None, None).await });
    turns().await;
    let began = Instant::now();
    let polled = server.poll_at(QUEUE, Duration::from_secs(1)).await;
    assert!(polled.is_none());
    assert_eq!(began.elapsed(), Duration::from_secs(2));
    server.log_down.store(LOGS, Ordering::Relaxed);
    other.await.unwrap().unwrap();
    let task = server.task().await;
    assert_eq!(task.run_key, run_key(WORKFLOW, RUN));
    assert_eq!(task.token.attempt, 1);
}

// The run closes with a task that no worker has started. The second time a poll has taken the task
// before that, and puts it back because the store doesn't answer.
#[tokio::test(start_paused = true)]
async fn the_task_of_a_run_that_has_closed_leaves_its_queue() {
    for taken in [false, true] {
        let server = Server::new();
        server.begin().await;
        let terminate = server.terminate_request("terminate");
        let fast = server.fast.clone();
        server.down.store(taken, Ordering::Relaxed);
        let terminated = tokio::spawn(async move {
            let run = run_key(WORKFLOW, RUN);
            fast.terminate(run, terminate).await
        });
        turns().await;
        if taken {
            let queue = queue_of(QUEUE, TaskKind::Workflow);
            let (wait, never) = (Duration::from_secs(10), std::future::pending());
            let polled = server.poll_workflow_task(&queue, false, worker(), wait, never);
            assert!(polled.await.unwrap().is_none());
            assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
            server.down.store(false, Ordering::Relaxed);
        }
        terminated.await.unwrap().unwrap();
        turns().await;
        assert_eq!(server.matching.holds(), [0, 0], "taken: {taken}");
        assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 0);
    }
}

// Each task in the queue costs an append and comes to nothing. The poll takes no further one once
// its time is over.
#[tokio::test(start_paused = true)]
async fn a_poll_takes_no_further_task_after_its_time() {
    let server = Server::new();
    for id in ids_in(log_of(WORKFLOW), 5) {
        let start = start_request(&id, RUN, server.now());
        server.send(start).await.unwrap();
    }
    server.takes_time.store(true, Ordering::Relaxed);
    server.refuses.store(5, Ordering::Relaxed);
    let polled = server.poll_at(QUEUE, Duration::from_millis(15)).await;
    assert!(polled.is_none());
    assert_eq!(server.refuses.load(Ordering::Relaxed), 3);
}

// The store takes nothing for a while. The worker gets nothing meanwhile, and its next poll gets the
// task.
#[tokio::test(start_paused = true)]
async fn a_task_that_cant_start_during_an_outage_goes_back_into_its_queue() {
    let server = Server::new();
    server.begin().await;
    server.log_down.store(EVERY_LOG, Ordering::Relaxed);
    let queue = queue_of(QUEUE, TaskKind::Workflow);
    let poll = async || {
        let (wait, never) = (Duration::from_secs(20), std::future::pending());
        server
            .poll_workflow_task(&queue, false, worker(), wait, never)
            .await
    };
    // The first change is in an append whose fate nobody knows, so its caller waits. Another one
    // is refused.
    let other = start_request("another-workflow", RUN, server.now());
    let fast = server.fast.clone();
    let other = tokio::spawn(async move { fast.start(other, None, None).await });
    turns().await;
    assert!(poll().await.unwrap().is_none());
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    server.log_down.store(LOGS, Ordering::Relaxed);
    other.await.unwrap().unwrap();
    let mut found = [
        task_of(poll().await.unwrap()).run_key,
        task_of(poll().await.unwrap()).run_key,
    ];
    let mut expected = [run_key(WORKFLOW, RUN), run_key("another-workflow", RUN)];
    found.sort();
    expected.sort();
    assert_eq!(found, expected);
}

// The store refuses the start of a task, as it can any content. The run is as it was then, so
// nothing but this offer would bring the task to a worker (`matching_engine.go:848-857 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_task_whose_start_is_refused_is_tried_again_after_a_pause() {
    let server = Server::new();
    let refuse = |appends| server.refuses.store(appends, Ordering::Relaxed);
    let soon = Duration::from_millis(10);
    server.begin().await;
    refuse(1);
    assert!(server.poll_at(QUEUE, soon).await.is_none());
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    // It holds up no other task meanwhile.
    let other = start_request("another-workflow", RUN, server.now());
    server.send(other).await.unwrap();
    let task = task_of(server.poll_at(QUEUE, soon).await);
    assert_eq!(task.run_key, run_key("another-workflow", RUN));
    assert_eq!(server.task().await.run_key, run_key(WORKFLOW, RUN));

    server.complete(vec![schedule_activity()]).await;
    refuse(3);
    let began = Instant::now();
    assert!(server.activity_task().await.is_some());
    let waited = began.elapsed().as_millis();
    assert!((350..=710).contains(&waited), "{waited} ms");
    assert_eq!(server.waiting(QUEUE, TaskKind::Activity), 0);
}

// The task waits aside until its start may be tried again. If the run closes before that, nobody
// needs it any more, and the queue doesn't count it for the rest of the pause.
#[tokio::test(start_paused = true)]
async fn a_task_that_waits_aside_goes_with_its_run() {
    let server = Server::new();
    server.begin().await;
    server.refuses.store(1, Ordering::Relaxed);
    let polled = server.poll_at(QUEUE, Duration::from_millis(1)).await;
    assert!(polled.is_none(), "{polled:?}");
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    let before = Instant::now();
    let request = server.terminate_request("terminate");
    let run = run_key(WORKFLOW, RUN);
    server.terminate(run, request).await.unwrap();
    assert_eq!(before.elapsed(), Duration::ZERO);
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 0);
    nothing_follows().await;
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 0);
}

// Two workflows wait for a worker in one queue, and the log of the first takes nothing any more.
// Its task waits aside, so the worker gets the other one with the same poll (`default` in
// `matching_engine.go:848-857 @ v1.32.0`). Once the log is back, the first is the first again.
#[tokio::test(start_paused = true)]
async fn a_task_whose_log_is_away_holds_up_none_of_another_log() {
    let server = Server::new();
    let (away, there) = (ids_in(0, 2), ids_in(1, 1));
    for id in [&away[0], &there[0]] {
        let start = start_request(id, RUN, server.now());
        server.send(start).await.unwrap();
    }
    server.log_down.store(0, Ordering::Relaxed);
    let last = start_request(&away[1], RUN, server.now());
    let fast = server.fast.clone();
    let last = tokio::spawn(async move { fast.start(last, None, None).await });
    time_passes(Duration::from_secs(6)).await;

    let there = run_key(&there[0], RUN);
    server.complete_run(there, Vec::new()).await;
    let began = Instant::now();
    let polled = server.poll_at(QUEUE, Duration::from_secs(3)).await;
    assert!(polled.is_none());
    assert_eq!(began.elapsed(), Duration::from_secs(3));
    assert_eq!(server.waiting(QUEUE, TaskKind::Workflow), 1);
    server.log_down.store(LOGS, Ordering::Relaxed);
    last.await.unwrap().unwrap();
    turns().await;
    for id in &away {
        assert_eq!(server.task().await.run_key, run_key(id, RUN));
    }
}
