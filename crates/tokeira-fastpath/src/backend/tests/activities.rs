//! Activities, from the workflow's command to the answer of a worker or a client.

use tokeira_kernel::HistoryEventKind;
use tokeira_runtime::{
    ActivityHeartbeatOutcome, ActivityTaskNotFound,
    ActivityTokenResolutionError::{ActivityNotFound, ActivityNotStarted},
    retry::ActivityFailure,
};
use tokeira_types::{ActivityTaskToken, WorkerIdentity};

use super::*;
use crate::{
    testing::workflows::{complete_workflow, payload, schedule_activity},
    workflow::FailOutcome,
};

fn by_id(activity_id: &str) -> Attempt {
    Attempt::Current {
        run_key: run_key(WORKFLOW, RUN),
        activity_id: activity_id.to_owned(),
    }
}

/// [`schedule_activity`], which asks to start with the completion if `eager`.
fn an_activity(eager: bool) -> WorkflowCommand {
    let mut command = schedule_activity();
    if let WorkflowCommand::ScheduleActivity {
        request_eager_execution,
        ..
    } = &mut command
    {
        *request_eager_execution = eager;
    }
    command
}

/// The attempt after the one that `token` is for.
fn next_to(token: &ActivityTaskToken) -> Attempt {
    Attempt::Token(ActivityTaskToken {
        attempt: token.attempt + 1,
        ..token.clone()
    })
}

impl Server {
    /// [`WORKFLOW`] waits for its activity, which no worker has started.
    pub(super) async fn begin_an_activity(&self) {
        self.begin().await;
        self.task().await;
        self.complete(vec![schedule_activity()]).await;
    }

    async fn heartbeat(&self, attempt: Attempt) -> Result<ActivityHeartbeatOutcome> {
        let details = Some(payloads("progress"));
        self.record_heartbeat(attempt, details, Some(worker()))
            .await
    }

    pub(super) async fn finish(&self, attempt: Attempt, who: &str) -> Result<WorkflowState> {
        let (result, who) = (payloads("done"), WorkerIdentity(who.into()));
        let request = request("complete", self.now());
        self.complete_activity(attempt, result, Some(who), request)
            .await
    }

    async fn cancel(&self, attempt: Attempt) -> Result<WorkflowState> {
        let details = Some(payloads("cancelled"));
        let request = request("cancel", self.now());
        self.cancel_activity(attempt, details, Some(worker()), request)
            .await
    }
}

// A call for an activity looks for its run, then whether that is open, then for the activity and
// whether that has started (`recordactivitytaskheartbeat/api.go:51-75`,
// `activity_util.go:43-80 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_heartbeat_finds_only_an_attempt_that_has_started() {
    let server = Server::new();
    let error = server.heartbeat(by_id("a1")).await.unwrap_err();
    assert!(error.is::<ActivityTaskNotFound>(), "{error:?}");
    server.begin_an_activity().await;
    let error = server.heartbeat(by_id("missing")).await.unwrap_err();
    let error = error.downcast_ref();
    assert!(matches!(error, Some(ActivityNotFound { .. })), "{error:?}");
    let error = server.heartbeat(by_id("a1")).await.unwrap_err();
    let error = error.downcast_ref();
    assert!(
        matches!(error, Some(ActivityNotStarted { .. })),
        "{error:?}"
    );

    let token = server.activity_task().await.unwrap().token;
    let none = ActivityHeartbeatOutcome::default();
    for attempt in [by_id("a1"), Attempt::Token(token.clone())] {
        assert_eq!(server.heartbeat(attempt).await.unwrap(), none);
    }
    let error = server.heartbeat(next_to(&token)).await.unwrap_err();
    assert!(error.is::<ActivityTaskNotFound>(), "{error:?}");

    server.nudge("nudge").await;
    server.task().await;
    server.complete(vec![complete_workflow()]).await;
    for attempt in [by_id("missing"), next_to(&token), Attempt::Token(token)] {
        let error = server.heartbeat(attempt).await.unwrap_err();
        assert!(is_closed(&error, ExecutionStatus::Completed), "{error:?}");
    }
}

// `respondactivitytaskcompleted/api.go:88-114 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn an_activity_can_be_completed_by_its_id_before_a_worker_starts_it() {
    let server = Server::new();
    server.begin_an_activity().await;
    let before = server.kinds().await.len();
    server.finish(by_id("a1"), "somebody").await.unwrap();
    let after = server.kinds().await;
    let events = [
        "ActivityTaskStarted",
        "ActivityTaskCompleted",
        "WorkflowTaskScheduled",
    ];
    assert_eq!(after[before..], events);
    let run = run_key(WORKFLOW, RUN);
    let history = server.history(run, 0, usize::MAX).await.unwrap();
    let mut started = history.iter().filter_map(|(event, _)| match &event.kind {
        HistoryEventKind::ActivityTaskStarted { identity, .. } => Some(&*identity.0),
        _ => None,
    });
    assert_eq!(started.next(), Some("somebody"));

    let error = server.finish(by_id("a1"), "somebody").await.unwrap_err();
    let error = error.downcast_ref();
    assert!(matches!(error, Some(ActivityNotFound { .. })), "{error:?}");
    assert_eq!(server.kinds().await, after);
    assert!(server.activity_task().await.is_none());
}

// No worker ever polls for the activities. Each is completed by its ID, so its task is of no use to
// anybody from then on.
#[tokio::test(start_paused = true)]
async fn an_activity_that_nobody_needs_any_more_leaves_its_queue() {
    let server = Server::new();
    server.begin_an_activity().await;
    for round in 0..3 {
        assert_eq!(server.waiting(QUEUE, TaskKind::Activity), 1, "{round}");
        server.finish(by_id("a1"), "somebody").await.unwrap();
        // The next workflow task is there.
        assert_eq!(server.matching.holds(), [1, 0], "{round}");
        assert_eq!(server.waiting(QUEUE, TaskKind::Activity), 0, "{round}");
        server.task().await;
        server.complete(vec![schedule_activity()]).await;
    }

    // The store refuses the start of the next one, so that it waits outside its queue.
    let queue = queue_of(QUEUE, TaskKind::Activity);
    server.refuses.store(1, Ordering::Relaxed);
    let (soon, never) = (Duration::from_millis(1), std::future::pending());
    let polled = server.poll_activity_task(&queue, worker(), soon, never);
    assert!(polled.await.unwrap().is_none());
    server.finish(by_id("a1"), "somebody").await.unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    turns().await;
    assert_eq!(server.matching.holds(), [1, 0]);
    assert_eq!(server.waiting(QUEUE, TaskKind::Activity), 0);
}

// `respondactivitytaskcanceled/api.go:59-105 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn an_activity_is_cancelled_only_after_the_workflow_has_asked() {
    let server = Server::new();
    server.begin_an_activity().await;
    let token = server.activity_task().await.unwrap().token;
    let attempt = || Attempt::Token(token.clone());
    let error = server.cancel(attempt()).await.unwrap_err();
    let not_asked = |by: &Reject| matches!(by, Reject::ActivityCancelNotRequested);
    assert!(is_rejected(&error, not_asked), "{error:?}");

    server.nudge("nudge").await;
    server.task().await;
    let scheduled_event_id = token.schedule_event_id;
    server
        .complete(vec![WorkflowCommand::RequestCancelActivity {
            scheduled_event_id,
        }])
        .await;
    assert!(server.heartbeat(attempt()).await.unwrap().cancel_requested);
    let error = server.cancel(next_to(&token)).await.unwrap_err();
    assert!(error.is::<ActivityTaskNotFound>(), "{error:?}");

    server.cancel(attempt()).await.unwrap();
    let events = server.kinds().await;
    let last = ["ActivityTaskCanceled", "WorkflowTaskScheduled"];
    assert_eq!(events[events.len() - 2..], last);
    let error = server.cancel(attempt()).await.unwrap_err();
    assert!(error.is::<ActivityTaskNotFound>(), "{error:?}");
}

// The progress that comes with a failure is there for the next attempt
// (`respondactivitytaskfailed/api.go:87-95 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_failed_attempt_is_tried_again_with_its_progress() {
    let server = Server::new();
    server.begin_an_activity().await;
    server.activity_task().await.unwrap();
    let events = server.kinds().await;
    let failed = async |attempt| {
        server
            .fail_activity(
                attempt,
                payload("boom"),
                ActivityFailure::default(),
                Some(payloads("half way")),
                Some(worker()),
                request("fail", server.now()),
            )
            .await
            .unwrap()
    };
    let again = failed(by_id("a1")).await;
    assert!(matches!(again, FailOutcome::Retrying { attempt: 2, .. }));
    assert_eq!(server.kinds().await, events);
    for attempt in [2, 3] {
        let task = server.activity_task().await.expect("another attempt");
        assert_eq!(task.token.attempt, attempt);
        assert_eq!(task.heartbeat_details, Some(payloads("half way")));
        let ends = matches!(
            failed(Attempt::Token(task.token)).await,
            FailOutcome::Failed(_)
        );
        assert_eq!(ends, attempt == 3);
    }
    let events = server.kinds().await;
    let last = [
        "ActivityTaskStarted",
        "ActivityTaskFailed",
        "WorkflowTaskScheduled",
    ];
    assert_eq!(events[events.len() - 3..], last);
}

// `common/dynamicconfig/constants.go:203-207`,
// `workflow_task_completed_handler.go:542-665 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn an_eager_activity_starts_with_the_completion() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let completed = server.complete(vec![an_activity(true)]).await;
    let [task] = &completed.activity_tasks[..] else {
        panic!("one was asked for: {:?}", completed.activity_tasks);
    };
    assert_eq!(task.token.activity_id, "a1");
    assert_eq!(task.input, payloads("activity-input"));
    let token = Attempt::Token(task.token.clone());
    server.heartbeat(token.clone()).await.unwrap();
    assert!(server.activity_task().await.is_none(), "it is in no queue");
    server.finish(token, "worker").await.unwrap();
}

// The workflow takes back what it has asked for with the same completion. No worker gets that, and
// an activity that has its ID after it is another one (`workflow_task_completed_handler.go:
// 552-568,585-589,689-715 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn an_activity_that_its_own_completion_cancels_goes_to_nobody() {
    for eager in [false, true] {
        for again in [false, true] {
            let server = Server::new();
            server.begin().await;
            server.task().await;
            let scheduled_event_id = 5;
            let mut commands = vec![
                an_activity(eager),
                WorkflowCommand::RequestCancelActivity { scheduled_event_id },
            ];
            commands.extend(again.then(|| an_activity(eager)));
            let completed = server.complete(commands).await;
            let events = server.kinds().await;
            let cancelled = [
                "ActivityTaskScheduled",
                "ActivityTaskCancelRequested",
                "ActivityTaskCanceled",
            ];
            assert_eq!(events[4..7], cancelled, "{eager} {again}");
            let started = match eager {
                true => completed.activity_tasks,
                false => Vec::from_iter(server.activity_task().await),
            };
            assert_eq!(started.len(), usize::from(again), "{eager} {again}");
            for task in started {
                assert!(task.token.schedule_event_id > scheduled_event_id);
                server
                    .finish(Attempt::Token(task.token), "worker")
                    .await
                    .unwrap();
            }
            server.task().await;
            assert!(server.activity_task().await.is_none());
        }
    }
}
