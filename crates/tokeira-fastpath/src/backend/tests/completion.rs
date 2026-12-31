//! The end of a workflow task: its worker completes or fails it, the server refuses what the worker
//! has sent, or nobody answers in time. The next attempt depends on which of them it was.

use tokeira_kernel::{
    CommandPayloadSizes, HistoryEventKind, ParentClosePolicy, VersioningOverride,
    WorkflowIdReusePolicy, WorkflowTaskFailedCause, WorkflowTaskHeartbeat,
    limits::{BLOB_SIZE_LIMIT_ERROR, SYSTEM_NEXUS_ENDPOINT},
};
use tokeira_runtime::{
    BufferedQueryCleared, InvalidWorkflowCommand, UpdateAbortedByServer,
    WorkflowTaskHeartbeatTimedOut,
};
use tokeira_types::Uuid;

use super::{nexus::schedule_operation, *};
use crate::testing::workflows::{
    cancel, complete_workflow, schedule_activity, signal, start_child, token,
};

/// Commands that the fast path doesn't carry out yet, with what it says of them.
fn missing_commands() -> Vec<(&'static str, WorkflowCommand)> {
    let elsewhere = |mut command: WorkflowCommand| {
        if let WorkflowCommand::SignalExternalWorkflowExecution {
            target_namespace_id: to,
            ..
        }
        | WorkflowCommand::RequestCancelExternalWorkflowExecution {
            target_namespace_id: to,
            ..
        }
        | WorkflowCommand::StartChildWorkflow {
            namespace_id: to, ..
        } = &mut command
        {
            *to = NamespaceId(Uuid::from_u128(9));
        }
        command
    };
    let child = |change: fn(&mut WorkflowCommand)| start_child(ParentClosePolicy::Abandon, change);
    let foreign = "a command for another namespace";
    vec![
        (foreign, elsewhere(signal("another", None, false))),
        (foreign, elsewhere(cancel("another", None, false))),
        (foreign, elsewhere(child(|_| {}))),
        (
            "terminating a running workflow to start a new one",
            child(|command| {
                if let WorkflowCommand::StartChildWorkflow { reuse_policy, .. } = command {
                    *reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
                }
            }),
        ),
        (
            "worker versioning",
            child(|command| {
                if let WorkflowCommand::StartChildWorkflow {
                    versioning_override,
                    ..
                } = command
                {
                    *versioning_override = Some(Ok(VersioningOverride::AutoUpgrade));
                }
            }),
        ),
        (
            "the system's own Nexus endpoint",
            schedule_operation(SYSTEM_NEXUS_ENDPOINT, None),
        ),
    ]
}

impl Server {
    /// A signal has come while the first task runs, so there has to be a second one.
    async fn begin_with_a_signal_mid_task() -> Self {
        let server = Self::new();
        server.begin().await;
        server.task().await;
        server.nudge("signal").await;
        server
    }
}

// The next task starts with the completion, counts as a sticky match and is in no queue. A query
// that waits for a task still waits (`respondworkflowtaskcompleted/api.go:567-672,784-803,
// 1018-1112 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_completion_that_asks_for_it_gets_the_next_task() {
    let server = Server::begin_with_a_signal_mid_task().await;
    let asked = server.ask().await;
    assert!(server.waits_in_the_buffer());
    let completion = wants_the_next(server.completion(Vec::new()).await);
    let completed = completion.token.logical_seq;
    let answer = server.answer(completion).await.unwrap();
    let task = answer.workflow_task.expect("it has started");
    let pending = answer.state.pending_workflow_task.as_ref().unwrap();
    assert_ne!(task.token.logical_seq, completed);
    assert_eq!(task.token.logical_seq, pending.logical_seq);
    assert_eq!(Some(task.token.started_event_id), pending.started_event_id);
    assert!(task.is_sticky_match);
    assert_eq!(task.previous_started_event_id, 3);
    let events = [
        "WorkflowTaskCompleted",
        "WorkflowExecutionSignaled",
        "WorkflowTaskScheduled",
        "WorkflowTaskStarted",
    ];
    assert_eq!(server.kinds().await[3..], events);
    assert!(server.waits_in_the_buffer());

    server.complete(vec![complete_workflow()]).await;
    let Some(WorkflowActivation::QueryTask(query)) = server.poll().await else {
        panic!("the query goes to a worker, and nothing else does");
    };
    let result = payloads("closed");
    let answer = QueryResult::Completed { result };
    query.response_tx.send(answer.clone()).unwrap();
    assert_eq!(asked.await.unwrap().unwrap(), answer);
}

#[tokio::test(start_paused = true)]
async fn a_completion_that_doesnt_ask_leaves_the_next_task_to_a_poll() {
    let server = Server::begin_with_a_signal_mid_task().await;
    assert!(server.complete(Vec::new()).await.workflow_task.is_none());
    server.task().await;
}

// `respondworkflowtaskcompleted/api.go:487-515,776-779`, `createCallerError`,
// `mutable_state_impl.go:85-86,9052-9058 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_command_that_cant_be_carried_out_fails_the_task() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let timer_id = "never-started".into();
    let error = server.try_complete(vec![WorkflowCommand::CancelTimer { timer_id }]);
    let error = error.await.unwrap_err();
    let failed = error.downcast_ref::<InvalidWorkflowCommand>().unwrap();
    assert_eq!(
        failed.message,
        "BadCancelTimerAttributes: invalid history builder state for action: \
         add-timer-canceled-event, TimerID: never-started"
    );
    assert!(failed.task_failed);
    let events = server.kinds().await;
    assert_eq!(events.last().unwrap(), "WorkflowTaskFailed");
    // The next attempt is written only when it ends.
    assert_eq!(server.task().await.token.attempt, 2);
    assert_eq!(server.kinds().await, events);
}

/// The first workflow task of a run has failed, and a worker has the second attempt. Somebody has
/// asked the run something, and the answers are the worker's.
async fn at_the_second_attempt() -> (Server, JoinHandle<Result<QueryResult>>, QueryAnswers) {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let timer_id = "never-started".into();
    let wrong = WorkflowCommand::CancelTimer { timer_id };
    server.try_complete(vec![wrong]).await.unwrap_err();
    assert_eq!(server.task().await.token.attempt, 2);
    let asked = server.ask().await;
    let waiting = server.queries.snapshot(run_key(WORKFLOW, RUN));
    let result = payloads("with the task");
    let answer = QueryResult::Completed { result };
    let answers = QueryAnswers::from([(waiting[0].query_id.clone(), answer)]);
    (server, asked, answers)
}

/// The query was let go of at once, so its client asks again.
async fn is_let_go(asked: JoinHandle<Result<QueryResult>>) {
    turns().await;
    assert!(asked.is_finished());
    let error = asked.await.unwrap().unwrap_err();
    assert!(error.is::<BufferedQueryCleared>(), "{error:?}");
}

impl Server {
    /// The server refuses the completion `req`, and says so.
    async fn fails(
        &self,
        req: WorkflowTaskCompletedRequest,
        answers: QueryAnswers,
    ) -> InvalidWorkflowCommand {
        let deployment = CompletionDeployment::None;
        let answered = self.complete_workflow_task(req, deployment, None, answers);
        let error = answered.await.unwrap_err();
        error.downcast().unwrap()
    }

    /// A completion with an activity whose input is over the limit. The edge measures what a
    /// command brings, and here that is all there is of it.
    pub(super) async fn completion_over_a_limit(&self) -> WorkflowTaskCompletedRequest {
        WorkflowTaskCompletedRequest {
            command_sizes: vec![CommandPayloadSizes {
                payload: Some(BLOB_SIZE_LIMIT_ERROR + 1),
                ..CommandPayloadSizes::default()
            }],
            ..self.completion(vec![schedule_activity()]).await
        }
    }
}

// No command says so, but this closes the run (`workflow_task_completed_handler.go:513-519`,
// `respondworkflowtaskcompleted/api.go:521-538,776-780 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_first_attempt_with_a_command_over_a_limit_ends_the_run() {
    let server = Server::begin_with_a_signal_mid_task().await;
    let asked = server.ask().await;
    let too_large = server.completion_over_a_limit().await;
    let failed = server.fails(too_large, QueryAnswers::new()).await;
    assert!(failed.message.contains("exceeds size limit"), "{failed:?}");
    assert!(failed.task_failed);
    assert_eq!(server.status().await, ExecutionStatus::Terminated);
    let events = [
        "WorkflowTaskFailed",
        "WorkflowExecutionSignaled",
        "WorkflowExecutionTerminated",
    ];
    assert_eq!(server.kinds().await[3..], events);
    is_let_go(asked).await;
}

// The one cause that ends a repeated attempt, too. History has nothing of it, because the attempt
// is transient, so nobody can tell by an event that the task has failed
// (`respondworkflowtaskcompleted/api.go:510-519`,
// `workflow_task_state_machine.go:326-332,930-943 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_repeated_attempt_that_overlooks_a_signal_fails_without_an_event() {
    let (server, asked, answers) = at_the_second_attempt().await;
    let events = server.kinds().await;
    server.nudge("signal-1").await;

    let closes = server.completion(vec![complete_workflow()]).await;
    let failed = server.fails(closes, answers).await;
    assert_eq!(failed.message, "UnhandledCommand");
    assert!(failed.task_failed);
    is_let_go(asked).await;
    let more = ["WorkflowExecutionSignaled", "WorkflowTaskScheduled"];
    assert_eq!(server.kinds().await[events.len()..], more);

    // The signal has changed what the worker has to do, so its next task isn't a repeated one.
    assert_eq!(server.task().await.token.attempt, 1);
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.status().await, ExecutionStatus::Completed);
}

// A repeated attempt that fails so again records nothing, also if one of its commands is over a
// limit, which ends the run at a first attempt. Its task runs out. What v1.32.0 has only in memory
// goes all the same, because the request ends with an error
// (`respondworkflowtaskcompleted/api.go:510-513`, `makeReleaseFunc`,
// `workflow/cache/cache.go:380-384 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_repeated_attempt_that_fails_again_is_left_to_its_timeout() {
    let (server, asked, answers) = at_the_second_attempt().await;
    let new = server.updates("new").await;
    let events = server.kinds().await;

    let too_large = server.completion_over_a_limit().await;
    let failed = server.fails(too_large, answers).await;
    assert!(failed.message.contains("exceeds size limit"), "{failed:?}");
    assert!(!failed.task_failed);
    assert_eq!(server.kinds().await, events);
    assert_eq!(server.status().await, ExecutionStatus::Running);
    is_let_go(asked).await;
    let error = new.await.unwrap().unwrap_err();
    assert!(error.is::<UpdateAbortedByServer>(), "{error:?}");

    assert_eq!(server.task_after_its_timeout().await.token.attempt, 3);
    assert!(server.updates_of_the_task().await.is_empty());
    server.complete(vec![complete_workflow()]).await;
    assert_eq!(server.status().await, ExecutionStatus::Completed);
}

// The worker can't send its completion, and no other attempt could
// (`respondworkflowtaskfailed/api.go:88-101 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_completion_too_large_to_send_ends_the_run() {
    let server = Server::new();
    server.begin().await;
    let task = server.task().await;
    let failed = server.fail_workflow_task(
        task.token,
        WorkflowTaskFailedCause::GrpcMessageTooLarge,
        None,
        worker(),
        request("fail", server.now()),
    );
    failed.await.unwrap();
    assert_eq!(server.status().await, ExecutionStatus::Terminated);
    let events = server.kinds().await;
    assert_eq!(events.last().unwrap(), "WorkflowExecutionTerminated");
}

// `respondworkflowtaskfailed/api.go:61-69 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn the_failure_of_another_attempt_changes_nothing() {
    let server = Server::new();
    server.begin().await;
    let mut token = server.task().await.token;
    let events = server.kinds().await;
    token.attempt += 1;
    let failed = server.fail_workflow_task(
        token,
        WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
        None,
        worker(),
        request("fail", server.now()),
    );
    let error = failed.await.unwrap_err();
    let is_known = |by: &Reject| matches!(by, Reject::WorkflowTaskTokenMismatch);
    assert!(is_rejected(&error, is_known), "{error:?}");
    assert_eq!(server.kinds().await, events);
}

/// A run whose worker has failed the first three attempts of its first workflow task.
async fn after_three_failed_attempts() -> Server {
    let server = Server::new();
    server.begin().await;
    for attempt in 1..=3 {
        let task = next_attempt(&server).await;
        assert_eq!(task.token.attempt, attempt);
        assert_eq!(task.workflow_task_timeout, time::Duration::seconds(10));
        let failed = server.fail_workflow_task(
            task.token,
            WorkflowTaskFailedCause::NonDeterminismError,
            None,
            worker(),
            request("fail", server.now()),
        );
        failed.await.unwrap();
    }
    server
}

/// The task that a worker gets, who waits as long as the pauses between attempts are.
async fn next_attempt(server: &Server) -> StartedWorkflowTask {
    task_of(server.poll_at(QUEUE, Duration::from_secs(60)).await)
}

/// The timeouts that history has for workflow tasks.
async fn recorded_timeouts(server: &Server) -> Vec<i64> {
    let history = server.history(run_key(WORKFLOW, RUN), 0, usize::MAX).await;
    let events = history.unwrap().into_iter();
    let timeouts = events.filter_map(|(event, _)| match event.kind {
        HistoryEventKind::WorkflowTaskScheduled {
            workflow_task_timeout,
            ..
        } => Some(workflow_task_timeout.whole_seconds()),
        _ => None,
    });
    timeouts.collect()
}

// `getStartToCloseTimeout`, `workflow_task_state_machine.go:1465-1488`,
// `history.workflowTaskRetryMaxInterval`, `common/dynamicconfig/constants.go:2708-2712 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_task_gets_more_time_from_its_fourth_attempt_on() {
    let server = after_three_failed_attempts().await;
    let task = next_attempt(&server).await;
    assert_eq!(task.token.attempt, 4);
    assert_eq!(task.workflow_task_timeout, time::Duration::seconds(15));
    // The deadline is the same after a restart.
    tokio::time::advance(Duration::from_secs(9)).await;
    let server = server.restarted().await;
    let waits = server.poll_at(QUEUE, Duration::from_secs(5)).await;
    assert!(waits.is_none(), "{waits:?}");
    server.complete(Vec::new()).await;
    assert_eq!(recorded_timeouts(&server).await, [10, 15]);
}

// An attempt that has to be written after all, because something has come before its start, counts
// as a first one from then on and keeps its time (`workflow_task_state_machine.go:571-590 @
// v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_task_keeps_its_time_if_it_becomes_a_first_attempt() {
    let server = after_three_failed_attempts().await;
    server.nudge("signal").await;
    let task = next_attempt(&server).await;
    assert_eq!(task.token.attempt, 1);
    assert_eq!(task.workflow_task_timeout, time::Duration::seconds(15));
    assert_eq!(recorded_timeouts(&server).await, [10, 15]);
    let began = Instant::now();
    assert_eq!(next_attempt(&server).await.token.attempt, 2);
    assert_eq!(began.elapsed().as_secs(), 15);
}

// `common/dynamicconfig/constants.go:2698-2702`,
// `respondworkflowtaskcompleted/api.go:304-334 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn heartbeats_for_half_an_hour_time_the_task_out() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let heartbeat = |state: &WorkflowState| WorkflowTaskCompletedRequest {
        force_new_workflow_task: true,
        heartbeat: WorkflowTaskHeartbeat {
            wire_empty: true,
            ..WorkflowTaskHeartbeat::default()
        },
        ..wants_the_next(completion(state, Vec::new(), server.now()))
    };
    let mut state = server.run().await;
    let began = Instant::now();
    let error = loop {
        match server.answer(heartbeat(&state)).await {
            Ok(answer) => {
                assert!(answer.workflow_task.is_some());
                state = answer.state;
            }
            Err(error) => break error,
        }
        tokio::time::advance(Duration::from_secs(5)).await;
    };
    assert!(error.is::<WorkflowTaskHeartbeatTimedOut>(), "{error:?}");
    let took = began.elapsed().as_secs() / 60;
    assert_eq!(took, 30);
    // The next task has started with the completion, and its worker hears nothing of it.
    let events = server.kinds().await;
    assert_eq!(events.last().unwrap(), "WorkflowTaskTimedOut");
    let next = server.run().await.pending_workflow_task.unwrap();
    assert!(next.started_at.is_some());
    assert_eq!(
        server.task_after_its_timeout().await.token.attempt,
        next.attempt + 1
    );
}

// A completion with something that the fast path doesn't do yet changes nothing, and its task goes
// on. If the task is gone, that is the answer.
#[tokio::test(start_paused = true)]
async fn a_command_that_isnt_there_is_refused_and_the_task_goes_on() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let events = server.kinds().await;
    for (feature, command) in missing_commands() {
        let commands = vec![schedule_activity(), command];
        let completion = server.completion(commands).await;
        let judged = server
            .preflight_workflow_task_completion(&completion, CompletionDeployment::None)
            .await;
        for error in [
            judged.unwrap_err(),
            server.answer(completion.clone()).await.unwrap_err(),
        ] {
            assert!(lacks(&error, feature), "{feature}: {error:?}");
        }
        assert_eq!(server.kinds().await, events);

        let mut gone = completion;
        gone.token.attempt += 1;
        let error = server.answer(gone).await.unwrap_err();
        let is_known = |by: &Reject| matches!(by, Reject::WorkflowTaskTokenMismatch);
        assert!(is_rejected(&error, is_known), "{error:?}");
    }
    let run = server.run().await;
    assert!(
        run.pending_workflow_task
            .as_ref()
            .unwrap()
            .started_at
            .is_some()
    );
    assert_eq!(token(&run).attempt, 1);
    server.complete(vec![complete_workflow()]).await;
}
