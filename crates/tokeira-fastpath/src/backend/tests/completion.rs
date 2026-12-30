use tokeira_kernel::{
    ParentClosePolicy, VersioningOverride, WorkflowIdReusePolicy, WorkflowTaskFailedCause,
    WorkflowTaskHeartbeat,
};
use tokeira_runtime::{InvalidWorkflowCommand, WorkflowTaskHeartbeatTimedOut};
use tokeira_types::Uuid;

use super::{
    children::start_child,
    cross_run::{cancel, signal},
    *,
};
use crate::testing::workflows::{complete_workflow, schedule_activity, token};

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
            "a Nexus operation",
            WorkflowCommand::ScheduleNexusOperation {
                operation_id: "operation".into(),
                endpoint: "endpoint".into(),
                service: "service".into(),
                operation: "work".into(),
                input: payloads("operation-input"),
                schedule_to_close_timeout: None,
                schedule_to_start_timeout: None,
                start_to_close_timeout: None,
            },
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
