//! Workflows that go on in another run.

use tokeira_kernel::{
    ContinueAsNewInitiator, HistoryEventKind, RetryState, WorkflowTaskFailedCause,
    WorkflowTimeoutType,
};
use tokeira_runtime::{
    ContinueAsNewError, InvalidWorkflowCommand, StartRejectReason, WorkflowClosing,
};
use tokeira_types::{Memo, Payload, RetryPolicy, SearchAttributes, Uuid, WorkflowType};
use tokio::time::sleep;

use super::*;
use crate::testing::workflows::complete_workflow;

/// The next run in the tests that name it themselves.
pub(super) const NEXT: u128 = 3;

impl Server {
    pub(super) async fn event(&self, run: RunKey, event_id: i64) -> HistoryEvent {
        let events = self.history(run, event_id - 1, 1).await.unwrap();
        events.into_iter().next().unwrap().0
    }

    /// The event that closed `run`.
    pub(super) async fn close_of(&self, run: RunKey) -> HistoryEvent {
        let last = self.state_of(run).await.last_event_id;
        self.event(run, last).await
    }

    /// The last run of [`WORKFLOW`], as a client finds it.
    async fn last(&self) -> RunKey {
        let id = WorkflowId(WORKFLOW.into());
        self.resolve(NAMESPACE_ID, &id, None)
            .await
            .unwrap()
            .unwrap()
    }

    /// Start [`WORKFLOW`] with `start`, and let its worker answer the first task with `command`.
    /// Gives the run that follows.
    async fn goes_on(&self, start: StartRequest, command: WorkflowCommand) -> RunKey {
        self.send(start).await.unwrap();
        self.task().await;
        let calls = self.calls.load(Ordering::Relaxed);
        self.complete(vec![command]).await;
        // The close and the next run are one append.
        assert_eq!(self.calls.load(Ordering::Relaxed), calls + 1);
        let next = self.last().await;
        assert_ne!(next, run_key(WORKFLOW, RUN));
        assert_eq!(self.state_of(next).await.status, ExecutionStatus::Running);
        // The edge makes the IDs of tasks from the time and the number of an event, and they have
        // to grow along the chain. So the next run is a little later than the close.
        let close = self.close_of(run_key(WORKFLOW, RUN)).await;
        let later = self.event(next, 1).await.happened_at - close.happened_at;
        assert_eq!(later, time::Duration::nanoseconds(close.event_id));
        next
    }

    /// The worker of `run` completes its task with `commands`.
    pub(super) async fn complete_run(&self, run: RunKey, commands: Vec<WorkflowCommand>) {
        let task = self.task().await;
        assert_eq!(task.run_key, run);
        let req = completion(&self.state_of(run).await, commands, self.now());
        self.answer(req).await.unwrap();
    }
}

/// The run of [`WORKFLOW`] with this ID.
fn run_with(id: RunId) -> RunKey {
    RunKey::derive(NAMESPACE_ID, &WorkflowId(WORKFLOW.into()), id).on_fast_path()
}

pub(super) fn attempts(maximum_attempts: u32) -> RetryPolicy {
    RetryPolicy {
        initial_interval: time::Duration::seconds(1),
        backoff_coefficient: 2.0,
        maximum_interval: None,
        maximum_attempts,
        non_retryable_error_types: Vec::new(),
    }
}

pub(super) fn continue_as_new(retry_policy: Option<RetryPolicy>) -> WorkflowCommand {
    WorkflowCommand::ContinueAsNew {
        inherit_build_id: false,
        new_run_id: RunId(Uuid::from_u128(NEXT)),
        workflow_type: WorkflowType("another-type".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("next-input"),
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: time::Duration::ZERO,
        retry_policy,
        header: None,
        initial_versioning_behavior: Default::default(),
        successor_versioning_info: None,
    }
}

/// A failure of no known kind. A retry policy has it tried again.
fn boom() -> Payload {
    Payload::new(b"boom".to_vec())
}

pub(super) fn fail_workflow() -> WorkflowCommand {
    WorkflowCommand::FailWorkflow { failure: boom() }
}

// `handleCommandContinueAsNewWorkflow`,
// `workflow_task_completed_handler.go:1043-1150 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_workflow_continues_as_new_in_one_step() {
    let server = Server::new();
    let first = run_key(WORKFLOW, RUN);
    let command = continue_as_new(Some(attempts(3)));
    let next = server.goes_on(server.start_request(), command).await;
    assert_eq!(next, run_key(WORKFLOW, NEXT));
    assert!(next.is_on_fast_path());
    assert_eq!(server.status().await, ExecutionStatus::ContinuedAsNew);
    let error = server
        .terminate(first, server.terminate_request("late"))
        .await
        .unwrap_err();
    assert!(
        is_closed(&error, ExecutionStatus::ContinuedAsNew),
        "{error:?}"
    );

    let HistoryEventKind::WorkflowExecutionStartedV2 {
        continued_execution_run_id,
        ..
    } = server.event(next, 1).await.kind
    else {
        panic!("the next run has no start");
    };
    assert_eq!(
        continued_execution_run_id,
        Some(RunId(Uuid::from_u128(RUN)))
    );
    let state = server.state_of(next).await;
    assert_eq!(state.workflow_type.0, "another-type");
    assert_eq!(state.retry_policy, Some(attempts(3)));
    assert_eq!(state.workflow_task_timeout, time::Duration::seconds(10));
    // The first run was shorter than the shortest that continues at once, so the next one waits a
    // moment (`ContinueAsNewMinBackoff`, `mutable_state_impl.go:2868-2894 @ v1.32.0`).
    assert!(state.pending_workflow_task.is_none());
    let server = server.restarted().await;
    assert_eq!(server.task().await.run_key, next);
}

// The policies for a workflow's ID decide by the last run, which another request has begun.
#[tokio::test(start_paused = true)]
async fn a_start_meets_the_last_run_of_a_chain() {
    let server = Server::new();
    let start = server.start_request();
    let next = server.goes_on(start.clone(), continue_as_new(None)).await;
    let repeated = server.send(start).await.unwrap();
    let StartWorkflowResult::Rejected {
        run_key, reason, ..
    } = repeated
    else {
        panic!("a start has begun a run beside the last one: {repeated:?}");
    };
    assert_eq!(run_key, next);
    assert_eq!(reason, StartRejectReason::ConflictPolicyFail);
}

// `handleCommandFailWorkflow`, `workflow_task_completed_handler.go:852-920`, and
// `SetupNewWorkflowForRetryOrCron`, `retry.go:116-345 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_failed_workflow_is_tried_again_until_its_policy_ends_that() {
    let server = Server::new();
    let start = StartRequest {
        retry_policy: Some(attempts(2)),
        ..server.start_request()
    };
    let next = server.goes_on(start, fail_workflow()).await;
    let HistoryEventKind::WorkflowExecutionFailed {
        retry_state,
        attempt,
        new_execution_run_id: Some(new_run),
        ..
    } = server.close_of(run_key(WORKFLOW, RUN)).await.kind
    else {
        panic!("the first attempt names no other");
    };
    assert_eq!((retry_state, attempt), (RetryState::InProgress, 1));
    assert_eq!(run_with(new_run), next);
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        initiator,
        attempt,
        continued_failure,
        last_completion_result,
        workflow_start_delay,
        original_execution_run_id,
        ..
    } = server.event(next, 1).await.kind
    else {
        panic!("the second attempt has no start");
    };
    assert_eq!(initiator, Some(ContinueAsNewInitiator::Retry));
    assert_eq!((attempt, continued_failure), (2, Some(boom())));
    assert_eq!(last_completion_result, None);
    assert_eq!(workflow_start_delay, Some(time::Duration::seconds(1)));
    // It is a run of its own. Only a reset keeps the ID of another.
    assert_eq!(original_execution_run_id, Some(new_run));

    server.complete_run(next, vec![fail_workflow()]).await;
    let HistoryEventKind::WorkflowExecutionFailed {
        retry_state,
        attempt,
        new_execution_run_id,
        ..
    } = server.close_of(next).await.kind
    else {
        panic!("the second attempt hasn't failed");
    };
    assert_eq!(retry_state, RetryState::MaximumAttemptsReached);
    assert_eq!((attempt, new_execution_run_id), (2, None));
    assert_eq!(server.last().await, next);
}

// `common/util.go:557-600`, `workflow_task_completed_handler.go:797-850` and
// `retry.go:191-197 @ v1.32.0`.
#[tokio::test(start_paused = true)]
async fn a_cron_workflow_runs_again_at_its_next_time() {
    let server = Server::new();
    let start = StartRequest {
        // The edge sets both for a client.
        client_cron_schedule: Some("@every 1s".into()),
        cron_schedule: Some("@every 1s".into()),
        ..server.start_request()
    };
    let delayed = StartRequest {
        workflow_start_delay: Some(time::Duration::seconds(5)),
        ..start.clone()
    };
    server.send(delayed).await.unwrap_err();
    let run = run_key(WORKFLOW, RUN);
    assert!(server.load_run(run).await.unwrap().is_none());

    let next = server.goes_on(start, complete_workflow()).await;
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        workflow_start_delay: Some(delay),
        cron_schedule,
        ..
    } = server.event(run, 1).await.kind
    else {
        panic!("the first run doesn't wait for its time");
    };
    assert!(
        delay.is_positive() && delay <= time::Duration::seconds(1),
        "{delay}"
    );
    assert_eq!(cron_schedule.as_deref(), Some("@every 1s"));
    assert_eq!(server.status().await, ExecutionStatus::Completed);
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        initiator,
        attempt,
        last_completion_result,
        cron_schedule,
        ..
    } = server.event(next, 1).await.kind
    else {
        panic!("the second run has no start");
    };
    assert_eq!(initiator, Some(ContinueAsNewInitiator::CronSchedule));
    assert_eq!(attempt, 1);
    assert_eq!(last_completion_result, Some(payloads("result")));
    assert_eq!(cron_schedule.as_deref(), Some("@every 1s"));
    server.complete_run(next, vec![complete_workflow()]).await;
    assert_ne!(server.last().await, next);
}

// A timeout that is tried again leaves an update without an answer to the next attempt, and its
// caller hears that the workflow closes, so it sends the update again
// (`timer_queue_active_task_executor.go:645-805 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_run_that_times_out_is_tried_again() {
    let server = Server::new();
    let start = StartRequest {
        retry_policy: Some(attempts(2)),
        workflow_run_timeout: Some(time::Duration::seconds(1)),
        ..server.start_request()
    };
    server.send(start).await.unwrap();
    server.task().await;
    server.complete(Vec::new()).await;
    let update = server.updates("u1").await;
    let calls = server.calls.load(Ordering::Relaxed);
    sleep(Duration::from_millis(1_001)).await;
    let error = update.await.unwrap().unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");
    assert_eq!(server.calls.load(Ordering::Relaxed), calls + 1);

    let next = server.last().await;
    let close = server.close_of(run_key(WORKFLOW, RUN)).await;
    let HistoryEventKind::WorkflowExecutionTimedOut {
        timeout_type,
        retry_state,
        new_execution_run_id: Some(new_run),
    } = close.kind
    else {
        panic!("the first attempt names no other: {close:?}");
    };
    assert_eq!(timeout_type, WorkflowTimeoutType::RunTimeout);
    assert_eq!(retry_state, RetryState::InProgress);
    assert_eq!(run_with(new_run), next);
    let start = server.event(next, 1).await;
    assert_eq!(
        start.happened_at - close.happened_at,
        time::Duration::nanoseconds(close.event_id)
    );
    let HistoryEventKind::WorkflowExecutionStartedV2 {
        initiator,
        attempt,
        continued_failure: Some(failure),
        ..
    } = start.kind
    else {
        panic!("the second attempt doesn't know why it runs");
    };
    assert_eq!(initiator, Some(ContinueAsNewInitiator::Retry));
    assert_eq!(attempt, 2);
    assert_eq!(
        failure.metadata.get("encoding").map(Vec::as_slice),
        Some(b"temporal/failure+proto".as_slice())
    );
    assert_eq!(server.task().await.run_key, next);
}

// The timeout of the execution is for the whole chain, whatever the policy says
// (`timer_queue_active_task_executor.go:807-845 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn the_timeout_of_an_execution_ends_its_chain() {
    let server = Server::new();
    let start = StartRequest {
        retry_policy: Some(attempts(0)),
        workflow_execution_timeout: Some(time::Duration::seconds(5)),
        ..server.start_request()
    };
    let next = server.goes_on(start, fail_workflow()).await;
    server.complete_run(next, Vec::new()).await;
    // The second attempt began a second after the first, and the chain's end is the first one's.
    let server = server.restarted().await;
    sleep(Duration::from_millis(4_001)).await;
    let HistoryEventKind::WorkflowExecutionTimedOut {
        retry_state,
        new_execution_run_id,
        ..
    } = server.close_of(next).await.kind
    else {
        panic!("the second attempt hasn't timed out");
    };
    assert_eq!(
        (retry_state, new_execution_run_id),
        (RetryState::Timeout, None)
    );
    assert_eq!(server.last().await, next);
}

// A continue-as-new with a fault fails the workflow task, and history says why
// (`command_attr_validator.go:402-453 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_faulty_continue_as_new_fails_its_task() {
    let long_name = WorkflowCommand::ContinueAsNew {
        workflow_type: WorkflowType("t".repeat(1_001)),
        new_run_id: RunId(Uuid::from_u128(NEXT)),
        task_queue: TaskQueueName(QUEUE.into()),
        inherit_build_id: false,
        input: payloads("next-input"),
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: time::Duration::ZERO,
        retry_policy: None,
        header: None,
        initial_versioning_behavior: Default::default(),
        successor_versioning_info: None,
    };
    let bad_attributes = WorkflowTaskFailedCause::BadSearchAttributes;
    let bad_command = WorkflowTaskFailedCause::BadContinueAsNewAttributes;
    for (command, fault, cause, says) in [
        (
            continue_as_new(None),
            Some(ContinueAsNewError::Mapping("no such alias".into())),
            bad_attributes.clone(),
            "no such alias",
        ),
        (
            continue_as_new(None),
            Some(ContinueAsNewError::Timing(
                "a retry interval is negative".into(),
            )),
            bad_command.clone(),
            "a retry interval is negative. WorkflowType=another-type TaskQueue=name:",
        ),
        (
            continue_as_new(None),
            Some(ContinueAsNewError::Validation("too many keys".into())),
            bad_attributes,
            "too many keys. WorkflowType=another-type TaskQueue=name:",
        ),
        (long_name, None, bad_command, "exceeds length limit"),
    ] {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        let req = server.completion(vec![command]).await;
        let error = server
            .complete_workflow_task(req, CompletionDeployment::None, fault, QueryAnswers::new())
            .await
            .unwrap_err();
        let refused = error.downcast_ref::<InvalidWorkflowCommand>().unwrap();
        assert!(refused.message.contains(says), "{refused:?}");
        let HistoryEventKind::WorkflowTaskFailed { failure_cause, .. } =
            server.close_of(run_key(WORKFLOW, RUN)).await.kind
        else {
            panic!("the task hasn't failed: {:?}", server.kinds().await);
        };
        assert_eq!(failure_cause, cause);
        assert_eq!(server.last().await, run_key(WORKFLOW, RUN));
        assert_eq!(server.status().await, ExecutionStatus::Running);
        // The worker does it right in the next attempt.
        server.task().await;
        server.complete(vec![continue_as_new(None)]).await;
        assert_eq!(server.last().await, run_key(WORKFLOW, NEXT));
    }
}

#[tokio::test(start_paused = true)]
async fn a_fault_without_its_continue_as_new_changes_nothing() {
    let server = Server::new();
    server.begin().await;
    server.task().await;
    let events = server.kinds().await;
    let fault = Some(ContinueAsNewError::Validation("too many keys".into()));
    for commands in [Vec::new(), vec![complete_workflow()]] {
        let req = server.completion(commands).await;
        server
            .complete_workflow_task(
                req,
                CompletionDeployment::None,
                fault.clone(),
                QueryAnswers::new(),
            )
            .await
            .unwrap_err();
        assert_eq!(server.kinds().await, events);
    }
}

// A crash at the close leaves either the workflow as it was or both the close and the next run.
#[tokio::test(start_paused = true)]
async fn a_crash_at_a_close_leaves_both_runs_right() {
    for written in [false, true] {
        let server = Server::new();
        server.begin().await;
        server.task().await;
        let req = server.completion(vec![continue_as_new(None)]).await;
        let fault = match written {
            true => &server.loses_an_answer,
            false => &server.down,
        };
        fault.store(true, Ordering::Relaxed);
        let fast = server.fast.clone();
        let worker = tokio::spawn(async move {
            let deployment = CompletionDeployment::None;
            fast.complete_workflow_task(req, deployment, None, QueryAnswers::new())
                .await
        });
        turns().await;
        // Until somebody knows what the store has, nobody sees anything of it.
        assert_eq!(server.last().await, run_key(WORKFLOW, RUN));
        assert_eq!(server.status().await, ExecutionStatus::Running);
        assert!(!worker.is_finished());
        let server = server.replaced();
        let (run, status) = match written {
            true => (NEXT, ExecutionStatus::ContinuedAsNew),
            false => (RUN, ExecutionStatus::Running),
        };
        assert_eq!(server.last().await, run_key(WORKFLOW, run));
        assert_eq!(server.status().await, status);
        // If the first run goes on, its worker has the task until that times out.
        let task = task_of(server.poll_at(QUEUE, Duration::from_secs(11)).await);
        assert_eq!(task.run_key, run_key(WORKFLOW, run));
    }
}
