//! `update-refusals` through the runtime on the in-memory store.
//!
//! An update request to a running workflow is refused, before its id is looked
//! up, when the workflow is paused, when its workflow task keeps failing, and
//! when it is closing, in that order (`updateworkflow/api.go:118-155 @
//! v1.31.0`). A workflow task's completion that carries an acceptance, a
//! rejection or a response for an update that has completed fails the task
//! with an invalid state transition (`update/update.go:470, 562, 609, 648-656;
//! workflow_task_completed_handler.go:383-386 @ v1.31.0`). A request carrying
//! completion callbacks without a request id is refused after all of these and,
//! for a new update, after the update limits (`update/update.go:320-334,
//! 384-395 @ v1.32.0`).
// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]

use std::sync::Arc;

use anyhow::Result;
use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    Command, HistoryEventKind, LoadedRun, PauseWorkflowRequest, SignalRequest, StartRequest,
    UpdateProtocolBody, WorkflowCommand, WorkflowTaskCompletedRequest, WorkflowTaskFailedCause,
    WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType,
    limits::{MAX_IN_FLIGHT_UPDATE_PAYLOADS, UpdateLimit},
};
use tokeira_runtime::{
    InvalidWorkflowCommand, KernelRejected, LaneConfig, MultiOperationError, StartedWorkflowTask,
    TimerScannerConfig, TokeiraRuntime, UpdateCallbacksWithoutRequestId, UpdateLifecycleSnapshot,
    UpdateLifecycleStage, UpdateOutcome, UpdatePaused, UpdateWaitPolicy, WorkflowClosing,
    WorkflowNotReady, WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{CommitResult, InMemoryStore, RunRepository};
use tokeira_types::{
    ExecutionRef, Memo, NamespaceId, Payload, Payloads, QueueKey, RequestContext, RequestId, RunId,
    RunKey, SearchAttributes, TaskKind, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
};

const QUEUE: &str = "refusals-queue";
const WORKFLOW_ID: &str = "refusals";
const UPDATE_ID: &str = "update-1";
const UPDATE_NAME: &str = "handler";

/// v1.31.0's answer to an update request for a paused workflow
/// (`updateworkflow/api.go:128-130 @ v1.31.0`).
const PAUSED: &str = "Workflow is paused. Cannot update the workflow.";

/// v1.31.0's answer to an update request for a workflow whose workflow task
/// keeps failing (`updateworkflow/api.go:132-143 @ v1.31.0`).
const FAILING: &str =
    "Unable to perform workflow execution update due to Workflow Task in failed state.";

fn runtime(store: Arc<InMemoryStore>) -> TokeiraRuntime<InMemoryStore> {
    TokeiraRuntime::new(
        store,
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    )
}

fn context(request_id: &str) -> RequestContext {
    RequestContext {
        request_id: RequestId(request_id.to_string()),
        caller_identity: Some("tester".to_string()),
        principal: None,
        received_at: OffsetDateTime::now_utc(),
    }
}

fn start_request(namespace_id: NamespaceId) -> StartRequest {
    let run_id = RunId::new();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::new(),
        namespace_id,
        workflow_id: WorkflowId(WORKFLOW_ID.to_string()),
        run_id,
        workflow_type: WorkflowType("refusals".to_string()),
        task_queue: TaskQueueName(QUEUE.to_string()),
        input: Payloads::default(),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: Some(run_id),
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(run_id),
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: context("start"),
        now: OffsetDateTime::now_utc(),
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

fn execution(namespace_id: NamespaceId) -> ExecutionRef {
    ExecutionRef {
        namespace_id,
        workflow_id: WorkflowId(WORKFLOW_ID.to_string()),
        run_id: None,
    }
}

async fn start(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<RunKey> {
    match runtime.start_workflow(start_request(namespace_id)).await? {
        CommitResult::Applied { new_state } => Ok(new_state.run_key),
        other => anyhow::bail!("start not applied: {other:?}"),
    }
}

async fn poll(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<StartedWorkflowTask> {
    runtime
        .poll_workflow_task(
            QueueKey {
                namespace_id,
                task_queue: TaskQueueName(QUEUE.to_string()),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            WorkerIdentity("worker".to_string()),
            tokio::time::Duration::from_millis(200),
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("expected a workflow task"))
}

fn completion(
    task: StartedWorkflowTask,
    commands: Vec<WorkflowCommand>,
) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: task.token,
        identity: WorkerIdentity("worker".to_string()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands,
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: Default::default(),
        delivered_update_ids: Vec::new(),
        request: RequestContext::unattributed(OffsetDateTime::UNIX_EPOCH),
        now: OffsetDateTime::now_utc(),
        command_sizes: Vec::new(),
    }
}

fn signal(request_id: &str) -> SignalRequest {
    SignalRequest {
        signal_name: "sig".to_string(),
        input: Payloads::default(),
        header: None,
        links: Vec::new(),
        request: context(request_id),
        now: OffsetDateTime::now_utc(),
    }
}

fn payloads(value: &str) -> Payloads {
    Payloads(vec![Payload {
        data: value.as_bytes().to_vec(),
        metadata: Default::default(),
        external_payloads: Vec::new(),
    }])
}

/// An update request that returns once the update is admitted.
async fn request_update(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    request_id: &str,
) -> Result<UpdateLifecycleSnapshot> {
    runtime
        .update_workflow(
            execution(namespace_id),
            UPDATE_ID.to_string(),
            UPDATE_NAME.to_string(),
            payloads("input"),
            context(request_id),
            Duration::milliseconds(50),
            UpdateWaitPolicy::Admitted,
            0,
            false,
        )
        .await
}

/// Fail the run's workflow task `times` times, so the next task's attempt is
/// `times + 1`.
async fn fail_tasks(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    times: usize,
) -> Result<()> {
    for _ in 0..times {
        let task = poll(runtime, namespace_id).await?;
        runtime
            .fail_workflow_task(
                task.token,
                WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                None,
                WorkerIdentity("worker".to_string()),
                context("fail"),
                OffsetDateTime::now_utc(),
            )
            .await?;
    }
    Ok(())
}

async fn pause(runtime: &TokeiraRuntime<InMemoryStore>, namespace_id: NamespaceId) -> Result<()> {
    runtime
        .pause_workflow(
            execution(namespace_id),
            PauseWorkflowRequest {
                identity: "tester".to_string(),
                reason: "pause".to_string(),
                request: context("pause"),
                now: OffsetDateTime::now_utc(),
            },
        )
        .await?;
    Ok(())
}

/// A workflow task whose workflow is failing: its two earlier tasks failed, so
/// its attempt is 3. An update request is refused with `WorkflowNotReady`.
#[tokio::test]
async fn a_failing_workflow_refuses_an_update() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    start(&runtime, namespace_id).await?;
    fail_tasks(&runtime, namespace_id, 2).await?;
    match request_update(&runtime, namespace_id, "update").await {
        Err(error) => {
            assert_eq!(
                error
                    .downcast_ref::<WorkflowNotReady>()
                    .map(|not_ready| not_ready.message),
                Some(FAILING),
                "{error:#}"
            );
        }
        Ok(snapshot) => panic!("the update was taken at stage {:?}", snapshot.stage),
    }
    Ok(())
}

/// A workflow whose close bounced off a buffered signal is closing while its
/// retry task is started. An update request is refused as closing.
#[tokio::test]
async fn a_closing_workflow_refuses_an_update() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    start(&runtime, namespace_id).await?;
    let task = poll(&runtime, namespace_id).await?;
    runtime
        .signal_workflow(execution(namespace_id), signal("buffered"))
        .await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await
        .expect_err("the close bounces off the buffered signal");
    let _retry = poll(&runtime, namespace_id).await?;
    match request_update(&runtime, namespace_id, "update").await {
        Err(error) => assert!(
            error.downcast_ref::<WorkflowClosing>().is_some(),
            "{error:#}"
        ),
        Ok(snapshot) => panic!("the update was taken at stage {:?}", snapshot.stage),
    }
    Ok(())
}

/// An update request to a paused workflow is refused with v1.31.0's answer.
#[tokio::test]
async fn a_paused_workflow_refuses_an_update_with_its_answer() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    start(&runtime, namespace_id).await?;
    pause(&runtime, namespace_id).await?;
    match request_update(&runtime, namespace_id, "update").await {
        Err(error) => assert_eq!(error.to_string(), PAUSED, "{error:#}"),
        Ok(snapshot) => panic!("the update was taken at stage {:?}", snapshot.stage),
    }
    Ok(())
}

/// An update is admitted, then the workflow is paused. A request repeating the
/// update's id is refused as paused, as a new id is, rather than attached to
/// the update.
#[tokio::test]
async fn a_repeat_of_an_admitted_update_is_refused_while_paused() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    start(&runtime, namespace_id).await?;
    request_update(&runtime, namespace_id, "first").await?;
    pause(&runtime, namespace_id).await?;
    match request_update(&runtime, namespace_id, "repeat").await {
        Err(error) => assert_eq!(error.to_string(), PAUSED, "{error:#}"),
        Ok(snapshot) => panic!("the repeat attached at stage {:?}", snapshot.stage),
    }
    Ok(())
}

/// Admit and complete the update in one workflow task, then signal the run so
/// that it has a new task, and return that task started.
async fn completed_update(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<StartedWorkflowTask> {
    let first = poll(runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(first, Vec::new()))
        .await?;
    request_update(runtime, namespace_id, "update").await?;
    let task = poll(runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![
                WorkflowCommand::ProtocolMessage {
                    message_id: "accept".to_string(),
                    body: UpdateProtocolBody::Accepted {
                        update_id: UPDATE_ID.to_string(),
                        update_name: UPDATE_NAME.to_string(),
                        input: payloads("input"),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::ProtocolMessage {
                    message_id: "respond".to_string(),
                    body: UpdateProtocolBody::Completed {
                        update_id: UPDATE_ID.to_string(),
                        result: payloads("done"),
                        failure: None,
                    },
                },
            ],
        ))
        .await?;
    runtime
        .signal_workflow(execution(namespace_id), signal("wake"))
        .await?;
    poll(runtime, namespace_id).await
}

/// Complete `task` with one update message for the completed update, and check
/// that the task fails with v1.31.0's invalid state transition for `kind`,
/// writing no event for the message.
async fn assert_message_fails_the_task(
    runtime: &TokeiraRuntime<InMemoryStore>,
    store: &InMemoryStore,
    run_key: RunKey,
    task: StartedWorkflowTask,
    kind: &str,
    body: UpdateProtocolBody,
) -> Result<()> {
    let result = runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::ProtocolMessage {
                message_id: "late".to_string(),
                body,
            }],
        ))
        .await;
    let expected = format!(
        "invalid state transition attempted for Update {UPDATE_ID}: received *update.{kind} \
         message while in state Completed"
    );
    match result {
        Err(error) => assert_eq!(
            error
                .downcast_ref::<InvalidWorkflowCommand>()
                .map(|invalid| invalid.message.as_str()),
            Some(expected.as_str()),
            "{error:#}"
        ),
        Ok(result) => panic!("the task completed: {result:?}"),
    }
    let history = store.read_history(run_key, 0, 256).await?;
    let accepted = history
        .iter()
        .filter(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::WorkflowExecutionUpdateAccepted { update_id, .. }
                    if update_id == UPDATE_ID
            )
        })
        .count();
    assert_eq!(accepted, 1, "the update was accepted {accepted} times");
    assert!(
        history.iter().any(|event| matches!(
            &event.kind,
            HistoryEventKind::WorkflowTaskFailed {
                failure_cause: WorkflowTaskFailedCause::BadUpdateWorkflowExecutionMessage,
                ..
            }
        )),
        "the task failed with BAD_UPDATE_WORKFLOW_EXECUTION_MESSAGE"
    );
    Ok(())
}

/// A worker replays an acceptance, with its request, for an update that has
/// completed. The task fails, and the update isn't accepted a second time.
#[tokio::test]
async fn an_acceptance_for_a_completed_update_fails_the_task() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    let task = completed_update(&runtime, namespace_id).await?;
    assert_message_fails_the_task(
        &runtime,
        &store,
        run_key,
        task,
        "Acceptance",
        UpdateProtocolBody::Accepted {
            update_id: UPDATE_ID.to_string(),
            update_name: UPDATE_NAME.to_string(),
            input: payloads("input"),
            sequencing_event_id: 1,
        },
    )
    .await
}

/// A rejection for an update that has completed fails the task.
#[tokio::test]
async fn a_rejection_for_a_completed_update_fails_the_task() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    let task = completed_update(&runtime, namespace_id).await?;
    assert_message_fails_the_task(
        &runtime,
        &store,
        run_key,
        task,
        "Rejection",
        UpdateProtocolBody::Rejected {
            update_id: UPDATE_ID.to_string(),
            failure: payloads("rejected").0.remove(0),
        },
    )
    .await
}

/// A response for an update that has completed fails the task with the invalid
/// state transition, not `NotFound`.
#[tokio::test]
async fn a_response_for_a_completed_update_fails_the_task() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    let task = completed_update(&runtime, namespace_id).await?;
    assert_message_fails_the_task(
        &runtime,
        &store,
        run_key,
        task,
        "Response",
        UpdateProtocolBody::Completed {
            update_id: UPDATE_ID.to_string(),
            result: payloads("again"),
            failure: None,
        },
    )
    .await
}

/// The answer an update request got, as Property 1 compares it.
#[derive(Debug, PartialEq, Eq)]
enum Answer {
    Taken,
    Paused,
    Failing,
    Closing,
    PayloadLimit,
    Callbacks,
    Other(String),
}

fn answer(result: Result<UpdateLifecycleSnapshot>) -> Answer {
    match result {
        Ok(_) => Answer::Taken,
        Err(error) if error.downcast_ref::<UpdatePaused>().is_some() => Answer::Paused,
        Err(error)
            if error
                .downcast_ref::<WorkflowNotReady>()
                .map(|not_ready| not_ready.message)
                == Some(FAILING) =>
        {
            Answer::Failing
        }
        Err(error) if error.downcast_ref::<WorkflowClosing>().is_some() => Answer::Closing,
        Err(error)
            if matches!(
                error.downcast_ref::<KernelRejected>(),
                Some(KernelRejected(tokeira_kernel::Reject::UpdateLimitExceeded(refusal)))
                    if refusal.limit == UpdateLimit::InFlightPayloads
            ) =>
        {
            Answer::PayloadLimit
        }
        Err(error)
            if error
                .downcast_ref::<UpdateCallbacksWithoutRequestId>()
                .is_some() =>
        {
            Answer::Callbacks
        }
        Err(error) => Answer::Other(format!("{error:#}")),
    }
}

/// Bring a fresh run to the generated combination: `known` admits the update
/// first, then `failures` tasks fail, then `closing` bounces a close off a
/// buffered signal and starts its retry, then `paused` pauses the run.
async fn prepare(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    known: bool,
    failures: usize,
    closing: bool,
    paused: bool,
) -> Result<RunKey> {
    let run_key = start(runtime, namespace_id).await?;
    if known {
        request_update(runtime, namespace_id, "known").await?;
    }
    fail_tasks(runtime, namespace_id, failures).await?;
    if closing {
        let task = poll(runtime, namespace_id).await?;
        runtime
            .signal_workflow(execution(namespace_id), signal("buffered"))
            .await?;
        runtime
            .complete_workflow_task(completion(
                task,
                vec![WorkflowCommand::CompleteWorkflow {
                    result: Payloads::default(),
                }],
            ))
            .await
            .expect_err("the close bounces off the buffered signal");
        poll(runtime, namespace_id).await?;
    }
    if paused {
        pause(runtime, namespace_id).await?;
    }
    Ok(run_key)
}

async fn assert_multi_operation_refused(
    failures: usize,
    closing: bool,
    paused: bool,
    callbacks: bool,
    expected: Answer,
) -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = prepare(&runtime, namespace_id, true, failures, closing, paused).await?;
    let LoadedRun::Existing(before) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    assert!(before.admitted_updates.contains(UPDATE_ID));
    let history_before = store.read_history_to_end(run_key, 0).await?;
    let error = runtime
        .execute_multi_operation(
            start_request(namespace_id),
            UPDATE_ID.to_string(),
            UPDATE_NAME.to_string(),
            payloads("input"),
            context("repeat-with-start"),
            Duration::milliseconds(50),
            UpdateWaitPolicy::Admitted,
            0,
            callbacks,
        )
        .await
        .expect_err("an admitted update must be refused before attaching");
    let MultiOperationError::UpdateFailed { started, source } =
        error.downcast::<MultiOperationError>()?
    else {
        panic!("the update leg must fail");
    };
    assert!(!started);
    assert_eq!(answer(Err(source)), expected);
    let LoadedRun::Existing(after) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    assert_eq!(after, before);
    assert_eq!(store.read_history_to_end(run_key, 0).await?, history_before);
    Ok(())
}

#[tokio::test]
async fn update_with_start_refuses_an_admitted_update_while_paused() -> Result<()> {
    assert_multi_operation_refused(0, false, true, false, Answer::Paused).await
}

#[tokio::test]
async fn update_with_start_refuses_an_admitted_update_at_attempt_three() -> Result<()> {
    assert_multi_operation_refused(2, false, false, false, Answer::Failing).await
}

#[tokio::test]
async fn update_with_start_refuses_an_admitted_update_while_closing() -> Result<()> {
    assert_multi_operation_refused(0, true, false, false, Answer::Closing).await
}

/// Attaching to an admitted update refuses callbacks without a request id
/// (`update/update.go:384-395 @ v1.32.0`), but only after the running
/// workflow's refusals.
#[tokio::test]
async fn update_with_start_refuses_callbacks_when_attaching() -> Result<()> {
    assert_multi_operation_refused(0, false, false, true, Answer::Callbacks).await?;
    assert_multi_operation_refused(0, false, true, true, Answer::Paused).await
}

/// A start that would meet the running workflow's conflict policy first applies
/// the update to the new run, which refuses callbacks without a request id: the
/// update leg fails, not the start, and nothing changes
/// (`startworkflow/api.go:186-221, 254-271`; `multioperation/api.go:344-353
/// @ v1.32.0`). With no run at all, none is started.
#[tokio::test]
async fn update_with_start_refuses_callbacks_before_the_start() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    for running in [false, true] {
        let run_key = if running {
            Some(start(&runtime, namespace_id).await?)
        } else {
            None
        };
        let before = match run_key {
            Some(run_key) => Some((
                store.load_run(run_key).await?,
                store.read_history_to_end(run_key, 0).await?,
            )),
            None => None,
        };
        let error = runtime
            .execute_multi_operation(
                StartRequest {
                    request: context("another-start"),
                    ..start_request(namespace_id)
                },
                "new-update".to_string(),
                UPDATE_NAME.to_string(),
                payloads("input"),
                context("update-with-start"),
                Duration::milliseconds(50),
                UpdateWaitPolicy::Admitted,
                0,
                true,
            )
            .await
            .expect_err("callbacks without a request id are refused");
        let MultiOperationError::UpdateFailed { started, source } =
            error.downcast::<MultiOperationError>()?
        else {
            panic!("the update leg must fail");
        };
        assert!(!started);
        assert_eq!(answer(Err(source)), Answer::Callbacks);
        match (run_key, before) {
            (Some(run_key), Some((state, history))) => {
                assert_eq!(store.load_run(run_key).await?, state);
                assert_eq!(store.read_history_to_end(run_key, 0).await?, history);
            }
            _ => assert_eq!(
                store.resolve_execution(&execution(namespace_id)).await?,
                None
            ),
        }
    }
    Ok(())
}

/// A closed run answers an update it completed as it would without callbacks:
/// only a running workflow attaches them (`updateworkflow/api.go:118-125
/// @ v1.32.0`). The edge names the closed run by its id, as here.
#[tokio::test]
async fn a_closed_run_answers_a_completed_update_despite_callbacks() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    let task = completed_update(&runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await?;
    let LoadedRun::Existing(closed) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    assert!(!closed.status.is_open());
    let snapshot = runtime
        .update_workflow(
            ExecutionRef {
                run_id: Some(closed.run_id),
                ..execution(namespace_id)
            },
            UPDATE_ID.to_string(),
            UPDATE_NAME.to_string(),
            payloads("input"),
            context("after-close"),
            Duration::milliseconds(50),
            UpdateWaitPolicy::Completed,
            0,
            true,
        )
        .await?;
    assert_eq!(snapshot.stage, UpdateLifecycleStage::Completed);
    Ok(())
}

/// An update-with-start whose update already completed returns the stored
/// outcome and changes nothing
/// (`service/history/api/multioperation/api.go:193-205 @ v1.32.0`).
#[tokio::test]
async fn update_with_start_returns_an_already_completed_update_unchanged() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    completed_update(&runtime, namespace_id).await?;
    let LoadedRun::Existing(before) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    let history_before = store.read_history_to_end(run_key, 0).await?;
    // Callbacks without a request id change nothing here: the completed update
    // is returned before any check of the request
    // (`multioperation/api.go:193-205 @ v1.32.0`).
    for callbacks in [false, true] {
        let result = runtime
            .execute_multi_operation(
                start_request(namespace_id),
                UPDATE_ID.to_string(),
                UPDATE_NAME.to_string(),
                payloads("input"),
                context("repeat-with-start"),
                Duration::milliseconds(50),
                UpdateWaitPolicy::Admitted,
                0,
                callbacks,
            )
            .await?;
        assert!(!result.started);
        assert!(result.update_already_completed);
        assert_eq!(result.run_id, before.run_id);
        assert_eq!(result.update.stage, UpdateLifecycleStage::Completed);
        assert!(matches!(
            &result.update.outcome,
            Some(UpdateOutcome::Completed { result, .. }) if *result == payloads("done")
        ));
        let LoadedRun::Existing(after) = store.load_run(run_key).await? else {
            panic!("the run is stored");
        };
        assert_eq!(after, before);
        assert_eq!(store.read_history_to_end(run_key, 0).await?, history_before);
    }
    Ok(())
}

/// What a refused Update-with-Start answered.
#[derive(Debug, PartialEq)]
enum StartAnswer {
    /// The start's refusal, with its text.
    Refused(String),
    /// The ID policies' rejection.
    Rejected,
    /// The update leg's refusal of callbacks without a request id, with no
    /// run started.
    Callbacks,
}

fn start_answer(result: Result<tokeira_runtime::MultiOperationResult>) -> StartAnswer {
    match result
        .expect_err("the start must not be accepted")
        .downcast::<MultiOperationError>()
    {
        Ok(MultiOperationError::StartRefused { message }) => StartAnswer::Refused(message),
        Ok(MultiOperationError::StartRejected { .. }) => StartAnswer::Rejected,
        Ok(MultiOperationError::UpdateFailed {
            started: false,
            source,
        }) if source
            .downcast_ref::<UpdateCallbacksWithoutRequestId>()
            .is_some() =>
        {
            StartAnswer::Callbacks
        }
        other => panic!("expected the start's error, got {other:?}"),
    }
}

/// Drive every path of an Update-with-Start whose start carries `refusals`.
///
/// A fault among history's checks of a start refuses only a call that would
/// start a new run: a completed update's replay, a known update, a
/// deduplicated start and USE_EXISTING on a running workflow apply the update
/// without those checks, and every other path answers the fault as the
/// start's error, ahead of the ID policies
/// (`service/history/api/multioperation/api.go:186-236, 360-368`;
/// `service/history/api/startworkflow/api.go:119-142, 182-189, 329-347, 412-462
/// @ v1.31.0`). Tokeira's own refusal applies only where a run is about to be
/// started: after history's, after the ID policies' answer, and before
/// anything is written.
async fn assert_start_refusals_apply_only_to_a_new_run(
    refusals: tokeira_runtime::NewRunRefusals,
) -> Result<()> {
    use tokeira_kernel::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy};

    // Where a run would be started: history's refusal, else Tokeira's own.
    let starting = StartAnswer::Refused(
        refusals
            .history
            .clone()
            .or(refusals.own.clone())
            .expect("a refusal"),
    );
    // Where the ID policies reject: history's refusal comes first, Tokeira's
    // own does not apply.
    let rejecting = match &refusals.history {
        Some(message) => StartAnswer::Refused(message.clone()),
        None => StartAnswer::Rejected,
    };

    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let call = |request: StartRequest, update_id: &str| {
        let runtime = &runtime;
        let update_id = update_id.to_string();
        let refusals = refusals.clone();
        async move {
            runtime
                .execute_multi_operation_refusing_new_run(
                    request,
                    update_id.clone(),
                    UPDATE_NAME.to_string(),
                    payloads("input"),
                    context(&format!("request-{update_id}")),
                    Duration::milliseconds(50),
                    UpdateWaitPolicy::Admitted,
                    0,
                    false,
                    refusals,
                )
                .await
        }
    };
    let another = |namespace_id: NamespaceId, policy: WorkflowIdConflictPolicy| {
        let mut request = start_request(namespace_id);
        request.request = context("another-start");
        request.conflict_policy = policy;
        request
    };

    // No workflow: the call would start one, so it is refused and nothing is
    // stored.
    let namespace_id = NamespaceId::new();
    assert_eq!(
        start_answer(call(start_request(namespace_id), UPDATE_ID).await),
        starting
    );
    assert!(
        store
            .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
            .await?
            .is_none()
    );

    let run_key = start(&runtime, namespace_id).await?;
    let LoadedRun::Existing(before) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    let history_before = store.read_history_to_end(run_key, 0).await?;

    // Running, another request, FAIL: the policy rejects.
    assert_eq!(
        start_answer(
            call(
                another(namespace_id, WorkflowIdConflictPolicy::Fail),
                UPDATE_ID
            )
            .await
        ),
        rejecting
    );
    // TERMINATE_EXISTING would start a run: refused, and the running workflow
    // is left running.
    assert_eq!(
        start_answer(
            call(
                another(namespace_id, WorkflowIdConflictPolicy::TerminateExisting),
                UPDATE_ID,
            )
            .await
        ),
        starting
    );
    let LoadedRun::Existing(after) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    assert_eq!(after, before);
    assert_eq!(after.status, tokeira_types::ExecutionStatus::Running);
    assert_eq!(store.read_history_to_end(run_key, 0).await?, history_before);
    assert_eq!(
        store
            .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
            .await?,
        Some(run_key)
    );

    // The start deduplicated by its request ID: the update is applied.
    let applied = call(start_request(namespace_id), "deduplicated").await?;
    assert!(!applied.started);
    assert_eq!(applied.run_key, run_key);

    // USE_EXISTING: the update is applied.
    let applied = call(
        another(namespace_id, WorkflowIdConflictPolicy::UseExisting),
        "use-existing",
    )
    .await?;
    assert!(!applied.started);
    assert_eq!(applied.run_key, run_key);

    // A known update: the caller attaches to it, whatever the policy.
    let attached = call(
        another(namespace_id, WorkflowIdConflictPolicy::Fail),
        "use-existing",
    )
    .await?;
    assert!(!attached.started);
    assert_eq!(attached.run_key, run_key);

    let LoadedRun::Existing(state) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    assert!(state.admitted_updates.contains("deduplicated"));
    assert!(state.admitted_updates.contains("use-existing"));

    // A completed update: its outcome is replayed, whatever the policy.
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    let task = completed_update(&runtime, namespace_id).await?;
    let replayed = call(
        another(namespace_id, WorkflowIdConflictPolicy::Fail),
        UPDATE_ID,
    )
    .await?;
    assert!(!replayed.started);
    assert_eq!(replayed.run_key, run_key);
    assert_eq!(
        replayed.update.stage,
        tokeira_runtime::UpdateLifecycleStage::Completed
    );

    // A closed run. A reuse policy that refuses it rejects; one that allows
    // it would start a run, so the start is refused and no run is created.
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await?;
    let mut request = another(namespace_id, WorkflowIdConflictPolicy::Fail);
    request.reuse_policy = WorkflowIdReusePolicy::RejectDuplicate;
    assert_eq!(start_answer(call(request, "after-close").await), rejecting);
    assert_eq!(
        start_answer(
            call(
                another(namespace_id, WorkflowIdConflictPolicy::Fail),
                "after-close"
            )
            .await
        ),
        starting
    );
    assert_eq!(
        store
            .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
            .await?,
        Some(run_key)
    );
    Ok(())
}

const HISTORY_REFUSAL: &str = "Blob data size exceeds limit.";
const OWN_REFUSAL: &str = "a refusal of Tokeira's own";

#[tokio::test]
async fn update_with_start_checks_the_start_only_when_it_starts_a_run() -> Result<()> {
    assert_start_refusals_apply_only_to_a_new_run(tokeira_runtime::NewRunRefusals {
        history: Some(HISTORY_REFUSAL.to_string()),
        pinned_version_membership: false,
        own: None,
    })
    .await
}

#[tokio::test]
async fn update_with_start_makes_its_own_refusal_only_where_a_run_starts() -> Result<()> {
    assert_start_refusals_apply_only_to_a_new_run(tokeira_runtime::NewRunRefusals {
        history: None,
        pinned_version_membership: false,
        own: Some(OWN_REFUSAL.to_string()),
    })
    .await
}

#[tokio::test]
async fn update_with_start_answers_historys_refusal_ahead_of_its_own() -> Result<()> {
    assert_start_refusals_apply_only_to_a_new_run(tokeira_runtime::NewRunRefusals {
        history: Some(HISTORY_REFUSAL.to_string()),
        pinned_version_membership: false,
        own: Some(OWN_REFUSAL.to_string()),
    })
    .await
}

/// Drive every path of an Update-with-Start that starts a run or applies the
/// ID policies, with update callbacks and no request id, and a start that
/// carries `refusals`. Each path answers `expected` and writes nothing.
///
/// v1.32.0's starter checks the start (`Starter.prepare`), then builds the
/// new run and applies the update to it, which refuses the callbacks, and
/// only then meets an existing run, where the ID policies answer
/// (`service/history/api/startworkflow/api.go:119-160, 186-193, 206-221, 268`;
/// `service/history/api/multioperation/api.go:275-281 @ v1.32.0`). So
/// history's refusal of the start comes first, the callback refusal second,
/// and the policies' rejection after both. Tokeira's own refusal, made only
/// where a run is about to start, comes after the callback refusal.
async fn assert_callbacks_refused_after_the_starts_checks(
    refusals: tokeira_runtime::NewRunRefusals,
    expected: StartAnswer,
) -> Result<()> {
    use tokeira_kernel::{WorkflowIdConflictPolicy, WorkflowIdReusePolicy};

    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let call = |namespace_id: NamespaceId,
                conflict: WorkflowIdConflictPolicy,
                reuse: WorkflowIdReusePolicy| {
        let runtime = &runtime;
        let refusals = refusals.clone();
        let mut request = start_request(namespace_id);
        request.request = context("another-start");
        request.conflict_policy = conflict;
        request.reuse_policy = reuse;
        async move {
            runtime
                .execute_multi_operation_refusing_new_run(
                    request,
                    "new-update".to_string(),
                    UPDATE_NAME.to_string(),
                    payloads("input"),
                    context("update-with-start"),
                    Duration::milliseconds(50),
                    UpdateWaitPolicy::Admitted,
                    0,
                    true,
                    refusals,
                )
                .await
        }
    };
    let latest_run = |namespace_id: NamespaceId| {
        let store = &store;
        async move {
            store
                .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
                .await
        }
    };

    // No workflow: no run is started.
    let namespace_id = NamespaceId::new();
    assert_eq!(
        start_answer(
            call(
                namespace_id,
                WorkflowIdConflictPolicy::Fail,
                WorkflowIdReusePolicy::AllowDuplicate,
            )
            .await
        ),
        expected,
        "no workflow"
    );
    assert_eq!(latest_run(namespace_id).await?, None);

    // A running workflow: FAIL rejects, TERMINATE_EXISTING would start a run.
    // Either way the workflow is left as it was.
    let run_key = start(&runtime, namespace_id).await?;
    let before = store.load_run(run_key).await?;
    let history_before = store.read_history_to_end(run_key, 0).await?;
    for conflict in [
        WorkflowIdConflictPolicy::Fail,
        WorkflowIdConflictPolicy::TerminateExisting,
    ] {
        assert_eq!(
            start_answer(
                call(
                    namespace_id,
                    conflict,
                    WorkflowIdReusePolicy::AllowDuplicate,
                )
                .await
            ),
            expected,
            "running, {conflict:?}"
        );
        assert_eq!(store.load_run(run_key).await?, before, "{conflict:?}");
        assert_eq!(
            store.read_history_to_end(run_key, 0).await?,
            history_before,
            "{conflict:?}"
        );
    }

    // A closed workflow: REJECT_DUPLICATE rejects, ALLOW_DUPLICATE would
    // start a run. No run is started.
    let task = poll(&runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await?;
    for reuse in [
        WorkflowIdReusePolicy::RejectDuplicate,
        WorkflowIdReusePolicy::AllowDuplicate,
    ] {
        assert_eq!(
            start_answer(call(namespace_id, WorkflowIdConflictPolicy::Fail, reuse).await),
            expected,
            "closed, {reuse:?}"
        );
        assert_eq!(latest_run(namespace_id).await?, Some(run_key), "{reuse:?}");
    }
    Ok(())
}

/// History's refusal of the start outranks the callback refusal on every
/// path that checks the start.
#[tokio::test]
async fn update_with_start_answers_historys_refusal_ahead_of_callbacks() -> Result<()> {
    assert_callbacks_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: Some(HISTORY_REFUSAL.to_string()),
            pinned_version_membership: false,
            own: None,
        },
        StartAnswer::Refused(HISTORY_REFUSAL.to_string()),
    )
    .await
}

/// The callback refusal outranks Tokeira's own refusal, and the ID policies'
/// rejection, where the own refusal does not apply.
#[tokio::test]
async fn update_with_start_refuses_callbacks_ahead_of_its_own_refusal() -> Result<()> {
    assert_callbacks_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: None,
            pinned_version_membership: false,
            own: Some(OWN_REFUSAL.to_string()),
        },
        StartAnswer::Callbacks,
    )
    .await
}

/// With no refusal of the start, the callback refusal outranks the ID
/// policies' rejection.
#[tokio::test]
async fn update_with_start_refuses_callbacks_ahead_of_the_id_policies() -> Result<()> {
    assert_callbacks_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals::default(),
        StartAnswer::Callbacks,
    )
    .await
}

async fn closing_retry(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<StartedWorkflowTask> {
    start(runtime, namespace_id).await?;
    let task = poll(runtime, namespace_id).await?;
    runtime
        .signal_workflow(execution(namespace_id), signal("buffered"))
        .await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await
        .expect_err("the close bounces off the buffered signal");
    let retry = poll(runtime, namespace_id).await?;
    assert_eq!(retry.token.attempt, 1);
    assert_eq!(
        answer(request_update(runtime, namespace_id, "closing").await),
        Answer::Closing
    );
    Ok(retry)
}

async fn timeout_closing_retry(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<()> {
    let retry = closing_retry(runtime, namespace_id).await?;
    let result = runtime
        .submit(
            retry.token.run_key,
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: retry.token.logical_seq,
                started_event_id: retry.token.started_event_id,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: OffsetDateTime::now_utc() + Duration::seconds(11),
            }),
        )
        .await?;
    assert!(matches!(result, CommitResult::Applied { .. }));
    assert_eq!(poll(runtime, namespace_id).await?.token.attempt, 2);
    Ok(())
}

#[tokio::test]
async fn a_timed_out_close_retry_allows_updates_on_attempt_two() -> Result<()> {
    let runtime = runtime(Arc::new(InMemoryStore::default()));
    let namespace_id = NamespaceId::new();
    timeout_closing_retry(&runtime, namespace_id).await?;
    assert_eq!(
        answer(request_update(&runtime, namespace_id, "after-timeout").await),
        Answer::Taken
    );
    Ok(())
}

#[tokio::test]
async fn a_timed_out_close_retry_allows_signals_on_attempt_two() -> Result<()> {
    let runtime = runtime(Arc::new(InMemoryStore::default()));
    let namespace_id = NamespaceId::new();
    timeout_closing_retry(&runtime, namespace_id).await?;
    runtime
        .signal_workflow(execution(namespace_id), signal("after-timeout"))
        .await?;
    Ok(())
}

#[tokio::test]
async fn a_worker_failed_close_retry_allows_updates() -> Result<()> {
    let runtime = runtime(Arc::new(InMemoryStore::default()));
    let namespace_id = NamespaceId::new();
    let retry = closing_retry(&runtime, namespace_id).await?;
    runtime
        .fail_workflow_task(
            retry.token,
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
            None,
            WorkerIdentity("worker".to_string()),
            context("failed-retry"),
            OffsetDateTime::now_utc(),
        )
        .await?;
    assert_eq!(poll(&runtime, namespace_id).await?.token.attempt, 2);
    assert_eq!(
        answer(request_update(&runtime, namespace_id, "after-failure").await),
        Answer::Taken
    );
    Ok(())
}

async fn server_failed_close_retry(command: WorkflowCommand) -> Result<()> {
    let runtime = runtime(Arc::new(InMemoryStore::default()));
    let namespace_id = NamespaceId::new();
    let retry = closing_retry(&runtime, namespace_id).await?;
    let error = runtime
        .complete_workflow_task(completion(retry, vec![command]))
        .await
        .expect_err("the invalid completion fails the started task");
    assert!(
        error.downcast_ref::<InvalidWorkflowCommand>().is_some(),
        "{error:#}"
    );
    assert_eq!(poll(&runtime, namespace_id).await?.token.attempt, 2);
    assert_eq!(
        answer(request_update(&runtime, namespace_id, "after-failure").await),
        Answer::Taken
    );
    Ok(())
}

#[tokio::test]
async fn an_invalid_command_closing_the_retry_allows_updates() -> Result<()> {
    server_failed_close_retry(WorkflowCommand::InvalidSearchAttributes {
        message: "invalid search attribute".to_string(),
    })
    .await
}

#[tokio::test]
async fn a_bad_message_closing_the_retry_allows_updates() -> Result<()> {
    server_failed_close_retry(WorkflowCommand::ProtocolMessage {
        message_id: "missing".to_string(),
        body: UpdateProtocolBody::UnresolvedMessage {
            message_id: "missing".to_string(),
        },
    })
    .await
}

// Feature: update-refusals, Property 1: The refusals come first, in order
// Feature: update-refusals, Property 2: A refused request leaves no trace
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    /// Whatever the run's combination of failing tasks, a close attempt and a
    /// pause, and whether the request repeats an update the run holds, the first
    /// of v1.31.0's refusals that holds answers, paused then failing then
    /// closing, and a run none holds for takes the request. A refused request
    /// changes nothing: the run's state, its history and its updates.
    #[test]
    fn the_refusals_come_first_in_order_and_leave_no_trace(
        known in any::<bool>(),
        failures in 0usize..4,
        closing in any::<bool>(),
        paused in any::<bool>(),
    ) {
        let tokio = tokio::runtime::Runtime::new().unwrap();
        tokio.block_on(async {
            let store = Arc::new(InMemoryStore::default());
            let runtime = runtime(store.clone());
            let namespace_id = NamespaceId::new();
            let run_key = prepare(&runtime, namespace_id, known, failures, closing, paused)
                .await
                .unwrap();
            let tokeira_kernel::LoadedRun::Existing(before) = store.load_run(run_key).await.unwrap()
            else {
                panic!("the run is stored");
            };
            let history_before = store.read_history_to_end(run_key, 0).await.unwrap();
            let expected = if paused {
                Answer::Paused
            } else if before.workflow_task_attempt >= 3 {
                Answer::Failing
            } else if closing {
                Answer::Closing
            } else {
                Answer::Taken
            };
            let update_id = if known { UPDATE_ID } else { "new-update" };
            let answered = answer(
                runtime
                    .update_workflow(
                        execution(namespace_id),
                        update_id.to_string(),
                        UPDATE_NAME.to_string(),
                        payloads("input"),
                        context("request"),
                        Duration::milliseconds(50),
                        UpdateWaitPolicy::Admitted,
                        0,
                        false,
                    )
                    .await,
            );
            prop_assert_eq!(&answered, &expected);
            if expected != Answer::Taken {
                let tokeira_kernel::LoadedRun::Existing(after) =
                    store.load_run(run_key).await.unwrap()
                else {
                    panic!("the run is stored");
                };
                prop_assert_eq!(&after, &before);
                prop_assert_eq!(
                    store.read_history_to_end(run_key, 0).await.unwrap(),
                    history_before
                );
                if !known {
                    let poll = runtime
                        .poll_workflow_update(
                            execution(namespace_id),
                            update_id.to_string(),
                            UpdateWaitPolicy::Admitted,
                            Duration::milliseconds(50),
                        )
                        .await;
                    prop_assert!(poll.is_err(), "the refused update is known: {:?}", poll);
                }
            }
            Ok(())
        })?;
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: v132-lifecycle-fidelity, Property 11: callback precondition
    // Callbacks without a request id are refused last: after the running
    // workflow's refusals, after the update limits for a new id, and on
    // attaching for a known one, leaving no trace
    // (updateworkflow/api.go:127-171; update/update.go:320-334, 384-395 @ v1.32.0).
    #[test]
    fn callbacks_without_a_request_id_are_refused_last(
        known in any::<bool>(),
        failures in 0usize..4,
        closing in any::<bool>(),
        paused in any::<bool>(),
        oversized in any::<bool>(),
    ) {
        let tokio = tokio::runtime::Runtime::new().unwrap();
        tokio.block_on(async {
            let store = Arc::new(InMemoryStore::default());
            let runtime = runtime(store.clone());
            let namespace_id = NamespaceId::new();
            let run_key = prepare(&runtime, namespace_id, known, failures, closing, paused)
                .await
                .unwrap();
            let tokeira_kernel::LoadedRun::Existing(before) = store.load_run(run_key).await.unwrap()
            else {
                panic!("the run is stored");
            };
            let history_before = store.read_history_to_end(run_key, 0).await.unwrap();
            let expected = if paused {
                Answer::Paused
            } else if before.workflow_task_attempt >= 3 {
                Answer::Failing
            } else if closing {
                Answer::Closing
            } else if oversized && !known {
                Answer::PayloadLimit
            } else {
                Answer::Callbacks
            };
            let update_id = if known { UPDATE_ID } else { "new-update" };
            let request_bytes = if oversized {
                u64::try_from(MAX_IN_FLIGHT_UPDATE_PAYLOADS).unwrap()
            } else {
                0
            };
            let answered = answer(
                runtime
                    .update_workflow(
                        execution(namespace_id),
                        update_id.to_string(),
                        UPDATE_NAME.to_string(),
                        payloads("input"),
                        context("request"),
                        Duration::milliseconds(50),
                        UpdateWaitPolicy::Admitted,
                        request_bytes,
                        true,
                    )
                    .await,
            );
            prop_assert_eq!(&answered, &expected);
            let tokeira_kernel::LoadedRun::Existing(after) = store.load_run(run_key).await.unwrap()
            else {
                panic!("the run is stored");
            };
            prop_assert_eq!(&after, &before);
            prop_assert_eq!(store.read_history_to_end(run_key, 0).await.unwrap(), history_before);
            Ok(())
        })?;
    }
}

/// The run's task keeps failing once the lane applies the request, though the
/// request was read before: the kernel refuses the update itself.
#[tokio::test]
async fn the_lane_refuses_an_update_to_a_workflow_whose_task_keeps_failing() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    fail_tasks(&runtime, namespace_id, 2).await?;
    let refused = runtime
        .submit(
            run_key,
            tokeira_kernel::Command::Update(tokeira_kernel::UpdateRequest {
                update_id: UPDATE_ID.to_string(),
                update_name: UPDATE_NAME.to_string(),
                input: payloads("input"),
                request: context("raced"),
                now: OffsetDateTime::now_utc(),
                limits: Default::default(),
                request_bytes: 0,
                in_flight_request_bytes: 0,
                readmit: false,
                callbacks_without_request_id: false,
            }),
        )
        .await
        .expect_err("the kernel refuses the update");
    assert!(
        matches!(
            refused.downcast_ref::<KernelRejected>(),
            Some(KernelRejected(
                tokeira_kernel::Reject::UpdateWorkflowTaskFailing
            ))
        ),
        "{refused:#}"
    );
    Ok(())
}
