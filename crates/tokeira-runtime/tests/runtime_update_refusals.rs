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
    TerminateRequest, UpdateProtocolBody, VersioningOverride, WorkerDeploymentVersionRef,
    WorkflowCommand, WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowTaskCompletedRequest,
    WorkflowTaskFailedCause, WorkflowTaskTimedOutRequest, WorkflowTaskTimeoutType,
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
        command_annotations: Default::default(),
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
            tokeira_kernel::AdmittedUpdateRequest::new(
                UPDATE_ID.to_string(),
                UPDATE_NAME.to_string(),
                payloads("input"),
            ),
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

async fn callback_request(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    id: &str,
    policy: UpdateWaitPolicy,
) -> Result<UpdateLifecycleSnapshot> {
    let mut request =
        tokeira_kernel::AdmittedUpdateRequest::new(UPDATE_ID, UPDATE_NAME, payloads("other"));
    request.request_id = id.into();
    request.completion_callbacks = vec![id.as_bytes().to_vec()];
    runtime
        .update_workflow(
            execution(namespace_id),
            request,
            context(id),
            Duration::seconds(5),
            policy,
            0,
            false,
        )
        .await
}

async fn accept_callback_update(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: StartedWorkflowTask,
    original: tokeira_kernel::AdmittedUpdateRequest,
) -> Result<()> {
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::ProtocolMessage {
                message_id: "accept".into(),
                body: UpdateProtocolBody::Accepted {
                    accepted_request: Some(original),
                    update_id: UPDATE_ID.into(),
                    sequencing_event_id: 1,
                },
            }],
        ))
        .await?;
    Ok(())
}

async fn timeout_task(
    runtime: &TokeiraRuntime<InMemoryStore>,
    task: StartedWorkflowTask,
) -> Result<()> {
    let result = runtime
        .submit(
            task.run_key,
            Command::WorkflowTaskTimedOut(WorkflowTaskTimedOutRequest {
                logical_seq: task.token.logical_seq,
                started_event_id: task.token.started_event_id,
                timeout_type: WorkflowTaskTimeoutType::StartToClose,
                now: OffsetDateTime::now_utc() + Duration::seconds(11),
            }),
        )
        .await?;
    assert!(matches!(result, CommitResult::Applied { .. }));
    Ok(())
}

#[tokio::test]
async fn update_callback_requests_follow_worker_delivery_and_commit_before_return() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    request_update(&runtime, namespace_id, "first").await?;
    let attach =
        |id: &'static str| callback_request(&runtime, namespace_id, id, UpdateWaitPolicy::Admitted);
    attach("before").await?;
    let prepared = runtime.prepare_workflow_start(run_key).await?;
    let offered = store
        .list_dispatchable_workflow_tasks(
            &QueueKey {
                namespace_id,
                task_queue: TaskQueueName(QUEUE.into()),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            1,
        )
        .await?
        .remove(0);
    let task = runtime
        .start_prepared_workflow_task(prepared, offered, WorkerIdentity("worker".into()))
        .await?;
    let registry = runtime.update_registry();
    let original = registry.snapshot_pending_updates(run_key);
    assert_eq!(original.len(), 1);
    assert!(original[0].completion_callbacks.is_empty());
    attach("held").await?;
    attach("held").await?;
    let LoadedRun::Existing(sent) = store.load_run(run_key).await? else {
        panic!("run missing")
    };
    assert_eq!(sent.held_update_callbacks[UPDATE_ID].len(), 1);
    assert_eq!(registry.take_task_updates(&task.token), original);
    accept_callback_update(&runtime, task, original[0].clone()).await?;
    attach("accepted").await?;
    attach("held").await?;
    let LoadedRun::Existing(accepted) = store.load_run(run_key).await? else {
        panic!("run missing")
    };
    assert!(accepted.held_update_callbacks.is_empty());
    assert!(accepted.completion_callbacks.is_empty());
    let history = store.read_history_to_end(run_key, 0).await?;
    let ids = history
        .iter()
        .filter_map(|event| {
            let HistoryEventKind::WorkflowUpdateCallbacksAttached {
                workflow_update_options,
            } = &event.kind
            else {
                return None;
            };
            let options = &workflow_update_options[0];
            assert_eq!(
                accepted.request_id_infos[&options.attached_request_id].event_id,
                event.event_id
            );
            Some(options.attached_request_id.as_str())
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, ["held", "accepted"]);
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    // Feature: v132-nexus, Property 11: update-callback attachment events
    // The lane fixes delivery at start and keeps sent across worker failure and timeout.
    #[test]
    fn update_callback_interleavings_on_the_lane(
        timed_out in any::<bool>(),
        arrivals in prop::collection::vec((0u8..5,0u8..5),0..15),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(check_callback_interleaving(timed_out, arrivals));
    }
}

async fn check_callback_interleaving(timed_out: bool, arrivals: Vec<(u8, u8)>) {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let ns = NamespaceId::new();
    let key = start(&runtime, ns).await.unwrap();
    request_update(&runtime, ns, "original").await.unwrap();
    let mut expected = Vec::new();
    let mut arrivals = arrivals;
    arrivals.extend([(1, 5), (3, 6)]);
    let mut task = None;
    for stage in 0..5 {
        match stage {
            1 | 4 => task = Some(poll(&runtime, ns).await.unwrap()),
            2 => {
                assert_eq!(runtime.pending_update_transports(key, false).len(), 1);
            }
            3 => {
                let first = task.take().unwrap();
                if timed_out {
                    timeout_task(&runtime, first).await.unwrap();
                } else {
                    runtime
                        .fail_workflow_task(
                            first.token,
                            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                            None,
                            WorkerIdentity("worker".into()),
                            context("fail"),
                            OffsetDateTime::now_utc(),
                        )
                        .await
                        .unwrap();
                }
            }
            _ => {}
        }
        for (_, id) in arrivals.iter().filter(|(when, _)| *when == stage) {
            let id = format!("repeat-{id}");
            callback_request(&runtime, ns, &id, UpdateWaitPolicy::Admitted)
                .await
                .unwrap();
            if stage > 0 && !expected.contains(&id) {
                expected.push(id);
            }
        }
    }
    let mut updates = runtime.pending_update_transports(key, false);
    assert_eq!(updates.len(), 1);
    accept_callback_update(&runtime, task.unwrap(), updates.remove(0))
        .await
        .unwrap();
    let actual: Vec<_> = store
        .read_history_to_end(key, 0)
        .await
        .unwrap()
        .into_iter()
        .filter_map(|e| match e.kind {
            HistoryEventKind::WorkflowUpdateCallbacksAttached {
                mut workflow_update_options,
            } => Some(workflow_update_options.remove(0).attached_request_id),
            _ => None,
        })
        .collect();
    assert_eq!(actual, expected);
}

#[tokio::test]
async fn update_callback_abort_discards_holds_and_answers_the_repeat_caller() -> Result<()> {
    for transient in [false, true] {
        let store = Arc::new(InMemoryStore::default());
        let runtime = runtime(store.clone());
        let ns = NamespaceId::new();
        let key = start(&runtime, ns).await?;
        request_update(&runtime, ns, "original").await?;
        if transient {
            fail_tasks(&runtime, ns, 1).await?;
        }
        let task = poll(&runtime, ns).await?;
        let caller = callback_request(&runtime, ns, "aborted", UpdateWaitPolicy::Accepted);
        let fail = async {
            loop {
                if let LoadedRun::Existing(state) = store.load_run(key).await?
                    && state.held_update_callbacks.contains_key(UPDATE_ID)
                {
                    break;
                }
                tokio::task::yield_now().await;
            }
            let bad = if transient {
                WorkflowCommand::InvalidSearchAttributes {
                    message: "bad".into(),
                }
            } else {
                WorkflowCommand::ProtocolMessage {
                    message_id: "bad".into(),
                    body: UpdateProtocolBody::UnresolvedMessage {
                        message_id: "bad".into(),
                    },
                }
            };
            let error = runtime
                .complete_workflow_task(completion(task.clone(), vec![bad]))
                .await
                .unwrap_err();
            assert!(error.is::<InvalidWorkflowCommand>(), "{error:#}");
            Ok::<_, anyhow::Error>(())
        };
        let (answer, failure) = tokio::join!(
            caller,
            tokio::time::timeout(std::time::Duration::from_secs(5), fail)
        );
        failure??;
        let error = answer.unwrap_err();
        assert_eq!(
            error.downcast_ref::<WorkflowNotReady>().unwrap().message,
            "Unable to perform workflow execution update due to unexpected workflow task failure."
        );
        let LoadedRun::Existing(state) = store.load_run(key).await? else {
            panic!("run missing")
        };
        assert!(state.held_update_callbacks.is_empty());
        assert!(state.admitted_updates.contains(UPDATE_ID));
        if transient {
            assert!(
                state
                    .pending_workflow_task
                    .unwrap()
                    .started_event_id
                    .is_some()
            );
            timeout_task(&runtime, task).await?;
        } else {
            callback_request(&runtime, ns, "not-sent", UpdateWaitPolicy::Admitted).await?;
            let retry = poll(&runtime, ns).await?;
            callback_request(&runtime, ns, "retried", UpdateWaitPolicy::Admitted).await?;
            let original = runtime.pending_update_transports(key, false).remove(0);
            accept_callback_update(&runtime, retry, original).await?;
            let LoadedRun::Existing(state) = store.load_run(key).await? else {
                panic!("run missing")
            };
            assert!(state.request_id_infos.contains_key("retried"));
            assert!(!state.request_id_infos.contains_key("aborted"));
            assert!(!state.request_id_infos.contains_key("not-sent"));
        }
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
                        accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                            UPDATE_ID.to_string(),
                            UPDATE_NAME.to_string(),
                            payloads("input"),
                        )),
                        update_id: UPDATE_ID.to_string(),
                        sequencing_event_id: 1,
                    },
                },
                WorkflowCommand::ProtocolMessage {
                    message_id: "respond".to_string(),
                    body: UpdateProtocolBody::Completed {
                        update_id: UPDATE_ID.to_string(),
                        result: payloads("done"),
                        failure: None,
                        identity: String::new(),
                        meta_update_id: Some(UPDATE_ID.to_string()),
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
                HistoryEventKind::WorkflowExecutionUpdateAcceptedV2 { update_id, .. }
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
            accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                UPDATE_ID.to_string(),
                UPDATE_NAME.to_string(),
                payloads("input"),
            )),
            update_id: UPDATE_ID.to_string(),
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
            has_request: true,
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
            identity: String::new(),
            meta_update_id: Some(UPDATE_ID.to_string()),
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
        Err(error) if over_payload_limit(&error) => Answer::PayloadLimit,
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

/// Whether `error` refuses an update on its run's in-flight payload limit.
fn over_payload_limit(error: &anyhow::Error) -> bool {
    matches!(
        error.downcast_ref::<KernelRejected>(),
        Some(KernelRejected(tokeira_kernel::Reject::UpdateLimitExceeded(refusal)))
            if refusal.limit == UpdateLimit::InFlightPayloads
    )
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
            tokeira_kernel::AdmittedUpdateRequest::new(
                UPDATE_ID.to_string(),
                UPDATE_NAME.to_string(),
                payloads("input"),
            ),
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
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "new-update".to_string(),
                    UPDATE_NAME.to_string(),
                    payloads("input"),
                ),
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
            tokeira_kernel::AdmittedUpdateRequest::new(
                UPDATE_ID.to_string(),
                UPDATE_NAME.to_string(),
                payloads("input"),
            ),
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
                tokeira_kernel::AdmittedUpdateRequest::new(
                    UPDATE_ID.to_string(),
                    UPDATE_NAME.to_string(),
                    payloads("input"),
                ),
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
    /// The start's refusal of a pinned version its task queue does not have,
    /// with its text.
    VersionRefused(String),
    /// The ID policies' rejection.
    Rejected,
    /// The start deduplicated against a closed run that records its request
    /// ID, leaving no run for the update.
    Deduped,
    /// The update leg's refusal on its in-flight payload limit, with no run
    /// started.
    PayloadLimit,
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
        Ok(MultiOperationError::StartVersionRefused(
            tokeira_runtime::RegistryError::FailedPrecondition(message),
        )) => StartAnswer::VersionRefused(message),
        Ok(MultiOperationError::StartRejected { .. }) => StartAnswer::Rejected,
        Ok(MultiOperationError::StartDeduped) => StartAnswer::Deduped,
        Ok(MultiOperationError::UpdateFailed {
            started: false,
            source,
        }) if over_payload_limit(&source) => StartAnswer::PayloadLimit,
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
/// A fault among history's checks of a start refuses only a call that goes to
/// the start: a completed update's return, and on a running workflow a known
/// update, a deduplicated start and USE_EXISTING, apply the update without
/// those checks, and every other path, a closed run's included, answers the
/// fault as the start's error, ahead of the ID policies and of a closed run's
/// deduplication of the start
/// (`service/history/api/multioperation/api.go:183-233, 354-367`;
/// `service/history/api/startworkflow/api.go:119-160, 182-221, 324-382
/// @ v1.32.0`). Tokeira's own refusal applies only where a run is about to be
/// started: after history's, after the ID policies' answer, and before
/// anything is written.
async fn assert_start_refusals_apply_only_to_a_new_run(
    refusals: tokeira_runtime::NewRunRefusals,
) -> Result<()> {
    // Where a run would be started: history's refusal, else Tokeira's own.
    let starting = StartAnswer::Refused(
        refusals
            .history
            .clone()
            .or(refusals.own.clone())
            .expect("a refusal"),
    );
    // Where the ID policies reject, or a closed run deduplicates the start:
    // history's refusal comes first, Tokeira's own does not apply.
    let refused_by_history = |otherwise: StartAnswer| match &refusals.history {
        Some(message) => StartAnswer::Refused(message.clone()),
        None => otherwise,
    };
    let rejecting = refused_by_history(StartAnswer::Rejected);
    let deduplicating = refused_by_history(StartAnswer::Deduped);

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
                    tokeira_kernel::AdmittedUpdateRequest::new(
                        update_id.clone(),
                        UPDATE_NAME.to_string(),
                        payloads("input"),
                    ),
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
    // The closed run records the start's request ID as its start: the start
    // is deduplicated against it and starts nothing.
    assert_eq!(
        start_answer(call(start_request(namespace_id), "after-close").await),
        deduplicating
    );
    assert_eq!(
        store
            .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
            .await?,
        Some(run_key)
    );
    // The completed update is still returned from the closed run, whatever
    // the start would meet.
    let replayed = call(start_request(namespace_id), UPDATE_ID).await?;
    assert!(!replayed.started);
    assert!(replayed.update_already_completed);
    assert_eq!(replayed.run_key, run_key);
    Ok(())
}

const HISTORY_REFUSAL: &str = "Blob data size exceeds limit.";
const OWN_REFUSAL: &str = "a refusal of Tokeira's own";

/// History's refusal of a start pinned to a version its task queue does not
/// have (`common/worker_versioning/worker_versioning.go:83-84 @ v1.32.0`).
const VERSION_ABSENT: &str = "Pinned version 'absent-deployment:build' is not present in task queue 'refusals-queue' of type 'Workflow'";

/// Pin the start to a version no deployment has put in its task queue.
fn pin_to_an_absent_version(request: &mut StartRequest) {
    request.versioning_override = Some(VersioningOverride::Pinned {
        version: WorkerDeploymentVersionRef {
            deployment_name: "absent-deployment".to_string(),
            build_id: "build".to_string(),
        },
    });
}

#[tokio::test]
async fn update_with_start_checks_the_start_only_when_it_starts_a_run() -> Result<()> {
    Box::pin(assert_start_refusals_apply_only_to_a_new_run(
        tokeira_runtime::NewRunRefusals {
            history: Some(HISTORY_REFUSAL.to_string()),
            pinned_version_membership: false,
            own: None,
        },
    ))
    .await
}

#[tokio::test]
async fn update_with_start_makes_its_own_refusal_only_where_a_run_starts() -> Result<()> {
    Box::pin(assert_start_refusals_apply_only_to_a_new_run(
        tokeira_runtime::NewRunRefusals {
            history: None,
            pinned_version_membership: false,
            own: Some(OWN_REFUSAL.to_string()),
        },
    ))
    .await
}

#[tokio::test]
async fn update_with_start_answers_historys_refusal_ahead_of_its_own() -> Result<()> {
    Box::pin(assert_start_refusals_apply_only_to_a_new_run(
        tokeira_runtime::NewRunRefusals {
            history: Some(HISTORY_REFUSAL.to_string()),
            pinned_version_membership: false,
            own: Some(OWN_REFUSAL.to_string()),
        },
    ))
    .await
}

/// Drive every path of an Update-with-Start that goes to the start, where the
/// update's request measures `update_request_bytes`, `callbacks` says it
/// carries callbacks and no request id, and the start carries `refusals`,
/// pinned to a version absent from its task queue when they check the pinned
/// version. Each path answers `expected` and writes nothing.
///
/// v1.32.0's starter checks the start (`Starter.prepare`), then builds the
/// new run and applies the update to it, which admits the update against the
/// in-flight payload limit and then refuses callbacks without a request id,
/// and only then meets an existing run, where a closed run that records the
/// start's request ID deduplicates the start and the ID policies answer
/// otherwise (`service/history/api/startworkflow/api.go:119-160, 182-221,
/// 254-271, 324-382`; `service/history/api/multioperation/api.go:235-283`;
/// `service/history/api/updateworkflow/api.go:161-171`;
/// `service/history/workflow/update/registry.go:415-436`;
/// `service/history/workflow/update/update.go:320-334, 384-395 @ v1.32.0`).
/// So history's refusal of the start comes first, its pinned version's
/// absence the last of those, the payload limit next, the callback refusal
/// after it, and the deduplication or the policies' rejection after them all.
/// Tokeira's own refusal, made only where a run is about to start, comes after
/// the update's refusals.
async fn assert_update_refused_after_the_starts_checks(
    refusals: tokeira_runtime::NewRunRefusals,
    update_request_bytes: u64,
    callbacks: bool,
    expected: StartAnswer,
) -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone()).with_worker_deployment_repository(store.clone());
    let call = |namespace_id: NamespaceId,
                start_request_id: &str,
                conflict: WorkflowIdConflictPolicy,
                reuse: WorkflowIdReusePolicy| {
        let runtime = &runtime;
        let refusals = refusals.clone();
        let mut request = start_request(namespace_id);
        request.request = context(start_request_id);
        request.conflict_policy = conflict;
        request.reuse_policy = reuse;
        if refusals.pinned_version_membership {
            pin_to_an_absent_version(&mut request);
        }
        async move {
            runtime
                .execute_multi_operation_refusing_new_run(
                    request,
                    tokeira_kernel::AdmittedUpdateRequest::new(
                        "new-update".to_string(),
                        UPDATE_NAME.to_string(),
                        payloads("input"),
                    ),
                    context("update-with-start"),
                    Duration::milliseconds(50),
                    UpdateWaitPolicy::Admitted,
                    update_request_bytes,
                    callbacks,
                    refusals,
                )
                .await
        }
    };

    // No workflow: no run is started.
    let namespace_id = NamespaceId::new();
    assert_eq!(
        start_answer(
            call(
                namespace_id,
                "another-start",
                WorkflowIdConflictPolicy::Fail,
                WorkflowIdReusePolicy::AllowDuplicate,
            )
            .await
        ),
        expected,
        "no workflow"
    );
    assert_eq!(latest_run(&store, namespace_id).await, None);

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
                    "another-start",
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
    // start a run, and the run's own start request ID is deduplicated. No run
    // is started.
    let task = poll(&runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await?;
    let closed = store.load_run(run_key).await?;
    let closed_history = store.read_history_to_end(run_key, 0).await?;
    for (start_request_id, reuse) in [
        ("another-start", WorkflowIdReusePolicy::RejectDuplicate),
        ("another-start", WorkflowIdReusePolicy::AllowDuplicate),
        ("start", WorkflowIdReusePolicy::AllowDuplicate),
    ] {
        assert_eq!(
            start_answer(
                call(
                    namespace_id,
                    start_request_id,
                    WorkflowIdConflictPolicy::Fail,
                    reuse
                )
                .await
            ),
            expected,
            "closed, {start_request_id}, {reuse:?}"
        );
        assert_eq!(
            latest_run(&store, namespace_id).await,
            Some(run_key),
            "{reuse:?}"
        );
        assert_eq!(store.load_run(run_key).await?, closed, "{reuse:?}");
        assert_eq!(
            store.read_history_to_end(run_key, 0).await?,
            closed_history,
            "{reuse:?}"
        );
    }
    Ok(())
}

/// History's refusal of the start outranks the callback refusal on every
/// path that checks the start.
#[tokio::test]
async fn update_with_start_answers_historys_refusal_ahead_of_callbacks() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: Some(HISTORY_REFUSAL.to_string()),
            pinned_version_membership: false,
            own: None,
        },
        0,
        true,
        StartAnswer::Refused(HISTORY_REFUSAL.to_string()),
    )
    .await
}

/// History's other checks of the start outrank its pinned version, the last
/// of them, on every path that checks the start.
#[tokio::test]
async fn update_with_start_answers_historys_refusal_ahead_of_the_pinned_version() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: Some(HISTORY_REFUSAL.to_string()),
            pinned_version_membership: true,
            own: None,
        },
        0,
        false,
        StartAnswer::Refused(HISTORY_REFUSAL.to_string()),
    )
    .await
}

/// A pinned version absent from the start's task queue outranks the update's
/// in-flight payload limit, the callback refusal and Tokeira's own refusal,
/// and so the ID policies' rejection and a closed run's deduplication of the
/// start.
#[tokio::test]
async fn update_with_start_answers_the_pinned_version_before_the_update() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: None,
            pinned_version_membership: true,
            own: Some(OWN_REFUSAL.to_string()),
        },
        u64::try_from(MAX_IN_FLIGHT_UPDATE_PAYLOADS).unwrap(),
        true,
        StartAnswer::VersionRefused(VERSION_ABSENT.to_string()),
    )
    .await
}

/// The callback refusal outranks Tokeira's own refusal, and the ID policies'
/// rejection and a closed run's deduplication, where the own refusal does
/// not apply.
#[tokio::test]
async fn update_with_start_refuses_callbacks_ahead_of_its_own_refusal() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: None,
            pinned_version_membership: false,
            own: Some(OWN_REFUSAL.to_string()),
        },
        0,
        true,
        StartAnswer::Callbacks,
    )
    .await
}

/// With no refusal of the start, the callback refusal outranks the ID
/// policies' rejection and a closed run's deduplication.
#[tokio::test]
async fn update_with_start_refuses_callbacks_ahead_of_the_id_policies() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals::default(),
        0,
        true,
        StartAnswer::Callbacks,
    )
    .await
}

/// History's refusal of the start outranks the update's in-flight payload
/// limit on every path that checks the start.
#[tokio::test]
async fn update_with_start_answers_historys_refusal_ahead_of_the_payload_limit() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: Some(HISTORY_REFUSAL.to_string()),
            pinned_version_membership: false,
            own: Some(OWN_REFUSAL.to_string()),
        },
        u64::try_from(MAX_IN_FLIGHT_UPDATE_PAYLOADS).unwrap(),
        true,
        StartAnswer::Refused(HISTORY_REFUSAL.to_string()),
    )
    .await
}

/// The update's in-flight payload limit outranks the callback refusal and
/// Tokeira's own refusal.
#[tokio::test]
async fn update_with_start_refuses_the_payload_limit_ahead_of_callbacks() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals {
            history: None,
            pinned_version_membership: false,
            own: Some(OWN_REFUSAL.to_string()),
        },
        u64::try_from(MAX_IN_FLIGHT_UPDATE_PAYLOADS).unwrap(),
        true,
        StartAnswer::PayloadLimit,
    )
    .await
}

/// The update's in-flight payload limit outranks the ID policies' rejection
/// and a closed run's deduplication: the update is admitted to the new run
/// before the start meets an existing one.
#[tokio::test]
async fn update_with_start_refuses_the_payload_limit_ahead_of_the_id_policies() -> Result<()> {
    assert_update_refused_after_the_starts_checks(
        tokeira_runtime::NewRunRefusals::default(),
        u64::try_from(MAX_IN_FLIGHT_UPDATE_PAYLOADS).unwrap(),
        false,
        StartAnswer::PayloadLimit,
    )
    .await
}

/// With nothing refused, the ID policies answer on the paths that meet a
/// run: REJECT_DUPLICATE and FAIL reject, and a closed run that records the
/// start's request ID deduplicates it.
#[tokio::test]
async fn update_with_start_deduplicates_a_start_its_closed_run_records() -> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    let task = poll(&runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await?;
    // Tokeira's own refusal does not apply where no run is started.
    for own in [None, Some(OWN_REFUSAL.to_string())] {
        let answer = runtime
            .execute_multi_operation_refusing_new_run(
                start_request(namespace_id),
                tokeira_kernel::AdmittedUpdateRequest::new(
                    "new-update".to_string(),
                    UPDATE_NAME.to_string(),
                    payloads("input"),
                ),
                context("update-with-start"),
                Duration::milliseconds(50),
                UpdateWaitPolicy::Admitted,
                0,
                false,
                tokeira_runtime::NewRunRefusals {
                    history: None,
                    pinned_version_membership: false,
                    own,
                },
            )
            .await;
        assert_eq!(start_answer(answer), StartAnswer::Deduped);
    }
    assert_eq!(
        store
            .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
            .await?,
        Some(run_key)
    );
    let error = MultiOperationError::StartDeduped;
    assert_eq!(error.to_string(), "Workflow was not started: StartDeduped");
    Ok(())
}

/// Admit the update and terminate the run before a worker takes it, so the
/// closed run admitted the update and never accepted it.
async fn close_with_an_admitted_update(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<()> {
    let admitted = request_update(runtime, namespace_id, "update").await?;
    assert_eq!(admitted.stage, UpdateLifecycleStage::Admitted);
    runtime
        .terminate_workflow(
            execution(namespace_id),
            TerminateRequest {
                first_execution_run_id: None,
                reason: "closed before the update was accepted".to_string(),
                details: None,
                identity: "tester".to_string(),
                links: Vec::new(),
                request: context("terminate"),
                now: OffsetDateTime::now_utc(),
            },
        )
        .await?;
    Ok(())
}

/// Accept the update in one workflow task and close the run in a later one,
/// so the closed run accepted the update and never completed it.
async fn close_with_an_accepted_update(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
) -> Result<()> {
    let first = poll(runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(first, Vec::new()))
        .await?;
    request_update(runtime, namespace_id, "update").await?;
    let task = poll(runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::ProtocolMessage {
                message_id: "accept".to_string(),
                body: UpdateProtocolBody::Accepted {
                    accepted_request: Some(tokeira_kernel::AdmittedUpdateRequest::new(
                        UPDATE_ID.to_string(),
                        UPDATE_NAME.to_string(),
                        payloads("input"),
                    )),
                    update_id: UPDATE_ID.to_string(),
                    sequencing_event_id: 1,
                },
            }],
        ))
        .await?;
    runtime
        .signal_workflow(execution(namespace_id), signal("wake"))
        .await?;
    let task = poll(runtime, namespace_id).await?;
    runtime
        .complete_workflow_task(completion(
            task,
            vec![WorkflowCommand::CompleteWorkflow {
                result: Payloads::default(),
            }],
        ))
        .await?;
    Ok(())
}

/// A closed run that accepted an update and closed before completing it
/// records no completion for it, so an Update-with-Start for that update is
/// not answered from the closed run: it goes to the start, as if the run did
/// not know the update. The ID policies decide, a closed run that records the
/// start's request ID deduplicates it, and a run the start starts takes the
/// update (`GetUpdateOutcome`,
/// `service/history/workflow/mutable_state_impl.go:1535-1560`;
/// `service/history/api/multioperation/api.go:183-233, 354-367`;
/// `service/history/api/startworkflow/api.go:324-382 @ v1.32.0`).
#[tokio::test]
async fn update_with_start_goes_to_the_start_for_an_update_its_closed_run_never_completed()
-> Result<()> {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(store.clone());
    let namespace_id = NamespaceId::new();
    let run_key = start(&runtime, namespace_id).await?;
    close_with_an_accepted_update(&runtime, namespace_id).await?;
    let LoadedRun::Existing(closed) = store.load_run(run_key).await? else {
        panic!("the run is stored");
    };
    assert!(!closed.status.is_open());
    // The closed run answers a plain update request with the update's
    // failure: it was accepted and the run closed first.
    let snapshot = runtime
        .update_workflow(
            ExecutionRef {
                run_id: Some(closed.run_id),
                ..execution(namespace_id)
            },
            tokeira_kernel::AdmittedUpdateRequest::new(
                UPDATE_ID.to_string(),
                UPDATE_NAME.to_string(),
                payloads("input"),
            ),
            context("after-close"),
            Duration::milliseconds(50),
            UpdateWaitPolicy::Completed,
            0,
            false,
        )
        .await?;
    assert_eq!(snapshot.outcome, Some(UpdateOutcome::AcceptedRunClosed));
    let closed_history = store.read_history_to_end(run_key, 0).await?;

    let call = |start_request_id: &str, reuse: WorkflowIdReusePolicy| {
        let runtime = &runtime;
        let mut request = start_request(namespace_id);
        request.request = context(start_request_id);
        request.reuse_policy = reuse;
        async move {
            runtime
                .execute_multi_operation(
                    request,
                    tokeira_kernel::AdmittedUpdateRequest::new(
                        UPDATE_ID.to_string(),
                        UPDATE_NAME.to_string(),
                        payloads("input"),
                    ),
                    context("update-with-start"),
                    Duration::milliseconds(50),
                    UpdateWaitPolicy::Admitted,
                    0,
                    false,
                )
                .await
        }
    };
    assert_eq!(
        start_answer(call("another-start", WorkflowIdReusePolicy::RejectDuplicate).await),
        StartAnswer::Rejected
    );
    assert_eq!(
        start_answer(call("start", WorkflowIdReusePolicy::AllowDuplicate).await),
        StartAnswer::Deduped
    );
    assert_eq!(store.load_run(run_key).await?, LoadedRun::Existing(closed));
    assert_eq!(store.read_history_to_end(run_key, 0).await?, closed_history);

    let started = call("another-start", WorkflowIdReusePolicy::AllowDuplicate).await?;
    assert!(started.started);
    assert!(!started.update_already_completed);
    assert_ne!(started.run_key, run_key);
    let LoadedRun::Existing(new_run) = store.load_run(started.run_key).await? else {
        panic!("the new run is stored");
    };
    assert!(new_run.status.is_open());
    assert!(
        new_run.admitted_updates.contains(UPDATE_ID)
            || new_run.pending_updates.contains_key(UPDATE_ID),
        "the new run takes the update"
    );
    assert_eq!(
        store
            .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
            .await?,
        Some(started.run_key)
    );
    Ok(())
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
                        execution(namespace_id), tokeira_kernel::AdmittedUpdateRequest::new(update_id.to_string(), UPDATE_NAME.to_string(), payloads("input")),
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
                        execution(namespace_id), tokeira_kernel::AdmittedUpdateRequest::new(update_id.to_string(), UPDATE_NAME.to_string(), payloads("input")),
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

fn close_command() -> WorkflowCommand {
    WorkflowCommand::CompleteWorkflow {
        result: Payloads::default(),
    }
}

async fn latest_run(store: &InMemoryStore, namespace_id: NamespaceId) -> Option<RunKey> {
    store
        .find_latest_run(namespace_id, &WorkflowId(WORKFLOW_ID.to_string()))
        .await
        .unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]

    // Feature: v132-lifecycle-fidelity, Property 21: a closed run answers only an update it completed
    // An Update-with-Start whose latest run is closed is answered from that
    // run only when the run records the update's completion; any other call
    // goes to the start, where a start whose request id started the run is
    // deduplicated and the reuse policy decides otherwise
    // (mutable_state_impl.go:1535-1560; multioperation/api.go:183-233, 354-367;
    // startworkflow/api.go:324-382 @ v1.32.0).
    #[test]
    fn a_closed_run_answers_only_an_update_it_completed(
        update in 0u8..4,
        same_request in any::<bool>(),
        reject in any::<bool>(),
    ) {
        let tokio = tokio::runtime::Runtime::new().unwrap();
        tokio.block_on(async {
            let store = Arc::new(InMemoryStore::default());
            let runtime = runtime(store.clone());
            let namespace_id = NamespaceId::new();
            let run_key = start(&runtime, namespace_id).await.unwrap();
            // The closed run knows no update, admitted the update and closed
            // before accepting it, accepted it and closed before completing
            // it, or completed it.
            match update {
                0 => {
                    let task = poll(&runtime, namespace_id).await.unwrap();
                    runtime
                        .complete_workflow_task(completion(task, vec![close_command()]))
                        .await
                        .unwrap();
                }
                1 => close_with_an_admitted_update(&runtime, namespace_id).await.unwrap(),
                2 => close_with_an_accepted_update(&runtime, namespace_id).await.unwrap(),
                _ => {
                    let task = completed_update(&runtime, namespace_id).await.unwrap();
                    runtime
                        .complete_workflow_task(completion(task, vec![close_command()]))
                        .await
                        .unwrap();
                }
            }
            let closed = store.load_run(run_key).await.unwrap();
            let closed_history = store.read_history_to_end(run_key, 0).await.unwrap();
            let mut request = start_request(namespace_id);
            request.request = context(if same_request { "start" } else { "another-start" });
            request.reuse_policy = if reject {
                WorkflowIdReusePolicy::RejectDuplicate
            } else {
                WorkflowIdReusePolicy::AllowDuplicate
            };
            let result = runtime
                .execute_multi_operation(
                    request, tokeira_kernel::AdmittedUpdateRequest::new(UPDATE_ID.to_string(), UPDATE_NAME.to_string(), payloads("input")),
                    context("update-with-start"),
                    Duration::milliseconds(50),
                    UpdateWaitPolicy::Admitted,
                    0,
                    false,
                )
                .await;
            if update == 3 {
                let result = result.unwrap();
                prop_assert!(result.update_already_completed);
                prop_assert!(!result.started);
                prop_assert_eq!(result.run_key, run_key);
            } else if same_request {
                prop_assert_eq!(start_answer(result), StartAnswer::Deduped);
            } else if reject {
                prop_assert_eq!(start_answer(result), StartAnswer::Rejected);
            } else {
                let result = result.unwrap();
                prop_assert!(result.started);
                prop_assert_ne!(result.run_key, run_key);
                prop_assert_eq!(latest_run(&store, namespace_id).await, Some(result.run_key));
                return Ok(());
            }
            prop_assert_eq!(store.load_run(run_key).await.unwrap(), closed);
            prop_assert_eq!(store.read_history_to_end(run_key, 0).await.unwrap(), closed_history);
            prop_assert_eq!(latest_run(&store, namespace_id).await, Some(run_key));
            Ok(())
        })?;
    }

    // Feature: v132-lifecycle-fidelity, Property 22: refusal order where a call goes to the start
    // On every path that goes to the start, history's checks of the start
    // answer first, the pinned version last among them, then the update's
    // in-flight payload limit, then its callbacks without a request id, then a
    // closed run's deduplication of the start or the ID policies, and
    // Tokeira's own refusal only where a run is about to start; a refused call
    // writes nothing
    // (startworkflow/api.go:119-160, 182-221, 254-271, 324-382;
    // multioperation/api.go:235-283; update/registry.go:415-436;
    // update/update.go:320-334, 384-395 @ v1.32.0).
    #[test]
    fn a_call_that_goes_to_the_start_is_refused_in_order(
        path in 0u8..6,
        history in any::<bool>(),
        pinned in any::<bool>(),
        own in any::<bool>(),
        oversized in any::<bool>(),
        callbacks in any::<bool>(),
    ) {
        let tokio = tokio::runtime::Runtime::new().unwrap();
        tokio.block_on(async {
            let store = Arc::new(InMemoryStore::default());
            let runtime = runtime(store.clone()).with_worker_deployment_repository(store.clone());
            let namespace_id = NamespaceId::new();
            // 0: no workflow; 1: running, FAIL; 2: running, TERMINATE_EXISTING;
            // 3: closed, REJECT_DUPLICATE; 4: closed, ALLOW_DUPLICATE; 5: closed,
            // the run's own start request ID.
            let run_key = if path == 0 {
                None
            } else {
                Some(start(&runtime, namespace_id).await.unwrap())
            };
            if path >= 3 {
                let task = poll(&runtime, namespace_id).await.unwrap();
                runtime
                    .complete_workflow_task(completion(task, vec![close_command()]))
                    .await
                    .unwrap();
            }
            let before = match run_key {
                Some(run_key) => Some((
                    store.load_run(run_key).await.unwrap(),
                    store.read_history_to_end(run_key, 0).await.unwrap(),
                )),
                None => None,
            };
            let mut request = start_request(namespace_id);
            request.request = context(if path == 5 { "start" } else { "another-start" });
            if path == 2 {
                request.conflict_policy = WorkflowIdConflictPolicy::TerminateExisting;
            }
            if path == 3 {
                request.reuse_policy = WorkflowIdReusePolicy::RejectDuplicate;
            }
            if pinned {
                pin_to_an_absent_version(&mut request);
            }
            let expected = if history {
                Some(StartAnswer::Refused(HISTORY_REFUSAL.to_string()))
            } else if pinned {
                Some(StartAnswer::VersionRefused(VERSION_ABSENT.to_string()))
            } else if oversized {
                Some(StartAnswer::PayloadLimit)
            } else if callbacks {
                Some(StartAnswer::Callbacks)
            } else {
                match path {
                    1 | 3 => Some(StartAnswer::Rejected),
                    5 => Some(StartAnswer::Deduped),
                    _ if own => Some(StartAnswer::Refused(OWN_REFUSAL.to_string())),
                    _ => None,
                }
            };
            let result = runtime
                .execute_multi_operation_refusing_new_run(
                    request, tokeira_kernel::AdmittedUpdateRequest::new("new-update".to_string(), UPDATE_NAME.to_string(), payloads("input")),
                    context("update-with-start"),
                    Duration::milliseconds(50),
                    UpdateWaitPolicy::Admitted,
                    if oversized { u64::try_from(MAX_IN_FLIGHT_UPDATE_PAYLOADS).unwrap() } else { 0 },
                    callbacks,
                    tokeira_runtime::NewRunRefusals {
                        history: history.then(|| HISTORY_REFUSAL.to_string()),
                        pinned_version_membership: pinned,
                        own: own.then(|| OWN_REFUSAL.to_string()),
                    },
                )
                .await;
            match expected {
                Some(expected) => {
                    prop_assert_eq!(start_answer(result), expected);
                    prop_assert_eq!(latest_run(&store, namespace_id).await, run_key);
                    if let (Some(run_key), Some((state, history))) = (run_key, before) {
                        prop_assert_eq!(store.load_run(run_key).await.unwrap(), state);
                        prop_assert_eq!(store.read_history_to_end(run_key, 0).await.unwrap(), history);
                    }
                }
                None => {
                    let result = result.unwrap();
                    prop_assert!(result.started);
                    prop_assert_eq!(latest_run(&store, namespace_id).await, Some(result.run_key));
                }
            }
            Ok(())
        })?;
    }
}
