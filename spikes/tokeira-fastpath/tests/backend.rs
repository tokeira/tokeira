//! The fast-path backend as the edge drives it: start, resolve, read and poll.
// Helpers outside `#[test]` functions are not covered by clippy.toml's test
// allowance; this file is test-only.
#![allow(clippy::unwrap_used)]

use std::{sync::Arc, time::Duration as StdDuration};

use time::{Duration, OffsetDateTime};
use tokeira_edge::{HistoryWaitRegistry, workflow_service::WorkflowRuntimeApi};
use tokeira_fastpath::{
    FaultPlan, MemoryLog,
    backend::{FastPath, FastPathConfig},
    route::FastPathRuntime,
};
use tokeira_kernel::{
    CancelRequest, ContinueAsNewAdvicePolicy, Reject, SignalRequest, StartRequest,
    TerminateRequest, UpdateProtocolBody, WorkflowCommand, WorkflowTaskCompletedRequest,
    WorkflowTaskCompletionLimits, WorkflowTaskFailedCause, WorkflowTaskType,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome, ActivityTaskNotFound, ActivityTokenResolutionError,
    BufferedQueryRegistry, InvalidWorkflowCommand, KernelRejected, QueryResult,
    StartWorkflowResult, UpdateAbortedByClosingWorkflow, UpdateLifecycleSnapshot,
    UpdateLifecycleStage, UpdateOutcome, UpdateWaitPolicy, WorkflowActivation, WorkflowClosing,
    WorkflowNotReady,
};
use tokeira_types::{
    ActivityTaskToken, ExecutionRef, ExecutionStatus, Memo, NamespaceId, Payload, Payloads,
    QueueKey, RequestContext, RequestId, RetryPolicy, RunId, RunKey, SearchAttributes, ShardEpoch,
    TaskKind, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowTaskToken, WorkflowType,
};

const QUEUE: &str = "fastpath-queue";

fn ids() -> (NamespaceId, WorkflowId, RunId, RunKey) {
    let namespace_id = NamespaceId(tokeira_types::Uuid::from_u128(1));
    let workflow_id = WorkflowId("fastpath-workflow".into());
    let run_id = RunId(tokeira_types::Uuid::from_u128(2));
    let run_key = RunKey::derive(namespace_id, &workflow_id, run_id);
    (namespace_id, workflow_id, run_id, run_key)
}

fn payloads(data: &str) -> Payloads {
    Payloads(vec![Payload::new(data.as_bytes().to_vec())])
}

fn request(id: &str, now: OffsetDateTime) -> RequestContext {
    RequestContext {
        request_id: RequestId(id.into()),
        caller_identity: Some("tester".into()),
        principal: None,
        received_at: now,
    }
}

fn start_request(now: OffsetDateTime) -> StartRequest {
    let (namespace_id, workflow_id, run_id, run_key) = ids();
    StartRequest {
        advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key,
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("one-activity".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        input: payloads("input"),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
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
        request: request("start", now),
        now,
        client_cron_schedule: None,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

#[tokio::test]
async fn a_started_run_is_resolved_read_and_polled() {
    let (namespace_id, workflow_id, _, run_key) = ids();
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            Arc::new(MemoryLog::new()),
            Arc::new(FaultPlan::none()),
            FastPathConfig::new(vec![namespace_id]),
            HistoryWaitRegistry::default(),
        ),
    )
    .await
    .expect("open timed out")
    .unwrap();
    let started = tokio::time::timeout(
        StdDuration::from_secs(5),
        fast.start(start_request(OffsetDateTime::now_utc())),
    )
    .await
    .expect("start timed out")
    .unwrap();
    assert!(
        matches!(started, StartWorkflowResult::Started { .. }),
        "{started:?}"
    );
    assert!(fast.owns_run(run_key));
    assert_eq!(
        tokio::time::timeout(
            StdDuration::from_secs(5),
            fast.resolve(namespace_id, &workflow_id, None)
        )
        .await
        .expect("resolve timed out")
        .unwrap(),
        Some(run_key)
    );
    assert!(
        tokio::time::timeout(StdDuration::from_secs(5), fast.load_run(run_key))
            .await
            .expect("load timed out")
            .unwrap()
            .is_some()
    );
    let queue = QueueKey {
        namespace_id,
        task_queue: TaskQueueName(QUEUE.into()),
        task_kind: TaskKind::Workflow,
        build_id: None,
        deployment: None,
    };
    let task = tokio::time::timeout(
        StdDuration::from_secs(5),
        fast.poll_workflow_task(
            &queue,
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        ),
    )
    .await
    .expect("poll timed out")
    .unwrap();
    assert!(task.is_some(), "the first workflow task was not delivered");
}

#[tokio::test]
async fn a_sticky_poll_takes_work_from_its_normal_queue() {
    let (namespace_id, ..) = ids();
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            Arc::new(MemoryLog::new()),
            Arc::new(FaultPlan::none()),
            FastPathConfig::new(vec![namespace_id]),
            HistoryWaitRegistry::default(),
        ),
    )
    .await
    .expect("open timed out")
    .unwrap();
    tokio::time::timeout(
        StdDuration::from_secs(5),
        fast.start(start_request(OffsetDateTime::now_utc())),
    )
    .await
    .expect("start timed out")
    .unwrap();
    let queue = |name: &str| QueueKey {
        namespace_id,
        task_queue: TaskQueueName(name.into()),
        task_kind: TaskKind::Workflow,
        build_id: None,
        deployment: None,
    };
    let runtime = FastPathRuntime::new(fast);
    let activation = tokio::time::timeout(
        StdDuration::from_secs(5),
        runtime.poll_workflow_activation(
            queue("worker-sticky-queue"),
            Some(queue(QUEUE)),
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        ),
    )
    .await
    .expect("poll timed out")
    .unwrap();
    assert!(
        matches!(activation, Some(WorkflowActivation::WorkflowTask(_))),
        "the sticky poll did not receive the normal queue's task"
    );
}
async fn open_with(queries: BufferedQueryRegistry) -> Arc<FastPath> {
    open_on(Arc::new(MemoryLog::new()), queries).await
}

async fn open_on(log: Arc<MemoryLog>, queries: BufferedQueryRegistry) -> Arc<FastPath> {
    let (namespace_id, ..) = ids();
    let mut config = FastPathConfig::new(vec![namespace_id]);
    config.buffered_queries = queries;
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            log,
            Arc::new(FaultPlan::none()),
            config,
            HistoryWaitRegistry::default(),
        ),
    )
    .await
    .expect("open timed out")
    .unwrap();
    fast
}

fn workflow_queue() -> QueueKey {
    QueueKey {
        namespace_id: ids().0,
        task_queue: TaskQueueName(QUEUE.into()),
        task_kind: TaskKind::Workflow,
        build_id: None,
        deployment: None,
    }
}

async fn poll(fast: &Arc<FastPath>) -> Option<WorkflowActivation> {
    tokio::time::timeout(
        StdDuration::from_secs(5),
        fast.poll_workflow_activation(
            &workflow_queue(),
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        ),
    )
    .await
    .expect("poll timed out")
    .unwrap()
}

/// Complete the run's started workflow task with no commands, so the run waits.
async fn complete_empty(fast: &Arc<FastPath>) {
    complete(fast, Vec::new()).await;
}

/// Complete the run's started workflow task with `commands`.
async fn complete(fast: &Arc<FastPath>, commands: Vec<WorkflowCommand>) {
    try_complete(fast, commands).await.unwrap();
}

/// Complete the run's started workflow task with `commands`, returning the
/// server's answer.
async fn try_complete(fast: &Arc<FastPath>, commands: Vec<WorkflowCommand>) -> anyhow::Result<()> {
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let pending = state.pending_workflow_task.unwrap();
    let now = OffsetDateTime::now_utc();
    tokio::time::timeout(
        StdDuration::from_secs(5),
        fast.complete_workflow_task(WorkflowTaskCompletedRequest {
            token: WorkflowTaskToken {
                run_key: state.run_key,
                logical_seq: pending.logical_seq,
                started_event_id: pending.started_event_id.unwrap(),
                attempt: pending.attempt,
                shard_epoch: ShardEpoch::ZERO,
            },
            client_discards_speculative_with_events: false,
            identity: WorkerIdentity("worker".into()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: Default::default(),
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands,
            command_sizes: Vec::new(),
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: WorkflowTaskCompletionLimits::default(),
            delivered_update_ids: Default::default(),
            request: request("complete", now),
            now,
        }),
    )
    .await
    .expect("completion timed out")
    .map(|_| ())
}

/// Answer the query task `activation` holds with `answer`.
fn answer(activation: Option<WorkflowActivation>, answer: &str) {
    let Some(WorkflowActivation::QueryTask(task)) = activation else {
        panic!("expected a query task, got {activation:?}");
    };
    assert_eq!(task.query_type, "state");
    task.response_tx
        .send(QueryResult::Completed {
            result: payloads(answer),
        })
        .unwrap();
}

#[tokio::test]
async fn a_query_on_a_waiting_run_goes_to_a_worker_directly() {
    let queries = BufferedQueryRegistry::default();
    let fast = open_with(queries.clone()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete_empty(&fast).await;

    let runtime = FastPathRuntime::new(fast.clone());
    let (namespace_id, workflow_id, ..) = ids();
    let query = tokio::spawn(async move {
        runtime
            .query_workflow(
                ExecutionRef {
                    namespace_id,
                    workflow_id,
                    run_id: None,
                },
                "state".into(),
                payloads("args"),
                StdDuration::from_secs(5),
            )
            .await
    });
    answer(poll(&fast).await, "waiting");
    assert!(!queries.has_buffered(ids().3), "a direct query was held");
    assert_eq!(
        query.await.unwrap().unwrap(),
        QueryResult::Completed {
            result: payloads("waiting")
        }
    );
}

#[tokio::test]
async fn a_query_held_behind_a_workflow_task_goes_out_when_the_task_completes() {
    let queries = BufferedQueryRegistry::default();
    let fast = open_with(queries.clone()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    // The first task: no worker has seen the run yet, so the query must wait.
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    let held = {
        let fast = fast.clone();
        tokio::spawn(async move {
            fast.query(
                ids().3,
                "state".into(),
                payloads("args"),
                StdDuration::from_secs(5),
            )
            .await
        })
    };
    while !queries.has_buffered(ids().3) {
        tokio::task::yield_now().await;
    }
    complete_empty(&fast).await;
    answer(poll(&fast).await, "after-task");
    assert_eq!(
        held.await.unwrap().unwrap(),
        QueryResult::Completed {
            result: payloads("after-task")
        }
    );
}
fn accept(update_id: &str, sequencing_event_id: i64) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("{update_id}/accept"),
        body: UpdateProtocolBody::Accepted {
            update_id: update_id.into(),
            update_name: "set".into(),
            input: payloads("update-input"),
            sequencing_event_id,
        },
    }
}

fn respond(update_id: &str, result: &str) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("{update_id}/complete"),
        body: UpdateProtocolBody::Completed {
            update_id: update_id.into(),
            result: payloads(result),
            failure: None,
        },
    }
}

fn reject(update_id: &str) -> WorkflowCommand {
    WorkflowCommand::ProtocolMessage {
        message_id: format!("{update_id}/reject"),
        body: UpdateProtocolBody::Rejected {
            update_id: update_id.into(),
            failure: Payload::new(b"refused".to_vec()),
        },
    }
}

fn execution() -> ExecutionRef {
    let (namespace_id, workflow_id, ..) = ids();
    ExecutionRef {
        namespace_id,
        workflow_id,
        run_id: None,
    }
}

/// A run whose first workflow task completed with nothing to do: it waits, with
/// no task pending, so an update gets a speculative task.
async fn waiting_run() -> Arc<FastPath> {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete_empty(&fast).await;
    fast
}

fn send_update(
    fast: &Arc<FastPath>,
    update_id: &str,
) -> tokio::task::JoinHandle<anyhow::Result<UpdateLifecycleSnapshot>> {
    let runtime = FastPathRuntime::new(fast.clone());
    let update_id = update_id.to_owned();
    tokio::spawn(async move {
        runtime
            .update_workflow(
                execution(),
                update_id.clone(),
                "set".into(),
                payloads("update-input"),
                request(&update_id, OffsetDateTime::now_utc()),
                StdDuration::from_secs(5),
                UpdateWaitPolicy::Completed,
                64,
            )
            .await
    })
}

/// Poll the update's workflow task and take the requests the edge would put on it.
async fn deliver(fast: &Arc<FastPath>) -> Vec<String> {
    assert!(matches!(
        poll(fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    fast.updates_to_send(ids().3, false)
        .await
        .unwrap()
        .into_iter()
        .map(|transport| transport.update_id)
        .collect()
}

async fn history_len(fast: &Arc<FastPath>) -> usize {
    fast.history(ids().3, 0, usize::MAX).await.unwrap().len()
}

#[tokio::test]
async fn an_update_is_accepted_and_completed_on_a_speculative_task() {
    let fast = waiting_run().await;
    let update = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    assert_eq!(
        state.pending_workflow_task.as_ref().unwrap().task_type,
        WorkflowTaskType::Speculative
    );
    complete(
        &fast,
        vec![accept("u1", state.last_event_id), respond("u1", "done")],
    )
    .await;
    let snapshot = update.await.unwrap().unwrap();
    assert_eq!(snapshot.stage, UpdateLifecycleStage::Completed);
    assert!(
        matches!(
            &snapshot.outcome,
            Some(UpdateOutcome::Completed { result, .. }) if *result == payloads("done")
        ),
        "{snapshot:?}"
    );
}

#[tokio::test]
async fn a_rejected_update_leaves_no_trace_in_history() {
    let fast = waiting_run().await;
    let before = history_len(&fast).await;
    let update = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    complete(&fast, vec![reject("u1")]).await;
    let snapshot = update.await.unwrap().unwrap();
    assert!(
        matches!(snapshot.outcome, Some(UpdateOutcome::Rejected { .. })),
        "{snapshot:?}"
    );
    // The speculative task was rolled back: no task events, no update events.
    assert_eq!(history_len(&fast).await, before);
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    assert!(state.pending_workflow_task.is_none());
    assert!(state.admitted_updates.is_empty());
}

#[tokio::test]
async fn an_update_the_worker_ignores_is_rejected_as_unprocessed() {
    let fast = waiting_run().await;
    let update = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    complete_empty(&fast).await;
    let snapshot = update.await.unwrap().unwrap();
    assert_eq!(snapshot.outcome, Some(UpdateOutcome::RejectedUnprocessed));
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    assert!(state.admitted_updates.is_empty());
    assert!(state.pending_workflow_task.is_none());
}

#[tokio::test]
async fn a_repeated_update_id_attaches_to_the_first() {
    let fast = waiting_run().await;
    let first = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    let second = send_update(&fast, "u1");
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    complete(
        &fast,
        vec![accept("u1", state.last_event_id), respond("u1", "once")],
    )
    .await;
    for update in [first, second] {
        let snapshot = update.await.unwrap().unwrap();
        assert!(
            matches!(
                &snapshot.outcome,
                Some(UpdateOutcome::Completed { result, .. }) if *result == payloads("once")
            ),
            "{snapshot:?}"
        );
    }
}

#[tokio::test]
async fn update_with_start_admits_the_update_in_the_start() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let runtime = FastPathRuntime::new(fast.clone());
    let operation = tokio::spawn(async move {
        runtime
            .execute_multi_operation(
                start_request(OffsetDateTime::now_utc()),
                "u1".into(),
                "set".into(),
                payloads("update-input"),
                request("u1", OffsetDateTime::now_utc()),
                StdDuration::from_secs(5),
                UpdateWaitPolicy::Completed,
                64,
            )
            .await
    });
    // The first workflow task is a normal one, and carries the update.
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    assert_eq!(
        state.pending_workflow_task.as_ref().unwrap().task_type,
        WorkflowTaskType::Normal
    );
    complete(
        &fast,
        vec![accept("u1", state.last_event_id), respond("u1", "started")],
    )
    .await;
    let result = operation.await.unwrap().unwrap();
    assert!(result.started);
    assert!(
        matches!(
            &result.update.outcome,
            Some(UpdateOutcome::Completed { result, .. }) if *result == payloads("started")
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn an_update_a_restart_lost_is_forgotten_at_open() {
    let log = Arc::new(MemoryLog::new());
    let fast = open_on(log.clone(), BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete_empty(&fast).await;
    let lost = send_update(&fast, "u1");
    while fast
        .load_run(ids().3)
        .await
        .unwrap()
        .unwrap()
        .admitted_updates
        .is_empty()
    {
        tokio::task::yield_now().await;
    }
    lost.abort();
    drop(fast);

    // A second process replays the log: the admission and its speculative
    // task were durable, the request was memory only. v1.31.0 keeps both in
    // memory, so a restart loses them; open forgets them the same way.
    let fast = open_on(log.clone(), BufferedQueryRegistry::default()).await;
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    assert!(state.admitted_updates.is_empty(), "{state:?}");
    assert!(state.pending_workflow_task.is_none(), "{state:?}");
    let _next = send_update(&fast, "u2");
    while !fast
        .load_run(ids().3)
        .await
        .unwrap()
        .unwrap()
        .admitted_updates
        .contains("u2")
    {
        tokio::task::yield_now().await;
    }
    drop(fast);

    // The reset was itself written to the log, so a third process finds
    // nothing left to forget from the first.
    let fast = open_on(log, BufferedQueryRegistry::default()).await;
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    assert!(!state.admitted_updates.contains("u1"), "{state:?}");
}

fn signal_request(request_id: &str) -> SignalRequest {
    let now = OffsetDateTime::now_utc();
    SignalRequest {
        signal_name: "nudge".into(),
        input: payloads("signal"),
        header: None,
        links: Vec::new(),
        request: request(request_id, now),
        now,
    }
}

/// Event kind names, in history order.
async fn kinds(fast: &Arc<FastPath>) -> Vec<String> {
    fast.history(ids().3, 0, usize::MAX)
        .await
        .unwrap()
        .iter()
        .map(|(event, _)| {
            format!("{:?}", event.kind)
                .split(|c: char| !c.is_alphanumeric())
                .next()
                .unwrap()
                .to_owned()
        })
        .collect()
}

async fn status(fast: &Arc<FastPath>) -> ExecutionStatus {
    fast.load_run(ids().3).await.unwrap().unwrap().status
}

fn complete_workflow() -> WorkflowCommand {
    WorkflowCommand::CompleteWorkflow {
        result: payloads("result"),
    }
}

// A close command with a signal buffered fails the task as UnhandledCommand, and
// from then until the retried task closes the run, the run refuses new signals
// and updates as ErrWorkflowClosing. A repeated signal request still succeeds
// as a duplicate (updateworkflow/api.go:105-175, signal_workflow_util.go:40-75
// @ v1.31.0).
#[tokio::test]
async fn a_closing_run_refuses_updates_and_new_signals() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    fast.signal(ids().3, signal_request("signal-1"))
        .await
        .unwrap();
    let error = try_complete(&fast, vec![complete_workflow()])
        .await
        .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<InvalidWorkflowCommand>()
            .unwrap()
            .message,
        "UnhandledCommand"
    );
    assert_eq!(kinds(&fast).await.last().unwrap(), "WorkflowTaskScheduled");
    assert!(
        kinds(&fast)
            .await
            .iter()
            .any(|kind| kind == "WorkflowTaskFailed")
    );

    // The retried task is not started yet: the run is not closing.
    fast.signal(ids().3, signal_request("signal-2"))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));

    let error = fast
        .signal(ids().3, signal_request("signal-3"))
        .await
        .unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");
    fast.signal(ids().3, signal_request("signal-1"))
        .await
        .unwrap();
    let error = send_update(&fast, "u1").await.unwrap().unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");

    complete(&fast, vec![complete_workflow()]).await;
    assert_eq!(status(&fast).await, ExecutionStatus::Completed);
}

// A command the server refuses fails the task: the updates sent on it are
// aborted as WorkflowNotReady, the failure is written with its cause, and a new
// task is scheduled (respondworkflowtaskcompleted/api.go, abort_reason.go:86-103
// @ v1.31.0).
#[tokio::test]
async fn an_invalid_command_fails_the_task_and_aborts_its_updates() {
    let fast = waiting_run().await;
    let update = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    let error = try_complete(
        &fast,
        vec![WorkflowCommand::CancelTimer {
            timer_id: "never-started".into(),
        }],
    )
    .await
    .unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<InvalidWorkflowCommand>()
            .unwrap()
            .message,
        "BadCancelTimerAttributes: TimerID: never-started"
    );
    let error = update.await.unwrap().unwrap_err();
    assert_eq!(
        error.downcast_ref::<WorkflowNotReady>().unwrap().message,
        "Unable to perform workflow execution update due to unexpected workflow task failure."
    );
    // The speculative task is written as it fails; the retry is a transient
    // attempt, written only when it completes.
    let kinds = kinds(&fast).await;
    assert_eq!(
        kinds[kinds.len() - 3..],
        [
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted",
            "WorkflowTaskFailed"
        ]
    );
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    assert_eq!(state.pending_workflow_task.unwrap().attempt, 2);
}

// A repeated signal request succeeds and writes nothing, here and on a closed
// run (signalworkflow/api.go:40-45 @ v1.31.0).
#[tokio::test]
async fn a_repeated_signal_request_writes_one_event() {
    let fast = waiting_run().await;
    let signals = || async {
        kinds(&fast)
            .await
            .iter()
            .filter(|kind| *kind == "WorkflowExecutionSignaled")
            .count()
    };
    let first = fast.signal(ids().3, signal_request("signal-1"));
    let second = fast.signal(ids().3, signal_request("signal-1"));
    let (first, second) = tokio::join!(first, second);
    first.unwrap();
    second.unwrap();
    assert_eq!(signals().await, 1);

    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![complete_workflow()]).await;
    assert_eq!(status(&fast).await, ExecutionStatus::Completed);
    fast.signal(ids().3, signal_request("signal-1"))
        .await
        .unwrap();
    assert_eq!(signals().await, 1);
}

// A worker that cannot send its completion because it is too large fails the
// task with GrpcMessageTooLarge, and v1.31.0 terminates the run rather than
// retrying a task that cannot succeed (respondworkflowtaskfailed/api.go @ v1.31.0).
#[tokio::test]
async fn a_task_failed_as_too_large_terminates_the_run() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let pending = state.pending_workflow_task.unwrap();
    let now = OffsetDateTime::now_utc();
    fast.fail_workflow_task(
        WorkflowTaskToken {
            run_key: state.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending.started_event_id.unwrap(),
            attempt: pending.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        WorkflowTaskFailedCause::GrpcMessageTooLarge,
        None,
        WorkerIdentity("worker".into()),
        request("fail", now),
        now,
    )
    .await
    .unwrap();
    assert_eq!(status(&fast).await, ExecutionStatus::Terminated);
    assert_eq!(
        kinds(&fast).await.last().unwrap(),
        "WorkflowExecutionTerminated"
    );
}

fn is_unimplemented(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<tonic::Status>()
        .is_some_and(|status| status.code() == tonic::Code::Unimplemented)
}

// What the fast path does not run it refuses as Unimplemented, before anything
// commits, rather than answering differently from v1.31.0.
#[tokio::test]
async fn successor_runs_are_refused_as_unimplemented() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let mut retrying = start_request(OffsetDateTime::now_utc());
    retrying.retry_policy = Some(RetryPolicy {
        initial_interval: Duration::seconds(1),
        backoff_coefficient: 2.0,
        maximum_interval: None,
        maximum_attempts: 3,
        non_retryable_error_types: Vec::new(),
    });
    let error = fast.start(retrying).await.unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");
    let mut cron = start_request(OffsetDateTime::now_utc());
    cron.client_cron_schedule = Some("* * * * *".into());
    let error = fast.start(cron).await.unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");
    assert!(fast.load_run(ids().3).await.unwrap().is_none());

    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    let before = kinds(&fast).await;
    let error = try_complete(
        &fast,
        vec![WorkflowCommand::ContinueAsNew {
            new_run_id: RunId(tokeira_types::Uuid::from_u128(3)),
            workflow_type: WorkflowType("one-activity".into()),
            task_queue: TaskQueueName(QUEUE.into()),
            input: payloads("input"),
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: Duration::seconds(10),
            retry_policy: None,
            header: None,
            initial_versioning_behavior: Default::default(),
            successor_versioning_info: None,
        }],
    )
    .await
    .unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");
    assert_eq!(kinds(&fast).await, before);
}

fn schedule_activity() -> WorkflowCommand {
    WorkflowCommand::ScheduleActivity {
        activity_id: "a1".into(),
        activity_type: "greet".into(),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("activity-input"),
        header: None,
        request_eager_execution: false,
        use_workflow_build_id: false,
        retry_policy: Some(RetryPolicy {
            initial_interval: Duration::seconds(1),
            backoff_coefficient: 2.0,
            maximum_interval: None,
            maximum_attempts: 3,
            non_retryable_error_types: Vec::new(),
        }),
        deployment: None,
        build_id: None,
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: None,
        start_to_close_timeout: Some(Duration::seconds(60)),
        heartbeat_timeout: Some(Duration::seconds(30)),
        priority: None,
    }
}

fn activity_queue() -> QueueKey {
    QueueKey {
        task_kind: TaskKind::Activity,
        ..workflow_queue()
    }
}

// The by-id activity calls resolve a token in v1.31.0's order — a missing run,
// a closed run, a missing activity, an unstarted one — and a heartbeat answers
// a token that does not name the started attempt as not found, and a closed
// run as closed before it looks at the token
// (recordactivitytaskheartbeat/api.go:51-75 @ v1.31.0).
#[tokio::test]
async fn heartbeats_and_by_id_tokens_follow_v1_31_0() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let runtime = FastPathRuntime::new(fast.clone());
    let (namespace_id, .., run_key) = ids();
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![schedule_activity()]).await;

    let elsewhere = RunKey::derive(
        namespace_id,
        &WorkflowId("elsewhere".into()),
        RunId(tokeira_types::Uuid::from_u128(9)),
    );
    let resolve = |run_key, activity_id: &'static str| {
        let runtime = &runtime;
        async move { runtime.resolve_activity_token(run_key, activity_id).await }
    };
    assert!(matches!(
        resolve(elsewhere, "a1").await,
        Err(ActivityTokenResolutionError::RunNotFound { .. })
    ));
    assert!(matches!(
        resolve(run_key, "missing").await,
        Err(ActivityTokenResolutionError::ActivityNotFound { .. })
    ));
    assert!(matches!(
        resolve(run_key, "a1").await,
        Err(ActivityTokenResolutionError::ActivityNotStarted { .. })
    ));

    let task = tokio::time::timeout(
        StdDuration::from_secs(5),
        runtime.poll_activity_task(
            activity_queue(),
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        ),
    )
    .await
    .expect("activity poll timed out")
    .unwrap()
    .expect("an activity task");
    let token = resolve(run_key, "a1").await.unwrap();
    assert_eq!(token.schedule_event_id, task.token.schedule_event_id);
    assert_eq!(token.attempt, task.token.attempt);

    let outcome = runtime
        .record_activity_heartbeat(
            token.clone(),
            Some(payloads("progress")),
            Some(WorkerIdentity("worker".into())),
        )
        .await
        .unwrap();
    assert_eq!(outcome, ActivityHeartbeatOutcome::default());
    let stale = ActivityTaskToken {
        attempt: token.attempt + 1,
        ..token.clone()
    };
    let error = runtime
        .record_activity_heartbeat(stale, None, None)
        .await
        .unwrap_err();
    assert!(error.is::<ActivityTaskNotFound>(), "{error:?}");

    // A signal brings a workflow task that closes the run with the activity
    // still running.
    fast.signal(run_key, signal_request("nudge-1"))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![complete_workflow()]).await;
    assert_eq!(status(&fast).await, ExecutionStatus::Completed);

    let error = runtime
        .record_activity_heartbeat(token, None, None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<KernelRejected>(),
            Some(KernelRejected(Reject::RunClosed(
                ExecutionStatus::Completed
            )))
        ),
        "{error:?}"
    );
    assert!(matches!(
        resolve(run_key, "missing").await,
        Err(ActivityTokenResolutionError::RunClosed { .. })
    ));

    // The engine refuses any update to the closed run; the backend answers as
    // the kernel and v1.31.0 do: a new signal as closed, a repeated signal
    // request as the success it was (signalworkflow/api.go:40-52 @ v1.31.0).
    let error = fast
        .signal(run_key, signal_request("nudge-2"))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<KernelRejected>(),
            Some(KernelRejected(Reject::RunClosed(
                ExecutionStatus::Completed
            )))
        ),
        "{error:?}"
    );
    let before = kinds(&fast).await;
    fast.signal(run_key, signal_request("nudge-1"))
        .await
        .unwrap();
    assert_eq!(kinds(&fast).await, before);
}

// A run its run timeout closes tells the callers waiting on it, as v1.31.0's
// timer executor does once the timeout commits: history long-polls wake, an
// accepted update fails as the workflow completed, and one sent but not
// accepted is aborted (timer_queue_active_task_executor.go:719,
// abort_reason.go:52-64 @ v1.31.0).
#[tokio::test]
async fn a_run_timeout_wakes_long_polls_and_ends_held_updates() {
    let (namespace_id, .., run_key) = ids();
    let waits = HistoryWaitRegistry::default();
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            Arc::new(MemoryLog::new()),
            Arc::new(FaultPlan::none()),
            FastPathConfig::new(vec![namespace_id]),
            waits.clone(),
        ),
    )
    .await
    .expect("open timed out")
    .unwrap();
    let mut start = start_request(OffsetDateTime::now_utc());
    start.workflow_run_timeout = Some(Duration::seconds(2));
    fast.start(start).await.unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete_empty(&fast).await;

    let accepted = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    let state = fast.load_run(run_key).await.unwrap().unwrap();
    complete(&fast, vec![accept("u1", state.last_event_id)]).await;
    let sent = send_update(&fast, "u2");
    assert_eq!(deliver(&fast).await, vec!["u2".to_owned()]);

    let seen = fast.load_run(run_key).await.unwrap().unwrap().last_event_id;
    let mut history = waits.receiver(run_key, seen).await;
    tokio::time::timeout(StdDuration::from_secs(10), history.changed())
        .await
        .expect("the run timeout woke no history long-poll")
        .unwrap();
    assert!(*history.borrow() > seen);
    assert_eq!(status(&fast).await, ExecutionStatus::TimedOut);
    assert_eq!(
        kinds(&fast).await.last().unwrap(),
        "WorkflowExecutionTimedOut"
    );
    let snapshot = accepted.await.unwrap().unwrap();
    assert_eq!(snapshot.outcome, Some(UpdateOutcome::AcceptedRunClosed));
    let error = sent.await.unwrap().unwrap_err();
    assert!(error.is::<UpdateAbortedByClosingWorkflow>(), "{error:?}");
}

// A worker may cancel an activity only once the workflow has asked: before,
// v1.31.0 refuses it as not cancel-requested; after, a heartbeat tells the
// worker, a token that is not the started attempt is not found, and the cancel
// writes `ActivityTaskCanceled` and schedules a workflow task
// (respondactivitytaskcanceled/api.go:58-104 @ v1.31.0).
#[tokio::test]
async fn an_activity_is_canceled_once_the_workflow_asks() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let runtime = FastPathRuntime::new(fast.clone());
    let run_key = ids().3;
    let now = OffsetDateTime::now_utc();
    fast.start(start_request(now)).await.unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![schedule_activity()]).await;
    let token = tokio::time::timeout(
        StdDuration::from_secs(5),
        runtime.poll_activity_task(
            activity_queue(),
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        ),
    )
    .await
    .expect("activity poll timed out")
    .unwrap()
    .expect("an activity task")
    .token;

    let error = runtime
        .cancel_activity_task(token.clone(), None, None, request("cancel-early", now))
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<KernelRejected>(),
            Some(KernelRejected(Reject::ActivityCancelNotRequested))
        ),
        "{error:?}"
    );

    fast.signal(run_key, signal_request("nudge-1"))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(
        &fast,
        vec![WorkflowCommand::RequestCancelActivity {
            scheduled_event_id: token.schedule_event_id,
        }],
    )
    .await;
    assert!(
        kinds(&fast)
            .await
            .iter()
            .any(|kind| kind == "ActivityTaskCancelRequested")
    );
    let outcome = runtime
        .record_activity_heartbeat(token.clone(), None, None)
        .await
        .unwrap();
    assert!(outcome.cancel_requested, "{outcome:?}");

    let stale = ActivityTaskToken {
        attempt: token.attempt + 1,
        ..token.clone()
    };
    let error = runtime
        .cancel_activity_task(stale, None, None, request("cancel-stale", now))
        .await
        .unwrap_err();
    assert!(error.is::<ActivityTaskNotFound>(), "{error:?}");

    runtime
        .cancel_activity_task(
            token.clone(),
            Some(payloads("cancelled")),
            Some(WorkerIdentity("worker".into())),
            request("cancel", now),
        )
        .await
        .unwrap();
    let kinds = kinds(&fast).await;
    assert_eq!(
        kinds[kinds.len() - 2..],
        ["ActivityTaskCanceled", "WorkflowTaskScheduled"]
    );
    let error = runtime
        .cancel_activity_task(token, None, None, request("cancel-again", now))
        .await
        .unwrap_err();
    assert!(error.is::<ActivityTaskNotFound>(), "{error:?}");
}

// ResetStickyTaskQueue succeeds on a running run and writes nothing, and a
// closed run answers it as completed (resetstickytaskqueue/api.go:35-43 @
// v1.31.0). An operator call the fast path does not run is refused as
// Unimplemented, not answered Internal.
#[tokio::test]
async fn a_sticky_reset_answers_and_operator_calls_are_refused() {
    let fast = waiting_run().await;
    let runtime = FastPathRuntime::new(fast.clone());
    let run_key = ids().3;
    let before = kinds(&fast).await;
    runtime.reset_sticky_task_queue(run_key).await.unwrap();
    assert_eq!(kinds(&fast).await, before);

    let error = runtime
        .update_workflow_execution_options(
            run_key,
            Default::default(),
            Default::default(),
            request("options", OffsetDateTime::now_utc()),
        )
        .await
        .unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");

    fast.signal(run_key, signal_request("nudge-1"))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![complete_workflow()]).await;
    let error = runtime.reset_sticky_task_queue(run_key).await.unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<KernelRejected>(),
            Some(KernelRejected(Reject::RunClosed(
                ExecutionStatus::Completed
            )))
        ),
        "{error:?}"
    );
}

fn terminate_request(request_id: &str) -> TerminateRequest {
    let now = OffsetDateTime::now_utc();
    TerminateRequest {
        reason: "operator".into(),
        details: Some(payloads("why")),
        identity: "tester".into(),
        links: Vec::new(),
        request: request(request_id, now),
        now,
    }
}

fn cancel_request(request_id: &str) -> CancelRequest {
    let now = OffsetDateTime::now_utc();
    CancelRequest {
        reason: "no longer needed".into(),
        external_initiator: None,
        external_initiated_event_id: 0,
        links: Vec::new(),
        request: request(request_id, now),
        now,
    }
}

fn is_run_closed(error: &anyhow::Error, status: ExecutionStatus) -> bool {
    matches!(
        error.downcast_ref::<KernelRejected>(),
        Some(KernelRejected(Reject::RunClosed(closed))) if *closed == status
    )
}

// Terminate closes the run at once. A started workflow task (here an update's
// speculative one, which converts first) is failed before the terminated event,
// a history long-poll wakes, an update the worker was sent but never accepted
// is aborted, and the activity the run scheduled can no longer heartbeat.
// A second terminate finds the run completed (terminateworkflow/api.go:47-74,
// workflow/util.go:105-140, workflow_lease.go:33-36,
// update_workflow_util.go:120-122 @ v1.31.0).
#[tokio::test]
async fn a_terminate_closes_the_run_and_ends_what_it_held() {
    let (namespace_id, .., run_key) = ids();
    let waits = HistoryWaitRegistry::default();
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            Arc::new(MemoryLog::new()),
            Arc::new(FaultPlan::none()),
            FastPathConfig::new(vec![namespace_id]),
            waits.clone(),
        ),
    )
    .await
    .expect("open timed out")
    .unwrap();
    let runtime = FastPathRuntime::new(fast.clone());
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![schedule_activity()]).await;
    let token = tokio::time::timeout(
        StdDuration::from_secs(5),
        runtime.poll_activity_task(
            activity_queue(),
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        ),
    )
    .await
    .expect("activity poll timed out")
    .unwrap()
    .expect("an activity task")
    .token;
    let sent = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);

    let seen = fast.load_run(run_key).await.unwrap().unwrap().last_event_id;
    let mut history = waits.receiver(run_key, seen).await;
    let outcome = runtime
        .terminate_workflow(run_key, terminate_request("terminate"))
        .await
        .unwrap();
    assert_eq!(outcome.execution_status, ExecutionStatus::Terminated);
    tokio::time::timeout(StdDuration::from_secs(5), history.changed())
        .await
        .expect("the terminate woke no history long-poll")
        .unwrap();
    let kinds = kinds(&fast).await;
    assert_eq!(
        kinds[kinds.len() - 4..],
        [
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted",
            "WorkflowTaskFailed",
            "WorkflowExecutionTerminated"
        ]
    );
    let error = sent.await.unwrap().unwrap_err();
    assert!(error.is::<UpdateAbortedByClosingWorkflow>(), "{error:?}");
    let error = runtime
        .record_activity_heartbeat(token, None, None)
        .await
        .unwrap_err();
    assert!(
        is_run_closed(&error, ExecutionStatus::Terminated),
        "{error:?}"
    );
    let error = runtime
        .terminate_workflow(run_key, terminate_request("terminate-again"))
        .await
        .unwrap_err();
    assert!(
        is_run_closed(&error, ExecutionStatus::Terminated),
        "{error:?}"
    );
}

// A cancel request writes `WorkflowExecutionCancelRequested` and schedules a
// workflow task; a second request, under any request id, succeeds and writes
// nothing, and so does one after the worker has closed the run with its cancel
// command (requestcancelworkflow/api.go:46-53,73-80 @ v1.31.0). Terminate
// then finds the run completed.
#[tokio::test]
async fn a_cancel_request_is_written_once_and_the_worker_closes_the_run() {
    let fast = waiting_run().await;
    let runtime = FastPathRuntime::new(fast.clone());
    let run_key = ids().3;
    let outcome = runtime
        .cancel_workflow(run_key, cancel_request("cancel-1"))
        .await
        .unwrap();
    assert_eq!(outcome.execution_status, ExecutionStatus::Running);
    let requested = kinds(&fast).await;
    assert_eq!(
        requested[requested.len() - 2..],
        ["WorkflowExecutionCancelRequested", "WorkflowTaskScheduled"]
    );
    runtime
        .cancel_workflow(run_key, cancel_request("cancel-2"))
        .await
        .unwrap();
    assert_eq!(kinds(&fast).await, requested);

    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(
        &fast,
        vec![WorkflowCommand::CancelWorkflow {
            details: Some(payloads("cancelled")),
        }],
    )
    .await;
    assert_eq!(status(&fast).await, ExecutionStatus::Cancelled);
    let closed = kinds(&fast).await;
    assert_eq!(closed.last().unwrap(), "WorkflowExecutionCanceled");
    let outcome = runtime
        .cancel_workflow(run_key, cancel_request("cancel-3"))
        .await
        .unwrap();
    assert_eq!(outcome.execution_status, ExecutionStatus::Cancelled);
    assert_eq!(kinds(&fast).await, closed);
    let error = runtime
        .terminate_workflow(run_key, terminate_request("terminate"))
        .await
        .unwrap_err();
    assert!(
        is_run_closed(&error, ExecutionStatus::Cancelled),
        "{error:?}"
    );
}
