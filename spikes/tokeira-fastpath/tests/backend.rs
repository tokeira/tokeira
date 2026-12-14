//! The fast-path backend as the edge drives it: start, resolve, read and poll.
// Helpers outside `#[test]` functions are not covered by clippy.toml's test
// allowance; this file is test-only.
#![allow(clippy::unwrap_used)]

use std::{
    collections::{BTreeMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration as StdDuration,
};

use async_trait::async_trait;

use prost::Message as _;
use time::{Duration, OffsetDateTime};
use tokeira_chasm::ChasmNode;
use tokeira_edge::{EdgeError, HistoryWaitRegistry, workflow_service::WorkflowRuntimeApi};
use tokeira_fastpath::{
    FaultPlan, Log, MemoryLog,
    backend::{FastPath, FastPathConfig, NexusDeps},
    layout::{Claim, log_for},
    record::{FrameDecoder, Record, RecordData, apply, encode_frame},
    route::{FastPathRuntime, RoutedRunRepository},
    visibility::{VisibilityConfig, VisibilityPass},
    workflow::WorkflowData,
};
use tokeira_kernel::{
    CallbackSpec, CallbackState, CancelRequest, CompletionCallback, CompletionWorkflowTaskStart,
    ContinueAsNewAdvicePolicy, ContinueAsNewInitiator, HistoryEventKind, Link, LoadedRun,
    NexusCancellationAttemptOutcome, NexusCompletionOutcome, NexusResolution, OnConflictOptions,
    ParentClosePolicy, PendingNexusOperation, Reject, RetryState, SignalRequest, StartRequest,
    StickySpec, TerminateRequest, UpdateProtocolBody, VersioningOverride, WorkflowCommand,
    WorkflowIdConflictPolicy, WorkflowIdReusePolicy, WorkflowState, WorkflowTaskCompletedRequest,
    WorkflowTaskCompletionLimits, WorkflowTaskFailedCause, WorkflowTaskType, WorkflowTimeoutType,
};
use tokeira_projection::{
    CountWorkflowExecutionsRequest, InMemoryVisibilityStore, ListWorkflowExecutionsRequest,
    SearchAttrType, VisibilityApi, VisibilityQueryService, VisibilitySink, VisibilityStore,
    WorkflowExecutionSummary, seed_predefined_search_attributes,
};
use tokeira_runtime::{
    ActivityHeartbeatOutcome, ActivityTaskNotFound, ActivityTokenResolutionError,
    BufferedQueryRegistry, CompletionDeliveryOutcome, InMemoryNexusEndpointStore,
    InvalidWorkflowCommand, KernelRejected, MultiOperationError, NewRunRefusals, NewRunRefused,
    NexusCompletion, NexusCompletionClient, NexusCompletionRuntimeConfig, NexusEndpointRegistry,
    NexusEndpointSpec, NexusEndpointSpecTarget, NexusEndpointStore, NexusNamespaceResolver,
    NexusTaskBroker, NexusTaskRequest, QueryResult, SPECULATIVE_START_TO_CLOSE_TIMEOUT_TOTAL,
    SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL, SPECULATIVE_WFT_COMMITS_TOTAL,
    SPECULATIVE_WFT_ROLLBACKS_TOTAL, StartRejectReason, StartWorkflowResult, StartedWorkflowTask,
    UpdateAbortedByClosingWorkflow, UpdateLifecycleSnapshot, UpdateLifecycleStage, UpdateOutcome,
    UpdateWaitPolicy, WorkflowActivation, WorkflowClosing, WorkflowNotReady,
};
use tokeira_storage::{
    ChasmNodeRepository, InMemoryChasmNodeStore, InMemoryStore, NodePersistOutcome, RunRepository,
};
use tokeira_types::{
    ActivityTaskToken, BuildId, DeploymentId, ExecutionRef, ExecutionStatus, Memo, NamespaceId,
    Payload, Payloads, QueueKey, RequestContext, RequestId, RetryPolicy, RunId, RunKey,
    SearchAttrValue, SearchAttributes, ShardEpoch, TaskKind, TaskQueueName, WorkerIdentity,
    WorkflowId, WorkflowTaskToken, WorkflowType,
};

const QUEUE: &str = "fastpath-queue";

fn ids() -> (NamespaceId, WorkflowId, RunId, RunKey) {
    let namespace_id = NamespaceId(tokeira_types::Uuid::from_u128(1));
    let workflow_id = WorkflowId("fastpath-workflow".into());
    let run_id = RunId(tokeira_types::Uuid::from_u128(2));
    let run_key = RunKey::derive(namespace_id, &workflow_id, run_id);
    (namespace_id, workflow_id, run_id, run_key)
}

/// The logs each test's fast path writes: four, as a serving engine has by
/// default, so the runs these tests start sit on different logs
/// (`the_test_runs_sit_on_different_logs`).
const LOGS: usize = 4;

fn memory_logs() -> Vec<Arc<MemoryLog>> {
    (0..LOGS).map(|_| Arc::new(MemoryLog::new())).collect()
}

fn dyn_logs(logs: &[Arc<MemoryLog>]) -> Vec<Arc<dyn Log>> {
    logs.iter().map(|log| log.clone() as Arc<dyn Log>).collect()
}

// The parent, its child and the run it signals or cancels sit on different
// logs, so a child's start and result, a signal or cancel to another run, and a
// restart's replay all cross logs in the tests that use them.
#[test]
fn the_test_runs_sit_on_different_logs() {
    let namespace = ids().0.0.to_string();
    let log = |workflow_id: &str| log_for(&namespace, workflow_id, LOGS);
    assert_ne!(log("fastpath-workflow"), log("fastpath-child"));
    assert_ne!(log("fastpath-workflow"), log("fastpath-target"));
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
            dyn_logs(&memory_logs()),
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

const STICKY_QUEUE: &str = "worker-sticky-queue";

fn sticky_queue() -> QueueKey {
    QueueKey {
        task_queue: TaskQueueName(STICKY_QUEUE.into()),
        ..workflow_queue()
    }
}

/// Poll the worker's sticky queue for up to `wait`, through the route as the
/// edge does: a sticky poll names its normal queue too.
async fn poll_sticky(fast: &Arc<FastPath>, wait: StdDuration) -> Option<WorkflowActivation> {
    tokio::time::timeout(
        wait + StdDuration::from_secs(5),
        FastPathRuntime::new(fast.clone()).poll_workflow_activation(
            sticky_queue(),
            Some(workflow_queue()),
            WorkerIdentity("worker".into()),
            wait,
        ),
    )
    .await
    .expect("sticky poll timed out")
    .unwrap()
}

/// A poll of the sticky queue that finds nothing, so the queue has a worker
/// for the next ten seconds.
async fn sticky_worker_polls(fast: &Arc<FastPath>) {
    assert!(
        poll_sticky(fast, StdDuration::from_millis(50))
            .await
            .is_none()
    );
}

/// Complete the run's started task with no commands and the worker's sticky
/// queue, whose tasks wait `schedule_to_start` for it.
async fn complete_sticky(fast: &Arc<FastPath>, schedule_to_start: Duration) {
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    fast.complete_workflow_task(WorkflowTaskCompletedRequest {
        sticky: Some(StickySpec {
            queue: TaskQueueName(STICKY_QUEUE.into()),
            schedule_to_start_timeout: schedule_to_start,
        }),
        ..completion(&state, Vec::new())
    })
    .await
    .unwrap();
}

/// A run that has completed its first task sticky to the worker, and waits.
async fn sticky_run(fast: &Arc<FastPath>, schedule_to_start: Duration) {
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete_sticky(fast, schedule_to_start).await;
}

async fn is_sticky(fast: &Arc<FastPath>) -> bool {
    fast.load_run(ids().3)
        .await
        .unwrap()
        .unwrap()
        .sticky
        .is_some_and(|sticky| !sticky.sticky_queue.0.is_empty())
}

fn workflow_task(activation: Option<WorkflowActivation>) -> StartedWorkflowTask {
    match activation {
        Some(WorkflowActivation::WorkflowTask(task)) => task,
        other => panic!("expected a workflow task, got {other:?}"),
    }
}

fn spawn_query(fast: &Arc<FastPath>) -> tokio::task::JoinHandle<anyhow::Result<QueryResult>> {
    let fast = fast.clone();
    tokio::spawn(async move {
        fast.query(
            ids().3,
            "state".into(),
            payloads("args"),
            StdDuration::from_secs(10),
        )
        .await
    })
}

// A sticky queue is a queue of its own: its poll never takes the normal
// queue's tasks (`matching_engine.go:440-447` @ v1.31.0).
#[tokio::test]
async fn a_sticky_poll_takes_nothing_from_the_normal_queue() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(
        poll_sticky(&fast, StdDuration::from_millis(200))
            .await
            .is_none()
    );
    let task = workflow_task(poll(&fast).await);
    assert!(!task.is_sticky_match);
}

#[tokio::test]
async fn a_sticky_run_s_next_task_goes_to_its_sticky_worker_with_partial_history() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let fast = &fast;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    let first = workflow_task(poll(fast).await);
    sticky_worker_polls(fast).await;
    complete_sticky(fast, Duration::seconds(10)).await;
    fast.signal(ids().3, signal_request("nudge")).await.unwrap();
    let task = workflow_task(poll_sticky(fast, StdDuration::from_secs(5)).await);
    assert!(task.is_sticky_match);
    assert_eq!(task.previous_started_event_id, first.token.started_event_id);
    assert!(is_sticky(fast).await);
}

// With no worker on its sticky queue, a sticky task goes to the normal queue,
// and starting it there clears the stickiness (`StickyWorkerUnavailable`,
// transfer_queue_active_task_executor.go; recordworkflowtaskstarted/api.go:114-136
// @ v1.31.0).
#[tokio::test]
async fn a_sticky_task_with_no_sticky_worker_goes_to_the_normal_queue_with_full_history() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    sticky_run(&fast, Duration::seconds(10)).await;
    fast.signal(ids().3, signal_request("nudge")).await.unwrap();
    let task = workflow_task(poll(&fast).await);
    assert!(!task.is_sticky_match);
    assert!(!is_sticky(&fast).await);
}

// A reset leaves the task on the sticky queue, where the sticky poll is refused
// it, and its schedule-to-start timeout moves it to the normal queue
// (`ObsoleteMatchingTask`, recordworkflowtaskstarted/api.go:138-148 @ v1.31.0).
#[tokio::test]
async fn a_task_left_on_the_sticky_queue_by_a_reset_times_out_to_the_normal_queue() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let fast = &fast;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    sticky_worker_polls(fast).await;
    complete_sticky(fast, Duration::seconds(1)).await;
    fast.signal(ids().3, signal_request("nudge")).await.unwrap();
    fast.reset_sticky_task_queue(ids().3).await.unwrap();
    assert!(!is_sticky(fast).await);
    assert!(
        poll_sticky(fast, StdDuration::from_millis(300))
            .await
            .is_none()
    );
    let task = workflow_task(poll(fast).await);
    assert!(!task.is_sticky_match);
    assert!(
        kinds(fast)
            .await
            .contains(&"WorkflowTaskTimedOut".to_owned()),
        "{:?}",
        kinds(fast).await
    );
}

#[tokio::test]
async fn a_sticky_run_s_query_goes_to_its_sticky_worker_without_history() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let fast = &fast;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    sticky_worker_polls(fast).await;
    complete_sticky(fast, Duration::seconds(10)).await;
    let query = spawn_query(fast);
    let activation = poll_sticky(fast, StdDuration::from_secs(5)).await;
    let Some(WorkflowActivation::QueryTask(task)) = &activation else {
        panic!("expected a query task, got {activation:?}");
    };
    // The edge sends the preferred worker no history.
    assert_eq!(task.sticky_preferred, Some(WorkerIdentity("worker".into())));
    answer(activation, "sticky");
    assert_eq!(
        query.await.unwrap().unwrap(),
        QueryResult::Completed {
            result: payloads("sticky")
        }
    );
    assert!(is_sticky(fast).await);
}

// A sticky worker silent for the sticky window costs the run its stickiness,
// and the query goes to the normal queue (queryworkflow/api.go:349-391 @
// v1.31.0).
#[tokio::test]
async fn a_query_the_sticky_worker_leaves_unanswered_goes_to_the_normal_queue() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let fast = &fast;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    sticky_worker_polls(fast).await;
    complete_sticky(fast, Duration::seconds(1)).await;
    let query = spawn_query(fast);
    let activation = poll(fast).await;
    let Some(WorkflowActivation::QueryTask(task)) = &activation else {
        panic!("expected a query task, got {activation:?}");
    };
    assert_eq!(task.sticky_preferred, None);
    answer(activation, "normal");
    assert_eq!(
        query.await.unwrap().unwrap(),
        QueryResult::Completed {
            result: payloads("normal")
        }
    );
    assert!(!is_sticky(fast).await);
}

#[tokio::test]
async fn a_query_with_no_sticky_worker_goes_to_the_normal_queue_at_once() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    sticky_run(&fast, Duration::seconds(10)).await;
    let query = spawn_query(&fast);
    answer(poll(&fast).await, "normal");
    assert_eq!(
        query.await.unwrap().unwrap(),
        QueryResult::Completed {
            result: payloads("normal")
        }
    );
    assert!(!is_sticky(&fast).await);
}

// ShutdownWorker unloads the worker's sticky queue, so its runs' next tasks go
// to the normal queue at once (`workflow_handler.go:3024-3038` @ v1.31.0)
// rather than waiting out their sticky schedule-to-start timeout.
#[tokio::test]
async fn a_shut_down_worker_s_sticky_queue_sends_the_next_task_to_the_normal_queue() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let fast = &fast;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    sticky_worker_polls(fast).await;
    complete_sticky(fast, Duration::seconds(30)).await;
    FastPathRuntime::new(fast.clone())
        .unload_sticky_task_queue(ids().0, TaskQueueName(STICKY_QUEUE.into()))
        .await;
    fast.signal(ids().3, signal_request("nudge")).await.unwrap();
    let task = workflow_task(poll(fast).await);
    assert!(!task.is_sticky_match);
    assert!(!is_sticky(fast).await);
}

// A worker told its speculative task's completion failed drops the run from its
// cache, so the run leaves the sticky queue
// (respondworkflowtaskcompleted/api.go:160-191 @ v1.31.0).
#[tokio::test]
async fn a_speculative_task_whose_completion_fails_clears_stickiness() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    let _update = send_update(&fast, "u1");
    while !fast
        .load_run(ids().3)
        .await
        .unwrap()
        .unwrap()
        .admitted_updates
        .contains("u1")
    {
        tokio::task::yield_now().await;
    }
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let (state, _) = fast
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            sticky: Some(StickySpec {
                queue: TaskQueueName(STICKY_QUEUE.into()),
                schedule_to_start_timeout: Duration::seconds(10),
            }),
            ..inline_completion(&state, Vec::new())
        })
        .await
        .unwrap();
    assert_eq!(
        state.pending_workflow_task.as_ref().unwrap().task_type,
        WorkflowTaskType::Speculative
    );
    assert!(is_sticky(&fast).await);
    let mut stale = completion(&state, Vec::new());
    stale.token.attempt += 1;
    assert!(fast.complete_workflow_task(stale).await.is_err());
    assert!(!is_sticky(&fast).await);
}

async fn open_with(queries: BufferedQueryRegistry) -> Arc<FastPath> {
    open_on(memory_logs(), queries).await
}

async fn open_on(log: Vec<Arc<MemoryLog>>, queries: BufferedQueryRegistry) -> Arc<FastPath> {
    let (namespace_id, ..) = ids();
    let mut config = FastPathConfig::new(vec![namespace_id]);
    config.buffered_queries = queries;
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            dyn_logs(&log),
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
            false,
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
    try_complete_run(fast, ids().3, commands).await
}

/// [`try_complete`] for the run `run_key`.
async fn try_complete_run(
    fast: &Arc<FastPath>,
    run_key: RunKey,
    commands: Vec<WorkflowCommand>,
) -> anyhow::Result<()> {
    let state = fast.load_run(run_key).await.unwrap().unwrap();
    tokio::time::timeout(
        StdDuration::from_secs(5),
        fast.complete_workflow_task(completion(&state, commands)),
    )
    .await
    .expect("completion timed out")
    .map(|_| ())
}

/// A completion of `state`'s started workflow task with `commands`.
fn completion(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
) -> WorkflowTaskCompletedRequest {
    let pending = state.pending_workflow_task.as_ref().unwrap();
    let now = OffsetDateTime::now_utc();
    WorkflowTaskCompletedRequest {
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
    }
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
/// [`completion`], asking for the successor inline (`ReturnNewWorkflowTask`).
fn inline_completion(
    state: &WorkflowState,
    commands: Vec<WorkflowCommand>,
) -> WorkflowTaskCompletedRequest {
    WorkflowTaskCompletedRequest {
        inline_workflow_task: Some(CompletionWorkflowTaskStart {
            scope: None,
            history_size_bytes: 0,
            advice_policy: ContinueAsNewAdvicePolicy::V1_31_0,
        }),
        ..completion(state, commands)
    }
}

/// A started run whose first task is running, with a signal buffered behind it.
async fn signaled_mid_task(queries: BufferedQueryRegistry) -> Arc<FastPath> {
    let fast = open_with(queries).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    fast.signal(ids().3, signal_request("signal"))
        .await
        .unwrap();
    fast
}

// A signal that lands while a task runs needs a new task. A completion that
// asks for it gets it started in the same transition and returned, with the
// history window of a sticky task, and completes it like any other; a query
// held behind the first task stays held for it, for the edge to attach
// (`respondworkflowtaskcompleted/api.go:533,703-764,936-1010` @ v1.31.0).
#[tokio::test]
async fn a_completion_that_asks_gets_its_successor_inline() {
    let queries = BufferedQueryRegistry::default();
    let fast = signaled_mid_task(queries.clone()).await;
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
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let completed = state.pending_workflow_task.as_ref().unwrap().logical_seq;

    let (state, task) = fast
        .complete_workflow_task(inline_completion(&state, Vec::new()))
        .await
        .unwrap();
    let task = task.expect("the completion started its successor inline");
    let pending = state.pending_workflow_task.as_ref().unwrap();
    assert_ne!(task.token.logical_seq, completed);
    assert_eq!(task.token.logical_seq, pending.logical_seq);
    assert_eq!(Some(task.token.started_event_id), pending.started_event_id);
    assert!(task.is_sticky_match);
    assert_eq!(task.previous_started_event_id, 3);
    assert_eq!(
        kinds(&fast).await[3..],
        [
            "WorkflowTaskCompleted",
            "WorkflowExecutionSignaled",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted",
        ]
    );
    assert!(queries.has_buffered(ids().3), "the held query was released");

    complete(&fast, vec![complete_workflow()]).await;
    assert_eq!(status(&fast).await, ExecutionStatus::Completed);
    answer(poll(&fast).await, "closed");
    assert_eq!(
        held.await.unwrap().unwrap(),
        QueryResult::Completed {
            result: payloads("closed")
        }
    );
}

// Without the request the successor goes through matching, as v1.31.0's
// transfer task hands it to a poll.
#[tokio::test]
async fn a_completion_that_does_not_ask_leaves_its_successor_to_a_poll() {
    let fast = signaled_mid_task(BufferedQueryRegistry::default()).await;
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let (_, task) = fast
        .complete_workflow_task(completion(&state, Vec::new()))
        .await
        .unwrap();
    assert!(task.is_none());
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
}

// An update admitted while a task runs rides the next one. Asked for inline,
// that task is speculative and started with the completion, and the edge takes
// the update to put on it as it does for a polled task.
#[tokio::test]
async fn an_update_admitted_mid_task_rides_the_inline_successor() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    let update = send_update(&fast, "u1");
    while !fast
        .load_run(ids().3)
        .await
        .unwrap()
        .unwrap()
        .admitted_updates
        .contains("u1")
    {
        tokio::task::yield_now().await;
    }
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let (state, task) = fast
        .complete_workflow_task(inline_completion(&state, Vec::new()))
        .await
        .unwrap();
    assert!(task.is_some());
    assert_eq!(
        state.pending_workflow_task.as_ref().unwrap().task_type,
        WorkflowTaskType::Speculative
    );
    let sent: Vec<_> = fast
        .updates_to_send(ids().3, false)
        .await
        .unwrap()
        .into_iter()
        .map(|transport| transport.update_id)
        .collect();
    assert_eq!(sent, ["u1"]);
    complete(
        &fast,
        vec![accept("u1", state.last_event_id), respond("u1", "done")],
    )
    .await;
    let snapshot = update.await.unwrap().unwrap();
    assert_eq!(snapshot.stage, UpdateLifecycleStage::Completed);
}

// A heartbeat on a task that carried an update leaves the update with the
// worker: the heartbeat's inline task does not carry it again, and the worker
// answers it there (`TestSpeculativeWorkflowTask_Heartbeat`; `update.go:411-430`
// @ v1.31.0).
#[tokio::test]
async fn a_heartbeat_s_inline_task_does_not_resend_its_update() {
    let fast = waiting_run().await;
    let update = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let (_, task) = fast
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            force_new_workflow_task: true,
            ..inline_completion(&state, Vec::new())
        })
        .await
        .unwrap();
    assert!(task.is_some());
    assert!(
        fast.updates_to_send(ids().3, false)
            .await
            .unwrap()
            .is_empty()
    );
    complete(&fast, vec![reject("u1")]).await;
    let snapshot = update.await.unwrap().unwrap();
    assert!(
        matches!(snapshot.outcome, Some(UpdateOutcome::Rejected { .. })),
        "{snapshot:?}"
    );
}

fn eager_start(now: OffsetDateTime) -> StartRequest {
    StartRequest {
        eager_execution_accepted: true,
        ..start_request(now)
    }
}

/// The eager task a start answered with, or `None` for a plain answer.
fn eager_task_of(result: StartWorkflowResult) -> Option<StartedWorkflowTask> {
    match result {
        StartWorkflowResult::Started {
            eager_workflow_task,
            ..
        }
        | StartWorkflowResult::Deduped {
            eager_workflow_task,
            ..
        } => eager_workflow_task,
        other => panic!("start was not answered: {other:?}"),
    }
}

async fn started_event(fast: &Arc<FastPath>) -> HistoryEventKind {
    let history = fast.history(ids().3, 0, usize::MAX).await.unwrap();
    history[0].0.kind.clone()
}

// A start that asks for eager execution gets its first task started for its
// caller in the start's own transition and returned with the whole history,
// and the worker completes it like a polled one (`startworkflow/api.go:144-157,
// 751-805`, `create_workflow_util.go` @ v1.31.0).
#[tokio::test]
async fn an_eager_start_returns_its_first_task_started() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let task = eager_task_of(
        fast.start(eager_start(OffsetDateTime::now_utc()))
            .await
            .unwrap(),
    )
    .expect("the start returned its first task");
    assert_eq!(task.token.started_event_id, 3);
    assert_eq!(task.token.attempt, 1);
    assert_eq!(task.previous_started_event_id, 0);
    assert_eq!(task.last_event_id_at_start, 3);
    assert!(!task.is_sticky_match);
    assert_eq!(
        kinds(&fast).await,
        [
            "WorkflowExecutionStartedV2",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted",
        ]
    );
    assert!(started_event(&fast).await.eager_execution_accepted());
    let history = fast.history(ids().3, 0, usize::MAX).await.unwrap();
    assert!(matches!(
        &history[2].0.kind,
        HistoryEventKind::WorkflowTaskStarted { identity, .. } if identity.0 == "tester"
    ));

    complete(&fast, vec![complete_workflow()]).await;
    assert_eq!(status(&fast).await, ExecutionStatus::Completed);
}

// A first task that backs off (a start delay, or a cron schedule's first time)
// cannot run eagerly, and v1.31.0 turns the request down without an error.
#[tokio::test]
async fn a_start_that_backs_off_does_not_run_eagerly() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let result = fast
        .start(StartRequest {
            workflow_start_delay: Some(Duration::seconds(30)),
            ..eager_start(OffsetDateTime::now_utc())
        })
        .await
        .unwrap();
    assert!(eager_task_of(result).is_none());
    assert_eq!(kinds(&fast).await, ["WorkflowExecutionStartedV2"]);
    assert!(!started_event(&fast).await.eager_execution_accepted());
}

// Tokeira's own refusal of a start applies only where a run is about to be
// started, after the ID policies, as the existing runtime applies it: a start
// that would create a run is refused with nothing written, while a retry of a
// start and a start the conflict policy rejects get their usual answers.
#[tokio::test]
async fn an_own_refusal_refuses_only_a_start_that_would_create_a_run() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let now = OffsetDateTime::now_utc();
    let refusal = || Some("time skipping is not served".to_owned());

    let error = fast
        .start_refusing_new_run(start_request(now), 32, refusal())
        .await
        .unwrap_err();
    let refused = error.downcast_ref::<NewRunRefused>().expect("{error:?}");
    assert_eq!(refused.message, "time skipping is not served");
    assert!(fast.load_run(ids().3).await.unwrap().is_none());
    assert!(!fast.owns_run(ids().3));

    assert!(matches!(
        fast.start(start_request(now)).await.unwrap(),
        StartWorkflowResult::Started { .. }
    ));
    assert!(matches!(
        fast.start_refusing_new_run(start_request(now), 32, refusal())
            .await
            .unwrap(),
        StartWorkflowResult::Deduped { .. }
    ));
    let mut another = start_request(now);
    another.request = request("another-start", now);
    assert!(matches!(
        fast.start_refusing_new_run(another, 32, refusal())
            .await
            .unwrap(),
        StartWorkflowResult::Rejected {
            reason: StartRejectReason::ConflictPolicyFail,
            ..
        }
    ));
}

// History's checks of an update-with-start's start come before the ID
// policies, so their fault answers the call even where the conflict policy
// would reject the start (`multioperation/api.go:186-236` @ v1.31.0).
#[tokio::test]
async fn an_update_with_start_answers_history_checks_before_the_id_policies() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let now = OffsetDateTime::now_utc();
    fast.start(start_request(now)).await.unwrap();
    let mut another = start_request(now);
    another.request = request("another-start", now);

    let error = fast
        .start_and_update(
            another,
            "update".into(),
            "update".into(),
            payloads("input"),
            request("update-with-start", now),
            StdDuration::from_secs(2),
            UpdateWaitPolicy::Admitted,
            0,
            NewRunRefusals {
                history: Some("memo is too large".into()),
                ..NewRunRefusals::default()
            },
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<MultiOperationError>(),
            Some(MultiOperationError::StartRefused { message }) if message == "memo is too large"
        ),
        "{error:?}"
    );
}

// A retry of an eager start answers with the same task while it is still the
// first attempt, started and live; a retry that does not ask for it, or one
// that comes after the task's deadline or its completion, gets the run alone
// (`respondToRetriedRequest`, `startworkflow/api.go:538-576` @ v1.31.0).
#[tokio::test]
async fn a_retried_eager_start_returns_its_task_while_it_is_the_first_attempt() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let now = OffsetDateTime::now_utc();
    let first = eager_task_of(fast.start(eager_start(now)).await.unwrap()).unwrap();

    let again = eager_task_of(fast.start(eager_start(now)).await.unwrap())
        .expect("the retry returned the task again");
    assert_eq!(again.token, first.token);
    assert!(
        eager_task_of(fast.start(start_request(now)).await.unwrap()).is_none(),
        "a retry that does not ask for the task got it"
    );
    assert!(
        eager_task_of(
            fast.start(eager_start(now + Duration::seconds(11)))
                .await
                .unwrap()
        )
        .is_none(),
        "a retry after the task's deadline got it"
    );

    complete_empty(&fast).await;
    assert!(
        eager_task_of(fast.start(eager_start(now)).await.unwrap()).is_none(),
        "a retry after the task completed got it"
    );
}

// An update-with-start never runs eagerly (`errMultiOpEagerWorkflow`,
// `workflow_handler.go` @ v1.31.0): its first task goes through matching and
// carries the update.
#[tokio::test]
async fn an_update_with_start_does_not_run_eagerly() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let runtime = FastPathRuntime::new(fast.clone());
    let operation = tokio::spawn(async move {
        runtime
            .execute_multi_operation(
                eager_start(OffsetDateTime::now_utc()),
                "u1".into(),
                "set".into(),
                payloads("update-input"),
                request("u1", OffsetDateTime::now_utc()),
                StdDuration::from_secs(5),
                UpdateWaitPolicy::Completed,
                64,
                NewRunRefusals::default(),
            )
            .await
    });
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    assert!(!started_event(&fast).await.eager_execution_accepted());
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    complete(
        &fast,
        vec![accept("u1", state.last_event_id), respond("u1", "started")],
    )
    .await;
    assert!(operation.await.unwrap().unwrap().started);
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

/// Counts every counter increment by metric name. Installed process-wide by
/// the one test that reads it; nextest runs each test in its own process.
#[derive(Clone, Default)]
struct CountingRecorder(Arc<Mutex<BTreeMap<String, u64>>>);

impl CountingRecorder {
    fn count(&self, name: &str) -> u64 {
        self.0.lock().unwrap().get(name).copied().unwrap_or(0)
    }
}

struct NamedCounter {
    name: String,
    counts: Arc<Mutex<BTreeMap<String, u64>>>,
}

impl metrics::CounterFn for NamedCounter {
    fn increment(&self, value: u64) {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(self.name.clone())
            .or_default() += value;
    }

    fn absolute(&self, value: u64) {
        self.counts.lock().unwrap().insert(self.name.clone(), value);
    }
}

impl metrics::Recorder for CountingRecorder {
    fn describe_counter(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_gauge(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn describe_histogram(
        &self,
        _: metrics::KeyName,
        _: Option<metrics::Unit>,
        _: metrics::SharedString,
    ) {
    }

    fn register_counter(&self, key: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Counter {
        metrics::Counter::from_arc(Arc::new(NamedCounter {
            name: key.name().to_owned(),
            counts: self.0.clone(),
        }))
    }

    fn register_gauge(&self, _: &metrics::Key, _: &metrics::Metadata<'_>) -> metrics::Gauge {
        metrics::Gauge::noop()
    }

    fn register_histogram(
        &self,
        _: &metrics::Key,
        _: &metrics::Metadata<'_>,
    ) -> metrics::Histogram {
        metrics::Histogram::noop()
    }
}

/// Names the test namespace, for the metrics' namespace label.
struct TestNamespace;

#[async_trait]
impl NexusNamespaceResolver for TestNamespace {
    async fn name_for_id(&self, namespace_id: NamespaceId) -> anyhow::Result<Option<String>> {
        Ok((namespace_id == ids().0).then(|| "fastpath-namespace".to_owned()))
    }
}

// A speculative task counts v1.31.0's metrics once what it did commits: a kept
// task a commit, a rolled-back one a rollback, a start-to-close timeout a timer
// task and a start-to-close timeout (`tests/update_workflow_test.go`, the
// existing runtime's `publisher.rs`).
#[tokio::test]
async fn speculative_tasks_count_their_metrics() {
    let recorder = CountingRecorder::default();
    metrics::set_global_recorder(recorder.clone()).unwrap();
    let mut config = FastPathConfig::new(vec![ids().0]);
    config.namespace_names = Some(Arc::new(TestNamespace));
    config.sweep_interval = StdDuration::from_millis(50);
    let (fast, _) = FastPath::open(
        dyn_logs(&memory_logs()),
        Arc::new(FaultPlan::none()),
        config,
        HistoryWaitRegistry::default(),
    )
    .await
    .unwrap();
    let mut start = start_request(OffsetDateTime::now_utc());
    start.workflow_task_timeout = Duration::seconds(1);
    fast.start(start).await.unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete_empty(&fast).await;

    // Rejected first: once an accepted update's events follow the last
    // completed task, a rejection-only task can no longer roll back
    // (`skipWorkflowTaskCompletedEvent`, `workflow_task_state_machine.go:676-748`
    // @ v1.31.0).
    let update = send_update(&fast, "u1");
    assert_eq!(deliver(&fast).await, vec!["u1".to_owned()]);
    complete(&fast, vec![reject("u1")]).await;
    update.await.unwrap().unwrap();
    let update = send_update(&fast, "u2");
    assert_eq!(deliver(&fast).await, vec!["u2".to_owned()]);
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    complete(
        &fast,
        vec![accept("u2", state.last_event_id), respond("u2", "done")],
    )
    .await;
    update.await.unwrap().unwrap();
    assert_eq!(recorder.count(SPECULATIVE_WFT_COMMITS_TOTAL), 1);
    assert_eq!(recorder.count(SPECULATIVE_WFT_ROLLBACKS_TOTAL), 1);
    assert_eq!(recorder.count(SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL), 0);

    // The worker holds the third update's task past its timeout; the next
    // attempt's dispatch counts the timeout before the poll can take it.
    let _update = send_update(&fast, "u3");
    assert_eq!(deliver(&fast).await, vec!["u3".to_owned()]);
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    assert_eq!(recorder.count(SPECULATIVE_TIMER_TASK_REQUESTS_TOTAL), 1);
    assert_eq!(recorder.count(SPECULATIVE_START_TO_CLOSE_TIMEOUT_TOTAL), 1);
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
                NewRunRefusals::default(),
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
    let log = memory_logs();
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
    kinds_of(fast, ids().3).await
}

/// [`kinds`] for the run `run_key`.
async fn kinds_of(fast: &Arc<FastPath>, run_key: RunKey) -> Vec<String> {
    fast.history(run_key, 0, usize::MAX)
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

// The fast path does not split its queues by version: a versioned poll and a
// start that names a version are refused, and a refused start commits nothing.
#[tokio::test]
async fn worker_versioning_is_refused_before_anything_commits() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let versioned = QueueKey {
        deployment: Some(DeploymentId("deployment".into())),
        build_id: Some(BuildId("v1".into())),
        ..workflow_queue()
    };
    let error = fast
        .poll_workflow_activation(
            &versioned,
            false,
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        )
        .await
        .unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");
    let error = fast
        .poll_activity_task(
            &QueueKey {
                task_kind: TaskKind::Activity,
                ..versioned
            },
            WorkerIdentity("worker".into()),
            StdDuration::from_secs(2),
        )
        .await
        .unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");

    let now = OffsetDateTime::now_utc();
    let overridden = StartRequest {
        versioning_override: Some(VersioningOverride::AutoUpgrade),
        ..start_request(now)
    };
    let routed = StartRequest {
        deployment: Some(DeploymentId("deployment".into())),
        build_id: Some(BuildId("v1".into())),
        ..start_request(now)
    };
    for start in [overridden.clone(), routed] {
        let error = fast.start(start).await.unwrap_err();
        assert!(is_unimplemented(&error), "{error:?}");
    }
    let error = fast
        .start_and_update(
            overridden,
            "update".into(),
            "update".into(),
            payloads("input"),
            request("update-with-start", now),
            StdDuration::from_secs(2),
            UpdateWaitPolicy::Admitted,
            0,
            NewRunRefusals::default(),
        )
        .await
        .unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");
    assert!(!fast.owns_run(ids().3));

    fast.start(start_request(now)).await.unwrap();
    assert!(fast.owns_run(ids().3));
}

fn is_unimplemented(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<tonic::Status>()
        .is_some_and(|status| status.code() == tonic::Code::Unimplemented)
}

fn retry_policy() -> RetryPolicy {
    RetryPolicy {
        initial_interval: Duration::seconds(1),
        backoff_coefficient: 2.0,
        maximum_interval: None,
        maximum_attempts: 3,
        non_retryable_error_types: Vec::new(),
    }
}

/// Continue the run as a new run with id `run`.
fn continue_as_new(run: u128, retry_policy: Option<RetryPolicy>) -> WorkflowCommand {
    WorkflowCommand::ContinueAsNew {
        new_run_id: RunId(tokeira_types::Uuid::from_u128(run)),
        workflow_type: WorkflowType("one-activity".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("input"),
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy,
        header: None,
        initial_versioning_behavior: Default::default(),
        successor_versioning_info: None,
    }
}

// A continue-as-new may give its successor a retry policy; the successor runs
// under it, as a run started with one does
// (handleCommandContinueAsNewWorkflow @ v1.31.0).
#[tokio::test]
async fn a_continue_as_new_hands_its_successor_a_retry_policy() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete(&fast, vec![continue_as_new(3, Some(retry_policy()))]).await;
    let (namespace_id, workflow_id, ..) = ids();
    let successor = RunKey::derive(
        namespace_id,
        &workflow_id,
        RunId(tokeira_types::Uuid::from_u128(3)),
    );
    assert_eq!(next_task_run(&fast).await, successor);
    assert_eq!(
        fast.load_run(successor)
            .await
            .unwrap()
            .unwrap()
            .retry_policy,
        Some(retry_policy())
    );
}

// The successor starts with the close, as v1.31.0 starts it in the close's own
// transaction: by the time the worker is answered, the workflow's current run
// is the successor, its started event names the run it continues, and its
// first workflow task is out. The closed run answers RunClosed and owes
// nothing more (handleCommandContinueAsNewWorkflow,
// workflow_task_completed_handler.go @ v1.31.0).
#[tokio::test]
async fn a_run_continued_as_new_starts_its_successor() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete(&fast, vec![continue_as_new(30, None)]).await;
    assert_eq!(status(&fast).await, ExecutionStatus::ContinuedAsNew);
    assert_eq!(
        kinds(&fast).await.last().unwrap(),
        "WorkflowExecutionContinuedAsNew"
    );

    let (namespace_id, workflow_id, run_id, _) = ids();
    let successor_id = RunId(tokeira_types::Uuid::from_u128(30));
    let successor = RunKey::derive(namespace_id, &workflow_id, successor_id);
    assert_eq!(
        fast.resolve(namespace_id, &workflow_id, None)
            .await
            .unwrap(),
        Some(successor)
    );
    let history = fast.history(successor, 0, usize::MAX).await.unwrap();
    let continued = match &history[0].0.kind {
        tokeira_kernel::HistoryEventKind::WorkflowExecutionStarted {
            continued_execution_run_id,
            ..
        }
        | tokeira_kernel::HistoryEventKind::WorkflowExecutionStartedV2 {
            continued_execution_run_id,
            ..
        } => *continued_execution_run_id,
        other => panic!("expected a started event, got {other:?}"),
    };
    assert_eq!(continued, Some(run_id));
    assert_eq!(polled_runs(&fast, 1).await, [successor]);
    // The predecessor ran for less than v1.31.0's minimum interval between
    // continue-as-new runs, so the successor's first task waited out a backoff
    // timer, which writes no `TimerFired` (executeWorkflowBackoffTimerTask,
    // timer_queue_active_task_executor.go:462 @ v1.31.0).
    assert_eq!(
        kinds_of(&fast, successor).await[1..],
        ["WorkflowTaskScheduled", "WorkflowTaskStarted"]
    );

    let error = FastPathRuntime::new(fast.clone())
        .terminate_workflow(ids().3, terminate_request("terminate"))
        .await
        .unwrap_err();
    assert!(
        is_run_closed(&error, ExecutionStatus::ContinuedAsNew),
        "{error:?}"
    );
    let root = fast
        .engine()
        .root_node(&tokeira_chasm::ExecutionKey::new(
            namespace_id.0.to_string(),
            workflow_id.0.clone(),
            run_id.0.to_string(),
        ))
        .await
        .unwrap()
        .unwrap();
    assert!(
        root.metadata
            .lifecycle_state
            .is_some_and(tokeira_chasm::LifecycleState::is_closed),
        "the closed run still owes work: {:?}",
        root.metadata.lifecycle_state
    );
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
        let fast = &fast;
        async move { fast.resolve_activity_token(run_key, activity_id).await }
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

// Describe reads a run's history size from the store; a fast-path run's is the
// encoded history it holds, the number its workflow tasks record for
// continue-as-new advice (describeworkflow/api.go:126 @ v1.31.0).
#[tokio::test]
async fn a_fast_path_run_reports_its_history_size() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let repo = RoutedRunRepository::new(Arc::new(InMemoryStore::default()), fast.clone());
    let run_key = ids().3;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    let size = |repo: &RoutedRunRepository| {
        let repo = repo.clone();
        async move {
            let (loaded, stats) = repo.load_run_with_stats(run_key).await.unwrap();
            assert!(matches!(loaded, LoadedRun::Existing(_)));
            stats.history_size_bytes
        }
    };
    let started = size(&repo).await;
    assert!(started > 0);
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete_empty(&fast).await;
    assert!(size(&repo).await > started);
}

// Completed-by-id on an activity no worker started writes a started event with
// the caller's identity and the completion in one commit, while the other by-id
// responses refuse that attempt (respondactivitytaskcompleted/api.go:89-105,
// recordactivitytaskheartbeat/api.go:73-75 @ v1.31.0).
#[tokio::test]
async fn completed_by_id_starts_an_unstarted_activity() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let runtime = FastPathRuntime::new(fast.clone());
    let run_key = ids().3;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![schedule_activity()]).await;
    let now = OffsetDateTime::now_utc();
    let before = kinds(&fast).await;

    let error = runtime
        .record_activity_heartbeat_by_id(run_key, "a1", None, None)
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<ActivityTokenResolutionError>(),
            Some(ActivityTokenResolutionError::ActivityNotStarted { .. })
        ),
        "{error:?}"
    );
    assert_eq!(kinds(&fast).await, before);

    runtime
        .complete_activity_task_by_id(
            run_key,
            "a1",
            payloads("done"),
            Some(WorkerIdentity("by-id".into())),
            request("complete-1", now),
        )
        .await
        .unwrap();
    let after = kinds(&fast).await;
    assert_eq!(
        after[before.len()..],
        [
            "ActivityTaskStarted",
            "ActivityTaskCompleted",
            "WorkflowTaskScheduled"
        ]
    );
    let history = fast.history(run_key, 0, usize::MAX).await.unwrap();
    let identity = history.iter().find_map(|(event, _)| match &event.kind {
        HistoryEventKind::ActivityTaskStarted { identity, .. } => Some(identity.clone()),
        _ => None,
    });
    assert_eq!(identity, Some(WorkerIdentity("by-id".into())));

    let error = runtime
        .complete_activity_task_by_id(
            run_key,
            "a1",
            payloads("again"),
            None,
            request("complete-2", now),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(
            error.downcast_ref::<ActivityTokenResolutionError>(),
            Some(ActivityTokenResolutionError::ActivityNotFound { .. })
        ),
        "{error:?}"
    );
    assert_eq!(kinds(&fast).await, after);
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
            dyn_logs(&memory_logs()),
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

// ResetStickyTaskQueue succeeds on a running run, writing nothing for one that
// is not sticky, and a closed run answers it as completed (resetstickytaskqueue/api.go:35-43 @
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
            dyn_logs(&memory_logs()),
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

// A completion for a closed run's task answers as a stale token does: v1.31.0
// checks the run and the token together (`respondworkflowtaskcompleted/api.go:197-206`
// @ v1.31.0).
#[tokio::test]
async fn completing_a_closed_runs_task_finds_no_task() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let runtime = FastPathRuntime::new(fast.clone());
    let run_key = ids().3;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    let started = fast.load_run(run_key).await.unwrap().unwrap();
    runtime
        .terminate_workflow(run_key, terminate_request("terminate"))
        .await
        .unwrap();
    let error = fast
        .complete_workflow_task(completion(&started, Vec::new()))
        .await
        .unwrap_err();
    let status = tonic::Status::from(EdgeError::from(error));
    assert_eq!(status.code(), tonic::Code::NotFound);
    assert_eq!(status.message(), "Workflow task not found.");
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
/// A second workflow in the same namespace, for commands aimed at another run.
fn target_start(now: OffsetDateTime) -> StartRequest {
    let (namespace_id, ..) = ids();
    let workflow_id = WorkflowId("fastpath-target".into());
    let run_id = RunId(tokeira_types::Uuid::from_u128(3));
    StartRequest {
        run_key: RunKey::derive(namespace_id, &workflow_id, run_id),
        workflow_id,
        run_id,
        request: request("start-target", now),
        ..start_request(now)
    }
}

/// The runs whose workflow tasks the next `count` polls start, sorted.
async fn polled_runs(fast: &Arc<FastPath>, count: usize) -> Vec<RunKey> {
    let mut runs = Vec::new();
    for _ in 0..count {
        match poll(fast).await {
            Some(WorkflowActivation::WorkflowTask(task)) => runs.push(task.run_key),
            other => panic!("expected a workflow task, got {other:?}"),
        }
    }
    runs.sort();
    runs
}

/// A waiting target run, and the source run (`ids()`) with its first workflow
/// task started, ready to complete with a command aimed at the target.
async fn source_and_target() -> (Arc<FastPath>, RunKey) {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let now = OffsetDateTime::now_utc();
    let target = target_start(now);
    let target_run = target.run_key;
    fast.start(target).await.unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [target_run]);
    try_complete_run(&fast, target_run, Vec::new())
        .await
        .unwrap();
    fast.start(start_request(now)).await.unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    (fast, target_run)
}

fn signal_target(workflow_id: &str) -> WorkflowCommand {
    WorkflowCommand::SignalExternalWorkflowExecution {
        target_namespace_id: ids().0,
        target_namespace: Some("fastpath".into()),
        target_workflow_id: WorkflowId(workflow_id.into()),
        target_run_id: None,
        signal_name: "nudge".into(),
        input: payloads("across"),
        header: None,
        control: String::new(),
    }
}

fn cancel_target(workflow_id: &str) -> WorkflowCommand {
    WorkflowCommand::RequestCancelExternalWorkflowExecution {
        target_namespace_id: ids().0,
        target_namespace: Some("fastpath".into()),
        target_workflow_id: WorkflowId(workflow_id.into()),
        target_run_id: None,
        control: String::new(),
    }
}

/// Both runs, sorted, as [`polled_runs`] reports them.
fn both(target: RunKey) -> Vec<RunKey> {
    let mut both = vec![ids().3, target];
    both.sort();
    both
}

// The signal reaches the target as an ordinary signal and the sender records
// that it was delivered; each gets a workflow task for it
// (transfer_queue_active_task_executor.go:610-766 @ v1.31.0).
#[tokio::test]
async fn a_signal_to_another_workflow_reaches_it_and_is_recorded() {
    let (fast, target) = source_and_target().await;
    complete(&fast, vec![signal_target("fastpath-target")]).await;
    assert_eq!(polled_runs(&fast, 2).await, both(target));
    let target_kinds = kinds_of(&fast, target).await;
    assert_eq!(
        target_kinds[target_kinds.len() - 3..],
        [
            "WorkflowExecutionSignaled",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );
    let source_kinds = kinds(&fast).await;
    assert_eq!(
        source_kinds[source_kinds.len() - 4..],
        [
            "SignalExternalWorkflowExecutionInitiated",
            "ExternalWorkflowExecutionSignaledV2",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );
}

// The cancel request reaches the target as a cancel request naming the sender,
// and the sender records it (transfer_queue_active_task_executor.go:484-609 @
// v1.31.0).
#[tokio::test]
async fn a_cancel_request_to_another_workflow_reaches_it_and_is_recorded() {
    let (fast, target) = source_and_target().await;
    complete(&fast, vec![cancel_target("fastpath-target")]).await;
    assert_eq!(polled_runs(&fast, 2).await, both(target));
    let target_state = fast.load_run(target).await.unwrap().unwrap();
    assert!(target_state.cancel_requested);
    let target_kinds = kinds_of(&fast, target).await;
    assert_eq!(
        target_kinds[target_kinds.len() - 3..],
        [
            "WorkflowExecutionCancelRequested",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );
    let source_kinds = kinds(&fast).await;
    assert_eq!(
        source_kinds[source_kinds.len() - 4..],
        [
            "RequestCancelExternalWorkflowExecutionInitiated",
            "ExternalWorkflowExecutionCancelRequested",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );
}

// A missing target, and the sender's own workflow id, fail the request on the
// sender without reaching a target
// (transfer_queue_active_task_executor.go:682-696, 706-730 @ v1.31.0).
#[tokio::test]
async fn a_signal_or_cancel_with_no_target_fails_on_the_sender() {
    let (fast, target) = source_and_target().await;
    let before = kinds_of(&fast, target).await;
    complete(
        &fast,
        vec![signal_target("nobody"), cancel_target("fastpath-workflow")],
    )
    .await;
    // Each failure schedules a workflow task unless one is pending; the second
    // can land while the first's task is started, and then waits for the next.
    let failures = [
        "SignalExternalWorkflowExecutionFailedV2",
        "RequestCancelExternalWorkflowExecutionFailedV2",
    ];
    let mut recorded = false;
    for _ in 0..3 {
        assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
        let source_kinds = kinds(&fast).await;
        recorded = failures
            .iter()
            .all(|failure| source_kinds.iter().any(|kind| kind == failure));
        if recorded {
            break;
        }
        complete_empty(&fast).await;
    }
    assert!(recorded, "{:?}", kinds(&fast).await);
    assert_eq!(kinds_of(&fast, target).await, before);
}
/// A command starting the child `workflow_id` on the parent's queue, with the
/// close policy `policy`.
fn start_child(workflow_id: &str, policy: ParentClosePolicy) -> WorkflowCommand {
    WorkflowCommand::StartChildWorkflow {
        child_workflow_id: WorkflowId(workflow_id.into()),
        namespace_id: ids().0,
        namespace: Some("fastpath".into()),
        workflow_type: WorkflowType("child".into()),
        task_queue: TaskQueueName(QUEUE.into()),
        input: payloads("child-input"),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: Duration::seconds(10),
        retry_policy: None,
        cron_schedule: None,
        parent_close_policy: policy,
        reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
        priority: None,
    }
}

/// The fast path, and the history wait registry it wakes.
async fn open_watched() -> (Arc<FastPath>, HistoryWaitRegistry) {
    let waits = HistoryWaitRegistry::default();
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            dyn_logs(&memory_logs()),
            Arc::new(FaultPlan::none()),
            FastPathConfig::new(vec![ids().0]),
            waits.clone(),
        ),
    )
    .await
    .expect("open timed out")
    .unwrap();
    (fast, waits)
}

/// The parent (`ids()`) started and polled, then completed with a command
/// starting the child "fastpath-child" under `policy`; once both have a
/// workflow task started, the child's run.
async fn parent_and_child(fast: &Arc<FastPath>, policy: ParentClosePolicy) -> RunKey {
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(fast, 1).await, [ids().3]);
    complete(fast, vec![start_child("fastpath-child", policy)]).await;
    let runs = polled_runs(fast, 2).await;
    let child = *runs.iter().find(|run| **run != ids().3).unwrap();
    assert!(runs.contains(&ids().3), "{runs:?}");
    child
}

// The parent's command starts the child; the parent records the start, and
// only then does the child get its first workflow task, as v1.31.0 creates it
// after `recordChildExecutionStarted`. The child's started event names its
// parent and carries no identity, as v1.31.0's start sends none. The child's
// close reaches the parent as `ChildWorkflowExecutionCompleted`
// (transfer_queue_active_task_executor.go:347-483, 767-1100, 1606-1685 @
// v1.31.0).
#[tokio::test]
async fn a_child_starts_runs_and_reports_its_result_to_the_parent() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let child = parent_and_child(&fast, ParentClosePolicy::Terminate).await;
    let parent_kinds = kinds(&fast).await;
    assert_eq!(
        parent_kinds[parent_kinds.len() - 4..],
        [
            "StartChildWorkflowExecutionInitiatedV2",
            "ChildWorkflowExecutionStarted",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );
    let history = fast.history(child, 0, usize::MAX).await.unwrap();
    match &history[0].0.kind {
        tokeira_kernel::HistoryEventKind::WorkflowExecutionStartedV2 {
            identity,
            parent_workflow_id,
            parent_initiated_event_id,
            ..
        } => {
            assert_eq!(identity, "");
            assert_eq!(parent_workflow_id.as_ref(), Some(&ids().1));
            assert_eq!(
                *parent_initiated_event_id,
                i64::try_from(parent_kinds.len() - 3).unwrap()
            );
        }
        other => panic!("expected a started event, got {other:?}"),
    }
    assert_eq!(
        kinds_of(&fast, child).await,
        [
            "WorkflowExecutionStartedV2",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );

    complete_empty(&fast).await;
    try_complete_run(&fast, child, vec![complete_workflow()])
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    let parent_kinds = kinds(&fast).await;
    assert_eq!(
        parent_kinds[parent_kinds.len() - 3..],
        [
            "ChildWorkflowExecutionCompleted",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );
}

// A child whose workflow id is running fails to start, and the parent records
// why (transfer_queue_active_task_executor.go:1050-1075 @ v1.31.0).
#[tokio::test]
async fn a_child_whose_workflow_id_is_running_fails_to_start() {
    let (fast, target) = source_and_target().await;
    let before = kinds_of(&fast, target).await;
    complete(
        &fast,
        vec![start_child("fastpath-target", ParentClosePolicy::Terminate)],
    )
    .await;
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    let history = fast.history(ids().3, 0, usize::MAX).await.unwrap();
    let failed = history
        .iter()
        .find_map(|(event, _)| match &event.kind {
            tokeira_kernel::HistoryEventKind::StartChildWorkflowExecutionFailed {
                cause, ..
            } => Some(cause.clone()),
            _ => None,
        })
        .expect("no start failure recorded");
    assert!(failed.contains("WORKFLOW_ALREADY_EXISTS"), "{failed}");
    assert_eq!(kinds_of(&fast, target).await, before);
}

// A parent's close applies each started child's close policy: TERMINATE
// terminates the child as "by parent close policy", from the history service
// (transfer_queue_active_task_executor.go:1779-1920 @ v1.31.0).
#[tokio::test]
async fn a_closing_parent_terminates_its_child() {
    let (fast, waits) = open_watched().await;
    let child = parent_and_child(&fast, ParentClosePolicy::Terminate).await;
    let seen = fast.load_run(child).await.unwrap().unwrap().last_event_id;
    let mut history = waits.receiver(child, seen).await;
    complete(&fast, vec![complete_workflow()]).await;
    tokio::time::timeout(StdDuration::from_secs(10), history.changed())
        .await
        .expect("the parent's close did not reach its child")
        .unwrap();
    let state = fast.load_run(child).await.unwrap().unwrap();
    assert_eq!(state.status, ExecutionStatus::Terminated);
    let events = fast.history(child, 0, usize::MAX).await.unwrap();
    match &events.last().unwrap().0.kind {
        tokeira_kernel::HistoryEventKind::WorkflowExecutionTerminated {
            reason, identity, ..
        } => {
            assert_eq!(reason, "by parent close policy");
            assert_eq!(identity, "history-service");
        }
        other => panic!("expected a terminated event, got {other:?}"),
    }
}

// An ABANDON child outlives its parent: the parent's close leaves it running,
// and it closes on its own (transfer_queue_active_task_executor.go:1846-1860 @
// v1.31.0).
#[tokio::test]
async fn an_abandoned_child_outlives_its_parent() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let child = parent_and_child(&fast, ParentClosePolicy::Abandon).await;
    complete(&fast, vec![complete_workflow()]).await;
    assert_eq!(status(&fast).await, ExecutionStatus::Completed);
    try_complete_run(&fast, child, vec![complete_workflow()])
        .await
        .unwrap();
    let state = fast.load_run(child).await.unwrap().unwrap();
    assert_eq!(state.status, ExecutionStatus::Completed);
}

// A child command that would terminate a running workflow to take its id
// (`TerminateIfRunning`) is refused as Unimplemented, as a start that would is,
// and nothing commits.
#[tokio::test]
async fn a_child_that_would_terminate_a_running_workflow_is_refused() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    let before = kinds(&fast).await;
    let mut command = start_child("fastpath-child", ParentClosePolicy::Terminate);
    if let WorkflowCommand::StartChildWorkflow { reuse_policy, .. } = &mut command {
        *reuse_policy = WorkflowIdReusePolicy::TerminateIfRunning;
    }
    let error = try_complete(&fast, vec![command]).await.unwrap_err();
    assert!(is_unimplemented(&error), "{error:?}");
    assert_eq!(kinds(&fast).await, before);
}

// A restart finishes what a close left owed, reading each closed run's list,
// and redoes nothing that was done: the child the parent's close terminated
// stays terminated, its result to the closed parent stays unsent, and neither
// history grows.
#[tokio::test]
async fn a_restart_redoes_no_post_close_work_that_was_done() {
    let log = memory_logs();
    let fast = open_on(log.clone(), BufferedQueryRegistry::default()).await;
    let child = parent_and_child(&fast, ParentClosePolicy::Terminate).await;
    complete(&fast, vec![complete_workflow()]).await;
    while fast.load_run(child).await.unwrap().unwrap().status != ExecutionStatus::Terminated {
        tokio::task::yield_now().await;
    }
    let parent_before = kinds(&fast).await;
    let child_before = kinds_of(&fast, child).await;
    drop(fast);

    let fast = open_on(log, BufferedQueryRegistry::default()).await;
    assert_eq!(kinds(&fast).await, parent_before);
    assert_eq!(kinds_of(&fast, child).await, child_before);
    assert_eq!(
        fast.load_run(child).await.unwrap().unwrap().status,
        ExecutionStatus::Terminated
    );
}
const NEXUS_QUEUE: &str = "fastpath-nexus-queue";

/// Completion callback deliveries, answered from a script (delivered once it
/// runs out) or never, each one recorded.
#[derive(Default)]
struct Completions {
    answers: Mutex<VecDeque<CompletionDeliveryOutcome>>,
    hang: bool,
    delivered: Mutex<Vec<(String, NexusCompletion)>>,
    called: tokio::sync::Notify,
}

impl Completions {
    fn answering(answers: Vec<CompletionDeliveryOutcome>) -> Arc<Self> {
        Arc::new(Self {
            answers: Mutex::new(answers.into()),
            ..Self::default()
        })
    }

    fn delivered(&self) -> Vec<(String, NexusCompletion)> {
        self.delivered.lock().unwrap().clone()
    }
}

#[async_trait]
impl NexusCompletionClient for Completions {
    async fn complete_operation(
        &self,
        url: &str,
        _token: &str,
        _operation_token: &str,
        completion: NexusCompletion,
        _links: &[Link],
    ) -> anyhow::Result<CompletionDeliveryOutcome> {
        self.delivered
            .lock()
            .unwrap()
            .push((url.to_owned(), completion));
        self.called.notify_one();
        if self.hang {
            std::future::pending::<()>().await;
        }
        Ok(self
            .answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or(CompletionDeliveryOutcome::Delivered))
    }
}

/// Nexus dependencies with one worker endpoint, `worker-endpoint`, on
/// [`NEXUS_QUEUE`] in the test namespace.
fn worker_endpoint_deps() -> NexusDeps {
    let store = InMemoryNexusEndpointStore::new();
    store
        .create(
            NexusEndpointSpec {
                name: "worker-endpoint".into(),
                description: Vec::new(),
                target: NexusEndpointSpecTarget::Worker {
                    namespace_name: "fastpath".into(),
                    namespace_id: ids().0.0.to_string(),
                    task_queue: NEXUS_QUEUE.into(),
                },
            },
            0,
        )
        .unwrap();
    NexusDeps {
        endpoints: NexusEndpointRegistry::new(Arc::new(store)),
        ..NexusDeps::default()
    }
}

async fn open_nexus(log: Vec<Arc<MemoryLog>>, nexus: NexusDeps) -> Arc<FastPath> {
    let (namespace_id, ..) = ids();
    let mut config = FastPathConfig::new(vec![namespace_id]);
    config.nexus = nexus;
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            dyn_logs(&log),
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

/// Wait, by yielding, until `$done` (an expression that may await) holds.
macro_rules! eventually {
    ($what:expr, $done:expr) => {
        tokio::time::timeout(StdDuration::from_secs(10), async {
            while !$done {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("timed out waiting for {}", $what))
    };
}

fn schedule_nexus(endpoint: &str, schedule_to_close: Option<Duration>) -> WorkflowCommand {
    WorkflowCommand::ScheduleNexusOperation {
        operation_id: "op-1".into(),
        endpoint: endpoint.into(),
        service: "greeter".into(),
        operation: "greet".into(),
        input: payloads("hello"),
        schedule_to_close_timeout: schedule_to_close,
        schedule_to_start_timeout: None,
        start_to_close_timeout: None,
    }
}

/// The run's history kinds that are a Nexus operation's.
async fn nexus_kinds(fast: &Arc<FastPath>) -> Vec<String> {
    kinds(fast)
        .await
        .into_iter()
        .filter(|kind| kind.starts_with("NexusOperation"))
        .collect()
}

async fn pending_op(fast: &Arc<FastPath>) -> PendingNexusOperation {
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    state
        .pending_nexus_operations
        .values()
        .next()
        .cloned()
        .expect("a pending Nexus operation")
}

async fn nexus_task(tasks: &NexusTaskBroker) -> NexusTaskRequest {
    tokio::time::timeout(
        StdDuration::from_secs(5),
        tasks.poll(
            ids().0,
            TaskQueueName(NEXUS_QUEUE.into()),
            StdDuration::from_secs(4),
        ),
    )
    .await
    .expect("Nexus poll timed out")
    .expect("no Nexus task was queued")
    .request
}

/// A run that scheduled an operation on the worker endpoint, whose start
/// task a worker has taken and answered as started, async.
async fn started_worker_operation() -> (Arc<FastPath>, NexusTaskBroker, PendingNexusOperation) {
    let deps = worker_endpoint_deps();
    let tasks = deps.tasks.clone();
    let fast = open_nexus(memory_logs(), deps).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete(&fast, vec![schedule_nexus("worker-endpoint", None)]).await;
    let NexusTaskRequest::StartOperation {
        request_id,
        callback_url,
        callback_token,
        ..
    } = nexus_task(&tasks).await
    else {
        panic!("expected a start task");
    };
    assert_eq!(request_id, "op-1");
    assert!(callback_url.is_some() && callback_token.is_some());
    let op = pending_op(&fast).await;
    assert!(
        fast.resolve_nexus_operation(
            ids().3,
            op.operation_id.clone(),
            op.scheduled_event_id,
            Some(op.attempt),
            NexusResolution::Started {
                operation_token: "token-1".into(),
                links: Vec::new(),
            },
        )
        .await
        .unwrap()
    );
    let op = pending_op(&fast).await;
    (fast, tasks, op)
}

// An operation on an endpoint that does not exist fails at once, unwrapped,
// as the existing runtime records it.
#[tokio::test]
async fn an_operation_on_an_unknown_endpoint_fails() {
    let fast = open_nexus(memory_logs(), NexusDeps::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete(&fast, vec![schedule_nexus("no-such-endpoint", None)]).await;
    eventually!("the operation to fail", nexus_kinds(&fast).await.len() == 2);
    assert_eq!(
        nexus_kinds(&fast).await,
        ["NexusOperationScheduled", "NexusOperationFailed"]
    );
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
}

// A worker endpoint's start goes to the worker with a callback to the
// engine; the async completion that comes back through it closes the
// operation once, and a repeat is refused as stale.
#[tokio::test]
async fn a_worker_operation_starts_and_completes_once() {
    let (fast, _tasks, op) = started_worker_operation().await;
    assert!(op.started);
    let completed = NexusResolution::CompletionReceived {
        operation_token: "token-1".into(),
        outcome: NexusCompletionOutcome::Succeeded {
            result: payloads("done"),
            links: Vec::new(),
        },
    };
    assert!(
        fast.resolve_nexus_operation(
            ids().3,
            op.operation_id.clone(),
            op.scheduled_event_id,
            None,
            completed.clone(),
        )
        .await
        .unwrap()
    );
    assert!(
        !fast
            .resolve_nexus_operation(
                ids().3,
                op.operation_id,
                op.scheduled_event_id,
                None,
                completed,
            )
            .await
            .unwrap()
    );
    assert_eq!(
        nexus_kinds(&fast).await,
        [
            "NexusOperationScheduled",
            "NexusOperationStarted",
            "NexusOperationCompleted"
        ]
    );
}

// A cancel of a started operation goes to the worker, and the worker's
// acknowledgement is recorded on the run (executeCancelationTask,
// components/nexusoperations/executors.go @ v1.31.0).
#[tokio::test]
async fn a_cancel_reaches_the_worker_and_its_answer_is_recorded() {
    let (fast, tasks, op) = started_worker_operation().await;
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete(
        &fast,
        vec![WorkflowCommand::CancelNexusOperation {
            scheduled_event_id: op.scheduled_event_id,
        }],
    )
    .await;
    let NexusTaskRequest::CancelOperation {
        operation_token, ..
    } = nexus_task(&tasks).await
    else {
        panic!("expected a cancel task");
    };
    assert_eq!(operation_token, "token-1");
    let cancellation = pending_op(&fast).await.cancellation.unwrap();
    assert!(
        fast.record_nexus_cancellation_attempt(
            ids().3,
            op.operation_id,
            op.scheduled_event_id,
            cancellation.requested_event_id,
            cancellation.attempt,
            NexusCancellationAttemptOutcome::Succeeded,
        )
        .await
        .unwrap()
    );
    assert_eq!(
        nexus_kinds(&fast).await,
        [
            "NexusOperationScheduled",
            "NexusOperationStarted",
            "NexusOperationCancelRequested",
            "NexusOperationCancelRequestCompleted"
        ]
    );
}

// An operation no worker answers times out at its schedule-to-close
// deadline.
#[tokio::test]
async fn an_unanswered_operation_times_out() {
    let deps = worker_endpoint_deps();
    let tasks = deps.tasks.clone();
    let fast = open_nexus(memory_logs(), deps).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete(
        &fast,
        vec![schedule_nexus(
            "worker-endpoint",
            Some(Duration::seconds(1)),
        )],
    )
    .await;
    assert!(matches!(
        nexus_task(&tasks).await,
        NexusTaskRequest::StartOperation { .. }
    ));
    eventually!(
        "the operation to time out",
        nexus_kinds(&fast).await.len() == 2
    );
    assert_eq!(
        nexus_kinds(&fast).await,
        ["NexusOperationScheduled", "NexusOperationTimedOut"]
    );
}

fn callback(url: &str) -> CompletionCallback {
    CompletionCallback {
        spec: CallbackSpec::Nexus {
            url: url.into(),
            header: BTreeMap::new(),
        },
        links: Vec::new(),
        trigger: Default::default(),
        registration_time: Some(OffsetDateTime::now_utc()),
        state: CallbackState::Standby,
        attempt: 0,
        last_attempt_failure: None,
        next_attempt_at: None,
        last_attempt_complete_time: None,
    }
}

/// Start the run with one completion callback and close it.
async fn close_with_callback(fast: &Arc<FastPath>) {
    let mut start = start_request(OffsetDateTime::now_utc());
    start.completion_callbacks = vec![callback("http://caller.test/callback")];
    fast.start(start).await.unwrap();
    assert_eq!(polled_runs(fast, 1).await, [ids().3]);
    complete(fast, vec![complete_workflow()]).await;
}

async fn callbacks(fast: &Arc<FastPath>) -> Vec<CompletionCallback> {
    fast.load_run(ids().3)
        .await
        .unwrap()
        .unwrap()
        .completion_callbacks
}

// The close delivers the run's completion callback with its result, and
// the run shows it delivered on the first attempt.
#[tokio::test]
async fn a_closed_runs_callback_is_delivered() {
    let completions = Completions::answering(Vec::new());
    let fast = open_nexus(
        memory_logs(),
        NexusDeps {
            completions: completions.clone(),
            ..NexusDeps::default()
        },
    )
    .await;
    close_with_callback(&fast).await;
    eventually!(
        "the callback to be delivered",
        callbacks(&fast).await[0].state == CallbackState::Succeeded
    );
    assert_eq!(callbacks(&fast).await[0].attempt, 1);
    assert_eq!(
        completions.delivered(),
        [(
            "http://caller.test/callback".to_owned(),
            NexusCompletion::Succeeded(payloads("result"))
        )]
    );
}

// A delivery that fails retryably backs off and is tried again.
#[tokio::test]
async fn a_callback_that_fails_retryably_is_tried_again() {
    let completions = Completions::answering(vec![CompletionDeliveryOutcome::RetryableError {
        detail: "busy".into(),
    }]);
    let fast = open_nexus(
        memory_logs(),
        NexusDeps {
            completions: completions.clone(),
            completion_config: NexusCompletionRuntimeConfig {
                retry_initial_interval: Duration::milliseconds(10),
                ..NexusCompletionRuntimeConfig::default()
            },
            ..NexusDeps::default()
        },
    )
    .await;
    close_with_callback(&fast).await;
    eventually!(
        "the retried callback to be delivered",
        callbacks(&fast).await[0].state == CallbackState::Succeeded
    );
    assert_eq!(callbacks(&fast).await[0].attempt, 2);
    assert_eq!(completions.delivered().len(), 2);
}

// A delivery the process stopped in the middle of is made again by the next
// open, from the log alone.
#[tokio::test]
async fn a_restart_delivers_a_callback_left_owed() {
    let log = memory_logs();
    let hung = Arc::new(Completions {
        hang: true,
        ..Completions::default()
    });
    let fast = open_nexus(
        log.clone(),
        NexusDeps {
            completions: hung.clone(),
            ..NexusDeps::default()
        },
    )
    .await;
    close_with_callback(&fast).await;
    tokio::time::timeout(StdDuration::from_secs(5), hung.called.notified())
        .await
        .expect("no delivery was attempted");
    drop(fast);

    let completions = Completions::answering(Vec::new());
    let fast = open_nexus(
        log,
        NexusDeps {
            completions: completions.clone(),
            ..NexusDeps::default()
        },
    )
    .await;
    eventually!(
        "the callback to be delivered after the restart",
        callbacks(&fast).await[0].state == CallbackState::Succeeded
    );
    assert_eq!(completions.delivered().len(), 1);
}

// A USE_EXISTING start attaches its request id and callbacks to the running
// run and records the options update (startworkflow/api.go,
// handleUseExistingWorkflowOnConflictOptions @ v1.31.0).
#[tokio::test]
async fn a_use_existing_start_attaches_to_the_running_run() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let now = OffsetDateTime::now_utc();
    fast.start(start_request(now)).await.unwrap();
    let (namespace_id, workflow_id, ..) = ids();
    let run_id = RunId(tokeira_types::Uuid::from_u128(9));
    let again = StartRequest {
        run_key: RunKey::derive(namespace_id, &workflow_id, run_id),
        run_id,
        request: request("start-again", now),
        conflict_policy: WorkflowIdConflictPolicy::UseExisting,
        on_conflict_options: Some(OnConflictOptions {
            attach_request_id: true,
            attach_completion_callbacks: true,
            attach_links: false,
        }),
        completion_callbacks: vec![callback("http://caller.test/attached")],
        ..start_request(now)
    };
    let used = fast.start(again.clone()).await.unwrap();
    assert!(
        matches!(used, StartWorkflowResult::UsedExisting { .. }),
        "{used:?}"
    );
    assert_eq!(
        kinds(&fast).await.last().unwrap(),
        "WorkflowExecutionOptionsUpdated"
    );
    assert_eq!(callbacks(&fast).await.len(), 1);

    // A repeat of the attaching start is answered the same and writes nothing.
    let before = kinds(&fast).await;
    let repeated = fast.start(again).await.unwrap();
    assert!(
        matches!(repeated, StartWorkflowResult::UsedExisting { .. }),
        "{repeated:?}"
    );
    assert_eq!(kinds(&fast).await, before);
    assert_eq!(callbacks(&fast).await.len(), 1);
}

/// The run whose workflow task the next poll to find one starts, polling on
/// past long polls that end empty while a run's first task waits out its
/// delay.
async fn next_task_run(fast: &Arc<FastPath>) -> RunKey {
    for _ in 0..5 {
        match poll(fast).await {
            Some(WorkflowActivation::WorkflowTask(task)) => return task.run_key,
            None => {}
            other => panic!("expected a workflow task, got {other:?}"),
        }
    }
    panic!("no workflow task arrived");
}

async fn first_event(fast: &Arc<FastPath>, run_key: RunKey) -> HistoryEventKind {
    fast.history(run_key, 0, usize::MAX).await.unwrap()[0]
        .0
        .kind
        .clone()
}

async fn last_event(fast: &Arc<FastPath>, run_key: RunKey) -> HistoryEventKind {
    fast.history(run_key, 0, usize::MAX)
        .await
        .unwrap()
        .last()
        .unwrap()
        .0
        .kind
        .clone()
}

/// A failure that does not decode as a `Failure`, which a retry policy
/// retries as v1.31.0 retries a failure of no known kind.
fn boom() -> Payload {
    Payload::new(b"boom".to_vec())
}

fn fail_workflow() -> WorkflowCommand {
    WorkflowCommand::FailWorkflow { failure: boom() }
}

/// A retry policy allowing two attempts, one second apart.
fn two_attempts() -> RetryPolicy {
    RetryPolicy {
        maximum_attempts: 2,
        ..retry_policy()
    }
}

async fn open_delivering(completions: Arc<Completions>) -> Arc<FastPath> {
    open_nexus(
        memory_logs(),
        NexusDeps {
            completions,
            ..NexusDeps::default()
        },
    )
    .await
}

// A failure the run's retry policy retries closes the run as failed with
// IN_PROGRESS and names the next attempt. That attempt starts after the retry
// delay as attempt n + 1, with the failure and the completion callbacks the
// close left unfired; the close that ends the chain fires them
// (workflow_task_completed_handler.go:782-817; SetupNewWorkflowForRetryOrCron,
// retry.go:155-345 @ v1.31.0).
#[tokio::test]
async fn a_failed_run_retries_until_its_policy_ends_the_chain() {
    let completions = Completions::answering(Vec::new());
    let fast = open_delivering(completions.clone()).await;
    let mut start = start_request(OffsetDateTime::now_utc());
    start.retry_policy = Some(two_attempts());
    start.completion_callbacks = vec![callback("http://caller.test/callback")];
    fast.start(start).await.unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete(&fast, vec![fail_workflow()]).await;

    assert_eq!(status(&fast).await, ExecutionStatus::Failed);
    let next = match last_event(&fast, ids().3).await {
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state,
            attempt,
            new_execution_run_id: Some(next),
            ..
        } => {
            assert_eq!((retry_state, attempt), (RetryState::InProgress, 1));
            next
        }
        other => panic!("expected a retrying failure, got {other:?}"),
    };
    let (namespace_id, workflow_id, run_id, _) = ids();
    let successor = RunKey::derive(namespace_id, &workflow_id, next);
    assert_eq!(
        fast.resolve(namespace_id, &workflow_id, None)
            .await
            .unwrap(),
        Some(successor)
    );
    assert_eq!(next_task_run(&fast).await, successor);
    match first_event(&fast, successor).await {
        HistoryEventKind::WorkflowExecutionStartedV2 {
            initiator,
            attempt,
            continued_execution_run_id,
            continued_failure,
            last_completion_result,
            workflow_start_delay,
            completion_callbacks,
            original_execution_run_id,
            ..
        } => {
            assert_eq!(initiator, Some(ContinueAsNewInitiator::Retry));
            assert_eq!(attempt, 2);
            assert_eq!(continued_execution_run_id, Some(run_id));
            // Its own run, not the first: only a reset run names another.
            assert_eq!(original_execution_run_id, Some(next));
            assert_eq!(continued_failure, Some(boom()));
            assert_eq!(last_completion_result, None);
            assert_eq!(workflow_start_delay, Some(Duration::seconds(1)));
            assert_eq!(completion_callbacks.len(), 1);
        }
        other => panic!("expected a started event, got {other:?}"),
    }
    // Dated after the close, so the edge's time-derived task ids keep rising
    // along the chain.
    let closed_at = fast
        .history(ids().3, 0, usize::MAX)
        .await
        .unwrap()
        .last()
        .unwrap()
        .0
        .happened_at;
    assert!(
        fast.history(successor, 0, 1).await.unwrap()[0]
            .0
            .happened_at
            > closed_at
    );
    // The retrying close fired nothing; had it owed a delivery, the delivery
    // would have run during the retry delay.
    assert!(completions.delivered().is_empty());

    try_complete_run(&fast, successor, vec![fail_workflow()])
        .await
        .unwrap();
    match last_event(&fast, successor).await {
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state,
            attempt,
            new_execution_run_id,
            ..
        } => assert_eq!(
            (retry_state, attempt, new_execution_run_id),
            (RetryState::MaximumAttemptsReached, 2, None)
        ),
        other => panic!("expected a failure, got {other:?}"),
    }
    eventually!(
        "the chain's callback to be delivered",
        completions.delivered().len() == 1
    );
}

// A client cron start waits for the schedule's first time. Each run's close
// names the next, which starts at the schedule's next time as attempt 1 with
// the closed run's result and no completion callbacks, since the close fired
// them (common/util.go:530-574; workflow_task_completed_handler.go:723-738;
// retry.go:233-239 @ v1.31.0).
#[tokio::test]
async fn a_cron_run_continues_on_its_schedule() {
    let completions = Completions::answering(Vec::new());
    let fast = open_delivering(completions.clone()).await;
    let mut start = start_request(OffsetDateTime::now_utc());
    // The edge sets both, as `translate/to_internal.rs` does for a client
    // cron start.
    start.client_cron_schedule = Some("@every 1s".into());
    start.cron_schedule = Some("@every 1s".into());
    start.completion_callbacks = vec![callback("http://caller.test/callback")];

    let mut delayed = start.clone();
    delayed.workflow_start_delay = Some(Duration::seconds(5));
    fast.start(delayed).await.unwrap_err();
    assert!(fast.load_run(ids().3).await.unwrap().is_none());

    fast.start(start).await.unwrap();
    match first_event(&fast, ids().3).await {
        HistoryEventKind::WorkflowExecutionStartedV2 {
            workflow_start_delay: Some(delay),
            cron_schedule,
            ..
        } => {
            assert!(
                delay > Duration::ZERO && delay <= Duration::seconds(1),
                "{delay}"
            );
            assert_eq!(cron_schedule.as_deref(), Some("@every 1s"));
        }
        other => panic!("expected a delayed started event, got {other:?}"),
    }
    assert_eq!(next_task_run(&fast).await, ids().3);
    complete(&fast, vec![complete_workflow()]).await;

    assert_eq!(status(&fast).await, ExecutionStatus::Completed);
    let next = match last_event(&fast, ids().3).await {
        HistoryEventKind::WorkflowExecutionCompleted {
            new_execution_run_id: Some(next),
            ..
        } => next,
        other => panic!("expected a completion naming the next run, got {other:?}"),
    };
    eventually!(
        "the first run's callback to be delivered",
        completions.delivered().len() == 1
    );
    let (namespace_id, workflow_id, run_id, _) = ids();
    let successor = RunKey::derive(namespace_id, &workflow_id, next);
    assert_eq!(next_task_run(&fast).await, successor);
    match first_event(&fast, successor).await {
        HistoryEventKind::WorkflowExecutionStartedV2 {
            initiator,
            attempt,
            continued_execution_run_id,
            last_completion_result,
            cron_schedule,
            completion_callbacks,
            ..
        } => {
            assert_eq!(initiator, Some(ContinueAsNewInitiator::CronSchedule));
            assert_eq!(attempt, 1);
            assert_eq!(continued_execution_run_id, Some(run_id));
            assert_eq!(last_completion_result, Some(payloads("result")));
            assert_eq!(cron_schedule.as_deref(), Some("@every 1s"));
            assert!(completion_callbacks.is_empty());
        }
        other => panic!("expected a started event, got {other:?}"),
    }
}

// A run timeout the run's retry policy retries names the next attempt, which
// starts with a StartToClose timeout as its continued failure, and aborts an
// update no worker took as continuing, so it is resent to the next attempt
// (timer_queue_active_task_executor.go:660-797 @ v1.31.0).
#[tokio::test]
async fn a_run_timeout_retries_the_run() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let mut start = start_request(OffsetDateTime::now_utc());
    start.retry_policy = Some(two_attempts());
    start.workflow_run_timeout = Some(Duration::seconds(1));
    fast.start(start).await.unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete_empty(&fast).await;

    let error = send_update(&fast, "u1").await.unwrap().unwrap_err();
    assert!(error.is::<WorkflowClosing>(), "{error:?}");
    let successor = next_task_run(&fast).await;
    assert_ne!(successor, ids().3);
    assert_eq!(status(&fast).await, ExecutionStatus::TimedOut);
    let (namespace_id, workflow_id, ..) = ids();
    match last_event(&fast, ids().3).await {
        HistoryEventKind::WorkflowExecutionTimedOut {
            timeout_type,
            retry_state,
            new_execution_run_id: Some(next),
        } => {
            assert_eq!(timeout_type, WorkflowTimeoutType::RunTimeout);
            assert_eq!(retry_state, RetryState::InProgress);
            assert_eq!(RunKey::derive(namespace_id, &workflow_id, next), successor);
        }
        other => panic!("expected a retrying timeout, got {other:?}"),
    }
    match first_event(&fast, successor).await {
        HistoryEventKind::WorkflowExecutionStartedV2 {
            initiator,
            attempt,
            continued_failure: Some(failure),
            ..
        } => {
            assert_eq!(initiator, Some(ContinueAsNewInitiator::Retry));
            assert_eq!(attempt, 2);
            assert_eq!(
                failure.metadata.get("encoding").map(String::as_str),
                Some("temporal/failure+proto")
            );
        }
        other => panic!("expected a started event with a failure, got {other:?}"),
    }
}

// An execution timeout ends the whole chain with TIMEOUT, whatever the retry
// policy (timer_queue_active_task_executor.go:826 @ v1.31.0).
#[tokio::test]
async fn an_execution_timeout_ends_the_chain() {
    let (fast, waits) = open_watched().await;
    let mut start = start_request(OffsetDateTime::now_utc());
    start.retry_policy = Some(two_attempts());
    start.workflow_execution_timeout = Some(Duration::seconds(1));
    fast.start(start).await.unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    complete_empty(&fast).await;

    let seen = fast.load_run(ids().3).await.unwrap().unwrap().last_event_id;
    let mut history = waits.receiver(ids().3, seen).await;
    tokio::time::timeout(StdDuration::from_secs(10), history.changed())
        .await
        .expect("the execution timeout did not fire")
        .unwrap();
    assert_eq!(status(&fast).await, ExecutionStatus::TimedOut);
    match last_event(&fast, ids().3).await {
        HistoryEventKind::WorkflowExecutionTimedOut {
            retry_state,
            new_execution_run_id,
            ..
        } => assert_eq!(
            (retry_state, new_execution_run_id),
            (RetryState::Timeout, None)
        ),
        other => panic!("expected a timeout, got {other:?}"),
    }
    let (namespace_id, workflow_id, ..) = ids();
    assert_eq!(
        fast.resolve(namespace_id, &workflow_id, None)
            .await
            .unwrap(),
        Some(ids().3)
    );
}

// A child its retry policy retries runs its chain, and its parent hears only
// how the chain ends, from the run that ends it: v1.31.0 replies to the parent
// only for a close that names no next run
// (transfer_queue_active_task_executor.go:388 @ v1.31.0).
#[tokio::test]
async fn a_retried_child_reports_only_how_its_chain_ends() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    let mut command = start_child("fastpath-child", ParentClosePolicy::Terminate);
    if let WorkflowCommand::StartChildWorkflow { retry_policy, .. } = &mut command {
        *retry_policy = Some(two_attempts());
    }
    complete(&fast, vec![command]).await;
    let runs = polled_runs(&fast, 2).await;
    let child = *runs.iter().find(|run| **run != ids().3).unwrap();
    complete_empty(&fast).await;
    let parent_before = kinds(&fast).await;
    let initiated = match first_event(&fast, child).await {
        HistoryEventKind::WorkflowExecutionStartedV2 {
            parent_initiated_event_id,
            ..
        } => parent_initiated_event_id,
        other => panic!("expected a started event, got {other:?}"),
    };

    try_complete_run(&fast, child, vec![fail_workflow()])
        .await
        .unwrap();
    let next = match last_event(&fast, child).await {
        HistoryEventKind::WorkflowExecutionFailed {
            retry_state: RetryState::InProgress,
            new_execution_run_id: Some(next),
            ..
        } => next,
        other => panic!("expected a retrying failure, got {other:?}"),
    };
    let retried = RunKey::derive(ids().0, &WorkflowId("fastpath-child".into()), next);
    assert_eq!(next_task_run(&fast).await, retried);
    assert_eq!(kinds(&fast).await, parent_before);
    match first_event(&fast, retried).await {
        HistoryEventKind::WorkflowExecutionStartedV2 {
            attempt,
            parent_workflow_id,
            parent_initiated_event_id,
            ..
        } => {
            assert_eq!(attempt, 2);
            assert_eq!(parent_workflow_id, Some(ids().1));
            assert_eq!(parent_initiated_event_id, initiated);
        }
        other => panic!("expected a started event, got {other:?}"),
    }

    try_complete_run(&fast, retried, vec![complete_workflow()])
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    let parent_kinds = kinds(&fast).await;
    assert_eq!(
        parent_kinds[parent_kinds.len() - 3..],
        [
            "ChildWorkflowExecutionCompleted",
            "WorkflowTaskScheduled",
            "WorkflowTaskStarted"
        ]
    );
}

// A start's link that one of its Nexus callbacks already carries is dropped
// before the start is recorded, so neither its started event nor any later
// run's carries it (dedupLinksFromCallbacks, workflow_handler.go:675 @
// v1.31.0).
#[tokio::test]
async fn a_start_drops_the_links_its_callbacks_carry() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let shared = Link::BatchJob {
        job_id: "shared".into(),
    };
    let own = Link::BatchJob {
        job_id: "own".into(),
    };
    let mut start = start_request(OffsetDateTime::now_utc());
    let mut with_link = callback("http://caller.test/callback");
    with_link.links = vec![shared.clone()];
    start.completion_callbacks = vec![with_link];
    start.links = vec![shared, own.clone()];
    fast.start(start).await.unwrap();
    match first_event(&fast, ids().3).await {
        HistoryEventKind::WorkflowExecutionStartedV2 { links, .. } => assert_eq!(links, [own]),
        other => panic!("expected a started event, got {other:?}"),
    }
}

// A cron child waits for its schedule's first time and records CRON_SCHEDULE
// as its initiator, as v1.31.0's CreateHistoryStartWorkflowRequest starts it
// (common/util.go:530-574 @ v1.31.0).
#[tokio::test]
async fn a_cron_child_waits_for_its_schedule() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(polled_runs(&fast, 1).await, [ids().3]);
    let mut command = start_child("fastpath-child", ParentClosePolicy::Terminate);
    if let WorkflowCommand::StartChildWorkflow { cron_schedule, .. } = &mut command {
        *cron_schedule = Some("@every 1s".into());
    }
    complete(&fast, vec![command]).await;
    let runs = polled_runs(&fast, 2).await;
    let child = *runs.iter().find(|run| **run != ids().3).unwrap();
    match first_event(&fast, child).await {
        HistoryEventKind::WorkflowExecutionStartedV2 {
            initiator,
            workflow_start_delay: Some(delay),
            cron_schedule,
            ..
        } => {
            assert_eq!(initiator, Some(ContinueAsNewInitiator::CronSchedule));
            assert!(
                delay > Duration::ZERO && delay <= Duration::seconds(1),
                "{delay}"
            );
            assert_eq!(cron_schedule.as_deref(), Some("@every 1s"));
        }
        other => panic!("expected a delayed started event, got {other:?}"),
    }
}
/// A fast path whose runs' visibility goes to `store` through the sink the
/// engine uses for the in-memory store. The writer's own loop waits an hour, so
/// only a test's `write_visibility` calls write.
async fn open_visible(log: Vec<Arc<MemoryLog>>, store: &InMemoryVisibilityStore) -> Arc<FastPath> {
    let (namespace_id, ..) = ids();
    // As the engine seeds every namespace: a workflow task's image carries the
    // predefined `BuildIds`, and the sink refuses an attribute it does not know.
    seed_predefined_search_attributes(store, namespace_id)
        .await
        .unwrap();
    let mut config = FastPathConfig::new(vec![namespace_id]);
    let mut visibility = VisibilityConfig::new(Arc::new(VisibilitySink::new(store.clone())), 4);
    visibility.interval = StdDuration::from_secs(3600);
    config.visibility = Some(visibility);
    let (fast, _) = tokio::time::timeout(
        StdDuration::from_secs(5),
        FastPath::open(
            dyn_logs(&log),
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

async fn list(
    store: &InMemoryVisibilityStore,
    query: Option<&str>,
) -> Vec<WorkflowExecutionSummary> {
    VisibilityQueryService::new(store.clone())
        .list_workflows(ListWorkflowExecutionsRequest {
            namespace: ids().0.0.to_string(),
            query: query.map(str::to_owned),
            page_size: 100,
            next_page_token: None,
        })
        .await
        .unwrap()
        .executions
}

fn pass(advanced: usize, unchanged: usize, failed: usize) -> VisibilityPass {
    VisibilityPass {
        advanced,
        current: 0,
        unchanged,
        failed,
    }
}

/// [`start_request`] for another run, `workflow`'s run `run`.
fn start_request_for(workflow: &str, run: u128, now: OffsetDateTime) -> StartRequest {
    let mut req = start_request(now);
    let workflow_id = WorkflowId(workflow.into());
    let run_id = RunId(tokeira_types::Uuid::from_u128(run));
    req.run_key = RunKey::derive(req.namespace_id, &workflow_id, run_id);
    req.workflow_id = workflow_id;
    req.run_id = run_id;
    req.first_execution_run_id = Some(run_id);
    req.original_execution_run_id = Some(run_id);
    req.request = request(&format!("start-{workflow}"), now);
    req
}

// v1.31.0 writes a start record and a close record; the close record carries the
// history length (visibility_queue_task_executor.go:548-592 @ v1.31.0).
#[tokio::test]
async fn a_run_is_listed_open_and_then_closed() {
    let store = InMemoryVisibilityStore::default();
    let fast = open_visible(memory_logs(), &store).await;
    assert!(list(&store, None).await.is_empty());
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(fast.write_visibility().await, pass(1, 0, 0));
    let open = list(&store, Some("ExecutionStatus = 'Running'")).await;
    assert_eq!(open.len(), 1, "{open:?}");
    assert_eq!(open[0].workflow_id, "fastpath-workflow");
    assert_eq!(open[0].close_time, None);

    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(&fast, vec![complete_workflow()]).await;
    assert_eq!(fast.write_visibility().await, pass(1, 0, 0));
    let state = fast.load_run(ids().3).await.unwrap().unwrap();
    let closed = list(&store, Some("ExecutionStatus = 'Completed'")).await;
    assert_eq!(closed.len(), 1, "{closed:?}");
    assert_eq!(closed[0].close_time, state.closed_at);
    assert_eq!(closed[0].history_length, state.last_event_id);
    assert!(
        list(&store, Some("ExecutionStatus = 'Running'"))
            .await
            .is_empty()
    );
    let count = VisibilityQueryService::new(store.clone())
        .count_workflows(CountWorkflowExecutionsRequest {
            namespace: ids().0.0.to_string(),
            query: None,
            group_by: None,
        })
        .await
        .unwrap();
    assert_eq!(count.total_count, 1);
}

// v1.31.0 writes when search attributes or the memo change
// (mutable_state_impl.go:4900, 4928 @ v1.31.0).
#[tokio::test]
async fn an_upserted_search_attribute_and_memo_are_found_by_a_query() {
    let store = InMemoryVisibilityStore::default();
    store
        .register_attr(ids().0, "CustomKeyword".into(), SearchAttrType::Keyword)
        .await
        .unwrap();
    let fast = open_visible(memory_logs(), &store).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(
        &fast,
        vec![
            WorkflowCommand::UpsertSearchAttributes(SearchAttributes(BTreeMap::from([(
                "CustomKeyword".to_owned(),
                SearchAttrValue::Keyword("blue".into()),
            )]))),
            WorkflowCommand::UpsertMemo(Memo(BTreeMap::from([(
                "note".to_owned(),
                Payload::new(b"hello".to_vec()),
            )]))),
        ],
    )
    .await;
    assert_eq!(fast.write_visibility().await, pass(1, 0, 0));
    let found = list(&store, Some("CustomKeyword = 'blue'")).await;
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(
        found[0].memo.0.get("note"),
        Some(&Payload::new(b"hello".to_vec()))
    );
    assert!(list(&store, Some("CustomKeyword = 'red'")).await.is_empty());
}

// A signal changes nothing a list shows, and v1.31.0 writes no record for it.
#[tokio::test]
async fn a_transition_that_changes_nothing_visible_is_not_written() {
    let store = InMemoryVisibilityStore::default();
    let fast = open_visible(memory_logs(), &store).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(fast.write_visibility().await, pass(1, 0, 0));
    fast.signal(ids().3, signal_request("signal-1"))
        .await
        .unwrap();
    assert_eq!(fast.write_visibility().await, pass(0, 1, 0));
    assert_eq!(fast.write_visibility().await, pass(0, 0, 0));
}

// The noted runs are memory; open notes every run again, so a crash loses no
// visibility change.
#[tokio::test]
async fn a_restart_writes_every_run_again() {
    let log = memory_logs();
    let lost = InMemoryVisibilityStore::default();
    let fast = open_visible(log.clone(), &lost).await;
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    drop(fast);
    assert!(list(&lost, None).await.is_empty());

    let store = InMemoryVisibilityStore::default();
    let fast = open_visible(log, &store).await;
    assert_eq!(fast.write_visibility().await, pass(1, 0, 0));
    assert_eq!(list(&store, None).await.len(), 1);
}

// A failed apply fails only its run, and the run is tried again at the next pass.
#[tokio::test]
async fn a_failed_apply_is_retried_without_holding_up_other_runs() {
    let store = InMemoryVisibilityStore::default();
    let fast = open_visible(memory_logs(), &store).await;
    let now = OffsetDateTime::now_utc();
    fast.start(start_request(now)).await.unwrap();
    assert!(matches!(
        poll(&fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    // The sink refuses an attribute the namespace does not know.
    complete(
        &fast,
        vec![WorkflowCommand::UpsertSearchAttributes(SearchAttributes(
            BTreeMap::from([(
                "LateKeyword".to_owned(),
                SearchAttrValue::Keyword("x".into()),
            )]),
        ))],
    )
    .await;
    fast.start(start_request_for("other-workflow", 7, now))
        .await
        .unwrap();
    assert_eq!(fast.write_visibility().await, pass(1, 0, 1));
    assert_eq!(list(&store, None).await.len(), 1);
    assert_eq!(fast.write_visibility().await, pass(0, 0, 1));

    store
        .register_attr(ids().0, "LateKeyword".into(), SearchAttrType::Keyword)
        .await
        .unwrap();
    assert_eq!(fast.write_visibility().await, pass(1, 0, 0));
    assert_eq!(list(&store, Some("LateKeyword = 'x'")).await.len(), 1);
}

/// `schedule_activity` with the activity id `a{n}`.
fn schedule_activity_n(n: usize) -> WorkflowCommand {
    let mut command = schedule_activity();
    if let WorkflowCommand::ScheduleActivity { activity_id, .. } = &mut command {
        *activity_id = format!("a{n}");
    }
    command
}

/// One record's bytes: as written, as it would be written with every node whole,
/// and with each node whole but its append-only lists cut to their new entries.
#[derive(Debug, Default)]
struct RecordBytes {
    written: usize,
    whole: usize,
    field_delta: usize,
    history: usize,
    principals: usize,
    state: usize,
}

fn only_history(data: &WorkflowData) -> WorkflowData {
    WorkflowData {
        history: data.history.clone(),
        ..WorkflowData::default()
    }
}

fn only_principals(data: &WorkflowData) -> WorkflowData {
    WorkflowData {
        principals: data.principals.clone(),
        ..WorkflowData::default()
    }
}

/// Each record's bytes and its frame. Rebuilds every shared write's data from
/// the node's data before it, so it reads a single run's log from the start.
fn record_bytes(records: &[Record]) -> Vec<(RecordBytes, Vec<u8>)> {
    let mut previous: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut out = Vec::new();
    for record in records {
        let frame = encode_frame(record).unwrap();
        let mut bytes = RecordBytes {
            written: frame.len(),
            ..RecordBytes::default()
        };
        let mut whole = record.clone();
        let mut cut_fields = 0;
        if let Record::PersistDirty { writes, .. } | Record::PersistNewExecution { writes, .. } =
            &mut whole
        {
            for write in writes {
                let data = match &write.data {
                    RecordData::None => continue,
                    RecordData::Full(data) => data.clone(),
                    RecordData::Shared { keep, tail, .. } => {
                        let mut data = previous[&write.encoded_path][..*keep as usize].to_vec();
                        data.extend_from_slice(tail);
                        data
                    }
                };
                write.data = RecordData::Full(data.clone());
                let before = previous.insert(write.encoded_path.clone(), data.clone());
                let Ok(now) = WorkflowData::decode(data.as_slice()) else {
                    continue;
                };
                bytes.history += only_history(&now).encoded_len();
                bytes.principals += only_principals(&now).encoded_len();
                bytes.state += now.state.len();
                let then = before
                    .as_deref()
                    .and_then(|before| WorkflowData::decode(before).ok())
                    .unwrap_or_default();
                let mut changed = now.clone();
                changed.history = now.history[then.history.len().min(now.history.len())..].to_vec();
                changed.principals =
                    now.principals[then.principals.len().min(now.principals.len())..].to_vec();
                cut_fields += data.len() - changed.encoded_len();
            }
        }
        bytes.whole = encode_frame(&whole).unwrap().len();
        bytes.field_delta = bytes.whole - cut_fields;
        out.push((bytes, frame));
    }
    out
}

/// Run one workflow of `activities` sequential activities to completion.
async fn run_sequential_activities(fast: &Arc<FastPath>, activities: usize) {
    let runtime = FastPathRuntime::new(fast.clone());
    let now = OffsetDateTime::now_utc();
    fast.start(start_request(now)).await.unwrap();
    for n in 0..activities {
        assert!(matches!(
            poll(fast).await,
            Some(WorkflowActivation::WorkflowTask(_))
        ));
        complete(fast, vec![schedule_activity_n(n)]).await;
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
        runtime
            .complete_activity_task(
                task.token,
                payloads("done"),
                Some(WorkerIdentity("worker".into())),
                request(&format!("complete-{n}"), now),
            )
            .await
            .unwrap();
    }
    assert!(matches!(
        poll(fast).await,
        Some(WorkflowActivation::WorkflowTask(_))
    ));
    complete(fast, vec![complete_workflow()]).await;
    assert_eq!(status(fast).await, ExecutionStatus::Completed);
}

/// Every log's records, one log after another, claims skipped. The logs hold
/// disjoint runs, so this order applies like any other.
fn log_records(logs: &[Arc<MemoryLog>]) -> Vec<Record> {
    let mut records = Vec::new();
    for log in logs {
        let mut decoder = FrameDecoder::default();
        for (_, segment) in log.snapshot() {
            if decoder.pending() == 0 && Claim::parse(&segment).is_some() {
                continue;
            }
            records.extend(decoder.push(&segment).unwrap());
        }
        assert_eq!(decoder.pending(), 0);
    }
    records
}

async fn every_node(store: &dyn ChasmNodeRepository) -> Vec<(String, Vec<(Vec<u8>, ChasmNode)>)> {
    let mut out = Vec::new();
    for (key, _) in store.scan_executions().await.unwrap() {
        out.push((
            format!("{key:?}"),
            store.load_execution(&key).await.unwrap(),
        ));
    }
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

// Records carry only what each transition adds to the workflow's data, and
// applying the log from the start rebuilds exactly the memory the run left.
#[tokio::test]
async fn records_carry_new_history_and_replay_rebuilds_memory() {
    let log = memory_logs();
    let fast = open_on(log.clone(), BufferedQueryRegistry::default()).await;
    run_sequential_activities(&fast, 5).await;

    let records = log_records(&log);
    let shared = records
        .iter()
        .flat_map(|record| match record {
            Record::PersistDirty { writes, .. } | Record::PersistNewExecution { writes, .. } => {
                writes.as_slice()
            }
            _ => &[],
        })
        .filter(|write| matches!(write.data, RecordData::Shared { .. }))
        .count();
    assert!(shared > 0, "no record carried a shared write");
    let (written, whole) = record_bytes(&records)
        .iter()
        .fold((0, 0), |(w, h), (bytes, _)| {
            (w + bytes.written, h + bytes.whole)
        });
    assert!(
        written * 2 < whole,
        "five activities wrote {written} of {whole} bytes"
    );

    let replayed = InMemoryChasmNodeStore::new();
    for record in records {
        assert_eq!(
            apply(&replayed, record).await.unwrap(),
            NodePersistOutcome::Applied
        );
    }
    assert_eq!(
        every_node(&replayed).await,
        every_node(fast.store().memory()).await
    );
}

// A measurement, not a check: the bytes each record of a run of 1, 5 and 20
// sequential activities writes, what it would write with every node whole, and
// with each node's append-only lists cut to their new entries instead. Run with
// `--ignored --nocapture`; with `FASTPATH_RECORD_DUMP` set to a directory, each
// record's frame is kept there for compression tests.
#[tokio::test]
#[ignore = "measurement: prints the bytes of each record"]
// The table is the measurement's output; it runs only when asked for.
#[allow(clippy::print_stdout)]
async fn record_bytes_by_run_length() {
    let dump = std::env::var_os("FASTPATH_RECORD_DUMP").map(std::path::PathBuf::from);
    for activities in [1_usize, 5, 20] {
        let log = memory_logs();
        let fast = open_on(log.clone(), BufferedQueryRegistry::default()).await;
        run_sequential_activities(&fast, activities).await;
        let events = fast.history(ids().3, 0, usize::MAX).await.unwrap().len();
        let records = log_records(&log);
        println!(
            "activities={activities} events={events} records={}",
            records.len()
        );
        println!("  i written  whole history principals state field_delta");
        let (mut written, mut whole, mut fields) = (0, 0, 0);
        for (i, (bytes, frame)) in record_bytes(&records).iter().enumerate() {
            println!(
                "{i:3} {:7} {:6} {:7} {:10} {:5} {:11}",
                bytes.written,
                bytes.whole,
                bytes.history,
                bytes.principals,
                bytes.state,
                bytes.field_delta
            );
            written += bytes.written;
            whole += bytes.whole;
            fields += bytes.field_delta;
            if let Some(dir) = &dump {
                std::fs::write(dir.join(format!("{activities:02}-{i:03}-frame.bin")), frame)
                    .unwrap();
            }
        }
        println!("  total written={written} whole={whole} field_delta={fields}");
    }
}

// DescribeTaskQueue reads the fast path's backlog: a task no poll was waiting
// for is backlog until a poll has started it (`completeTask`,
// `pri_task_reader.go:111` @ v1.31.0). The poll's scaling decision is made
// from the match its take recorded, as the edge asks for it.
#[tokio::test]
async fn a_task_no_poll_waited_for_is_backlog_until_started() {
    let fast = open_with(BufferedQueryRegistry::default()).await;
    let runtime = FastPathRuntime::new(fast.clone());
    let queue = workflow_queue();
    assert_eq!(runtime.task_queue_backlog_stats(&queue).await.count, 0);
    fast.start(start_request(OffsetDateTime::now_utc()))
        .await
        .unwrap();
    assert_eq!(runtime.task_queue_backlog_stats(&queue).await.count, 1);
    assert_eq!(
        runtime
            .task_queue_backlog_stats_by_priority(&queue)
            .await
            .values()
            .map(|band| band.count)
            .sum::<usize>(),
        1
    );

    let poll_started = tokio::time::Instant::now() - StdDuration::from_secs(1);
    let (task, matched) = tokeira_runtime::scope_poll_match(None, poll(&fast)).await;
    workflow_task(task);
    let decision = runtime
        .workflow_poller_scaling_decision(
            &queue,
            &matched.expect("the poll's take records its match"),
            poll_started,
            1,
            false,
        )
        .await;
    assert_eq!(decision, Some(-1));
    assert_eq!(runtime.task_queue_backlog_stats(&queue).await.count, 0);
}
