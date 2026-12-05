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
use tokeira_kernel::{ContinueAsNewAdvicePolicy, StartRequest};
use tokeira_runtime::{StartWorkflowResult, WorkflowActivation};
use tokeira_types::{
    Memo, NamespaceId, Payload, Payloads, QueueKey, RequestContext, RequestId, RunId, RunKey,
    SearchAttributes, TaskKind, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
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
