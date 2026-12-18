use std::sync::Arc;

use anyhow::Result;
use time::{Duration, OffsetDateTime};
use tokeira_kernel::{
    HistoryEventKind, ParentClosePolicy, StartRequest, WorkflowCommand,
    WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    LaneConfig, TimerScannerConfig, TokeiraRuntime, WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{CommitResult, InMemoryStore, RunRepository};
use tokeira_types::{
    ExecutionRef, Memo, NamespaceId, Payloads, QueueKey, RequestContext, RequestId,
    SearchAttributes, TaskKind, TaskQueueName, WorkerIdentity, WorkflowId, WorkflowType,
};
use tokio::sync::Notify;
use tracing_subscriber::{
    Layer, Registry,
    layer::{Context, SubscriberExt},
};

#[tokio::test]
async fn child_workflow_happy_path_delivers_start_and_completion_back_to_parent() -> Result<()> {
    let history = History::new();
    let store = &history.store;
    let runtime = TokeiraRuntime::new(
        store.clone(),
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    let namespace_id = NamespaceId::new();
    let parent_workflow_id = WorkflowId("parent-happy".to_string());
    let child_workflow_id = WorkflowId("child-happy".to_string());

    let parent_run_key = applied_state(
        &runtime
            .start_workflow(start_request(
                namespace_id,
                parent_workflow_id.clone(),
                "req-parent-start",
                "parent-q",
                runtime.clock().now(),
            ))
            .await?,
    )
    .run_key;
    let parent_task = poll_wft(&runtime, workflow_queue(namespace_id, "parent-q")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: parent_task.token,
            identity: WorkerIdentity("worker-parent".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::StartChildWorkflow {
                inherit_build_id: false,
                versioning_override: None,
                child_workflow_id: child_workflow_id.clone(),
                namespace_id,
                namespace: None,
                workflow_type: WorkflowType("child-example".to_string()),
                task_queue: TaskQueueName("child-q".to_string()),
                input: payloads("child-input"),
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                cron_schedule: None,
                parent_close_policy: ParentClosePolicy::Terminate,
                reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                priority: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: runtime.clock().now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&history, parent_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                event.kind,
                HistoryEventKind::ChildWorkflowExecutionStarted { .. }
            )
        })
    })
    .await?;

    let child_run_key = store
        .resolve_execution(&ExecutionRef {
            namespace_id,
            workflow_id: child_workflow_id.clone(),
            run_id: None,
        })
        .await?
        .expect("child run should exist");

    let child_task = poll_wft(&runtime, workflow_queue(namespace_id, "child-q")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: child_task.token,
            identity: WorkerIdentity("worker-child".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::CompleteWorkflow {
                result: payloads("child-result"),
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: runtime.clock().now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&history, parent_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::ChildWorkflowExecutionCompleted {
                    child_workflow_id: id,
                    ..
                } if id == &child_workflow_id
            )
        })
    })
    .await?;

    let child_history = store.read_history(child_run_key, 0, 64).await?;
    assert!(child_history.iter().any(|event| {
        matches!(
            event.kind,
            HistoryEventKind::WorkflowExecutionCompleted { .. }
        )
    }));

    Ok(())
}

#[tokio::test]
async fn parent_close_policy_terminate_closes_started_child() -> Result<()> {
    let history = History::new();
    let store = &history.store;
    let runtime = TokeiraRuntime::new(
        store.clone(),
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    let namespace_id = NamespaceId::new();
    let parent_workflow_id = WorkflowId("parent-terminate".to_string());
    let child_workflow_id = WorkflowId("child-terminate".to_string());

    let _parent_run_key = start_parent_with_child(
        &runtime,
        &history,
        namespace_id,
        &parent_workflow_id,
        &child_workflow_id,
        ParentClosePolicy::Terminate,
        None,
    )
    .await?;

    let child_run_key = store
        .resolve_execution(&ExecutionRef {
            namespace_id,
            workflow_id: child_workflow_id.clone(),
            run_id: None,
        })
        .await?
        .expect("child run should exist");

    let parent_task = poll_wft(&runtime, workflow_queue(namespace_id, "parent-q")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: parent_task.token,
            identity: WorkerIdentity("worker-parent".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::CompleteWorkflow {
                result: payloads("parent-done"),
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: runtime.clock().now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&history, child_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                event.kind,
                HistoryEventKind::WorkflowExecutionTerminated { .. }
            )
        })
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn parent_close_policy_request_cancel_requests_cancel_on_child() -> Result<()> {
    let history = History::new();
    let store = &history.store;
    let runtime = TokeiraRuntime::new(
        store.clone(),
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    let namespace_id = NamespaceId::new();
    let parent_workflow_id = WorkflowId("parent-cancel".to_string());
    let child_workflow_id = WorkflowId("child-cancel".to_string());

    start_parent_with_child(
        &runtime,
        &history,
        namespace_id,
        &parent_workflow_id,
        &child_workflow_id,
        ParentClosePolicy::RequestCancel,
        None,
    )
    .await?;

    let child_run_key = store
        .resolve_execution(&ExecutionRef {
            namespace_id,
            workflow_id: child_workflow_id.clone(),
            run_id: None,
        })
        .await?
        .expect("child run should exist");

    let parent_task = poll_wft(&runtime, workflow_queue(namespace_id, "parent-q")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: parent_task.token,
            identity: WorkerIdentity("worker-parent".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::CompleteWorkflow {
                result: payloads("parent-done"),
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: runtime.clock().now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&history, child_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                event.kind,
                HistoryEventKind::WorkflowExecutionCancelRequested { .. }
            )
        })
    })
    .await?;

    Ok(())
}

#[tokio::test]
async fn duplicate_child_start_delivers_failed_confirmation_to_parent() -> Result<()> {
    let history = History::new();
    let store = &history.store;
    let runtime = TokeiraRuntime::new(
        store.clone(),
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    let namespace_id = NamespaceId::new();
    let parent_workflow_id = WorkflowId("parent-duplicate".to_string());
    let child_workflow_id = WorkflowId("child-duplicate".to_string());

    runtime
        .start_workflow(start_request(
            namespace_id,
            child_workflow_id.clone(),
            "req-existing-child",
            "child-q",
            runtime.clock().now(),
        ))
        .await?;

    let parent_run_key = applied_state(
        &runtime
            .start_workflow(start_request(
                namespace_id,
                parent_workflow_id.clone(),
                "req-parent-start",
                "parent-q",
                runtime.clock().now(),
            ))
            .await?,
    )
    .run_key;

    let parent_task = poll_wft(&runtime, workflow_queue(namespace_id, "parent-q")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: parent_task.token,
            identity: WorkerIdentity("worker-parent".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::StartChildWorkflow {
                inherit_build_id: false,
                versioning_override: None,
                child_workflow_id: child_workflow_id.clone(),
                namespace_id,
                namespace: None,
                workflow_type: WorkflowType("child-example".to_string()),
                task_queue: TaskQueueName("child-q".to_string()),
                input: payloads("child-input"),
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                cron_schedule: None,
                parent_close_policy: ParentClosePolicy::Terminate,
                reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                priority: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: runtime.clock().now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    wait_for_history(&history, parent_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::StartChildWorkflowExecutionFailed {
                    child_workflow_id: id,
                    ..
                } if id == &child_workflow_id
            )
        })
    })
    .await?;

    Ok(())
}

#[tokio::test]
async fn a_child_with_no_next_cron_time_dispatches_immediately() -> Result<()> {
    let history = History::new();
    let store = &history.store;
    let runtime = TokeiraRuntime::new(
        store.clone(),
        2,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    );
    let namespace = NamespaceId::new();
    // Exercise delivery only. Command admission rejects a cron with no
    // next time (service/history/api/command_attr_validator.go:525-527
    // and common/backoff/cron.go:15-29 @ v1.32.0).
    start_parent_with_child(
        &runtime,
        &history,
        namespace,
        &WorkflowId("parent".into()),
        &WorkflowId("child".into()),
        ParentClosePolicy::Terminate,
        Some("0 0 31 FEB *".into()),
    )
    .await?;
    poll_wft(&runtime, workflow_queue(namespace, "child-q")).await?;
    Ok(())
}

async fn start_parent_with_child(
    runtime: &TokeiraRuntime<InMemoryStore>,
    history: &History,
    namespace_id: NamespaceId,
    parent_workflow_id: &WorkflowId,
    child_workflow_id: &WorkflowId,
    parent_close_policy: ParentClosePolicy,
    cron_schedule: Option<String>,
) -> Result<tokeira_types::RunKey> {
    let parent_run_key = initiate_child(
        runtime,
        namespace_id,
        parent_workflow_id,
        child_workflow_id,
        parent_close_policy,
        cron_schedule,
    )
    .await?;
    wait_for_history(history, parent_run_key, |history| {
        history.iter().any(|event| {
            matches!(
                &event.kind,
                HistoryEventKind::ChildWorkflowExecutionStarted {
                    child_workflow_id: id,
                    ..
                } if id == child_workflow_id
            )
        })
    })
    .await?;

    Ok(parent_run_key)
}

async fn initiate_child(
    runtime: &TokeiraRuntime<InMemoryStore>,
    namespace_id: NamespaceId,
    parent_workflow_id: &WorkflowId,
    child_workflow_id: &WorkflowId,
    parent_close_policy: ParentClosePolicy,
    cron_schedule: Option<String>,
) -> Result<tokeira_types::RunKey> {
    let parent_run_key = applied_state(
        &runtime
            .start_workflow(start_request(
                namespace_id,
                parent_workflow_id.clone(),
                "req-parent-start",
                "parent-q",
                runtime.clock().now(),
            ))
            .await?,
    )
    .run_key;

    let parent_task = poll_wft(runtime, workflow_queue(namespace_id, "parent-q")).await?;
    runtime
        .complete_workflow_task(WorkflowTaskCompletedRequest {
            client_discards_speculative_with_events: false,
            token: parent_task.token,
            identity: WorkerIdentity("worker-parent".to_string()),
            sdk_metadata: None,
            metering_metadata: None,
            worker_version: None,
            versioning_behavior: tokeira_kernel::VersioningBehavior::Unspecified,
            deployment_version: None,
            worker_deployment_name: None,
            sticky: None,
            commands: vec![WorkflowCommand::StartChildWorkflow {
                inherit_build_id: false,
                versioning_override: None,
                child_workflow_id: child_workflow_id.clone(),
                namespace_id,
                namespace: None,
                workflow_type: WorkflowType("child-example".to_string()),
                task_queue: TaskQueueName("child-q".to_string()),
                input: payloads("child-input"),
                header: None,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: Duration::seconds(10),
                retry_policy: None,
                cron_schedule,
                parent_close_policy,
                reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
                priority: None,
            }],
            eager_activities: Default::default(),
            inline_workflow_task: None,
            heartbeat: Default::default(),
            force_new_workflow_task: false,
            limits: Default::default(),
            delivered_update_ids: Vec::new(),
            request: tokeira_types::RequestContext::unattributed(time::OffsetDateTime::UNIX_EPOCH),
            now: runtime.clock().now(),
            command_annotations: Default::default(),
            command_sizes: Vec::new(),
        })
        .await?;

    Ok(parent_run_key)
}

async fn poll_wft(
    runtime: &TokeiraRuntime<InMemoryStore>,
    queue: QueueKey,
) -> Result<tokeira_runtime::StartedWorkflowTask> {
    runtime
        .poll_workflow_task(
            queue,
            WorkerIdentity("worker-a".to_string()),
            tokio::time::Duration::from_millis(50),
        )
        .await?
        .ok_or_else(|| anyhow::anyhow!("expected workflow task"))
}

// Notification depends on the `lane.process` span name and a current-thread runtime.
// A lane finishes after its commit. Subscribe before starting any work so even
// a command already in flight when we read history can wake the waiter.
struct LaneCompletions(Arc<Notify>);

impl Layer<Registry> for LaneCompletions {
    fn on_close(&self, id: tracing::span::Id, context: Context<'_, Registry>) {
        if context
            .metadata(&id)
            .is_some_and(|span| span.name() == "lane.process")
        {
            self.0.notify_one();
        }
    }
}

struct History {
    store: Arc<InMemoryStore>,
    changed: Arc<Notify>,
    _subscriber: tracing::subscriber::DefaultGuard,
}

impl History {
    fn new() -> Self {
        let changed = Arc::new(Notify::new());
        let subscriber = Registry::default().with(LaneCompletions(changed.clone()));
        Self {
            store: Arc::new(InMemoryStore::default()),
            changed,
            _subscriber: tracing::subscriber::set_default(subscriber),
        }
    }
}

async fn wait_for_history<F>(
    history: &History,
    run_key: tokeira_types::RunKey,
    predicate: F,
) -> Result<()>
where
    F: Fn(&[tokeira_kernel::HistoryEvent]) -> bool,
{
    // A notification may concern another run. Only the history proves
    // delivery, and notify_one retains a permit across the read-to-wait gap.
    tokio::time::timeout(tokio::time::Duration::from_secs(2), async {
        loop {
            let events = history.store.read_history(run_key, 0, 256).await?;
            if predicate(&events) {
                return Ok(());
            }
            history.changed.notified().await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("timed out waiting for child-workflow history condition"))?
}

fn applied_state(result: &CommitResult) -> tokeira_kernel::WorkflowState {
    match result {
        CommitResult::Applied { new_state } => new_state.clone(),
        other => panic!("expected applied result, got {other:?}"),
    }
}

fn start_request(
    namespace_id: NamespaceId,
    workflow_id: WorkflowId,
    request_id: &str,
    task_queue: &str,
    now: OffsetDateTime,
) -> StartRequest {
    let run_id = tokeira_types::RunId::new();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: tokeira_types::RunKey::new(),
        namespace_id,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("example".to_string()),
        task_queue: TaskQueueName(task_queue.to_string()),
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
        client_cron_schedule: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: None,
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
        request: RequestContext {
            request_id: RequestId(request_id.to_string()),
            caller_identity: None,
            principal: None,
            received_at: now,
        },
        now,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

fn workflow_queue(namespace_id: NamespaceId, name: &str) -> QueueKey {
    QueueKey {
        namespace_id,
        task_queue: TaskQueueName(name.to_string()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    }
}

fn payloads(value: &str) -> Payloads {
    Payloads(vec![tokeira_types::Payload {
        data: value.as_bytes().to_vec(),
        metadata: Default::default(),
        external_payloads: Vec::new(),
    }])
}
