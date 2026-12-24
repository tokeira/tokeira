use std::{collections::VecDeque, sync::Arc, time::Duration};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use http::HeaderMap;
use tokeira_edge::{
    BatchDispatchContext, EdgeContext, EdgeInterceptors, EmptyVisibilityApi,
    InMemoryExecutionResolver, InMemoryNamespaceCache, InMemoryOperatorApi,
    ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse, LocalOnlyRouter, LongPollGate,
    NamespaceCache, PendingQueryStore, PollerRegistry, RequestId, ResolvedNamespace, VisibilityApi,
    WorkflowExecutionSummary, WorkflowMutationOutcome, WorkflowRuntimeApi, WorkflowService,
    batch_engine,
    translate::batch::{
        DescribeBatchOperationRequest, ListBatchOperationsRequest, StartBatchOperationRequest,
        StopBatchOperationRequest,
    },
};
use tokeira_kernel::{
    ActivityControlTarget, CancelRequest, NexusResolution, ResetRequest, SignalRequest,
    StartRequest, TerminateRequest, VersioningOverrideChange, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy, WorkflowTaskCompletedRequest,
};
use tokeira_runtime::{
    AdmittedUpdateRequest, BatchOperationEntry, BatchOperationParams, BatchOperationState,
    BatchOperationStore, BatchOperationType, BatchProgressCounters, BatchResetTarget,
    BufferedQueryRegistry, DeleteWorkflowRequest, InMemoryBroker, JobId, LaneConfig, QueryResult,
    ResetReapplyExclusions, ResetWorkflowResult, ScheduleStore, SignalWithStartResult,
    StartWorkflowResult, TimerScannerConfig, TokeiraRuntime, UpdateLifecycleSnapshot,
    UpdateTransportResolution, UpdateWaitPolicy, WorkerRegistry, WorkflowDeletion,
    WorkflowExecutionRef, WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{InMemoryStore, ProjectionContext, ProjectionRecord};
use tokeira_types::{
    ActivityTaskToken, ArchetypeId, BuildId, ExecutionRef, ExecutionStatus, Memo, Payload,
    Payloads, QueueKey, RequestContext, RequestId as DomainRequestId, RunId, RunKey,
    SearchAttributes, TaskKind, TaskQueueName, TransitionSeq, VisibilityLifecycleState,
    WorkerIdentity, WorkflowId, WorkflowType,
};
use tokio::sync::{Mutex, Notify};

#[derive(Clone, Debug, PartialEq)]
enum RecordedCall {
    Terminate {
        run_key: RunKey,
        identity: String,
        reason: String,
    },
    Cancel {
        run_key: RunKey,
        reason: String,
    },
    Signal {
        run_key: RunKey,
        signal_name: String,
        request_id: String,
    },
    Reset {
        execution: ExecutionRef,
        fork_event_id: i64,
        reason: String,
        post_reset_versioning_overrides: Vec<tokeira_kernel::VersioningOverrideChange>,
        request_id: String,
        reapply_exclusions: ResetReapplyExclusions,
    },
}

#[derive(Default)]
struct RecordingRuntime {
    calls: Mutex<Vec<RecordedCall>>,
    block_mutations: bool,
    /// Signals refused as busy before one is accepted.
    busy_signals: std::sync::atomic::AtomicUsize,
    /// Every run is deleted once the service has found it.
    deletes_runs: bool,
    started: Notify,
    release: Notify,
}

impl RecordingRuntime {
    fn blocking() -> Self {
        Self {
            block_mutations: true,
            ..Self::default()
        }
    }

    async fn calls(&self) -> Vec<RecordedCall> {
        self.calls.lock().await.clone()
    }

    async fn wait_started(&self) {
        self.started.notified().await;
    }

    fn release(&self) {
        self.release.notify_waiters();
    }

    async fn record(&self, call: RecordedCall) {
        self.calls.lock().await.push(call);
        self.started.notify_waiters();
        if self.block_mutations {
            self.release.notified().await;
        }
    }

    fn answer(&self) -> Result<WorkflowMutationOutcome> {
        self.check_run()?;
        Ok(outcome())
    }

    fn check_run(&self) -> Result<()> {
        if self.deletes_runs {
            return Err(tokeira_runtime::KernelRejected(tokeira_kernel::Reject::MissingRun).into());
        }
        Ok(())
    }
}

#[async_trait]
impl WorkflowRuntimeApi for RecordingRuntime {
    async fn start_workflow(&self, _req: StartRequest) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn start_workflow_with_policy(&self, _req: StartRequest) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn start_workflow_with_policy_and_callback_limit(
        &self,
        _req: StartRequest,
        _completion_callback_limit: usize,
    ) -> Result<StartWorkflowResult> {
        unreachable!()
    }

    async fn signal_with_start_workflow(
        &self,
        _req: tokeira_kernel::SignalWithStartRequest,
    ) -> Result<SignalWithStartResult> {
        unreachable!()
    }

    async fn signal_workflow(
        &self,
        run_key: RunKey,
        req: SignalRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Signal {
            run_key,
            signal_name: req.signal_name,
            request_id: req.request.request_id.0.clone(),
        })
        .await;
        let refuse = self
            .busy_signals
            .try_update(
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
                |left| left.checked_sub(1),
            )
            .is_ok();
        if refuse {
            return Err(anyhow::Error::new(tokeira_runtime::WorkflowBusy));
        }
        self.answer()
    }

    async fn poll_workflow_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: Duration,
    ) -> Result<Option<tokeira_runtime::StartedWorkflowTask>> {
        unreachable!()
    }

    async fn complete_workflow_task(
        &self,
        _req: WorkflowTaskCompletedRequest,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn poll_activity_task(
        &self,
        _queue: QueueKey,
        _worker_identity: WorkerIdentity,
        _timeout: Duration,
    ) -> Result<Option<tokeira_runtime::StartedActivityTask>> {
        unreachable!()
    }

    async fn complete_activity_task(
        &self,
        _token: ActivityTaskToken,
        _result: Payloads,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<WorkflowMutationOutcome> {
        unreachable!()
    }

    async fn fail_activity_task(
        &self,
        _token: ActivityTaskToken,
        _failure: Payload,
        _failure_classification: tokeira_runtime::retry::ActivityFailure,
        _last_heartbeat_details: Option<Payloads>,
        _worker_identity: Option<WorkerIdentity>,
        _request: RequestContext,
    ) -> Result<()> {
        unreachable!()
    }

    async fn record_activity_heartbeat(
        &self,
        _token: ActivityTaskToken,
        _details: Option<Payloads>,
        _identity: Option<tokeira_types::WorkerIdentity>,
    ) -> Result<tokeira_runtime::ActivityHeartbeatOutcome> {
        unreachable!()
    }

    async fn terminate_workflow(
        &self,
        run_key: RunKey,
        req: TerminateRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Terminate {
            run_key,
            identity: req.identity,
            reason: req.reason,
        })
        .await;
        self.answer()
    }

    async fn delete_workflow(
        &self,
        run_key: RunKey,
        _request: DeleteWorkflowRequest,
    ) -> Result<WorkflowDeletion> {
        self.record(RecordedCall::Terminate {
            run_key,
            identity: "history-service".to_string(),
            reason: String::new(),
        })
        .await;
        let run_id = RunId::new();
        Ok(WorkflowDeletion {
            tombstone: ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(2),
                context: ProjectionContext {
                    archetype_id: ArchetypeId::WORKFLOW,
                    namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                    business_id: "deleted".to_string(),
                    authority_epoch: 0,
                    status_keyword: "Terminated".to_string(),
                    lifecycle_state: VisibilityLifecycleState::Deleted,
                    workflow_id: WorkflowId("deleted".to_string()),
                    run_id,
                    workflow_type: WorkflowType("test".to_string()),
                    task_queue: TaskQueueName("queue".to_string()),
                    execution_status: ExecutionStatus::Terminated,
                    start_time: time::OffsetDateTime::UNIX_EPOCH,
                    update_time: time::OffsetDateTime::UNIX_EPOCH,
                    execution_time: None,
                    close_time: Some(time::OffsetDateTime::UNIX_EPOCH),
                    history_length: 0,
                    execution_duration: Some(0),
                    state_transition_count: 2,
                    transition_count: 2,
                    history_size_bytes: 0,
                    parent_workflow_id: None,
                    parent_run_id: None,
                    root_workflow_id: Some(WorkflowId("deleted".to_string())),
                    root_run_id: Some(run_id),
                    search_attr_generation: 2,
                    memo: Memo::default(),
                    search_attributes: SearchAttributes::default(),
                },
            },
        })
    }

    async fn cancel_workflow(
        &self,
        run_key: RunKey,
        req: CancelRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.record(RecordedCall::Cancel {
            run_key,
            reason: req.reason,
        })
        .await;
        self.answer()
    }

    async fn update_workflow_execution_options(
        &self,
        _run_key: RunKey,
        _versioning_override: VersioningOverrideChange,
        _priority: tokeira_kernel::FieldChange<tokeira_kernel::Priority>,
        _request: RequestContext,
        _implied_pin: Option<tokeira_runtime::ImpliedPin>,
        _reactivation: tokeira_runtime::VersionReactivation,
    ) -> Result<WorkflowMutationOutcome> {
        self.answer()
    }

    async fn update_activity_options(
        &self,
        _run_key: RunKey,
        _req: tokeira_runtime::UpdateActivitiesOptionsRequest,
    ) -> Result<(
        WorkflowMutationOutcome,
        Option<tokeira_kernel::ActivityOriginalOptions>,
    )> {
        Ok((self.answer()?, None))
    }

    async fn unpause_activities(
        &self,
        _run_key: RunKey,
        _req: tokeira_runtime::UnpauseActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.answer()
    }

    async fn reset_activities(
        &self,
        _run_key: RunKey,
        _req: tokeira_runtime::ResetActivitiesRequest,
    ) -> Result<WorkflowMutationOutcome> {
        self.answer()
    }

    async fn pause_workflow(
        &self,
        _run_key: RunKey,
        _req: tokeira_kernel::PauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome())
    }

    async fn unpause_workflow(
        &self,
        _run_key: RunKey,
        _req: tokeira_kernel::UnpauseWorkflowRequest,
    ) -> Result<WorkflowMutationOutcome> {
        Ok(outcome())
    }

    async fn reset_workflow(
        &self,
        execution: ExecutionRef,
        req: ResetRequest,
    ) -> Result<ResetWorkflowResult> {
        self.record(RecordedCall::Reset {
            execution,
            fork_event_id: req.fork_event_id,
            reason: req.reason,
            post_reset_versioning_overrides: req.post_reset_versioning_overrides,
            request_id: req.request.request_id.0,
            reapply_exclusions: ResetReapplyExclusions {
                signal: req.reapply_exclude_signal,
                update: req.reapply_exclude_update,
                nexus: req.reapply_exclude_nexus,
                all: req.reapply_exclude_all,
            },
        })
        .await;
        self.check_run()?;
        Ok(ResetWorkflowResult {
            successor_run_key: RunKey::new(),
            successor_run_id: RunId::new(),
        })
    }

    async fn query_workflow(
        &self,
        _execution: ExecutionRef,
        _query_type: String,
        _query_args: Payloads,
        _timeout: Duration,
    ) -> Result<QueryResult> {
        unreachable!()
    }

    async fn update_workflow(
        &self,
        _execution: ExecutionRef,
        _update: tokeira_runtime::AdmittedUpdateRequest,
        _request: RequestContext,
        _timeout: Duration,
        _wait_policy: UpdateWaitPolicy,
        _request_bytes: u64,
        _callbacks_without_request_id: bool,
    ) -> Result<UpdateLifecycleSnapshot> {
        unreachable!()
    }

    async fn pending_update_transports(
        &self,
        _run_key: RunKey,
        _include_sent: bool,
    ) -> Result<Vec<AdmittedUpdateRequest>> {
        Ok(Vec::new())
    }

    async fn resolve_update_transport(
        &self,
        _run_key: RunKey,
        _update_id: String,
        _resolution: UpdateTransportResolution,
    ) -> Result<bool> {
        Ok(false)
    }

    async fn peek_update_info(
        &self,
        _run_key: RunKey,
        _update_id: String,
    ) -> Result<Option<AdmittedUpdateRequest>> {
        Ok(None)
    }

    async fn resolve_nexus_operation(
        &self,
        _run_key: RunKey,
        _operation_id: String,
        _scheduled_event_id: i64,
        _expected_attempt: Option<u32>,
        _resolution: NexusResolution,
    ) -> Result<bool> {
        Ok(false)
    }

    async fn record_nexus_cancellation_attempt(
        &self,
        _run_key: RunKey,
        _operation_id: String,
        _scheduled_event_id: i64,
        _requested_event_id: i64,
        _expected_attempt: u32,
        _outcome: tokeira_kernel::NexusCancellationAttemptOutcome,
    ) -> Result<bool> {
        Ok(false)
    }
}

struct ScriptedVisibility {
    responses: Mutex<VecDeque<Result<ListWorkflowExecutionsResponse>>>,
    deleted: Mutex<Vec<RunKey>>,
}

impl ScriptedVisibility {
    fn from_responses(responses: Vec<Result<ListWorkflowExecutionsResponse>>) -> Self {
        Self {
            responses: Mutex::new(responses.into()),
            deleted: Mutex::new(Vec::new()),
        }
    }
}

#[async_trait]
impl VisibilityApi for ScriptedVisibility {
    async fn list_workflows(
        &self,
        _req: ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse> {
        self.responses.lock().await.pop_front().unwrap_or_else(|| {
            Ok(ListWorkflowExecutionsResponse {
                executions: Vec::new(),
                next_page_token: None,
            })
        })
    }

    async fn count_workflows(
        &self,
        _req: tokeira_edge::CountWorkflowExecutionsRequest,
    ) -> Result<tokeira_edge::CountWorkflowExecutionsResponse> {
        Ok(tokeira_edge::CountWorkflowExecutionsResponse {
            total_count: 0,
            groups: Vec::new(),
        })
    }

    async fn list_activities(
        &self,
        _archetype_id: tokeira_types::ArchetypeId,
        _req: tokeira_edge::ListActivityExecutionsRequest,
    ) -> Result<tokeira_edge::ListActivityExecutionsResponse> {
        Ok(tokeira_edge::ListActivityExecutionsResponse {
            executions: Vec::new(),
            next_page_token: None,
        })
    }

    async fn count_activities(
        &self,
        _archetype_id: tokeira_types::ArchetypeId,
        _req: tokeira_edge::CountActivityExecutionsRequest,
    ) -> Result<tokeira_edge::CountActivityExecutionsResponse> {
        Ok(tokeira_edge::CountActivityExecutionsResponse {
            total_count: 0,
            groups: Vec::new(),
        })
    }

    async fn apply_deletion(&self, tombstone: tokeira_storage::ProjectionRecord) -> Result<()> {
        self.deleted.lock().await.push(tombstone.run_key);
        Ok(())
    }
}

fn outcome() -> WorkflowMutationOutcome {
    WorkflowMutationOutcome {
        completion: None,
        transition_seq: 1,
        last_event_id: 1,
        was_duplicate: false,
        execution_status: ExecutionStatus::Running,
        new_run_id: None,
        run_id: None,
    }
}

fn edge_context() -> EdgeContext {
    EdgeContext {
        request_id: RequestId::new("req-batch"),
        claims: None,
        auth_principal: None,
        namespace: Some(ResolvedNamespace::default()),
        received_at: time::OffsetDateTime::UNIX_EPOCH,
        is_long_poll: false,
    }
}

async fn build_service(
    runtime: Arc<dyn WorkflowRuntimeApi>,
    visibility: Arc<dyn VisibilityApi>,
    repo: Arc<InMemoryStore>,
) -> WorkflowService {
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .expect("namespace insert");
    WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
        runtime,
        Arc::new(InMemoryExecutionResolver::new()),
        visibility,
        repo,
        Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
        namespaces.clone(),
        Arc::new(EdgeInterceptors::permissive(namespaces)),
        PollerRegistry::default(),
        PendingQueryStore::default(),
        BufferedQueryRegistry::default(),
        InMemoryBroker::default(),
        tokeira_runtime::NexusTaskBroker::default(),
        LongPollGate::new(None),
        Arc::new(LocalOnlyRouter),
        tokeira_edge::HistoryWaitRegistry::default(),
        WorkerRegistry::default(),
        Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
        Arc::new(ScheduleStore::default()),
        Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
        Arc::new(BatchOperationStore::default()),
    )
}

async fn seed_workflow(
    repo: Arc<InMemoryStore>,
    workflow_id: &str,
    build_id: Option<&str>,
    start_first_wft: bool,
) -> WorkflowExecutionRef {
    let runtime = Arc::new(TokeiraRuntime::new(
        repo.clone(),
        4,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
    ));
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let run_key = RunKey::new();
    let run_id = RunId::new();
    let now = time::OffsetDateTime::now_utc();
    let queue = TaskQueueName("queue".to_string());
    runtime
        .start_workflow_with_policy(StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key,
            namespace_id,
            workflow_id: WorkflowId(workflow_id.to_string()),
            run_id,
            workflow_type: WorkflowType("test".to_string()),
            task_queue: queue.clone(),
            input: Payloads::default(),
            header: None,
            memo: Memo::default(),
            search_attributes: SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: time::Duration::seconds(10),
            retry_policy: None,
            conflict_policy: WorkflowIdConflictPolicy::Fail,
            reuse_policy: WorkflowIdReusePolicy::AllowDuplicate,
            deployment: None,
            build_id: build_id.map(|value| BuildId(value.to_string())),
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
            original_execution_run_id: None,
            continued_failure: None,
            last_completion_result: None,
            first_run_started_at: None,
            request: RequestContext {
                request_id: DomainRequestId(format!("seed-{workflow_id}")),
                caller_identity: Some("seed".to_string()),
                principal: None,
                received_at: now,
            },
            now,
            cron_schedule: None,
            reserved_poller_identity: None,
            eager_execution_accepted: false,
            inherited_versioning_info: None,
        })
        .await
        .expect("seed workflow");

    if start_first_wft {
        let poll = runtime
            .poll_workflow_task(
                QueueKey {
                    namespace_id,
                    task_queue: queue,
                    task_kind: TaskKind::Workflow,
                    deployment: None,
                    build_id: build_id.map(|value| BuildId(value.to_string())),
                },
                WorkerIdentity("worker".to_string()),
                Duration::from_millis(10),
            )
            .await
            .expect("poll workflow task");
        assert!(
            poll.is_some(),
            "seeded workflow should yield a workflow task"
        );
    }

    WorkflowExecutionRef {
        workflow_id: workflow_id.to_string(),
        run_id: Some(run_id.0.to_string()),
    }
}

async fn wait_for_state(
    store: Arc<BatchOperationStore>,
    namespace_id: tokeira_types::NamespaceId,
    job_id: &JobId,
    expected: BatchOperationState,
) {
    for _ in 0..100 {
        if let Ok(snapshot) = store.describe(namespace_id, job_id)
            && snapshot.state == expected
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for state {expected:?}");
}

#[tokio::test]
async fn start_batch_operation_creates_running_entry_and_duplicate_rejected() {
    let repo = Arc::new(InMemoryStore::default());
    let workflow = seed_workflow(repo.clone(), "wf-start", None, false).await;
    let runtime = Arc::new(RecordingRuntime::blocking());
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let headers = HeaderMap::new();

    service
        .start_batch_operation(
            &headers,
            StartBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: JobId("job-running".to_string()),
                reason: "batch reason".to_string(),
                visibility_query: None,
                executions: Some(vec![workflow]),
                max_operations_per_second: 10.0,
                operation_type: BatchOperationType::Cancel,
                operation_params: BatchOperationParams::Cancel {
                    identity: String::new(),
                },
            },
        )
        .await
        .expect("start batch");

    runtime.wait_started().await;

    let snapshot = service
        .describe_batch_operation(
            &headers,
            DescribeBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: JobId("job-running".to_string()),
            },
        )
        .await
        .expect("describe batch");
    assert_eq!(snapshot.state, BatchOperationState::Running);
    assert_eq!(snapshot.reason, "batch reason");
    assert_eq!(snapshot.identity, "root");

    let duplicate = service
        .start_batch_operation(
            &headers,
            StartBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: JobId("job-running".to_string()),
                reason: "other".to_string(),
                visibility_query: Some("WorkflowType = 'test'".to_string()),
                executions: None,
                max_operations_per_second: 1.0,
                operation_type: BatchOperationType::Cancel,
                operation_params: BatchOperationParams::Cancel {
                    identity: "caller".to_string(),
                },
            },
        )
        .await
        .expect_err("duplicate job id must fail");
    assert!(matches!(
        duplicate,
        tokeira_edge::EdgeError::BatchOperationAlreadyExists { .. }
    ));

    runtime.release();
    wait_for_state(
        service.batch_store(),
        tokeira_types::DEFAULT_NAMESPACE_ID,
        &JobId("job-running".to_string()),
        BatchOperationState::Completed,
    )
    .await;
}

#[tokio::test]
async fn stop_describe_and_list_handlers_work() {
    let repo = Arc::new(InMemoryStore::default());
    let workflow = seed_workflow(repo.clone(), "wf-stop", None, false).await;
    let runtime = Arc::new(RecordingRuntime::blocking());
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let headers = HeaderMap::new();
    let job_id = JobId("job-stop".to_string());

    service
        .start_batch_operation(
            &headers,
            StartBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: job_id.clone(),
                reason: "reason".to_string(),
                visibility_query: None,
                executions: Some(vec![workflow]),
                max_operations_per_second: 1.0,
                operation_type: BatchOperationType::Cancel,
                operation_params: BatchOperationParams::Cancel {
                    identity: "starter".to_string(),
                },
            },
        )
        .await
        .expect("start batch");

    runtime.wait_started().await;

    service
        .stop_batch_operation(
            &headers,
            StopBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: job_id.clone(),
                reason: "user stop".to_string(),
                identity: "operator".to_string(),
            },
        )
        .await
        .expect("stop batch");

    let described = service
        .describe_batch_operation(
            &headers,
            DescribeBatchOperationRequest {
                namespace: "default".to_string(),
                job_id: job_id.clone(),
            },
        )
        .await
        .expect("describe batch");
    assert_eq!(described.reason, "user stop");

    let (entries, _) = service
        .list_batch_operations(
            &headers,
            ListBatchOperationsRequest {
                namespace: "default".to_string(),
                page_size: 10,
                next_page_token: Vec::new(),
            },
        )
        .await
        .expect("list batches");
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].job_id, job_id);

    runtime.release();
    wait_for_state(
        service.batch_store(),
        tokeira_types::DEFAULT_NAMESPACE_ID,
        &job_id,
        BatchOperationState::Completed,
    )
    .await;
}

#[tokio::test]
async fn run_batch_operation_processes_explicit_executions_and_counts_progress() {
    let repo = Arc::new(InMemoryStore::default());
    let wf1 = seed_workflow(repo.clone(), "wf-explicit-1", None, false).await;
    let wf2 = seed_workflow(repo.clone(), "wf-explicit-2", None, false).await;
    let runtime = Arc::new(RecordingRuntime::default());
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let store = service.batch_store();
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let job_id = JobId("job-explicit".to_string());
    let cancellation = tokio_util::sync::CancellationToken::new();

    store
        .create(BatchOperationEntry {
            job_id: job_id.clone(),
            namespace_id,
            operation_type: BatchOperationType::Cancel,
            operation_params: BatchOperationParams::Cancel {
                identity: "starter".to_string(),
            },
            state: BatchOperationState::Running,
            start_time: time::OffsetDateTime::now_utc(),
            close_time: None,
            counters: Arc::new(BatchProgressCounters::default()),
            visibility_query: None,
            executions: Some(vec![wf1, wf2]),
            reason: "reason".to_string(),
            identity: "starter".to_string(),
            max_operations_per_second: 1000.0,
            cancellation_token: cancellation.clone(),
            stop_reason: None,
            stop_identity: None,
        })
        .expect("create batch");

    batch_engine::run_batch_operation(
        store.clone(),
        service,
        BatchDispatchContext {
            namespace_id,
            namespace_name: "default".to_string(),
            identity: "starter".to_string(),
            edge_context: edge_context(),
        },
        namespace_id,
        job_id.clone(),
        cancellation,
    )
    .await;

    let snapshot = store.describe(namespace_id, &job_id).expect("snapshot");
    assert_eq!(snapshot.state, BatchOperationState::Completed);
    assert_eq!(snapshot.total_operation_count, 2);
    assert_eq!(snapshot.complete_operation_count, 2);
    assert_eq!(snapshot.failure_operation_count, 0);
    assert_eq!(runtime.calls().await.len(), 2);
}

#[tokio::test]
async fn run_batch_operation_fails_on_visibility_error() {
    let repo = Arc::new(InMemoryStore::default());
    let visibility = Arc::new(ScriptedVisibility::from_responses(vec![Err(anyhow!(
        "visibility boom"
    ))]));
    let runtime = Arc::new(RecordingRuntime::default());
    let service = build_service(runtime, visibility, repo).await;
    let store = service.batch_store();
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let job_id = JobId("job-fail".to_string());
    let cancellation = tokio_util::sync::CancellationToken::new();

    store
        .create(BatchOperationEntry {
            job_id: job_id.clone(),
            namespace_id,
            operation_type: BatchOperationType::Signal,
            operation_params: BatchOperationParams::Signal {
                signal_name: "sig".to_string(),
                input: None,
                identity: "starter".to_string(),
            },
            state: BatchOperationState::Running,
            start_time: time::OffsetDateTime::now_utc(),
            close_time: None,
            counters: Arc::new(BatchProgressCounters::default()),
            visibility_query: Some("WorkflowType = 'test'".to_string()),
            executions: None,
            reason: "reason".to_string(),
            identity: "starter".to_string(),
            max_operations_per_second: 1.0,
            cancellation_token: cancellation.clone(),
            stop_reason: None,
            stop_identity: None,
        })
        .expect("create batch");

    batch_engine::run_batch_operation(
        store.clone(),
        service,
        BatchDispatchContext {
            namespace_id,
            namespace_name: "default".to_string(),
            identity: "starter".to_string(),
            edge_context: edge_context(),
        },
        namespace_id,
        job_id.clone(),
        cancellation,
    )
    .await;

    let snapshot = store.describe(namespace_id, &job_id).expect("snapshot");
    assert_eq!(snapshot.state, BatchOperationState::Failed);
}

#[tokio::test]
async fn run_batch_operation_stops_on_cancellation_without_rollback() {
    let repo = Arc::new(InMemoryStore::default());
    let wf1 = seed_workflow(repo.clone(), "wf-cancel-1", None, false).await;
    let wf2 = seed_workflow(repo.clone(), "wf-cancel-2", None, false).await;
    let runtime = Arc::new(RecordingRuntime::blocking());
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let store = service.batch_store();
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let job_id = JobId("job-cancel".to_string());
    let cancellation = tokio_util::sync::CancellationToken::new();

    store
        .create(BatchOperationEntry {
            job_id: job_id.clone(),
            namespace_id,
            operation_type: BatchOperationType::Cancel,
            operation_params: BatchOperationParams::Cancel {
                identity: "starter".to_string(),
            },
            state: BatchOperationState::Running,
            start_time: time::OffsetDateTime::now_utc(),
            close_time: None,
            counters: Arc::new(BatchProgressCounters::default()),
            visibility_query: None,
            executions: Some(vec![wf1, wf2]),
            reason: "reason".to_string(),
            identity: "starter".to_string(),
            max_operations_per_second: 1000.0,
            cancellation_token: cancellation.clone(),
            stop_reason: None,
            stop_identity: None,
        })
        .expect("create batch");

    let task = tokio::spawn(batch_engine::run_batch_operation(
        store.clone(),
        service,
        BatchDispatchContext {
            namespace_id,
            namespace_name: "default".to_string(),
            identity: "starter".to_string(),
            edge_context: edge_context(),
        },
        namespace_id,
        job_id.clone(),
        cancellation.clone(),
    ));

    runtime.wait_started().await;
    cancellation.cancel();
    runtime.release();
    task.await.expect("engine join");

    let snapshot = store.describe(namespace_id, &job_id).expect("snapshot");
    assert_eq!(snapshot.state, BatchOperationState::Completed);
    assert_eq!(snapshot.total_operation_count, 2);
    assert!(snapshot.complete_operation_count + snapshot.failure_operation_count <= 1);
}

#[tokio::test]
async fn run_batch_operation_uses_visibility_pagination() {
    let repo = Arc::new(InMemoryStore::default());
    let wf1 = seed_workflow(repo.clone(), "wf-page-1", None, false).await;
    let wf2 = seed_workflow(repo.clone(), "wf-page-2", None, false).await;
    let visibility = Arc::new(ScriptedVisibility::from_responses(vec![
        Ok(ListWorkflowExecutionsResponse {
            executions: vec![WorkflowExecutionSummary {
                namespace: "default".to_string(),
                workflow_id: wf1.workflow_id.clone(),
                run_id: RunId(uuid::Uuid::parse_str(wf1.run_id.as_deref().unwrap()).unwrap()),
                workflow_type: "test".to_string(),
                task_queue: "queue".to_string(),
                status: ExecutionStatus::Running,
                start_time: None,
                execution_time: None,
                close_time: None,
                history_length: 0,
                state_transition_count: 0,
                parent_workflow_id: None,
                parent_run_id: None,
                root_workflow_id: tokeira_types::WorkflowId(wf1.workflow_id.clone()),
                root_run_id: RunId(uuid::Uuid::parse_str(wf1.run_id.as_deref().unwrap()).unwrap()),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
            }],
            next_page_token: Some("page-2".to_string()),
        }),
        Ok(ListWorkflowExecutionsResponse {
            executions: vec![WorkflowExecutionSummary {
                namespace: "default".to_string(),
                workflow_id: wf2.workflow_id.clone(),
                run_id: RunId(uuid::Uuid::parse_str(wf2.run_id.as_deref().unwrap()).unwrap()),
                workflow_type: "test".to_string(),
                task_queue: "queue".to_string(),
                status: ExecutionStatus::Running,
                start_time: None,
                execution_time: None,
                close_time: None,
                history_length: 0,
                state_transition_count: 0,
                parent_workflow_id: None,
                parent_run_id: None,
                root_workflow_id: tokeira_types::WorkflowId(wf2.workflow_id.clone()),
                root_run_id: RunId(uuid::Uuid::parse_str(wf2.run_id.as_deref().unwrap()).unwrap()),
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
            }],
            next_page_token: None,
        }),
    ]));
    let runtime = Arc::new(RecordingRuntime::default());
    let service = build_service(runtime.clone(), visibility, repo).await;
    let store = service.batch_store();
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let job_id = JobId("job-pages".to_string());
    let cancellation = tokio_util::sync::CancellationToken::new();

    store
        .create(BatchOperationEntry {
            job_id: job_id.clone(),
            namespace_id,
            operation_type: BatchOperationType::Signal,
            operation_params: BatchOperationParams::Signal {
                signal_name: "sig".to_string(),
                input: None,
                identity: "starter".to_string(),
            },
            state: BatchOperationState::Running,
            start_time: time::OffsetDateTime::now_utc(),
            close_time: None,
            counters: Arc::new(BatchProgressCounters::default()),
            visibility_query: Some("WorkflowType = 'test'".to_string()),
            executions: None,
            reason: "reason".to_string(),
            identity: "starter".to_string(),
            max_operations_per_second: 1000.0,
            cancellation_token: cancellation.clone(),
            stop_reason: None,
            stop_identity: None,
        })
        .expect("create batch");

    batch_engine::run_batch_operation(
        store.clone(),
        service,
        BatchDispatchContext {
            namespace_id,
            namespace_name: "default".to_string(),
            identity: "starter".to_string(),
            edge_context: edge_context(),
        },
        namespace_id,
        job_id.clone(),
        cancellation,
    )
    .await;

    let snapshot = store.describe(namespace_id, &job_id).expect("snapshot");
    assert_eq!(snapshot.total_operation_count, 2);
    assert_eq!(runtime.calls().await.len(), 2);
}

#[tokio::test]
async fn run_batch_operation_dispatches_delete_and_reset() {
    let repo = Arc::new(InMemoryStore::default());
    let delete_wf = seed_workflow(repo.clone(), "wf-delete", None, false).await;
    let reset_wf = seed_workflow(repo.clone(), "wf-reset", None, true).await;
    let visibility = Arc::new(EmptyVisibilityApi);
    let runtime = Arc::new(RecordingRuntime::default());
    let service = build_service(runtime.clone(), visibility, repo).await;
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;

    let delete_job = JobId("job-delete".to_string());
    let delete_store = service.batch_store();
    let delete_token = tokio_util::sync::CancellationToken::new();
    delete_store
        .create(BatchOperationEntry {
            job_id: delete_job.clone(),
            namespace_id,
            operation_type: BatchOperationType::Delete,
            operation_params: BatchOperationParams::Delete {
                identity: "starter".to_string(),
            },
            state: BatchOperationState::Running,
            start_time: time::OffsetDateTime::now_utc(),
            close_time: None,
            counters: Arc::new(BatchProgressCounters::default()),
            visibility_query: None,
            executions: Some(vec![delete_wf]),
            reason: "reason".to_string(),
            identity: "starter".to_string(),
            max_operations_per_second: 1000.0,
            cancellation_token: delete_token.clone(),
            stop_reason: None,
            stop_identity: None,
        })
        .expect("create delete batch");

    batch_engine::run_batch_operation(
        delete_store.clone(),
        service.clone(),
        BatchDispatchContext {
            namespace_id,
            namespace_name: "default".to_string(),
            identity: "starter".to_string(),
            edge_context: edge_context(),
        },
        namespace_id,
        delete_job.clone(),
        delete_token,
    )
    .await;

    let reset_job = JobId("job-reset".to_string());
    let reset_token = tokio_util::sync::CancellationToken::new();
    let excluded = ResetReapplyExclusions {
        signal: true,
        nexus: true,
        ..Default::default()
    };
    delete_store
        .create(BatchOperationEntry {
            job_id: reset_job.clone(),
            namespace_id,
            operation_type: BatchOperationType::Reset,
            operation_params: BatchOperationParams::Reset {
                identity: "starter".to_string(),
                target: BatchResetTarget::FirstWorkflowTask,
                reason: "reset reason".to_string(),
                post_reset_overrides: Ok(vec![tokeira_runtime::BatchPostResetOverride {
                    change: tokeira_kernel::VersioningOverrideChange::Set(
                        tokeira_kernel::VersioningOverride::AutoUpgrade,
                    ),
                    checks_membership: false,
                }]),
                reapply_exclusions: Ok(excluded),
            },
            state: BatchOperationState::Running,
            start_time: time::OffsetDateTime::now_utc(),
            close_time: None,
            counters: Arc::new(BatchProgressCounters::default()),
            visibility_query: None,
            // The same execution twice: both resets carry one request id,
            // so the second deduplicates against the first.
            executions: Some(vec![reset_wf.clone(), reset_wf.clone()]),
            reason: "reason".to_string(),
            identity: "starter".to_string(),
            max_operations_per_second: 1000.0,
            cancellation_token: reset_token.clone(),
            stop_reason: None,
            stop_identity: None,
        })
        .expect("create reset batch");

    batch_engine::run_batch_operation(
        delete_store.clone(),
        service.clone(),
        BatchDispatchContext {
            namespace_id,
            namespace_name: "default".to_string(),
            identity: "starter".to_string(),
            edge_context: edge_context(),
        },
        namespace_id,
        reset_job.clone(),
        reset_token,
    )
    .await;

    let calls = runtime.calls().await;
    assert!(
        calls
            .iter()
            .any(|call| matches!(call, RecordedCall::Terminate { .. }))
    );
    // Each workflow's reset carries the batch's post-reset operations, as a
    // direct reset with the same operations does.
    assert!(calls.iter().any(|call| matches!(call, RecordedCall::Reset { fork_event_id, reason, post_reset_versioning_overrides, .. } if *fork_event_id > 0 && reason == "reset reason" && *post_reset_versioning_overrides == [tokeira_kernel::VersioningOverrideChange::Set(tokeira_kernel::VersioningOverride::AutoUpgrade)])));
    // Each reset forwards the batch's reapply settings and resets with the id
    // the batcher derives from the job and the listed execution.
    let expected_request_id = batch_engine::deterministic_request_id(
        "job-reset",
        &[
            "reset",
            &reset_wf.workflow_id,
            reset_wf.run_id.as_deref().unwrap_or_default(),
        ],
    );
    let resets: Vec<_> = calls
        .iter()
        .filter_map(|call| match call {
            RecordedCall::Reset {
                request_id,
                reapply_exclusions,
                ..
            } => Some((request_id.clone(), *reapply_exclusions)),
            _ => None,
        })
        .collect();
    assert_eq!(
        resets,
        [
            (expected_request_id.clone(), excluded),
            (expected_request_id, excluded),
        ]
    );
}

// The batcher's request id is the version 5 UUID of `job:part:...` in the
// nil namespace (service/worker/batcher/activities.go:605-615 @ v1.32.0).
// The expected ids are `uuid.uuid5(uuid.UUID(int=0), name)`, computed apart
// from this crate.
#[test]
fn deterministic_request_id_matches_the_batcher() {
    assert_eq!(
        batch_engine::deterministic_request_id("job", &["reset", "workflow-id", "run-id"]),
        "9e78d350-ac50-5576-9831-42d0410c5fe7"
    );
    assert_eq!(
        batch_engine::deterministic_request_id("job-reset", &["reset", "wf-reset", ""]),
        "929cb502-bde1-50d8-8c6e-d50611f62a2b"
    );
    // A name longer than one SHA-1 block.
    assert_eq!(
        batch_engine::deterministic_request_id(&"x".repeat(200), &[]),
        "bf1f4819-bdb3-5d7f-ab57-08f303afeb7c"
    );
    assert_ne!(
        batch_engine::deterministic_request_id("job-a", &["reset", "workflow-id", "run-id"]),
        batch_engine::deterministic_request_id("job-b", &["reset", "workflow-id", "run-id"])
    );
}

// A post-reset operation every reset refuses still starts the batch; each
// workflow's reset fails with it and no reset is made
// (service/worker/batcher/activities.go:739-750 @ v1.32.0).
#[tokio::test]
async fn batch_reset_fails_each_workflow_on_a_refused_post_reset_operation() {
    assert_batch_reset_refused(BatchOperationParams::Reset {
        identity: "starter".to_string(),
        target: BatchResetTarget::FirstWorkflowTask,
        reason: "reset reason".to_string(),
        post_reset_overrides: Err("must provide version if override is pinned.".to_string()),
        reapply_exclusions: Ok(ResetReapplyExclusions::default()),
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn batch_reset_fails_each_workflow_on_an_unknown_reapply_type() {
    assert_batch_reset_refused(BatchOperationParams::Reset {
        identity: "starter".to_string(),
        target: BatchResetTarget::FirstWorkflowTask,
        reason: "reset reason".to_string(),
        post_reset_overrides: Ok(Vec::new()),
        reapply_exclusions: Err("unknown reset reapply type: 42".to_string()),
    })
    .await;
}

async fn assert_batch_reset_refused(operation_params: BatchOperationParams) {
    let repo = Arc::new(InMemoryStore::default());
    let first = seed_workflow(repo.clone(), "wf-reset-a", None, true).await;
    let second = seed_workflow(repo.clone(), "wf-reset-b", None, true).await;
    let runtime = Arc::new(RecordingRuntime::default());
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let store = service.batch_store();
    let job_id = JobId("job-refused".to_string());
    let token = tokio_util::sync::CancellationToken::new();
    store
        .create(explicit_batch(
            &job_id,
            BatchOperationType::Reset,
            operation_params,
            vec![first, second],
            token.clone(),
        ))
        .expect("create reset batch");

    batch_engine::run_batch_operation(
        store.clone(),
        service.clone(),
        BatchDispatchContext {
            namespace_id,
            namespace_name: "default".to_string(),
            identity: "starter".to_string(),
            edge_context: edge_context(),
        },
        namespace_id,
        job_id.clone(),
        token,
    )
    .await;

    let snapshot = store.describe(namespace_id, &job_id).expect("snapshot");
    assert_eq!(snapshot.state, BatchOperationState::Completed);
    assert_eq!(snapshot.total_operation_count, 2);
    assert_eq!(snapshot.failure_operation_count, 2);
    assert_eq!(snapshot.complete_operation_count, 0);
    assert!(
        !runtime
            .calls()
            .await
            .iter()
            .any(|call| matches!(call, RecordedCall::Reset { .. }))
    );
}

#[test]
fn compute_sleep_duration_defaults_to_fifty_ops_per_second() {
    assert_eq!(
        batch_engine::compute_sleep_duration(0.0),
        Duration::from_millis(20)
    );
}

fn explicit_batch(
    job_id: &JobId,
    operation_type: BatchOperationType,
    operation_params: BatchOperationParams,
    executions: Vec<WorkflowExecutionRef>,
    cancellation: tokio_util::sync::CancellationToken,
) -> BatchOperationEntry {
    BatchOperationEntry {
        job_id: job_id.clone(),
        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
        operation_type,
        operation_params,
        state: BatchOperationState::Running,
        start_time: time::OffsetDateTime::now_utc(),
        close_time: None,
        counters: Arc::new(BatchProgressCounters::default()),
        visibility_query: None,
        executions: Some(executions),
        reason: "cleanup after deploy".to_string(),
        identity: "starter".to_string(),
        max_operations_per_second: 1000.0,
        cancellation_token: cancellation,
        stop_reason: None,
        stop_identity: None,
    }
}

fn dispatch_context() -> BatchDispatchContext {
    BatchDispatchContext {
        namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
        namespace_name: "default".to_string(),
        identity: "starter".to_string(),
        edge_context: edge_context(),
    }
}

/// A terminate batch sends its own reason to each workflow
/// (service/worker/batcher/activities.go:680-684 @ v1.32.0).
#[tokio::test]
async fn a_terminate_batch_sends_its_reason() {
    let repo = Arc::new(InMemoryStore::default());
    let workflow = seed_workflow(repo.clone(), "wf-terminate-reason", None, false).await;
    let runtime = Arc::new(RecordingRuntime::default());
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let store = service.batch_store();
    let job_id = JobId("job-terminate-reason".to_string());
    let cancellation = tokio_util::sync::CancellationToken::new();
    store
        .create(explicit_batch(
            &job_id,
            BatchOperationType::Terminate,
            BatchOperationParams::Terminate {
                details: None,
                identity: "starter".to_string(),
            },
            vec![workflow],
            cancellation.clone(),
        ))
        .expect("create batch");

    batch_engine::run_batch_operation(
        store,
        service,
        dispatch_context(),
        tokeira_types::DEFAULT_NAMESPACE_ID,
        job_id,
        cancellation,
    )
    .await;

    let calls = runtime.calls().await;
    assert!(matches!(
        calls.as_slice(),
        [RecordedCall::Terminate { reason, .. }] if reason == "cleanup after deploy"
    ));
}

/// A cancel batch sends no reason, as the SDK's `CancelWorkflow` builds its
/// request without one (service/worker/batcher/activities.go:687 @ v1.32.0;
/// internal/internal_workflow_client.go:2568-2582 at sdk v1.44.0).
#[tokio::test]
async fn a_cancel_batch_sends_no_reason() {
    let repo = Arc::new(InMemoryStore::default());
    let workflow = seed_workflow(repo.clone(), "wf-cancel-reason", None, false).await;
    let runtime = Arc::new(RecordingRuntime::default());
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let store = service.batch_store();
    let job_id = JobId("job-cancel-reason".to_string());
    let cancellation = tokio_util::sync::CancellationToken::new();
    store
        .create(explicit_batch(
            &job_id,
            BatchOperationType::Cancel,
            BatchOperationParams::Cancel {
                identity: "starter".to_string(),
            },
            vec![workflow],
            cancellation.clone(),
        ))
        .expect("create batch");

    batch_engine::run_batch_operation(
        store,
        service,
        dispatch_context(),
        tokeira_types::DEFAULT_NAMESPACE_ID,
        job_id,
        cancellation,
    )
    .await;

    let calls = runtime.calls().await;
    assert!(matches!(
        calls.as_slice(),
        [RecordedCall::Cancel { reason, .. }] if reason.is_empty()
    ));
}

/// An item whose run is deleted after the batch has found it is complete, like one
/// whose run was never there, and isn't tried again
/// (service/worker/batcher/activities.go:962-984 @ v1.32.0).
#[tokio::test]
async fn an_item_whose_run_was_deleted_is_complete() {
    let identity = || "starter".to_string();
    let target = ActivityControlTarget::All;
    let cases = [
        (
            BatchOperationType::Terminate,
            BatchOperationParams::Terminate {
                details: None,
                identity: identity(),
            },
        ),
        (
            BatchOperationType::Cancel,
            BatchOperationParams::Cancel {
                identity: identity(),
            },
        ),
        (
            BatchOperationType::Signal,
            BatchOperationParams::Signal {
                signal_name: "poke".to_string(),
                input: None,
                identity: identity(),
            },
        ),
        (
            BatchOperationType::Reset,
            BatchOperationParams::Reset {
                identity: identity(),
                target: BatchResetTarget::FirstWorkflowTask,
                reason: "reset".to_string(),
                post_reset_overrides: Ok(Vec::new()),
                reapply_exclusions: Ok(Default::default()),
            },
        ),
        (
            BatchOperationType::UpdateWorkflowExecutionOptions,
            BatchOperationParams::UpdateWorkflowExecutionOptions {
                identity: identity(),
                versioning_override: VersioningOverrideChange::Clear,
                priority: tokeira_runtime::BatchPriorityChange::Unchanged,
                faults: Default::default(),
            },
        ),
        (
            BatchOperationType::UnpauseActivity,
            BatchOperationParams::UnpauseActivity {
                identity: identity(),
                target: target.clone(),
                reset_attempts: false,
                reset_heartbeat: false,
                jitter: None,
            },
        ),
        (
            BatchOperationType::ResetActivity,
            BatchOperationParams::ResetActivity {
                identity: identity(),
                target: target.clone(),
                reset_heartbeat: false,
                keep_paused: false,
                jitter: None,
                restore_original_options: true,
            },
        ),
        (
            BatchOperationType::UpdateActivityOptions,
            BatchOperationParams::UpdateActivityOptions {
                identity: identity(),
                patch: tokeira_runtime::BatchActivityOptionsPatch {
                    target,
                    task_queue: tokeira_kernel::FieldChange::Unchanged,
                    schedule_to_close_timeout: tokeira_kernel::FieldChange::Unchanged,
                    schedule_to_start_timeout: tokeira_kernel::FieldChange::Unchanged,
                    start_to_close_timeout: tokeira_kernel::FieldChange::Unchanged,
                    heartbeat_timeout: tokeira_kernel::FieldChange::Unchanged,
                    retry_policy: Default::default(),
                    priority: tokeira_kernel::ActivityPriorityPatch::Unchanged,
                    restore_original_options: true,
                },
            },
        ),
    ];
    for (operation_type, operation_params) in cases {
        let repo = Arc::new(InMemoryStore::default());
        let workflow = seed_workflow(repo.clone(), "wf-deleted", None, true).await;
        let runtime = Arc::new(RecordingRuntime {
            deletes_runs: true,
            ..Default::default()
        });
        let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
        let store = service.batch_store();
        let job_id = JobId("job-deleted".to_string());
        let cancellation = tokio_util::sync::CancellationToken::new();
        store
            .create(explicit_batch(
                &job_id,
                operation_type,
                operation_params,
                vec![workflow],
                cancellation.clone(),
            ))
            .expect("create batch");

        batch_engine::run_batch_operation(
            store.clone(),
            service,
            dispatch_context(),
            tokeira_types::DEFAULT_NAMESPACE_ID,
            job_id.clone(),
            cancellation,
        )
        .await;

        let snapshot = store
            .describe(tokeira_types::DEFAULT_NAMESPACE_ID, &job_id)
            .expect("snapshot");
        assert_eq!(snapshot.complete_operation_count, 1, "{operation_type:?}");
        assert_eq!(snapshot.failure_operation_count, 0, "{operation_type:?}");
        assert!(runtime.calls().await.len() <= 1, "{operation_type:?}");
    }
}

/// A signal refused as busy is retried in place, every attempt with the job's
/// one request ID, and the item counts once as complete
/// (service/worker/batcher/activities.go:608-615, 886-930 @ v1.32.0).
#[tokio::test]
async fn a_busy_signal_is_retried_with_the_same_request_id() {
    let repo = Arc::new(InMemoryStore::default());
    let workflow = seed_workflow(repo.clone(), "wf-busy-signal", None, false).await;
    let runtime = Arc::new(RecordingRuntime {
        busy_signals: std::sync::atomic::AtomicUsize::new(3),
        ..Default::default()
    });
    let service = build_service(runtime.clone(), Arc::new(EmptyVisibilityApi), repo).await;
    let store = service.batch_store();
    let job_id = JobId("job-busy-signal".to_string());
    let cancellation = tokio_util::sync::CancellationToken::new();
    store
        .create(explicit_batch(
            &job_id,
            BatchOperationType::Signal,
            BatchOperationParams::Signal {
                signal_name: "poke".to_string(),
                input: None,
                identity: "starter".to_string(),
            },
            vec![workflow],
            cancellation.clone(),
        ))
        .expect("create batch");

    batch_engine::run_batch_operation(
        store.clone(),
        service,
        dispatch_context(),
        tokeira_types::DEFAULT_NAMESPACE_ID,
        job_id.clone(),
        cancellation,
    )
    .await;

    let snapshot = store
        .describe(tokeira_types::DEFAULT_NAMESPACE_ID, &job_id)
        .expect("snapshot");
    assert_eq!(snapshot.complete_operation_count, 1);
    assert_eq!(snapshot.failure_operation_count, 0);
    let request_ids: Vec<_> = runtime
        .calls()
        .await
        .into_iter()
        .map(|call| match call {
            RecordedCall::Signal { request_id, .. } => request_id,
            other => panic!("expected a signal, got {other:?}"),
        })
        .collect();
    assert_eq!(request_ids, vec!["req-batch".to_string(); 4]);
}
