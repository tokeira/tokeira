//! Nodes over one store, with a time that tokio's paused clock drives.

use std::{
    collections::{BTreeMap, HashMap, VecDeque},
    fmt,
    ops::Bound,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use time::OffsetDateTime;
use tokeira_clock::Clock;
use tokeira_edge::{
    BatchHost, EdgeInterceptors, EdgeRouter, InMemoryExecutionResolver, InMemoryNamespaceCache,
    InMemoryOperatorApi, ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse,
    LocalOnlyRouter, LongPollGate, NamespaceCache, PendingQueryStore, PollerRegistry,
    ResolvedNamespace, VisibilityApi, WorkflowExecutionSummary, WorkflowService,
    grpc::workflow_service::WorkflowServiceGrpc,
};
use tokeira_kernel::{
    ResetRequest, StartRequest, VersioningBehavior, WorkerVersionStamp, WorkflowIdConflictPolicy,
    WorkflowIdReusePolicy, WorkflowTaskCompletedRequest, WorkflowTaskWorkerVersion,
};
use tokeira_proto::{
    public::temporal::api::{
        batch::v1 as batch,
        common::v1::{Payload as WirePayload, Payloads as WirePayloads, WorkflowExecution},
        enums::v1::BatchOperationState as WireState,
        schedule::v1::{Schedule, ScheduleAction, schedule_action::Action},
        workflow::v1::NewWorkflowExecutionInfo,
    },
    workflowservice::{
        self as wire, start_batch_operation_request::Operation,
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_runtime::{
    BufferedQueryRegistry, InMemoryBroker, LaneConfig, RuntimeShutdownHandle, ScheduleStore,
    StartedWorkflowTask, TimerScannerConfig, TokeiraRuntime, WorkerRegistry,
    WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{
    BatchOperationKey, BatchOperationRepository, InMemoryStore, StoredBatchOperation,
};
use tokeira_types::{
    DEFAULT_NAMESPACE_ID, ExecutionRef, ExecutionStatus, Memo, Payloads, QueueKey, RequestContext,
    RequestId, RunId, RunKey, SearchAttributes, TaskKind, TaskQueueName, WorkerIdentity,
    WorkflowId, WorkflowType,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Status};

use super::recording_runtime::{RecordedCall, RecordingRuntime};

/// The store's and the services' time, which moves with tokio's.
#[derive(Debug)]
struct TokioClock(Instant);

impl Clock for TokioClock {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("a valid time") + self.0.elapsed()
    }
}

/// The open workflows, in the order of their IDs. A page ends with the ID of its last
/// workflow as its token, so what closes in between leaves no gap.
#[derive(Default)]
pub(crate) struct OpenWorkflows {
    open: Mutex<BTreeMap<String, RunId>>,
    pub(crate) page: AtomicUsize,
    /// Answers given before any other, to counts and lists alike.
    pub(crate) errors: Mutex<VecDeque<anyhow::Error>>,
    /// The query and the token of each list.
    pub(crate) lists: Mutex<Vec<(Option<String>, Option<String>)>>,
    /// How many deleted runs were reported.
    pub(crate) deleted: AtomicUsize,
}

impl OpenWorkflows {
    pub(crate) fn close(&self, workflow_id: &str) {
        self.open
            .lock()
            .expect("no test panics with this lock")
            .remove(workflow_id);
    }

    fn fail(&self) -> Result<()> {
        self.errors
            .lock()
            .expect("no test panics with this lock")
            .pop_front()
            .map_or(Ok(()), Err)
    }
}

#[async_trait]
impl VisibilityApi for OpenWorkflows {
    async fn list_workflows(
        &self,
        req: ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse> {
        self.lists
            .lock()
            .expect("no test panics with this lock")
            .push((req.query, req.next_page_token.clone()));
        self.fail()?;
        let after = req
            .next_page_token
            .map_or(Bound::Unbounded, Bound::Excluded);
        let size = req.page_size.min(self.page.load(Ordering::Relaxed));
        let executions: Vec<_> = self
            .open
            .lock()
            .expect("no test panics with this lock")
            .range((after, Bound::Unbounded))
            .take(size)
            .map(|(workflow_id, run_id)| WorkflowExecutionSummary {
                namespace: "default".to_owned(),
                workflow_id: workflow_id.clone(),
                run_id: *run_id,
                workflow_type: "test".to_owned(),
                task_queue: "queue".to_owned(),
                status: ExecutionStatus::Running,
                start_time: None,
                execution_time: None,
                close_time: None,
                history_length: 0,
                state_transition_count: 0,
                parent_workflow_id: None,
                parent_run_id: None,
                root_workflow_id: WorkflowId(workflow_id.clone()),
                root_run_id: *run_id,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
            })
            .collect();
        let next_page_token = (executions.len() == size)
            .then(|| executions.last().map(|last| last.workflow_id.clone()))
            .flatten();
        Ok(ListWorkflowExecutionsResponse {
            executions,
            next_page_token,
        })
    }

    async fn count_workflows(
        &self,
        _req: tokeira_edge::CountWorkflowExecutionsRequest,
    ) -> Result<tokeira_edge::CountWorkflowExecutionsResponse> {
        self.fail()?;
        Ok(tokeira_edge::CountWorkflowExecutionsResponse {
            total_count: self
                .open
                .lock()
                .expect("no test panics with this lock")
                .len() as i64,
            groups: Vec::new(),
        })
    }

    async fn list_activities(
        &self,
        _archetype_id: tokeira_types::ArchetypeId,
        _req: tokeira_edge::ListActivityExecutionsRequest,
    ) -> Result<tokeira_edge::ListActivityExecutionsResponse> {
        unreachable!("batches list workflows")
    }

    async fn count_activities(
        &self,
        _archetype_id: tokeira_types::ArchetypeId,
        _req: tokeira_edge::CountActivityExecutionsRequest,
    ) -> Result<tokeira_edge::CountActivityExecutionsResponse> {
        unreachable!("batches count workflows")
    }

    async fn apply_deletion(&self, _tombstone: tokeira_storage::ProjectionRecord) -> Result<()> {
        self.deleted.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

/// What the nodes of a cluster share.
pub(crate) struct Cluster {
    pub(crate) store: Arc<InMemoryStore>,
    pub(crate) visibility: Arc<OpenWorkflows>,
    clock: Arc<TokioClock>,
    seeded: Mutex<HashMap<RunKey, String>>,
}

impl Cluster {
    pub(crate) fn new() -> Self {
        let clock = Arc::new(TokioClock(Instant::now()));
        let visibility = OpenWorkflows::default();
        visibility.page.store(usize::MAX, Ordering::Relaxed);
        Self {
            store: Arc::new(InMemoryStore::default().with_clock(clock.clone())),
            visibility: Arc::new(visibility),
            clock,
            seeded: Mutex::default(),
        }
    }

    /// A cluster with `count` open workflows, `wf-0000` and so on.
    pub(crate) async fn with_workflows(count: usize) -> (Self, Vec<WorkflowExecution>) {
        let cluster = Self::new();
        let workflows = cluster.seed("wf", count, false).await;
        (cluster, workflows)
    }

    /// Start `count` workflows, and begin the first workflow task of each if a reset
    /// is to find one.
    pub(crate) async fn seed(
        &self,
        prefix: &str,
        count: usize,
        task: bool,
    ) -> Vec<WorkflowExecution> {
        let runtime = self.runtime();
        let mut seeded = Vec::new();
        for index in 0..count {
            let workflow_id = format!("{prefix}-{index:04}");
            let request = start_request(&workflow_id, self.clock.now());
            let (run_key, run_id) = (request.run_key, request.run_id);
            runtime
                .start_workflow_with_policy(request)
                .await
                .expect("seed workflow");
            if task {
                begin_task(&runtime).await;
            }
            self.seeded
                .lock()
                .expect("no test panics with this lock")
                .insert(run_key, workflow_id.clone());
            self.visibility
                .open
                .lock()
                .expect("no test panics with this lock")
                .insert(workflow_id.clone(), run_id);
            seeded.push(WorkflowExecution {
                workflow_id,
                run_id: run_id.0.to_string(),
            });
        }
        seeded
    }

    /// Start one workflow, and let a worker of `build_id` complete its first task. The
    /// event of that completion is [`FIRST_COMPLETION`].
    pub(crate) async fn seed_build(&self, build_id: &str) -> WorkflowExecution {
        let runtime = self.runtime();
        let request = start_request("built", self.clock.now());
        let run = WorkflowExecution {
            workflow_id: request.workflow_id.0.clone(),
            run_id: request.run_id.0.to_string(),
        };
        runtime
            .start_workflow_with_policy(request)
            .await
            .expect("seed workflow");
        let task = begin_task(&runtime).await;
        let stamp = WorkerVersionStamp {
            build_id: build_id.to_owned(),
            use_versioning: false,
        };
        runtime
            .complete_workflow_task(WorkflowTaskCompletedRequest {
                client_discards_speculative_with_events: false,
                token: task.token,
                identity: WorkerIdentity("worker".to_owned()),
                sdk_metadata: None,
                metering_metadata: None,
                worker_version: Some(WorkflowTaskWorkerVersion {
                    stamp: Some(stamp),
                    ..Default::default()
                }),
                versioning_behavior: VersioningBehavior::Unspecified,
                deployment_version: None,
                worker_deployment_name: None,
                sticky: None,
                commands: Vec::new(),
                eager_activities: Default::default(),
                inline_workflow_task: None,
                heartbeat: Default::default(),
                force_new_workflow_task: false,
                limits: Default::default(),
                delivered_update_ids: Vec::new(),
                request: RequestContext::unattributed(self.clock.now()),
                now: self.clock.now(),
                command_annotations: Default::default(),
                command_sizes: Vec::new(),
            })
            .await
            .expect("complete workflow task");
        run
    }

    /// Reset `run` to its [`FIRST_COMPLETION`], which gives the workflow a new current run.
    pub(crate) async fn reset(&self, run: &WorkflowExecution) {
        let run_id = run.run_id.parse().expect("a seeded run has a valid ID");
        let execution = ExecutionRef {
            namespace_id: DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId(run.workflow_id.clone()),
            run_id: Some(RunId(run_id)),
        };
        let request = ResetRequest {
            fork_event_id: FIRST_COMPLETION,
            new_run_id: RunId::new(),
            reapply_exclude_signal: false,
            reapply_exclude_update: false,
            reapply_exclude_nexus: false,
            reapply_exclude_all: false,
            post_reset_options: Vec::new(),
            expected_current_run_key: None,
            reason: "reset".to_owned(),
            request: RequestContext::unattributed(self.clock.now()),
            now: self.clock.now(),
        };
        self.runtime()
            .reset_workflow(execution, request)
            .await
            .expect("reset workflow");
    }

    fn runtime(&self) -> TokeiraRuntime<InMemoryStore> {
        TokeiraRuntime::new(
            self.store.clone(),
            4,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
    }

    pub(crate) async fn node(&self, name: &str, runtime: RecordingRuntime) -> Node {
        self.node_with(name, runtime, Arc::new(LocalOnlyRouter), |host| host)
            .await
    }

    pub(crate) async fn node_with(
        &self,
        name: &str,
        runtime: RecordingRuntime,
        router: Arc<dyn EdgeRouter>,
        configure: impl FnOnce(BatchHost) -> BatchHost,
    ) -> Node {
        let tasks = RuntimeShutdownHandle::new();
        let host = BatchHost::new(self.store.clone(), name, tasks.clone());
        self.node_of(configure(host), tasks, runtime, router).await
    }

    pub(crate) async fn node_of(
        &self,
        host: BatchHost,
        tasks: RuntimeShutdownHandle,
        runtime: RecordingRuntime,
        router: Arc<dyn EdgeRouter>,
    ) -> Node {
        self.node_with_stores(host, ScheduleStore::default(), tasks, runtime, router)
            .await
    }

    async fn node_with_stores(
        &self,
        host: BatchHost,
        schedules: ScheduleStore,
        tasks: RuntimeShutdownHandle,
        runtime: RecordingRuntime,
        router: Arc<dyn EdgeRouter>,
    ) -> Node {
        let runtime = Arc::new(runtime);
        let batches = Arc::new(host);
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .expect("namespace insert");
        let interceptors =
            EdgeInterceptors::permissive(namespaces.clone()).with_clock(self.clock.clone());
        let service =
            WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
                runtime.clone(),
                Arc::new(InMemoryExecutionResolver::new()),
                self.visibility.clone(),
                self.store.clone(),
                Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
                namespaces,
                Arc::new(interceptors),
                PollerRegistry::default(),
                PendingQueryStore::default(),
                BufferedQueryRegistry::default(),
                InMemoryBroker::default(),
                tokeira_runtime::NexusTaskBroker::default(),
                LongPollGate::new(None),
                router,
                tokeira_edge::HistoryWaitRegistry::default(),
                WorkerRegistry::default(),
                Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
                Arc::new(schedules),
                Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
                batches.clone(),
            );
        Node {
            runtime,
            batches,
            grpc: WorkflowServiceGrpc::new(service.clone()),
            service,
            tasks,
            sweep: CancellationToken::new(),
        }
    }

    pub(crate) fn now(&self) -> OffsetDateTime {
        self.clock.now()
    }

    pub(crate) async fn stored(&self, job_id: &str) -> Option<StoredBatchOperation> {
        self.store
            .load_batch_operation(&key(job_id))
            .await
            .expect("load")
    }

    /// The workflow of each call, and the request ID it was signalled with.
    pub(crate) fn signalled(&self, runtime: &RecordingRuntime) -> Vec<(String, String)> {
        let seeded = self.seeded.lock().expect("no test panics with this lock");
        runtime
            .calls()
            .into_iter()
            .map(|call| match call {
                RecordedCall::Signal {
                    run_key,
                    request_id,
                    ..
                } => (seeded[&run_key].clone(), request_id),
                other => panic!("expected a signal, got {other:?}"),
            })
            .collect()
    }

    /// The workflow of each call.
    pub(crate) fn touched(&self, runtime: &RecordingRuntime) -> Vec<String> {
        let calls = self.signalled(runtime);
        calls
            .into_iter()
            .map(|(workflow_id, _)| workflow_id)
            .collect()
    }
}

/// The event of the first workflow task's completion, after the start and the task's
/// schedule and start.
pub(crate) const FIRST_COMPLETION: i64 = 4;

/// Begin the workflow task that is next on the queue of the seeded workflows.
async fn begin_task(runtime: &TokeiraRuntime<InMemoryStore>) -> StartedWorkflowTask {
    let queue = QueueKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        task_queue: TaskQueueName("queue".to_owned()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let worker = WorkerIdentity("worker".to_owned());
    runtime
        .poll_workflow_task(queue, worker, Duration::from_secs(1))
        .await
        .expect("poll workflow task")
        .expect("a seeded workflow has a workflow task")
}

pub(crate) struct Node {
    pub(crate) runtime: Arc<RecordingRuntime>,
    pub(crate) batches: Arc<BatchHost>,
    pub(crate) service: WorkflowService,
    pub(crate) grpc: WorkflowServiceGrpc,
    pub(crate) tasks: RuntimeShutdownHandle,
    sweep: CancellationToken,
}

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.batches.fmt(f)
    }
}

impl Node {
    pub(crate) async fn start(
        &self,
        request: wire::StartBatchOperationRequest,
    ) -> Result<(), Status> {
        let started = self.grpc.start_batch_operation(Request::new(request));
        started.await.map(drop)
    }

    pub(crate) async fn stop(&self, job_id: &str) -> Result<(), Status> {
        let request = wire::StopBatchOperationRequest {
            namespace: "default".to_owned(),
            job_id: job_id.to_owned(),
            reason: "user stop".to_owned(),
            identity: "operator".to_owned(),
        };
        let stopped = self.grpc.stop_batch_operation(Request::new(request));
        stopped.await.map(drop)
    }

    pub(crate) async fn describe(
        &self,
        job_id: &str,
    ) -> Result<wire::DescribeBatchOperationResponse, Status> {
        let request = wire::DescribeBatchOperationRequest {
            namespace: "default".to_owned(),
            job_id: job_id.to_owned(),
        };
        let described = self.grpc.describe_batch_operation(Request::new(request));
        described.await.map(tonic::Response::into_inner)
    }

    /// The state of a batch with its total, completed and failed targets.
    pub(crate) async fn progress(&self, job_id: &str) -> (WireState, i64, i64, i64) {
        let batch = self.describe(job_id).await.expect("describe");
        (
            batch.state(),
            batch.total_operation_count,
            batch.complete_operation_count,
            batch.failure_operation_count,
        )
    }

    pub(crate) async fn list(&self) -> Vec<batch::BatchOperationInfo> {
        let request = wire::ListBatchOperationsRequest {
            namespace: "default".to_owned(),
            ..Default::default()
        };
        let listed = self.grpc.list_batch_operations(Request::new(request));
        listed.await.expect("list").into_inner().operation_info
    }

    /// Look after batches in the background, until [`Self::finish`].
    pub(crate) fn sweep(&self) {
        let sweep = self
            .batches
            .clone()
            .sweep(self.service.clone(), self.sweep.clone());
        // As the engine starts it. A hook on the store needs the name of the calling task.
        let _sweep = self.tasks.spawn(sweep);
    }

    /// Wait until this node works no batch any more.
    pub(crate) async fn finish(&self) {
        self.sweep.cancel();
        self.tasks.close_registration();
        self.tasks
            .wait(std::time::Instant::now() + Duration::from_secs(24 * 3600))
            .await
            .expect("the batches of this node end");
    }

    /// Shut down, and let the calls on their way end.
    pub(crate) async fn shut_down(&self) {
        self.tasks.begin_shutdown();
        self.runtime.open();
        self.finish().await;
    }
}

pub(crate) fn key(job_id: &str) -> BatchOperationKey {
    BatchOperationKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        job_id: job_id.to_owned(),
    }
}

pub(crate) fn request(job_id: &str, operation: Operation) -> wire::StartBatchOperationRequest {
    wire::StartBatchOperationRequest {
        namespace: "default".to_owned(),
        job_id: job_id.to_owned(),
        reason: "cleanup after deploy".to_owned(),
        operation: Some(operation),
        ..Default::default()
    }
}

/// A batch that applies `operation` to `targets`.
pub(crate) fn listed(
    job_id: &str,
    operation: Operation,
    targets: Vec<WorkflowExecution>,
) -> wire::StartBatchOperationRequest {
    #[expect(deprecated, reason = "the field that every client sends")]
    wire::StartBatchOperationRequest {
        executions: targets,
        ..request(job_id, operation)
    }
}

/// A batch that applies `operation` to every open workflow.
pub(crate) fn queried(job_id: &str, operation: Operation) -> wire::StartBatchOperationRequest {
    wire::StartBatchOperationRequest {
        visibility_query: "WorkflowType = 'test'".to_owned(),
        ..request(job_id, operation)
    }
}

pub(crate) fn signal() -> Operation {
    signal_with(Vec::new())
}

pub(crate) fn signal_with(data: Vec<u8>) -> Operation {
    Operation::SignalOperation(batch::BatchOperationSignal {
        signal: "poke".to_owned(),
        input: Some(WirePayloads {
            payloads: vec![WirePayload {
                data,
                ..Default::default()
            }],
        }),
        identity: "starter".to_owned(),
        ..Default::default()
    })
}

fn start_request(workflow_id: &str, now: OffsetDateTime) -> StartRequest {
    let run_id = RunId::new();
    let id = WorkflowId(workflow_id.to_owned());
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(DEFAULT_NAMESPACE_ID, &id, run_id),
        namespace_id: DEFAULT_NAMESPACE_ID,
        workflow_id: id,
        run_id,
        workflow_type: WorkflowType("test".to_owned()),
        task_queue: TaskQueueName("queue".to_owned()),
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
        original_execution_run_id: None,
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: RequestContext {
            request_id: RequestId(format!("seed-{workflow_id}")),
            caller_identity: Some("seed".to_owned()),
            principal: None,
            received_at: now,
        },
        now,
        cron_schedule: None,
        reserved_poller_identity: None,
        eager_execution_accepted: false,
        inherited_versioning_info: None,
    }
}

#[tokio::test(start_paused = true)]
async fn local_batches_and_schedules_never_enter_the_shared_lists() {
    let (cluster, targets) = Cluster::with_workflows(1).await;
    let process = |name: &'static str, local: bool| {
        let tasks = RuntimeShutdownHandle::new();
        // A private repository models the two process-local maps in
        // batch.rs and schedule.rs at v0.9.1. All nodes see the same runs.
        let jobs = if local {
            Arc::new(InMemoryStore::default())
        } else {
            cluster.store.clone()
        };
        cluster.node_with_stores(
            BatchHost::new(jobs.clone(), name, tasks.clone()),
            ScheduleStore::new(jobs, name, false, tasks.clone()),
            tasks,
            RecordingRuntime::default(),
            Arc::new(LocalOnlyRouter),
        )
    };
    async fn fill(node: &Node, name: &str, targets: &[WorkflowExecution]) {
        node.start(listed(name, signal(), targets.to_vec()))
            .await
            .unwrap();
        let schedule = Schedule {
            spec: Some(Default::default()),
            action: Some(ScheduleAction {
                action: Some(Action::StartWorkflow(NewWorkflowExecutionInfo {
                    workflow_id: format!("scheduled-{name}"),
                    workflow_type: Some(tokeira_proto::common::WorkflowType {
                        name: "test".into(),
                    }),
                    task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                        name: "queue".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })),
            }),
            ..Default::default()
        };
        node.grpc
            .create_schedule(Request::new(wire::CreateScheduleRequest {
                namespace: "default".into(),
                schedule_id: name.into(),
                request_id: name.into(),
                schedule: Some(schedule),
                ..Default::default()
            }))
            .await
            .unwrap();
    }
    async fn check(node: &Node, expected: &[&str]) {
        let batches = node.list().await;
        let schedules = node
            .grpc
            .list_schedules(Request::new(wire::ListSchedulesRequest {
                namespace: "default".into(),
                maximum_page_size: 10,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner()
            .schedules;
        assert_eq!(
            batches
                .iter()
                .map(|b| b.job_id.as_str())
                .collect::<Vec<_>>(),
            expected
        );
        assert_eq!(
            schedules
                .iter()
                .map(|s| s.schedule_id.as_str())
                .collect::<Vec<_>>(),
            expected
        );
    }
    let old = process("old", true).await;
    fill(&old, "local", &targets).await;
    check(&old, &["local"]).await;
    let new = process("new", false).await;
    check(&new, &[]).await;
    fill(&new, "shared", &targets).await;
    check(&old, &["local"]).await;
    check(&new, &["shared"]).await;
    old.shut_down().await;
    new.shut_down().await;
    let replacement = process("replacement", false).await;
    check(&replacement, &["shared"]).await;
    replacement.shut_down().await;
}
