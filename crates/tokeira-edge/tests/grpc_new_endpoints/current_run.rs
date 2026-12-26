//! Exercise current-run selection across a real, committed continue-as-new.
//! Only the caller parks. The worker completes through the same serving graph.

use super::*;
use std::{
    sync::{Mutex, atomic::AtomicI64},
    time::Duration,
};
use tokeira_edge::{BatchHost, grpc::admin_service::AdminServiceGrpc};
use tokeira_kernel::{HistoryEventKind, WorkflowState};
use tokeira_proto::{
    adminservice::{DescribeMutableStateRequest, admin_service_server::AdminService as _},
    public::temporal::api::update::v1 as update,
};
use tokeira_runtime::{
    RuntimeShutdownHandle, construction::RuntimeConstruction, manual::RuntimePass,
};
use tokeira_storage::test_hooks::{
    ResourceKey, StoreCall, StoreCompletion, StoreDecision, StoreHook, TaskKey, in_task,
    repository::HookedRepository,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, ExecutionStatus, RunKey};

/// The build of the fixture's worker.
const BUILD: &str = "build";

#[derive(Debug, Default)]
struct Clock(AtomicI64);

impl tokeira_clock::Clock for Clock {
    fn now(&self) -> time::OffsetDateTime {
        time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(self.0.load(Ordering::SeqCst))
    }
}

#[derive(Debug, Default)]
struct Gate {
    pauses: AtomicUsize,
    method: Mutex<Option<&'static str>>,
    resolution_reads: AtomicUsize,
    lookups: Mutex<Vec<tokio::time::Instant>>,
    checked: Notify,
    resolved: Notify,
    resume: Notify,
}

/// Whether the caller made the store call, or a batch that it started.
fn by_caller(call: &StoreCall) -> bool {
    call.key.task.0.first() == TaskKey::root("caller").0.first()
}

#[async_trait]
impl StoreHook for Gate {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if by_caller(call)
            && call.method == self.method.lock().unwrap().unwrap_or("load_run")
            && (call.method != "resolve_execution"
                || call
                    .resources
                    .iter()
                    .any(|r| matches!(r, ResourceKey::Run(_))))
            && self
                .pauses
                .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                    left.checked_sub(1)
                })
                .is_ok()
        {
            self.resolved.notify_one();
            self.resume.notified().await;
        }
        StoreDecision::Apply
    }

    fn after(&self, call: &StoreCall, _: &StoreCompletion) {
        if !by_caller(call) {
            return;
        }
        if matches!(
            call.method.as_str(),
            "lookup_run" | "find_latest_run" | "resolve_execution"
        ) {
            self.resolution_reads.fetch_add(1, Ordering::SeqCst);
        }
        if call.method == "lookup_run" {
            self.lookups
                .lock()
                .unwrap()
                .push(tokio::time::Instant::now());
            self.checked.notify_one();
        }
    }
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

struct Fixture {
    store: Arc<InMemoryStore>,
    grpc: WorkflowServiceGrpc,
    admin: AdminServiceGrpc,
    outbound: tokio::sync::Mutex<RuntimePass<HookedRepository<Arc<InMemoryStore>>>>,
    gate: Arc<Gate>,
    clock: Arc<Clock>,
    tasks: RuntimeShutdownHandle,
    /// The batches that this node works.
    batches: RuntimeShutdownHandle,
    first: RunKey,
    first_id: String,
}

impl Fixture {
    async fn start() -> Self {
        let tasks = RuntimeShutdownHandle::manual();
        let gate = Arc::new(Gate::default());
        let clock = Arc::new(Clock::default());
        let store = Arc::new(InMemoryStore::default());
        let repo = Arc::new(HookedRepository::new(store.clone(), gate.clone()));
        let runtime = Arc::new(TokeiraRuntime::new_with_construction(
            repo.clone(),
            2,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
            Default::default(),
            Default::default(),
            Default::default(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            Default::default(),
            1,
            "owner".into(),
            String::new(),
            true,
            None,
            clock.clone(),
            RuntimeConstruction::manual(Arc::new(tokeira_types::RandomIdentities), tasks.clone()),
        ));
        let cache = Arc::new(InMemoryNamespaceCache::new());
        cache.insert(ResolvedNamespace::default()).await.unwrap();
        let broker = runtime.broker();
        let outbound = tokio::sync::Mutex::new(runtime.manual_passes().outbound);
        // Its tasks pass on whose they are, so that the gate can hold a batch.
        let batches = RuntimeShutdownHandle::manual();
        let host = BatchHost::new(store.clone(), "owner", batches.clone());
        let service =
            WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
                Arc::new(RuntimeAdapter::new(runtime)),
                Arc::new(StoreExecutionResolver::new(
                    repo.clone(),
                    DEFAULT_NAMESPACE_ID,
                )),
                Arc::new(EmptyVisibilityApi),
                repo,
                Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
                cache.clone(),
                Arc::new(EdgeInterceptors::permissive(cache).with_clock(clock.clone())),
                PollerRegistry::default(),
                PendingQueryStore::default(),
                Default::default(),
                broker,
                Default::default(),
                LongPollGate::new(None),
                Arc::new(LocalOnlyRouter),
                Default::default(),
                WorkerRegistry::default(),
                Arc::new(tokeira_runtime::InMemoryHeartbeatStore::default()),
                Arc::default(),
                Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
                Arc::new(host),
            )
            .with_workflow_pause_gate(true);
        let admin = AdminServiceGrpc::new(service.clone());
        let grpc = WorkflowServiceGrpc::new(service);
        let first_id = grpc
            .start_workflow_execution(Request::new(start_request(WORKFLOW)))
            .await
            .unwrap()
            .into_inner()
            .run_id;
        let first = store
            .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(WORKFLOW.into()))
            .await
            .unwrap()
            .unwrap();
        Self {
            store,
            grpc,
            admin,
            outbound,
            gate,
            clock,
            tasks,
            batches,
            first,
            first_id,
        }
    }

    /// Apply `operation` in a batch that lists the workflow without a run ID, and wait for its
    /// end. Returns whether the batch counts it as done.
    async fn batch(&self, operation: BatchOperation) -> bool {
        self.grpc
            .start_batch_operation(Request::new(workflowservice::StartBatchOperationRequest {
                namespace: "default".into(),
                job_id: "batch".into(),
                reason: "test".into(),
                executions: execution().into_iter().collect(),
                operation: Some(operation),
                ..Default::default()
            }))
            .await
            .unwrap();
        self.batches.close_registration();
        self.batches
            .wait(std::time::Instant::now() + Duration::from_secs(24 * 3600))
            .await
            .expect("the batch ends");
        let batch = self
            .grpc
            .describe_batch_operation(Request::new(
                workflowservice::DescribeBatchOperationRequest {
                    namespace: "default".into(),
                    job_id: "batch".into(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let counts = (
            batch.complete_operation_count,
            batch.failure_operation_count,
        );
        assert!(matches!(counts, (1, 0) | (0, 1)), "{counts:?}");
        counts == (1, 0)
    }

    async fn state(&self, key: RunKey) -> WorkflowState {
        let LoadedRun::Existing(state) = self.store.load_run(key).await.unwrap() else {
            panic!("expected stored run");
        };
        state
    }

    async fn current(&self) -> WorkflowState {
        self.state(
            self.store
                .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(WORKFLOW.into()))
                .await
                .unwrap()
                .unwrap(),
        )
        .await
    }

    async fn close(&self, successor: bool) {
        let (kind, attributes) = if successor {
            (
                enums::CommandType::ContinueAsNewWorkflowExecution,
                command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    Default::default(),
                ),
            )
        } else {
            (
                enums::CommandType::CompleteWorkflowExecution,
                command::Attributes::CompleteWorkflowExecutionCommandAttributes(Default::default()),
            )
        };
        self.complete(
            vec![Command {
                command_type: kind as i32,
                attributes: Some(attributes),
                ..Default::default()
            }],
            false,
        )
        .await;
    }

    async fn complete(&self, commands: Vec<Command>, force_create_new_workflow_task: bool) {
        let task = self
            .grpc
            .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: queue(),
                identity: "worker".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        // Let the run live through the minimum continue-as-new interval
        // so the next worker can poll without a timer scan.
        self.clock.0.fetch_add(2, Ordering::SeqCst);
        self.grpc
            .respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_token: task.task_token,
                commands,
                force_create_new_workflow_task,
                worker_version_stamp: Some(tokeira_proto::common::WorkerVersionStamp {
                    build_id: BUILD.into(),
                    use_versioning: false,
                }),
                ..Default::default()
            }))
            .await
            .unwrap();
    }

    async fn reserve(&self) {
        self.store.refuse_next_pair_for_size().await;
        self.close(true).await;
        let current = self.current().await;
        assert_eq!(current.run_key, self.first);
        assert_eq!(current.status, ExecutionStatus::ContinuedAsNew);
    }

    async fn publish(&self) {
        let mut outbound = self.outbound.lock().await;
        outbound.run_once().await;
        outbound.join_in_flight().await;
        assert_ne!(self.current().await.run_key, self.first);
    }

    async fn through_reservation<T>(&self, call: impl Future<Output = T>) -> T {
        self.after_publication(call, std::future::ready(())).await
    }

    async fn after_publication<T>(
        &self,
        call: impl Future<Output = T>,
        prepare: impl Future<Output = ()>,
    ) -> T {
        Box::pin(self.reserve()).await;
        let mut caller = Box::pin(in_task(TaskKey::root("caller"), call));
        tokio::select! {
            _ = &mut caller => panic!("answered before successor publication"),
            () = self.gate.checked.notified() => {}
        }
        Box::pin(self.publish()).await;
        Box::pin(prepare).await;
        caller.await
    }

    async fn race<T>(&self, closures: &[bool], call: impl Future<Output = T>) -> T {
        self.gate.pauses.store(closures.len(), Ordering::SeqCst);
        let mut caller = Box::pin(in_task(TaskKey::root("caller"), call));
        for &successor in closures {
            tokio::select! {
                _ = &mut caller => panic!("call ended before loading its selected run"),
                () = self.gate.resolved.notified() => {}
            }
            Box::pin(self.close(successor)).await;
            self.gate.resume.notify_one();
        }
        caller.await
    }

    /// Hold `call` at the gate until `other` is done.
    async fn meanwhile<T>(
        &self,
        call: impl Future<Output = T>,
        other: impl Future<Output = ()>,
    ) -> T {
        self.gate.pauses.store(1, Ordering::SeqCst);
        let mut caller = Box::pin(in_task(TaskKey::root("caller"), call));
        tokio::select! {
            _ = &mut caller => panic!("the call ended before the gate"),
            () = self.gate.resolved.notified() => {}
        }
        Box::pin(other).await;
        self.gate.resume.notify_one();
        caller.await
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.batches.begin_shutdown();
        self.tasks.begin_shutdown();
    }
}

fn execution() -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: WORKFLOW.into(),
        run_id: String::new(),
    })
}

fn terminate() -> Request<workflowservice::TerminateWorkflowExecutionRequest> {
    Request::new(workflowservice::TerminateWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_execution: execution(),
        reason: "stop".into(),
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn cancel_follows_the_chain_and_leaves_the_closed_run_untouched() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let cancel = f.grpc.request_cancel_workflow_execution(Request::new(
            workflowservice::RequestCancelWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: Some(WorkflowExecution {
                    workflow_id: WORKFLOW.into(),
                    run_id: f.first_id.clone(),
                }),
                first_execution_run_id: f.first_id.clone(),
                request_id: "cancel".into(),
                ..Default::default()
            },
        ));
        f.race(&[true], cancel).await.unwrap();
        let current = f.current().await;
        assert_ne!(current.run_key, f.first);
        assert!(current.cancel_requested);
        assert!(!f.state(f.first).await.cancel_requested);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn terminate_closes_the_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.race(&[true], f.grpc.terminate_workflow_execution(terminate()))
            .await
            .unwrap();
        assert_eq!(f.current().await.status, ExecutionStatus::Terminated);
        assert_eq!(
            f.state(f.first).await.status,
            ExecutionStatus::ContinuedAsNew
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn signal_is_delivered_once_to_the_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let signal = f.grpc.signal_workflow_execution(Request::new(
            workflowservice::SignalWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: execution(),
                signal_name: "poke".into(),
                request_id: "signal".into(),
                ..Default::default()
            },
        ));
        f.race(&[true], signal).await.unwrap();
        let history = f
            .store
            .read_history_to_end(f.current().await.run_key, 0)
            .await
            .unwrap();
        assert_eq!(
            history
                .iter()
                .filter(|e| matches!(e.kind, HistoryEventKind::WorkflowExecutionSignaled { .. }))
                .count(),
            1
        );
        assert_eq!(f.state(f.first).await.signal_count, 0);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn describe_reads_the_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let describe = f.grpc.describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: execution(),
            },
        ));
        let info = f
            .race(&[true], describe)
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap();
        assert_eq!(
            info.execution.unwrap().run_id,
            f.current().await.run_id.0.to_string()
        );
        assert_eq!(info.status, enums::WorkflowExecutionStatus::Running as i32);
    })
    .await;
}

/// Changes the parts of the priority that `path` selects.
fn options(
    path: &str,
    priority_key: i32,
    fairness_key: &str,
) -> workflowservice::UpdateWorkflowExecutionOptionsRequest {
    workflowservice::UpdateWorkflowExecutionOptionsRequest {
        namespace: "default".into(),
        workflow_execution: execution(),
        workflow_execution_options: Some(WorkflowExecutionOptions {
            priority: Some(Priority {
                priority_key,
                fairness_key: fairness_key.into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        update_mask: Some(prost_types::FieldMask {
            paths: vec![path.into()],
        }),
        identity: "client".into(),
    }
}

fn options_operation(path: &str, priority_key: i32) -> BatchOperation {
    let change = options(path, priority_key, "");
    BatchOperation::UpdateWorkflowOptionsOperation(
        proto_batch::BatchOperationUpdateWorkflowExecutionOptions {
            identity: change.identity,
            workflow_execution_options: change.workflow_execution_options,
            update_mask: change.update_mask,
        },
    )
}

#[tokio::test(start_paused = true)]
async fn options_merge_against_the_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let options = f
            .grpc
            .update_workflow_execution_options(Request::new(options("priority", 2, "")));
        f.race(&[true], options).await.unwrap();
        assert_eq!(f.current().await.priority.unwrap().priority_key, 2);
        assert!(f.state(f.first).await.priority.is_none());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_closed_current_run_keeps_its_answer_and_transition_sequence() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let error = f
            .race(&[false], f.grpc.terminate_workflow_execution(terminate()))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::NotFound);
        assert_eq!(error.message(), "workflow execution already completed");
        let closed = f.current().await;
        f.grpc
            .request_cancel_workflow_execution(Request::new(
                workflowservice::RequestCancelWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_execution: execution(),
                    request_id: "cancel".into(),
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
        assert_eq!(f.current().await.transition_seq, closed.transition_seq);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn two_moves_land_on_the_third_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.race(
            &[true, true],
            f.grpc.terminate_workflow_execution(terminate()),
        )
        .await
        .unwrap();
        assert_eq!(f.current().await.status, ExecutionStatus::Terminated);
        assert_eq!(f.gate.lookups.lock().unwrap().len(), 2);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn eight_moves_exhaust_the_client_budget() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let error = f
            .race(&[true; 8], f.grpc.terminate_workflow_execution(terminate()))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(
            error.message(),
            "unable to locate current workflow execution"
        );
        assert!(f.current().await.is_open());
        let times = f.gate.lookups.lock().unwrap();
        assert_eq!(times.len(), 8);
        for (pair, nominal) in times.windows(2).zip([50, 50, 50, 200, 50, 50, 50]) {
            let elapsed = pair[1] - pair[0];
            // Tokio's timer wheel rounds a sub-millisecond deadline up.
            assert!(
                (Duration::from_millis(nominal * 4 / 5)..=Duration::from_millis(nominal))
                    .contains(&elapsed),
                "{elapsed:?}"
            );
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn delete_keeps_the_predecessor_and_removes_the_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let delete = f.grpc.delete_workflow_execution(Request::new(
            workflowservice::DeleteWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: execution(),
            },
        ));
        f.race(&[true], delete).await.unwrap();
        assert_eq!(
            f.state(f.first).await.status,
            ExecutionStatus::ContinuedAsNew
        );
        assert!(
            f.store
                .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(WORKFLOW.into()))
                .await
                .unwrap()
                .is_none()
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn reset_validates_the_fork_against_the_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let reset = f.grpc.reset_workflow_execution(Request::new(
            workflowservice::ResetWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: execution(),
                workflow_task_finish_event_id: 4,
                reason: "retry".into(),
                request_id: "reset".into(),
                ..Default::default()
            },
        ));
        let error = f.race(&[true], reset).await.unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert!(f.state(f.first).await.reset_run_id.is_none());
        assert_eq!(f.current().await.last_event_id, 2);
    })
    .await;
}

fn signal() -> Request<workflowservice::SignalWorkflowExecutionRequest> {
    Request::new(workflowservice::SignalWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_execution: execution(),
        signal_name: "poke".into(),
        request_id: "signal".into(),
        ..Default::default()
    })
}

fn cancel() -> Request<workflowservice::RequestCancelWorkflowExecutionRequest> {
    Request::new(workflowservice::RequestCancelWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_execution: execution(),
        request_id: "cancel".into(),
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn cancel_waits_for_the_reserved_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.through_reservation(f.grpc.request_cancel_workflow_execution(cancel()))
            .await
            .unwrap();
        assert!(f.current().await.cancel_requested);
        assert!(!f.state(f.first).await.cancel_requested);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn terminate_waits_for_the_reserved_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.through_reservation(f.grpc.terminate_workflow_execution(terminate()))
            .await
            .unwrap();
        assert_eq!(f.current().await.status, ExecutionStatus::Terminated);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn signal_waits_for_the_reserved_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.through_reservation(f.grpc.signal_workflow_execution(signal()))
            .await
            .unwrap();
        assert_eq!(f.current().await.signal_count, 1);
        assert_eq!(f.state(f.first).await.signal_count, 0);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn describe_waits_for_the_reserved_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let describe = f.grpc.describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: execution(),
            },
        ));
        let info = f
            .through_reservation(describe)
            .await
            .unwrap()
            .into_inner()
            .workflow_execution_info
            .unwrap();
        assert_eq!(
            info.execution.unwrap().run_id,
            f.current().await.run_id.0.to_string()
        );
        assert_eq!(info.status, enums::WorkflowExecutionStatus::Running as i32);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn query_waits_for_successor_publication() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let query = f
            .grpc
            .query_workflow(Request::new(workflowservice::QueryWorkflowRequest {
                namespace: "default".into(),
                execution: execution(),
                query: Some(
                    tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                        query_type: "state".into(),
                        ..Default::default()
                    },
                ),
                ..Default::default()
            }));
        f.gate.pauses.store(1, Ordering::SeqCst);
        let (answer, ()) = tokio::join!(f.through_reservation(query), async {
            f.gate.resolved.notified().await;
            assert_ne!(f.current().await.run_key, f.first);
            f.grpc
                .pause_workflow_execution(Request::new(
                    workflowservice::PauseWorkflowExecutionRequest {
                        namespace: "default".into(),
                        workflow_id: WORKFLOW.into(),
                        request_id: "pause".into(),
                        reason: "hold".into(),
                        identity: "client".into(),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
            f.gate.resume.notify_one();
        });
        assert_eq!(
            answer.unwrap().into_inner().query_rejected.unwrap().status,
            enums::WorkflowExecutionStatus::Paused as i32
        );
    })
    .await;
}

fn history_request(run_id: &str) -> Request<workflowservice::GetWorkflowExecutionHistoryRequest> {
    Request::new(workflowservice::GetWorkflowExecutionHistoryRequest {
        namespace: "default".into(),
        execution: Some(WorkflowExecution {
            workflow_id: WORKFLOW.into(),
            run_id: run_id.into(),
        }),
        ..Default::default()
    })
}

fn assert_successor_start(event: &HistoryEvent, predecessor: &str) {
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) = &event.attributes else {
        panic!("missing workflow start");
    };
    assert_eq!(start.continued_execution_run_id, predecessor);
}

#[tokio::test(start_paused = true)]
async fn history_resolves_current_named_and_missing_runs_in_one_read_each() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        for id in [
            "",
            f.first_id.as_str(),
            "aaaa0000-0000-4000-8000-000000000000",
        ] {
            let page = in_task(
                TaskKey::root("caller"),
                f.grpc.get_workflow_execution_history(history_request(id)),
            )
            .await;
            if id.is_empty() || id == f.first_id {
                page.unwrap();
            } else {
                assert_eq!(page.unwrap_err().code(), Code::NotFound);
            }
            assert_eq!(
                f.gate.resolution_reads.swap(0, Ordering::SeqCst),
                1,
                "run ID {id:?}"
            );
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn history_waits_for_successor_publication() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let page = f
            .through_reservation(f.grpc.get_workflow_execution_history(history_request("")))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap();
        assert_successor_start(&page.events[0], &f.first_id);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn reverse_history_waits_for_successor_publication() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let call = f.grpc.get_workflow_execution_history_reverse(Request::new(
            workflowservice::GetWorkflowExecutionHistoryReverseRequest {
                namespace: "default".into(),
                execution: execution(),
                ..Default::default()
            },
        ));
        let page = f
            .through_reservation(call)
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap();
        assert_successor_start(page.events.last().unwrap(), &f.first_id);
    })
    .await;
}

async fn continued_run_id(f: &Fixture) -> String {
    let page = f
        .grpc
        .get_workflow_execution_history(history_request(&f.first_id))
        .await
        .unwrap()
        .into_inner()
        .history
        .unwrap();
    let Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(close)) =
        &page.events.last().unwrap().attributes
    else {
        panic!("missing continue-as-new event");
    };
    assert!(!close.new_execution_run_id.is_empty());
    close.new_execution_run_id.clone()
}

#[tokio::test(start_paused = true)]
async fn history_follows_the_id_in_the_close_event_through_publication() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let (id, page) = f
            .through_reservation(async {
                let id = continued_run_id(&f).await;
                let page = f
                    .grpc
                    .get_workflow_execution_history(history_request(&id))
                    .await
                    .unwrap()
                    .into_inner()
                    .history
                    .unwrap();
                (id, page)
            })
            .await;
        assert_eq!(id, f.current().await.run_id.0.to_string());
        assert_successor_start(&page.events[0], &f.first_id);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn named_history_survives_publication_and_another_move_before_retry() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        Box::pin(f.reserve()).await;
        let id = Box::pin(continued_run_id(&f)).await;
        let mut call = Box::pin(in_task(
            TaskKey::root("caller"),
            f.grpc.get_workflow_execution_history(history_request(&id)),
        ));
        tokio::select! {
            _ = &mut call => panic!("answered before successor publication"),
            () = f.gate.checked.notified() => {}
        }
        Box::pin(f.publish()).await;
        Box::pin(f.close(true)).await;
        let page = call.await.unwrap().into_inner().history.unwrap();
        assert_successor_start(&page.events[0], &f.first_id);
        assert_ne!(id, f.current().await.run_id.0.to_string());
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn history_returns_unavailable_only_for_the_reserved_id_or_current_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.reserve().await;
        let id = continued_run_id(&f).await;
        for requested in ["", id.as_str()] {
            let error = in_task(
                TaskKey::root("caller"),
                f.grpc
                    .get_workflow_execution_history(history_request(requested)),
            )
            .await
            .unwrap_err();
            assert_eq!(error.code(), Code::Unavailable);
            assert_eq!(
                error.message(),
                "unable to locate current workflow execution"
            );
            assert_eq!(f.gate.lookups.lock().unwrap().drain(..).count(), 8);
        }
        let unknown = "aaaa0000-0000-4000-8000-000000000000";
        let error = f
            .grpc
            .get_workflow_execution_history(history_request(unknown))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::NotFound);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn delete_waits_for_the_reserved_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let delete = f.grpc.delete_workflow_execution(Request::new(
            workflowservice::DeleteWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_execution: execution(),
            },
        ));
        f.through_reservation(delete).await.unwrap();
        assert_eq!(
            f.state(f.first).await.status,
            ExecutionStatus::ContinuedAsNew
        );
        assert_eq!(
            f.store
                .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(WORKFLOW.into()))
                .await
                .unwrap(),
            None
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_reservation_that_never_publishes_cannot_swallow_cancel() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.reserve().await;
        let error = in_task(
            TaskKey::root("caller"),
            f.grpc.request_cancel_workflow_execution(cancel()),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(
            error.message(),
            "unable to locate current workflow execution"
        );
        assert_eq!(f.gate.lookups.lock().unwrap().len(), 8);
        assert!(!f.current().await.cancel_requested);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn terminate_respects_the_wire_deadline_across_retry_layers() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.reserve().await;
        let mut request = terminate();
        request.set_timeout(Duration::from_millis(115));
        let error = in_task(
            TaskKey::root("caller"),
            f.grpc.terminate_workflow_execution(request),
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        // Two draws in [40, 50) ms always fit, three never do. The
        // retry_layer unit test fixes both draws to distinguish a shorter
        // client retry from stopping when the history delay cannot fit.
        let times = f.gate.lookups.lock().unwrap();
        assert_eq!(times.len(), 3);
        assert!(
            (Duration::from_millis(80)..=Duration::from_millis(100))
                .contains(&(times[2] - times[0]))
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn explicit_terminate_stays_pinned_across_continue_as_new() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let mut request = terminate();
        request
            .get_mut()
            .workflow_execution
            .as_mut()
            .unwrap()
            .run_id = f.first_id.clone();
        let error = f
            .race(&[true], f.grpc.terminate_workflow_execution(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::NotFound);
        assert_eq!(error.message(), "workflow execution already completed");
        assert!(f.current().await.is_open());
        assert_eq!(f.gate.lookups.lock().unwrap().len(), 1);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn duplicate_signal_on_closed_run_follows_its_reservation_only_when_unpinned() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let first = f
            .grpc
            .signal_workflow_execution(signal())
            .await
            .unwrap()
            .into_inner();
        let next = f
            .through_reservation(f.grpc.signal_workflow_execution(signal()))
            .await
            .unwrap()
            .into_inner();
        assert_ne!(first.link, next.link);
        let mut pinned = signal();
        pinned.get_mut().workflow_execution.as_mut().unwrap().run_id = f.first_id.clone();
        let repeat = f
            .grpc
            .signal_workflow_execution(pinned)
            .await
            .unwrap()
            .into_inner();
        assert_eq!(first.link, repeat.link);
        assert_eq!(f.state(f.first).await.signal_count, 1);
        assert_eq!(f.current().await.signal_count, 1);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn reset_rechecks_the_current_base_at_the_publication_fence() {
    in_task(TaskKey::root("worker"), async {
        for method in ["lookup_run", "prepare_run_publication"] {
            let f = Fixture::start().await;
            f.complete(Vec::new(), true).await;
            *f.gate.method.lock().unwrap() = Some(method);
            let reset = f.grpc.reset_workflow_execution(Request::new(
                workflowservice::ResetWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_execution: execution(),
                    workflow_task_finish_event_id: 4,
                    reason: "retry".into(),
                    request_id: "reset".into(),
                    ..Default::default()
                },
            ));
            let error = f.race(&[true], reset).await.unwrap_err();
            assert_eq!(error.code(), Code::InvalidArgument, "{method}: {error}");
            assert!(error.message().contains("[2, 2]"), "{method}: {error}");
            assert!(f.state(f.first).await.reset_run_id.is_none());
            assert!(f.current().await.is_open());
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn admin_describes_the_published_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let describe = f
            .admin
            .describe_mutable_state(Request::new(DescribeMutableStateRequest {
                namespace: "default".into(),
                execution: execution(),
                ..Default::default()
            }));
        let image = f.through_reservation(describe).await.unwrap().into_inner();
        assert_eq!(
            image
                .database_mutable_state
                .unwrap()
                .execution_state
                .unwrap()
                .status,
            enums::WorkflowExecutionStatus::Running as i32
        );
    })
    .await;
}

fn update() -> workflowservice::UpdateWorkflowExecutionRequest {
    update_request(
        WORKFLOW,
        enums::UpdateWorkflowExecutionLifecycleStage::Accepted,
    )
}

#[tokio::test(start_paused = true)]
async fn update_is_admitted_only_on_the_published_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let response = f
            .through_reservation(f.grpc.update_workflow_execution(Request::new(update())))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            response
                .update_ref
                .unwrap()
                .workflow_execution
                .unwrap()
                .run_id,
            f.current().await.run_id.0.to_string()
        );
        assert!(f.current().await.admitted_updates.contains("update"));
        assert!(!f.state(f.first).await.admitted_updates.contains("update"));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn poll_finds_the_update_on_the_published_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let poll = f.grpc.poll_workflow_execution_update(Request::new(
            workflowservice::PollWorkflowExecutionUpdateRequest {
                namespace: "default".into(),
                update_ref: Some(update::UpdateRef {
                    workflow_execution: execution(),
                    update_id: "update".into(),
                }),
                ..Default::default()
            },
        ));
        let response = f
            .after_publication(poll, async {
                f.grpc
                    .update_workflow_execution(Request::new(update()))
                    .await
                    .unwrap();
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            response
                .update_ref
                .unwrap()
                .workflow_execution
                .unwrap()
                .run_id,
            f.current().await.run_id.0.to_string()
        );
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn pause_waits_for_the_reserved_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let pause = f.grpc.pause_workflow_execution(Request::new(
            workflowservice::PauseWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: WORKFLOW.into(),
                request_id: "pause".into(),
                reason: "hold".into(),
                identity: "client".into(),
                ..Default::default()
            },
        ));
        f.through_reservation(pause).await.unwrap();
        assert!(f.current().await.pause_info.is_some());
        assert!(f.state(f.first).await.pause_info.is_none());
    })
    .await;
}

fn schedule_activity() -> Command {
    Command {
        command_type: enums::CommandType::ScheduleActivityTask as i32,
        attributes: Some(command::Attributes::ScheduleActivityTaskCommandAttributes(
            ScheduleActivityTaskCommandAttributes {
                activity_id: ACTIVITY.into(),
                activity_type: Some(ActivityType {
                    name: "activity".into(),
                }),
                task_queue: queue(),
                start_to_close_timeout: Some(prost_types::Duration {
                    seconds: 60,
                    nanos: 0,
                }),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn activity_completion_by_id_resolves_once_per_attempt_through_publication() {
    in_task(TaskKey::root("worker"), async {
        for named in [false, true] {
            let f = Fixture::start().await;
            let complete = async {
                let run_id = if named {
                    in_task(TaskKey::root("worker"), continued_run_id(&f)).await
                } else {
                    String::new()
                };
                f.grpc
                    .respond_activity_task_completed_by_id(Request::new(
                        workflowservice::RespondActivityTaskCompletedByIdRequest {
                            namespace: "default".into(),
                            workflow_id: WORKFLOW.into(),
                            run_id,
                            activity_id: ACTIVITY.into(),
                            identity: "worker".into(),
                            ..Default::default()
                        },
                    ))
                    .await
            };
            f.after_publication(complete, f.complete(vec![schedule_activity()], false))
                .await
                .unwrap();
            assert_eq!(f.gate.resolution_reads.load(Ordering::SeqCst), 2);
            let successor = f.current().await;
            assert!(!successor.activities.contains_key(ACTIVITY));
            let events = f
                .store
                .read_history_to_end(successor.run_key, 0)
                .await
                .unwrap();
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(
                        event.kind,
                        HistoryEventKind::ActivityTaskCompleted { .. }
                    ))
                    .count(),
                1
            );
        }
    })
    .await;
}

fn pause_activity() -> Request<workflowservice::PauseActivityRequest> {
    Request::new(workflowservice::PauseActivityRequest {
        namespace: "default".into(),
        execution: execution(),
        activity: Some(workflowservice::pause_activity_request::Activity::Id(
            ACTIVITY.into(),
        )),
        request_id: "pause".into(),
        reason: "hold".into(),
        identity: "client".into(),
    })
}

#[tokio::test(start_paused = true)]
async fn activity_pause_reaches_the_successors_activity() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let pause = f.grpc.pause_activity(pause_activity());
        f.after_publication(pause, f.complete(vec![schedule_activity()], false))
            .await
            .unwrap();
        assert!(f.current().await.activities[ACTIVITY].pause_info.is_some());
    })
    .await;
}

fn signal_with_start() -> Request<workflowservice::SignalWithStartWorkflowExecutionRequest> {
    let start = start_request(WORKFLOW);
    Request::new(workflowservice::SignalWithStartWorkflowExecutionRequest {
        namespace: start.namespace,
        workflow_id: start.workflow_id,
        workflow_type: start.workflow_type,
        task_queue: start.task_queue,
        request_id: "start-signal".into(),
        signal_name: "poke".into(),
        ..Default::default()
    })
}

#[tokio::test(start_paused = true)]
async fn signal_with_start_applies_reuse_when_the_selected_run_finishes() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        *f.gate.method.lock().unwrap() = Some("resolve_execution");
        let call = f
            .grpc
            .signal_with_start_workflow_execution(signal_with_start());
        let response = f.race(&[false], call).await.unwrap().into_inner();
        assert!(response.started);
        assert_ne!(response.run_id, f.first_id);
        assert_eq!(response.run_id, f.current().await.run_id.0.to_string());
        assert_eq!(f.current().await.signal_count, 1);
        assert_eq!(f.state(f.first).await.signal_count, 0);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn update_with_start_applies_reuse_when_the_selected_run_finishes() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        *f.gate.method.lock().unwrap() = Some("resolve_execution");
        let mut start = start_request(WORKFLOW);
        start.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::UseExisting as i32;
        start.request_id = "start-update".into();
        f.race(&[false], multi_operation(&f.grpc, start, update()))
            .await
            .unwrap();
        let current = f.current().await;
        assert_ne!(current.run_key, f.first);
        assert!(current.admitted_updates.contains("update"));
        assert!(!f.state(f.first).await.admitted_updates.contains("update"));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn signal_with_start_uses_the_reserved_run_without_starting_another() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let call = f
            .grpc
            .signal_with_start_workflow_execution(signal_with_start());
        let response = f.through_reservation(call).await.unwrap().into_inner();
        assert!(!response.started);
        assert_eq!(response.run_id, f.current().await.run_id.0.to_string());
        assert_eq!(f.current().await.signal_count, 1);
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn update_with_start_uses_the_reserved_run_without_starting_another() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let mut start = start_request(WORKFLOW);
        start.workflow_id_conflict_policy = enums::WorkflowIdConflictPolicy::UseExisting as i32;
        start.request_id = "start-update".into();
        f.through_reservation(multi_operation(&f.grpc, start, update()))
            .await
            .unwrap();
        let current = f.current().await;
        assert_eq!(
            current.first_execution_run_id.unwrap().0.to_string(),
            f.first_id
        );
        assert!(current.admitted_updates.contains("update"));
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_slow_lookup_consumes_each_layers_expiration_before_jitter() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.gate.pauses.store(1, Ordering::SeqCst);
        let mut caller = Box::pin(in_task(
            TaskKey::root("caller"),
            f.grpc.terminate_workflow_execution(terminate()),
        ));
        tokio::select! {
            _ = &mut caller => panic!("call ended before loading its selected run"),
            () = f.gate.resolved.notified() => {}
        }
        Box::pin(f.close(true)).await;
        f.clock.0.store(60, Ordering::SeqCst);
        f.gate.resume.notify_one();
        assert_eq!(caller.await.unwrap_err().code(), Code::Unavailable);
        assert_eq!(f.gate.lookups.lock().unwrap().len(), 1);
        assert!(f.current().await.is_open());
    })
    .await;
}

fn reset_operation(target: Target) -> BatchOperation {
    BatchOperation::ResetOperation(proto_batch::BatchOperationReset {
        options: Some(ResetOptions {
            target: Some(target),
            ..Default::default()
        }),
        ..Default::default()
    })
}

/// v1.32.0 sends each item through the direct call, and that follows the workflow
/// (`service/worker/batcher/activities.go:680-791`,
/// `service/history/api/consistency_checker.go:236-272 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_follows_a_workflow_to_its_new_run() {
    in_task(TaskKey::root("worker"), async {
        for operation in [
            BatchOperation::TerminationOperation(Default::default()),
            BatchOperation::CancellationOperation(Default::default()),
            BatchOperation::SignalOperation(proto_batch::BatchOperationSignal {
                signal: "poke".into(),
                ..Default::default()
            }),
            BatchOperation::DeletionOperation(Default::default()),
            options_operation("priority", 2),
        ] {
            let f = Fixture::start().await;
            let done = f.race(&[true], f.batch(operation.clone())).await;
            assert!(done, "{operation:?}");
            assert_eq!(
                f.state(f.first).await.status,
                ExecutionStatus::ContinuedAsNew
            );
            let latest = f
                .store
                .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(WORKFLOW.into()))
                .await
                .unwrap();
            let Some(latest) = latest else {
                assert!(matches!(operation, BatchOperation::DeletionOperation(_)));
                continue;
            };
            assert_ne!(latest, f.first, "{operation:?}");
            let latest = f.state(latest).await;
            let applied = match operation {
                BatchOperation::TerminationOperation(_) => {
                    latest.status == ExecutionStatus::Terminated
                }
                BatchOperation::CancellationOperation(_) => latest.cancel_requested,
                BatchOperation::SignalOperation(_) => latest.signal_count == 1,
                BatchOperation::UpdateWorkflowOptionsOperation(_) => {
                    latest.priority.is_some_and(|p| p.priority_key == 2)
                }
                _ => false,
            };
            assert!(applied, "{operation:?}");
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_batch_changes_the_activities_of_the_new_run() {
    use proto_batch::{
        batch_operation_reset_activities::Activity as Reset,
        batch_operation_unpause_activities::Activity as Unpause,
        batch_operation_update_activity_options::Activity as Update,
    };
    let longer = prost_types::Duration {
        seconds: 90,
        nanos: 0,
    };
    in_task(TaskKey::root("worker"), async {
        for operation in [
            BatchOperation::UnpauseActivitiesOperation(
                proto_batch::BatchOperationUnpauseActivities {
                    activity: Some(Unpause::MatchAll(true)),
                    ..Default::default()
                },
            ),
            BatchOperation::ResetActivitiesOperation(proto_batch::BatchOperationResetActivities {
                activity: Some(Reset::MatchAll(true)),
                ..Default::default()
            }),
            BatchOperation::UpdateActivityOptionsOperation(
                proto_batch::BatchOperationUpdateActivityOptions {
                    activity: Some(Update::MatchAll(true)),
                    activity_options: Some(
                        tokeira_proto::public::temporal::api::activity::v1::ActivityOptions {
                            start_to_close_timeout: Some(longer),
                            ..Default::default()
                        },
                    ),
                    update_mask: Some(prost_types::FieldMask {
                        paths: vec!["start_to_close_timeout".into()],
                    }),
                    ..Default::default()
                },
            ),
        ] {
            let f = Fixture::start().await;
            let paused = async {
                f.complete(vec![schedule_activity()], false).await;
                f.grpc.pause_activity(pause_activity()).await.unwrap();
            };
            let done = f
                .after_publication(f.batch(operation.clone()), paused)
                .await;
            assert!(done, "{operation:?}");
            let activity = &f.current().await.activities[ACTIVITY];
            let applied = match operation {
                BatchOperation::UpdateActivityOptionsOperation(_) => {
                    activity.start_to_close_timeout == Some(time::Duration::seconds(90))
                }
                _ => activity.pause_info.is_none(),
            };
            assert!(applied, "{operation:?}");
        }
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn a_batch_resets_the_new_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let second = Mutex::new(None);
        let started = async {
            f.complete(Vec::new(), true).await;
            *second.lock().unwrap() = Some(f.current().await.run_key);
        };
        let reset = reset_operation(Target::FirstWorkflowTask(()));
        assert!(f.after_publication(f.batch(reset), started).await);
        let second = second.into_inner().unwrap().unwrap();
        let second = f.state(second).await;
        assert_eq!(second.status, ExecutionStatus::Terminated);
        assert_eq!(second.reset_run_id, Some(f.current().await.run_id));
        assert!(f.state(f.first).await.reset_run_id.is_none());
    })
    .await;
}

/// The point of a reset by build ID names its run, so the reset stays there
/// (`getResetPoint`, `service/worker/batcher/activities.go:1156-1186 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_reset_by_build_id_keeps_to_the_run_of_its_point() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.complete(Vec::new(), true).await;
        *f.gate.method.lock().unwrap() = Some("read_history_to_end");
        let reset = reset_operation(Target::BuildId(BUILD.into()));
        assert!(f.race(&[true], f.batch(reset)).await);
        let current = f.current().await;
        assert!(current.is_open());
        assert_eq!(
            f.state(f.first).await.reset_run_id,
            Some(current.run_id),
            "{:?}",
            current.original_execution_run_id
        );
    })
    .await;
}

/// The point of the reset was found on the run before.
#[tokio::test(start_paused = true)]
async fn a_batch_reset_checks_its_point_on_the_new_run() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.complete(Vec::new(), true).await;
        *f.gate.method.lock().unwrap() = Some("read_history_to_end");
        let reset = reset_operation(Target::FirstWorkflowTask(()));
        assert!(!f.race(&[true], f.batch(reset)).await);
        assert!(f.state(f.first).await.reset_run_id.is_none());
        let current = f.current().await;
        assert_ne!(current.run_key, f.first);
        assert!(current.is_open());
    })
    .await;
}

/// A target without a run ID is the workflow's latest run, open or closed
/// (`service/history/api/consistency_checker.go:187-198,236-272 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_resets_and_deletes_a_closed_workflow() {
    in_task(TaskKey::root("worker"), async {
        for reset in [false, true] {
            let f = Fixture::start().await;
            f.complete(Vec::new(), true).await;
            f.close(false).await;
            let operation = if reset {
                reset_operation(Target::FirstWorkflowTask(()))
            } else {
                BatchOperation::DeletionOperation(Default::default())
            };
            assert!(f.batch(operation).await);
            let latest = f
                .store
                .find_latest_run(DEFAULT_NAMESPACE_ID, &WorkflowId(WORKFLOW.into()))
                .await
                .unwrap();
            if reset {
                let latest = latest.expect("the run that the reset made");
                assert_ne!(latest, f.first);
                assert!(f.state(latest).await.is_open());
            } else {
                assert_eq!(latest, None);
            }
        }
    })
    .await;
}

/// The reset of each workflow applies the options that the batch brings, the priority too
/// (`service/worker/batcher/activities.go:739-750 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_of_resets_applies_the_priority_that_it_brings() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        f.complete(Vec::new(), true).await;
        let change = options("priority", 2, "tenant");
        let mut operation = reset_operation(Target::FirstWorkflowTask(()));
        let BatchOperation::ResetOperation(reset) = &mut operation else {
            unreachable!()
        };
        reset.post_reset_operations = vec![PostResetOperation {
            variant: Some(post_reset_operation::Variant::UpdateWorkflowOptions(
                post_reset_operation::UpdateWorkflowOptions {
                    workflow_execution_options: change.workflow_execution_options,
                    update_mask: change.update_mask,
                },
            )),
        }];
        assert!(f.batch(operation).await);
        let current = f.current().await;
        assert_ne!(current.run_key, f.first);
        let priority = current.priority.expect("the priority of the batch");
        assert_eq!(
            (priority.priority_key, &*priority.fairness_key),
            (2, "tenant")
        );
        assert!(f.state(f.first).await.priority.is_none());
    })
    .await;
}

/// A batch sends the override of its options as the client gave it, so the older fields
/// write an event for each workflow there too
/// (`service/worker/batcher/activities.go:780-791`,
/// `service/history/api/updateworkflowoptions/api.go:158 @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_batch_records_an_equal_override_only_in_the_older_fields() {
    in_task(TaskKey::root("worker"), async {
        for older_fields in [false, true] {
            let f = Fixture::start().await;
            let mut change = options("versioning_override", 0, "");
            let changed = change.workflow_execution_options.as_mut().unwrap();
            changed.priority = None;
            changed.versioning_override = Some(RouteOverride {
                r#override: Some(Route::AutoUpgrade(true)),
                ..Default::default()
            });
            f.grpc
                .update_workflow_execution_options(Request::new(change.clone()))
                .await
                .unwrap();
            let route = change
                .workflow_execution_options
                .as_mut()
                .and_then(|options| options.versioning_override.as_mut())
                .unwrap();
            if older_fields {
                route.behavior = enums::VersioningBehavior::AutoUpgrade as i32;
            }
            let operation = BatchOperation::UpdateWorkflowOptionsOperation(
                proto_batch::BatchOperationUpdateWorkflowExecutionOptions {
                    identity: change.identity,
                    workflow_execution_options: change.workflow_execution_options,
                    update_mask: change.update_mask,
                },
            );
            assert!(f.batch(operation).await);
            let history = f.store.read_history_to_end(f.first, 0).await.unwrap();
            let recorded = history
                .iter()
                .filter(|event| {
                    matches!(
                        event.kind,
                        HistoryEventKind::WorkflowExecutionOptionsUpdated { .. }
                    )
                })
                .count();
            assert_eq!(recorded, 1 + usize::from(older_fields));
        }
    })
    .await;
}

/// The mask selects fields of the priority that the workflow has when it is changed
/// (`MergeAndApply`, `service/history/api/updateworkflowoptions/api.go @ v1.32.0`).
#[tokio::test(start_paused = true)]
async fn a_change_of_one_priority_field_keeps_another_made_meanwhile() {
    in_task(TaskKey::root("worker"), async {
        for batch in [false, true] {
            let f = Fixture::start().await;
            // The call has read the workflow, and is about to change it.
            *f.gate.method.lock().unwrap() = Some("resolve_execution");
            let change = async {
                if batch {
                    assert!(f.batch(options_operation("priority.priority_key", 2)).await);
                } else {
                    let change = options("priority.priority_key", 2, "");
                    let changed = f
                        .grpc
                        .update_workflow_execution_options(Request::new(change));
                    changed.await.unwrap();
                }
            };
            f.meanwhile(change, async {
                let other = options("priority.fairness_key", 0, "tenant");
                let changed = f
                    .grpc
                    .update_workflow_execution_options(Request::new(other));
                changed.await.unwrap();
            })
            .await;
            let priority = f.current().await.priority.unwrap();
            assert_eq!(
                (priority.priority_key, &*priority.fairness_key),
                (2, "tenant"),
                "in a batch: {batch}"
            );
        }
    })
    .await;
}
