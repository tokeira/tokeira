//! Exercise current-run selection across a real, committed continue-as-new.
//! Only the caller parks. The worker completes through the same serving graph.

use super::*;
use std::sync::atomic::AtomicI64;
use tokeira_kernel::{HistoryEventKind, WorkflowState};
use tokeira_runtime::{RuntimeShutdownHandle, construction::RuntimeConstruction};
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreHook, TaskKey, in_task,
    repository::HookedRepository,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, ExecutionStatus, RunKey};

#[derive(Debug, Default)]
struct Clock(AtomicI64);

impl tokeira_clock::Clock for Clock {
    fn now(&self) -> time::OffsetDateTime {
        time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(self.0.load(Ordering::SeqCst))
    }
}

#[derive(Debug, Default)]
struct Gate {
    loads: AtomicUsize,
    resolved: Notify,
    resume: Notify,
}

#[async_trait]
impl StoreHook for Gate {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        if call.key.task == TaskKey::root("caller")
            && call.method == "load_run"
            && self
                .loads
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

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

struct Fixture {
    store: Arc<InMemoryStore>,
    grpc: WorkflowServiceGrpc,
    gate: Arc<Gate>,
    clock: Arc<Clock>,
    tasks: RuntimeShutdownHandle,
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
        let grpc = WorkflowServiceGrpc::new(WorkflowService::new(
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
            broker,
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
        ));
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
            gate,
            clock,
            tasks,
            first,
            first_id,
        }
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
        self.grpc
            .respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_token: task.task_token,
                commands: vec![Command {
                    command_type: kind as i32,
                    attributes: Some(attributes),
                    ..Default::default()
                }],
                ..Default::default()
            }))
            .await
            .unwrap();
    }

    async fn race<T>(&self, closures: &[bool], call: impl Future<Output = T>) -> T {
        self.gate.loads.store(closures.len(), Ordering::SeqCst);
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
}

impl Drop for Fixture {
    fn drop(&mut self) {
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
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

#[tokio::test]
async fn options_merge_against_the_successor() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let options = f.grpc.update_workflow_execution_options(Request::new(
            workflowservice::UpdateWorkflowExecutionOptionsRequest {
                namespace: "default".into(),
                workflow_execution: execution(),
                workflow_execution_options: Some(WorkflowExecutionOptions {
                    priority: Some(Priority {
                        priority_key: 2,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                update_mask: Some(prost_types::FieldMask {
                    paths: vec!["priority".into()],
                }),
                identity: "client".into(),
            },
        ));
        f.race(&[true], options).await.unwrap();
        assert_eq!(f.current().await.priority.unwrap().priority_key, 2);
        assert!(f.state(f.first).await.priority.is_none());
    })
    .await;
}

#[tokio::test]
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

#[tokio::test]
async fn two_moves_exhaust_the_handler_attempts() {
    in_task(TaskKey::root("worker"), async {
        let f = Fixture::start().await;
        let error = f
            .race(
                &[true, true],
                f.grpc.terminate_workflow_execution(terminate()),
            )
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable);
        assert_eq!(
            error.message(),
            "unable to locate current workflow execution"
        );
        assert!(f.current().await.is_open());
    })
    .await;
}

#[tokio::test]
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

#[tokio::test]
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
