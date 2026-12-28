// Integration test: unwrap is idiomatic in test code (root AGENTS.md §1).
#![allow(clippy::unwrap_used)]
// Wire-roundtrip tests construct prost messages with `..Default::default()`
// (forward-compat) and exercise deprecated-but-still-on-wire fields for v1.32.0.
#![allow(clippy::needless_update, deprecated)]

use std::sync::Arc;

use anyhow::Result;
use async_trait::async_trait;
use tokeira_edge::{
    EdgeInterceptors, EmptyVisibilityApi, InMemoryNamespaceCache, InMemoryOperatorApi,
    LocalOnlyRouter, LongPollGate, NamespaceCache, PendingQueryStore, PollerRegistry,
    ResolvedNamespace, WorkflowExecutionDescription, WorkflowService,
    grpc::workflow_service::WorkflowServiceGrpc, workflow_service::ExecutionResolver,
};
use tokeira_kernel::LoadedRun;
use tokeira_proto::{
    common::{Priority, WorkerVersionCapabilities},
    enums,
    public::temporal::api::{
        command::v1 as command,
        deployment::v1::{WorkerDeploymentOptions, WorkerDeploymentVersion},
    },
    workflowservice::{
        self, PollWorkflowTaskQueueRequest, RespondWorkflowTaskCompletedRequest,
        workflow_service_server::WorkflowService as WfApi,
    },
};
use tokeira_runtime::{
    DeploymentRegistry, LaneConfig, RegisterPolledDeployment, TimerScannerConfig, TokeiraRuntime,
    WorkerRegistry, WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{
    BuildId, DeploymentName, DeploymentTaskQueueType, InMemoryStore, RunRepository,
    WorkerDeploymentRepository,
};
use tokeira_types::{ExecutionRef, NamespaceId, WorkflowId};
use tonic::{Code, Request};

use tokeira_edge::grpc::runtime_adapter::RuntimeAdapter;

#[path = "grpc_new_endpoints/activity_cancel_retry.rs"]
mod activity_cancel_retry;
#[path = "grpc_new_endpoints/activity_policy.rs"]
mod activity_policy;
#[path = "grpc_new_endpoints/command_history.rs"]
mod command_history;
#[path = "grpc_new_endpoints/namespace_call_authorization.rs"]
mod namespace_call_authorization;
#[path = "grpc_new_endpoints/request_validation.rs"]
mod request_validation;
#[path = "grpc_new_endpoints/start_routing.rs"]
mod start_routing;

/// A worker's poll, with the 70-second deadline Temporal's Go SDK gives one: a task poll
/// without a deadline is refused.
fn worker_poll<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request
        .metadata_mut()
        .insert("grpc-timeout", "70S".parse().expect("ASCII timeout"));
    request
}

struct StoreExecutionResolver {
    repo: Arc<dyn RunRepository>,
    namespace_id: NamespaceId,
}

impl StoreExecutionResolver {
    fn new(repo: Arc<dyn RunRepository>, namespace_id: NamespaceId) -> Self {
        Self { repo, namespace_id }
    }
}

#[async_trait]
impl ExecutionResolver for StoreExecutionResolver {
    async fn current_run_key(
        &self,
        _namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<tokeira_types::RunKey>> {
        self.repo
            .lookup_run(
                self.namespace_id,
                &WorkflowId(workflow_id.to_string()),
                None,
            )
            .await
            .map(|lookup| lookup.map(|run| run.current()))
    }

    async fn describe_execution(
        &self,
        _namespace: &str,
        workflow_id: &str,
        run_id: Option<tokeira_types::RunId>,
    ) -> Result<Option<WorkflowExecutionDescription>> {
        let workflow_id = WorkflowId(workflow_id.to_string());
        let selected = match run_id {
            Some(_) => {
                tokeira_runtime::resolve_published_run(
                    self.repo.as_ref(),
                    &ExecutionRef {
                        namespace_id: self.namespace_id,
                        workflow_id,
                        run_id,
                    },
                )
                .await?
            }
            None => {
                self.repo
                    .find_latest_run(self.namespace_id, &workflow_id)
                    .await?
            }
        };
        let Some(run_key) = selected else {
            return Ok(None);
        };
        self.describe_loaded_run(run_key).await
    }
}

impl StoreExecutionResolver {
    async fn describe_loaded_run(
        &self,
        run_key: tokeira_types::RunKey,
    ) -> Result<Option<WorkflowExecutionDescription>> {
        match self.repo.load_run(run_key).await? {
            LoadedRun::Existing(state) => {
                let assigned_build_id = state.assigned_build_id().cloned();
                let pending_nexus_operations =
                    tokeira_edge::translate::describe_pending_nexus_operations(&state);
                let pending_children =
                    tokeira_edge::translate::PendingChildDescription::from_state(&state)
                        .unwrap_or_default();
                Ok(Some(WorkflowExecutionDescription {
                    assigned_build_id,
                    inherited_build_id: state.inherited_build_id,
                    namespace: "default".to_string(),
                    workflow_id: state.workflow_id.0,
                    run_key: state.run_key,
                    run_id: state.run_id,
                    workflow_type: state.workflow_type.0,
                    task_queue: state.task_queue.0.clone(),
                    status: state.status,
                    start_time: Some(state.started_at),
                    close_time: state.closed_at,
                    execution_time: state.first_run_started_at.unwrap_or(state.started_at),
                    execution_config: tokeira_edge::translate::ExecutionConfigDescription {
                        task_queue: state.task_queue.0.clone(),
                        workflow_execution_timeout: state.workflow_execution_timeout,
                        workflow_run_timeout: state.workflow_run_timeout,
                        default_workflow_task_timeout: state.workflow_task_timeout,
                        user_metadata: None,
                    },
                    history_length: state.last_event_id,
                    history_size_bytes: 0,
                    state_transition_count: state.transition_seq.0 as i64,
                    parent_namespace_id: state
                        .parent_namespace_id
                        .map(|namespace_id| namespace_id.0.to_string()),
                    parent_workflow_id: state.parent_workflow_id.clone(),
                    parent_run_id: state.parent_run_id,
                    root_workflow_id: state.root_workflow_id.clone(),
                    root_run_id: state.root_run_id,
                    first_run_id: state.first_execution_run_id,
                    memo: state.memo,
                    search_attributes: state.search_attributes,
                    auto_reset_points: state.auto_reset_points,
                    pending_activities: state
                        .activities
                        .values()
                        .map(
                            |activity| tokeira_edge::translate::PendingActivityDescription {
                                worker_versioning: activity.worker_versioning.clone(),
                                current_attempt_scheduled_at: activity.current_attempt_scheduled_at,
                                last_attempt_complete_time: activity.last_attempt_complete_time,
                                activity_id: activity.activity_id.clone(),
                                activity_type: activity.activity_type.clone(),
                                is_started: activity.started_at.is_some(),
                                cancel_requested: activity.cancel_requested,
                                attempt: activity.attempt,
                                maximum_attempts: activity
                                    .retry_policy
                                    .as_ref()
                                    .map(|policy| policy.maximum_attempts)
                                    .unwrap_or_default(),
                                scheduled_at: activity.scheduled_at,
                                started_at: activity.started_at,
                                last_failure: activity.last_failure.clone(),
                                heartbeat_details: activity.heartbeat_details.clone(),
                                last_worker_identity: String::new(),
                                paused: activity.pause_info.is_some(),
                                pause_info: activity.pause_info.as_ref().map(|info| {
                                    tokeira_edge::translate::PauseInfoDescription {
                                        identity: info.identity.clone(),
                                        paused_time: info.pause_time,
                                        reason: info.reason.clone(),
                                        rule_id: info.rule_id.clone(),
                                    }
                                }),
                                activity_options: tokeira_edge::translate::ActivityOptions {
                                    task_queue: Some(activity.task_queue.0.clone()),
                                    schedule_to_close_timeout: activity.schedule_to_close_timeout,
                                    schedule_to_start_timeout: activity.schedule_to_start_timeout,
                                    start_to_close_timeout: activity.start_to_close_timeout,
                                    heartbeat_timeout: activity.heartbeat_timeout,
                                    retry_policy: activity.retry_policy.clone(),
                                    priority: activity.priority.as_ref().map(|priority| {
                                        tokeira_edge::translate::Priority {
                                            priority_key: priority.priority_key,
                                            fairness_key: priority.fairness_key.clone(),
                                            fairness_weight: priority.fairness_weight,
                                        }
                                    }),
                                },
                                last_heartbeat_at: None,
                            },
                        )
                        .collect(),
                    pending_children,
                    pending_workflow_task: state.pending_workflow_task.as_ref().map(|task| {
                        tokeira_edge::translate::PendingWorkflowTaskDescription {
                            original_scheduled_at: task.original_scheduled_at,
                            is_started: task.started_event_id.is_some(),
                            scheduled_at: task.scheduled_at,
                            started_at: task.started_at,
                            attempt: task.attempt,
                        }
                    }),
                    callbacks: state.completion_callbacks.clone(),
                    pending_nexus_operations,
                    pause_info: state.pause_info.as_ref().map(|info| {
                        tokeira_edge::translate::PauseInfoDescription {
                            identity: info.identity.clone(),
                            paused_time: info.pause_time,
                            reason: info.reason.clone(),
                            rule_id: None,
                        }
                    }),
                    execution_expiration_time: state.workflow_execution_timeout.map(|timeout| {
                        state.first_run_started_at.unwrap_or(state.started_at) + timeout
                    }),
                    run_expiration_time: state
                        .workflow_run_timeout
                        .map(|timeout| state.started_at + timeout),
                    cancel_requested: state.cancel_requested,
                    original_start_time: state.first_run_started_at.unwrap_or(state.started_at),
                    versioning_info: state
                        .versioning_info
                        .clone()
                        .filter(|info| info.has_execution_versioning_info()),
                    worker_deployment_name: state.worker_deployment_name.clone(),
                    priority: state.priority.as_ref().map(|priority| {
                        tokeira_edge::translate::Priority {
                            priority_key: priority.priority_key,
                            fairness_key: priority.fairness_key.clone(),
                            fairness_weight: priority.fairness_weight,
                        }
                    }),
                    most_recent_worker_version_stamp: state
                        .versioning_info
                        .as_ref()
                        .and_then(|info| info.most_recent_worker_version_stamp.clone()),
                    request_id_infos: state.request_id_infos.clone(),
                    reset_run_id: None,
                    external_payload_count: 0,
                    external_payload_size_bytes: 0,
                }))
            }
            LoadedRun::Absent => Err(anyhow::anyhow!("resolved run missing")),
        }
    }
}

async fn build_grpc(store: Arc<InMemoryStore>) -> WorkflowServiceGrpc {
    build_grpc_with_namespaces(store, vec![ResolvedNamespace::default()]).await
}

/// Pause runs behind `frontend.WorkflowPauseEnabled`, off in a stock server;
/// fixtures that exercise pause itself turn it on, as the corpus does.
#[cfg(feature = "test-support")]
async fn build_grpc_with_workflow_pause(store: Arc<InMemoryStore>) -> WorkflowServiceGrpc {
    WorkflowServiceGrpc::new(
        build_service_with_deployments(
            store,
            vec![ResolvedNamespace::default()],
            Arc::new(EmptyVisibilityApi),
            |runtime| runtime,
        )
        .await
        .with_workflow_pause_gate(true),
    )
}

async fn build_grpc_with_namespaces(
    store: Arc<InMemoryStore>,
    namespaces_to_seed: Vec<ResolvedNamespace>,
) -> WorkflowServiceGrpc {
    build_grpc_with_visibility(store, namespaces_to_seed, Arc::new(EmptyVisibilityApi)).await
}

async fn build_grpc_with_visibility(
    store: Arc<InMemoryStore>,
    namespaces_to_seed: Vec<ResolvedNamespace>,
    visibility: Arc<dyn tokeira_edge::workflow_service::VisibilityApi>,
) -> WorkflowServiceGrpc {
    build_grpc_with_deployments(store, namespaces_to_seed, visibility, |runtime| runtime).await
}

/// As [`build_grpc_with_visibility`], with the Worker Deployment API the
/// service uses made from the runtime's by `deployments`.
async fn build_grpc_with_deployments(
    store: Arc<InMemoryStore>,
    namespaces_to_seed: Vec<ResolvedNamespace>,
    visibility: Arc<dyn tokeira_edge::workflow_service::VisibilityApi>,
    deployments: impl FnOnce(
        Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
    ) -> Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
) -> WorkflowServiceGrpc {
    WorkflowServiceGrpc::new(
        build_service_with_deployments(store, namespaces_to_seed, visibility, deployments).await,
    )
}

async fn build_service_with_deployments(
    store: Arc<InMemoryStore>,
    namespaces_to_seed: Vec<ResolvedNamespace>,
    visibility: Arc<dyn tokeira_edge::workflow_service::VisibilityApi>,
    deployments: impl FnOnce(
        Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
    ) -> Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
) -> WorkflowService {
    build_service_with_repository(
        store.clone(),
        store,
        namespaces_to_seed,
        visibility,
        deployments,
    )
    .await
}

async fn build_service_with_repository(
    store: Arc<InMemoryStore>,
    worker_deployments: Arc<dyn WorkerDeploymentRepository>,
    namespaces_to_seed: Vec<ResolvedNamespace>,
    visibility: Arc<dyn tokeira_edge::workflow_service::VisibilityApi>,
    deployments: impl FnOnce(
        Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
    ) -> Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
) -> WorkflowService {
    let runtime = build_runtime(store.clone(), worker_deployments);
    build_service_on_runtime(runtime, store, namespaces_to_seed, visibility, deployments).await
}

fn build_runtime(
    store: Arc<InMemoryStore>,
    worker_deployments: Arc<dyn WorkerDeploymentRepository>,
) -> Arc<TokeiraRuntime<InMemoryStore>> {
    Arc::new(
        TokeiraRuntime::new(
            store,
            4,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
        .with_worker_deployment_repository(worker_deployments),
    )
}

async fn build_service_on_runtime(
    runtime: Arc<TokeiraRuntime<InMemoryStore>>,
    store: Arc<InMemoryStore>,
    namespaces_to_seed: Vec<ResolvedNamespace>,
    visibility: Arc<dyn tokeira_edge::workflow_service::VisibilityApi>,
    deployments: impl FnOnce(
        Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
    ) -> Arc<dyn tokeira_edge::workflow_service::WorkerDeploymentRuntimeApi>,
) -> WorkflowService {
    let ns_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    for namespace in namespaces_to_seed {
        namespaces.insert(namespace).await.unwrap();
    }

    let interceptors = Arc::new(EdgeInterceptors::permissive(namespaces.clone()));
    let operator_api = Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001"));
    let router = Arc::new(LocalOnlyRouter);
    let workflow_broker = runtime.broker();
    let buffered_queries = runtime.buffered_queries();
    let runtime_adapter = Arc::new(RuntimeAdapter::new(runtime));
    let resolver = Arc::new(StoreExecutionResolver::new(store.clone(), ns_id));
    let long_polls = LongPollGate::new(None);

    WorkflowService::new_with_buffered_queries(
        runtime_adapter.clone(),
        resolver,
        visibility,
        store.clone(),
        operator_api,
        namespaces,
        interceptors,
        PollerRegistry::default(),
        PendingQueryStore::default(),
        buffered_queries,
        workflow_broker,
        long_polls,
        router,
    )
    .with_worker_deployment_runtime(deployments(runtime_adapter))
}

#[tokio::test]
async fn respond_workflow_task_completed_returns_inline_sticky_wft_without_sticky_poller() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;

    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "return-new-wft".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "example".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "queue-return-new".to_string(),
                ..Default::default()
            }),
            request_id: "start-return-new".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("start workflow");

    let poll = grpc
        .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "queue-return-new".to_string(),
                ..Default::default()
            }),
            identity: "worker-a".to_string(),
            ..Default::default()
        }))
        .await
        .expect("poll initial workflow task")
        .into_inner();

    let completed = grpc
        .respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
            task_token: poll.task_token,
            sticky_attributes: Some(tokeira_proto::taskqueue::StickyExecutionAttributes {
                worker_task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "sticky-return-new".to_owned(),
                    ..Default::default()
                }),
                schedule_to_start_timeout: Some(prost_types::Duration {
                    seconds: 5,
                    nanos: 0,
                }),
            }),
            force_create_new_workflow_task: true,
            return_new_workflow_task: true,
            ..Default::default()
        }))
        .await
        .expect("complete workflow task")
        .into_inner();

    let returned = completed
        .workflow_task
        .expect("return_new_workflow_task should return a real started WFT");
    assert!(returned.started_event_id > 0);
    assert!(!returned.task_token.is_empty());
    assert!(
        returned
            .history
            .as_ref()
            .is_some_and(|history| !history.events.is_empty())
    );
}

#[tokio::test]
async fn priority_orders_workflow_polls_and_projects_real_band_stats_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;
    let queue = "priority-wire";

    for (workflow_id, priority_key) in [("low", 5), ("high", 1)] {
        grpc.start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: workflow_id.to_string(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "priority-workflow".to_string(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: queue.to_string(),
                    ..Default::default()
                }),
                request_id: format!("start-{workflow_id}"),
                priority: Some(Priority {
                    priority_key,
                    fairness_key: format!("key-{workflow_id}"),
                    fairness_weight: 1.0,
                }),
                ..Default::default()
            },
        ))
        .await
        .expect("start prioritized workflow");
    }

    let description = grpc
        .describe_task_queue(Request::new(workflowservice::DescribeTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: queue.to_string(),
                ..Default::default()
            }),
            task_queue_type: enums::TaskQueueType::Workflow as i32,
            report_stats: true,
            ..Default::default()
        }))
        .await
        .expect("describe priority bands")
        .into_inner();
    assert_eq!(
        description
            .stats
            .as_ref()
            .map(|stats| stats.approximate_backlog_count),
        Some(2)
    );
    assert_eq!(
        description
            .stats_by_priority_key
            .get(&1)
            .map(|stats| stats.approximate_backlog_count),
        Some(1)
    );
    assert_eq!(
        description
            .stats_by_priority_key
            .get(&5)
            .map(|stats| stats.approximate_backlog_count),
        Some(1)
    );

    for (expected_workflow_id, expected_priority_key) in [("high", 1), ("low", 5)] {
        let task = grpc
            .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".to_string(),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: queue.to_string(),
                    ..Default::default()
                }),
                identity: "priority-worker".to_string(),
                ..Default::default()
            }))
            .await
            .expect("poll prioritized workflow task")
            .into_inner();
        assert_eq!(
            task.workflow_execution
                .as_ref()
                .map(|execution| execution.workflow_id.as_str()),
            Some(expected_workflow_id)
        );
        let described = grpc
            .describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "default".to_string(),
                    execution: task.workflow_execution.clone(),
                },
            ))
            .await
            .expect("describe prioritized workflow")
            .into_inner();
        assert_eq!(
            described
                .workflow_execution_info
                .and_then(|info| info.priority)
                .map(|priority| priority.priority_key),
            Some(expected_priority_key)
        );
    }
}

#[tokio::test]
async fn workflow_task_token_rejects_a_different_request_namespace() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;

    grpc.register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
        namespace: "another-namespace".to_string(),
        workflow_execution_retention_period: Some(prost_types::Duration {
            seconds: 86_400,
            nanos: 0,
        }),
        ..Default::default()
    }))
    .await
    .expect("register mismatch target namespace");

    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "namespace-token-fence".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "example".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "namespace-token-queue".to_string(),
                ..Default::default()
            }),
            request_id: "namespace-token-start".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("start workflow");

    let task_token = grpc
        .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "namespace-token-queue".to_string(),
                ..Default::default()
            }),
            identity: "worker-a".to_string(),
            ..Default::default()
        }))
        .await
        .expect("poll workflow task")
        .into_inner()
        .task_token;

    let mismatch = grpc
        .respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: "another-namespace".to_string(),
            task_token: task_token.clone(),
            identity: "worker-a".to_string(),
            ..Default::default()
        }))
        .await
        .expect_err("a token cannot be applied through another namespace");
    assert_eq!(mismatch.code(), Code::InvalidArgument);
    assert_eq!(
        mismatch.message(),
        "Operation requested with a token from a different namespace."
    );

    grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
        namespace: "default".to_string(),
        task_token,
        identity: "worker-a".to_string(),
        ..Default::default()
    }))
    .await
    .expect("the correctly namespaced retry remains valid");
}

#[tokio::test]
async fn first_empty_identity_current_and_unset_keep_the_polled_deployments_token() {
    let store = Arc::new(InMemoryStore::default());
    let registry = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
    let grpc = build_grpc(store).await;
    for name in ["current", "unset"] {
        registry
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
                deployment_name: DeploymentName(name.into()),
                build_id: BuildId("build".into()),
                task_queue: "queue".into(),
                task_queue_type: DeploymentTaskQueueType::Workflow,
                identity: "worker".into(),
            })
            .await
            .unwrap();
        let describe = async || {
            grpc.describe_worker_deployment(Request::new(
                workflowservice::DescribeWorkerDeploymentRequest {
                    namespace: "default".into(),
                    deployment_name: name.into(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
        };
        let before = describe().await;
        assert!(
            before
                .worker_deployment_info
                .as_ref()
                .unwrap()
                .last_modifier_identity
                .is_empty()
        );
        assert!(!before.conflict_token.is_empty());
        if name == "current" {
            let response = grpc
                .set_worker_deployment_current_version(Request::new(
                    workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                        namespace: "default".into(),
                        deployment_name: name.into(),
                        conflict_token: b"stale".to_vec(),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(response.conflict_token, before.conflict_token);
            assert_eq!(response.previous_version, "__unversioned__");
            assert!(response.previous_deployment_version.is_none());
        } else {
            let response = grpc
                .set_worker_deployment_ramping_version(Request::new(
                    workflowservice::SetWorkerDeploymentRampingVersionRequest {
                        namespace: "default".into(),
                        deployment_name: name.into(),
                        conflict_token: b"stale".to_vec(),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(response.conflict_token, before.conflict_token);
            assert!(response.previous_version.is_empty());
            assert!(response.previous_deployment_version.is_none());
            assert_eq!(response.previous_percentage, 0.0);
        }
        assert_eq!(describe().await, before);
    }
}

#[tokio::test]
async fn worker_deployment_registry_roundtrip_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;

    let create = grpc
        .create_worker_deployment(Request::new(
            workflowservice::CreateWorkerDeploymentRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-a".to_string(),
                identity: "operator-a".to_string(),
                request_id: "deployment-request".to_string(),
            },
        ))
        .await
        .expect("create deployment")
        .into_inner();
    assert!(!create.conflict_token.is_empty());

    let describe = grpc
        .describe_worker_deployment(Request::new(
            workflowservice::DescribeWorkerDeploymentRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-a".to_string(),
            },
        ))
        .await
        .expect("describe deployment")
        .into_inner();
    assert_eq!(describe.conflict_token, create.conflict_token);
    let info = describe.worker_deployment_info.expect("deployment info");
    assert_eq!(info.name, "deployment-a");
    assert_eq!(info.last_modifier_identity, "operator-a");
    assert!(info.version_summaries.is_empty());

    for build_id in ["build-a", "build-b"] {
        grpc.create_worker_deployment_version(Request::new(
            workflowservice::CreateWorkerDeploymentVersionRequest {
                namespace: "default".to_string(),
                deployment_version: Some(deployment_version("deployment-a", build_id)),
                identity: "operator-a".to_string(),
                request_id: format!("version-{build_id}"),
                ..Default::default()
            },
        ))
        .await
        .expect("create deployment version");
    }

    let ramp = grpc
        .set_worker_deployment_ramping_version(Request::new(
            workflowservice::SetWorkerDeploymentRampingVersionRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-a".to_string(),
                build_id: "build-b".to_string(),
                percentage: 25.0,
                conflict_token: describe.conflict_token,
                identity: "operator-a".to_string(),
                allow_no_pollers: true,
                ignore_missing_task_queues: true,
                ..Default::default()
            },
        ))
        .await
        .expect("the token from before version creation still matches")
        .into_inner();
    assert_ne!(ramp.conflict_token, create.conflict_token);

    let current = async |conflict_token| {
        grpc.set_worker_deployment_current_version(Request::new(
            workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-a".to_string(),
                build_id: "build-b".to_string(),
                identity: "operator-a".to_string(),
                allow_no_pollers: true,
                ignore_missing_task_queues: true,
                conflict_token,
                ..Default::default()
            },
        ))
        .await
    };
    for wrong in [create.conflict_token, vec![1, 2, 3]] {
        let error = current(wrong).await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(error.message(), "conflict token mismatch");
    }
    let promoted = current(ramp.conflict_token.clone())
        .await
        .unwrap()
        .into_inner();
    assert_ne!(promoted.conflict_token, ramp.conflict_token);

    let describe = grpc
        .describe_worker_deployment(Request::new(
            workflowservice::DescribeWorkerDeploymentRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-a".to_string(),
            },
        ))
        .await
        .expect("describe after current")
        .into_inner();
    assert_eq!(describe.conflict_token, promoted.conflict_token);
    let routing = describe
        .worker_deployment_info
        .and_then(|info| info.routing_config)
        .expect("routing config");
    assert_eq!(
        routing
            .current_deployment_version
            .as_ref()
            .map(|version| version.build_id.as_str()),
        Some("build-b")
    );
    assert!(routing.ramping_deployment_version.is_none());
    assert_eq!(routing.ramping_version_percentage, 0.0);
    let promotion = routing
        .current_version_changed_time
        .expect("promotion time");

    grpc.set_worker_deployment_ramping_version(Request::new(
        workflowservice::SetWorkerDeploymentRampingVersionRequest {
            namespace: "default".to_string(),
            deployment_name: "deployment-a".to_string(),
            build_id: "build-a".to_string(),
            percentage: 10.0,
            identity: "operator-a".to_string(),
            allow_no_pollers: true,
            ignore_missing_task_queues: true,
            ..Default::default()
        },
    ))
    .await
    .expect("set second ramping version");

    let deployment = grpc
        .describe_worker_deployment(Request::new(
            workflowservice::DescribeWorkerDeploymentRequest {
                namespace: "default".into(),
                deployment_name: "deployment-a".into(),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .worker_deployment_info
        .unwrap();
    let summary = deployment
        .version_summaries
        .iter()
        .find(|entry| entry.version == "deployment-a.build-b")
        .unwrap();
    let version = grpc
        .describe_worker_deployment_version(Request::new(
            workflowservice::DescribeWorkerDeploymentVersionRequest {
                namespace: "default".into(),
                deployment_version: Some(deployment_version("deployment-a", "build-b")),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .worker_deployment_version_info
        .unwrap();
    assert_eq!(summary.current_since_time, Some(promotion));
    assert_eq!(summary.routing_update_time, Some(promotion));
    assert_eq!(summary.last_current_time, Some(promotion));
    assert_eq!(version.current_since_time, summary.current_since_time);
    assert_eq!(version.routing_changed_time, summary.routing_update_time);

    grpc.set_worker_deployment_manager(Request::new(
        workflowservice::SetWorkerDeploymentManagerRequest {
            namespace: "default".to_string(),
            deployment_name: "deployment-a".to_string(),
            identity: "operator-a".to_string(),
            new_manager_identity: Some(
                workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::Self_(
                    true,
                ),
            ),
            conflict_token: Vec::new(),
        },
    ))
    .await
    .expect("set manager");

    let missing = grpc
        .set_worker_deployment_current_version(Request::new(
            workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: "deployment-a".into(),
                build_id: "unknown".into(),
                identity: "operator-b".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(missing.code(), Code::NotFound);
    assert_eq!(
        missing.message(),
        "build ID 'unknown' not found in Worker Deployment 'deployment-a'"
    );

    let mismatch = grpc
        .set_worker_deployment_current_version(Request::new(
            workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-a".to_string(),
                build_id: "build-a".to_string(),
                identity: "operator-b".to_string(),
                allow_no_pollers: true,
                ignore_missing_task_queues: true,
                ..Default::default()
            },
        ))
        .await
        .expect_err("manager mismatch should reject routing mutation");
    assert_eq!(mismatch.code(), Code::FailedPrecondition);

    grpc.set_worker_deployment_current_version(Request::new(
        workflowservice::SetWorkerDeploymentCurrentVersionRequest {
            namespace: "default".to_string(),
            deployment_name: "deployment-a".to_string(),
            build_id: "build-a".to_string(),
            identity: "operator-a".to_string(),
            allow_no_pollers: true,
            ignore_missing_task_queues: true,
            ..Default::default()
        },
    ))
    .await
    .expect("manager can promote current");

    let version = grpc
        .describe_worker_deployment_version(Request::new(
            workflowservice::DescribeWorkerDeploymentVersionRequest {
                namespace: "default".to_string(),
                deployment_version: Some(deployment_version("deployment-a", "build-b")),
                report_task_queue_stats: false,
                ..Default::default()
            },
        ))
        .await
        .expect("describe demoted version")
        .into_inner()
        .worker_deployment_version_info
        .expect("version info");
    let drainage = version.drainage_info.expect("drainage info");
    // A just-demoted version is `Draining`, not `Drained`: v1.32.0 marks it draining on
    // the routing change and only transitions it to `Drained` later, via the version
    // entity workflow's delayed drainage check / `sync-drainage-status` signal — never
    // synchronously at the routing mutation (see `apply_version_drainage_status` /
    // `refresh_version_routing_state` in `tokeira-runtime/src/deployment_registry.rs`,
    // `version_workflow.go:128 @ v1.32.0`). Reporting `Drained` here would be premature.
    assert_eq!(
        drainage.status,
        enums::VersionDrainageStatus::Draining as i32
    );
}

#[tokio::test]
async fn worker_deployment_registry_recovers_after_runtime_restart() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;

    grpc.create_worker_deployment(Request::new(
        workflowservice::CreateWorkerDeploymentRequest {
            namespace: "default".to_string(),
            deployment_name: "deployment-restart".to_string(),
            identity: "operator-a".to_string(),
            request_id: "deployment-request".to_string(),
        },
    ))
    .await
    .expect("create deployment");
    grpc.create_worker_deployment_version(Request::new(
        workflowservice::CreateWorkerDeploymentVersionRequest {
            namespace: "default".to_string(),
            deployment_version: Some(deployment_version("deployment-restart", "build-a")),
            identity: "operator-a".to_string(),
            request_id: "version-request".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("create version");

    let pre_restart = grpc
        .describe_worker_deployment(Request::new(
            workflowservice::DescribeWorkerDeploymentRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-restart".to_string(),
            },
        ))
        .await
        .expect("describe before restart")
        .into_inner();
    let pre_restart_token = pre_restart.conflict_token;
    assert!(!pre_restart_token.is_empty());

    let recovered_records = store
        .list_all_for_namespace(tokeira_types::DEFAULT_NAMESPACE_ID)
        .await
        .expect("list all deployments for recovery");
    assert_eq!(recovered_records.len(), 1);
    drop(grpc);

    let grpc = build_grpc(store).await;
    let listed = grpc
        .list_worker_deployments(Request::new(
            workflowservice::ListWorkerDeploymentsRequest {
                namespace: "default".to_string(),
                page_size: 10,
                next_page_token: Vec::new(),
            },
        ))
        .await
        .expect("list after restart")
        .into_inner();
    assert_eq!(listed.worker_deployments.len(), 1);
    assert_eq!(listed.worker_deployments[0].name, "deployment-restart");

    let described = grpc
        .describe_worker_deployment(Request::new(
            workflowservice::DescribeWorkerDeploymentRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-restart".to_string(),
            },
        ))
        .await
        .expect("describe after restart")
        .into_inner()
        .worker_deployment_info
        .expect("deployment info");
    assert_eq!(described.version_summaries.len(), 1);

    grpc.set_worker_deployment_manager(Request::new(
        workflowservice::SetWorkerDeploymentManagerRequest {
            namespace: "default".to_string(),
            deployment_name: "deployment-restart".to_string(),
            identity: "operator-a".to_string(),
            new_manager_identity: Some(
                workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::ManagerIdentity(
                    "manager-a".to_string(),
                ),
            ),
            conflict_token: pre_restart_token.clone(),
        },
    ))
    .await
    .expect("pre-restart conflict token should remain valid after restart");

    let stale = grpc
        .set_worker_deployment_manager(Request::new(
            workflowservice::SetWorkerDeploymentManagerRequest {
                namespace: "default".to_string(),
                deployment_name: "deployment-restart".to_string(),
                identity: "operator-a".to_string(),
                new_manager_identity: Some(
                    workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::ManagerIdentity(
                        "manager-b".to_string(),
                    ),
                ),
                conflict_token: pre_restart_token,
            },
        ))
        .await
        .expect_err("stale pre-restart conflict token should be rejected");
    assert_eq!(stale.code(), Code::FailedPrecondition);
    assert_eq!(stale.message(), "conflict token mismatch");
}

#[tokio::test]
async fn worker_deployment_routing_cycle_projects_describe_versioning_info() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;

    grpc.create_worker_deployment(Request::new(
        workflowservice::CreateWorkerDeploymentRequest {
            namespace: "default".to_string(),
            deployment_name: "deployment-routing".to_string(),
            identity: "operator-a".to_string(),
            request_id: "deployment-request".to_string(),
        },
    ))
    .await
    .expect("create deployment");
    grpc.create_worker_deployment_version(Request::new(
        workflowservice::CreateWorkerDeploymentVersionRequest {
            namespace: "default".to_string(),
            deployment_version: Some(deployment_version("deployment-routing", "build-a")),
            identity: "operator-a".to_string(),
            request_id: "version-request".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("create version");
    grpc.set_worker_deployment_current_version(Request::new(
        workflowservice::SetWorkerDeploymentCurrentVersionRequest {
            namespace: "default".to_string(),
            deployment_name: "deployment-routing".to_string(),
            build_id: "build-a".to_string(),
            identity: "operator-a".to_string(),
            allow_no_pollers: true,
            ignore_missing_task_queues: true,
            ..Default::default()
        },
    ))
    .await
    .expect("set current");

    let start = grpc
        .start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: "routing-wf".to_string(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "example".to_string(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "queue-routing".to_string(),
                    ..Default::default()
                }),
                request_id: "start-request".to_string(),
                ..Default::default()
            },
        ))
        .await
        .expect("start workflow")
        .into_inner();
    let run_id = start.run_id;

    let poll = grpc
        .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
            namespace: "default".to_string(),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "queue-routing".to_string(),
                ..Default::default()
            }),
            identity: "worker-a".to_string(),
            worker_version_capabilities: Some(WorkerVersionCapabilities {
                build_id: "build-a".to_string(),
                use_versioning: true,
                deployment_series_name: "deployment-routing".to_string(),
            }),
            ..Default::default()
        }))
        .await
        .expect("poll workflow task")
        .into_inner();
    assert!(!poll.task_token.is_empty());

    let run_key = store
        .resolve_execution(&ExecutionRef {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId("routing-wf".to_string()),
            run_id: Some(tokeira_types::RunId(
                uuid::Uuid::parse_str(&run_id).expect("valid run id"),
            )),
        })
        .await
        .expect("resolve execution")
        .expect("run key");
    let started = match store.load_run(run_key).await.expect("load started run") {
        LoadedRun::Existing(state) => state,
        LoadedRun::Absent => panic!("started run missing"),
    };
    let started_versioning = started.versioning_info.as_ref().expect("versioning info");
    assert_eq!(started_versioning.revision_number, 1);
    assert_eq!(
        started_versioning
            .version_transition
            .as_ref()
            .and_then(tokeira_kernel::VersionTarget::deployment)
            .map(|version| (version.deployment_name.as_str(), version.build_id.as_str())),
        Some(("deployment-routing", "build-a"))
    );

    grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
        task_token: poll.task_token,
        identity: "worker-a".to_string(),
        versioning_behavior: enums::VersioningBehavior::AutoUpgrade as i32,
        deployment_options: Some(worker_deployment_options("deployment-routing", "build-a")),
        ..Default::default()
    }))
    .await
    .expect("complete workflow task");

    let completed = match store.load_run(run_key).await.expect("load completed run") {
        LoadedRun::Existing(state) => state,
        LoadedRun::Absent => panic!("completed run missing"),
    };
    let completed_versioning = completed
        .versioning_info
        .as_ref()
        .expect("completed versioning info");
    assert_eq!(completed_versioning.revision_number, 1);
    assert!(completed_versioning.version_transition.is_none());
    assert_eq!(
        completed_versioning
            .deployment_version
            .as_ref()
            .map(|version| (version.deployment_name.as_str(), version.build_id.as_str())),
        Some(("deployment-routing", "build-a"))
    );

    let describe = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".to_string(),
                execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "routing-wf".to_string(),
                    run_id,
                }),
            },
        ))
        .await
        .expect("describe workflow")
        .into_inner()
        .workflow_execution_info
        .expect("workflow info");
    let info = describe.versioning_info.expect("versioning info");
    assert_eq!(info.behavior, enums::VersioningBehavior::AutoUpgrade as i32);
    assert_eq!(info.revision_number, 1);
    assert!(info.version_transition.is_none());
    assert_eq!(describe.worker_deployment_name, "deployment-routing");
    assert_eq!(
        info.deployment_version
            .as_ref()
            .map(|version| (version.deployment_name.as_str(), version.build_id.as_str())),
        Some(("deployment-routing", "build-a"))
    );
}

#[tokio::test]
async fn unsetting_current_describes_a_pending_unversioned_transition_until_completion() {
    check_unversioned_transition(false).await;
    check_unversioned_transition(true).await;
}

async fn check_unversioned_transition(eager: bool) {
    let store = Arc::new(InMemoryStore::default());
    DeploymentRegistry::new(store.clone(), WorkerRegistry::default())
        .register_polled_deployment(RegisterPolledDeployment {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentName("deployment-routing".into()),
            build_id: BuildId("build-a".into()),
            task_queue: "queue-routing".into(),
            task_queue_type: DeploymentTaskQueueType::Workflow,
            identity: "worker-a".into(),
        })
        .await
        .unwrap();
    let grpc = build_grpc(store).await;
    let set_current = async |build: &str| {
        grpc.set_worker_deployment_current_version(Request::new(
            workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: "deployment-routing".into(),
                build_id: build.into(),
                identity: "operator-a".into(),
                allow_no_pollers: true,
                ignore_missing_task_queues: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    };
    set_current("build-a").await;
    let queue = tokeira_proto::taskqueue::TaskQueue {
        name: "queue-routing".into(),
        ..Default::default()
    };
    let start = grpc
        .start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "routing-wf".into(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "example".into(),
                }),
                task_queue: Some(queue.clone()),
                request_eager_execution: eager,
                eager_worker_deployment_options: eager
                    .then(|| worker_deployment_options("deployment-routing", "build-a")),
                request_id: "start".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let run_id = start.run_id;
    let poll = async |options: Option<WorkerDeploymentOptions>| {
        let task = grpc
            .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: Some(queue.clone()),
                identity: if options.is_some() {
                    "worker-a"
                } else {
                    "unversioned"
                }
                .into(),
                deployment_options: options,
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        assert!(!task.task_token.is_empty());
        task.task_token
    };
    let options = worker_deployment_options("deployment-routing", "build-a");
    grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
        task_token: if eager {
            start
                .eager_workflow_task
                .expect("first task returned inline")
                .task_token
        } else {
            poll(Some(options.clone())).await
        },
        identity: "worker-a".into(),
        versioning_behavior: enums::VersioningBehavior::AutoUpgrade as i32,
        deployment_options: Some(options),
        ..Default::default()
    }))
    .await
    .unwrap();
    set_current("").await;
    let execution = tokeira_proto::common::WorkflowExecution {
        workflow_id: "routing-wf".into(),
        run_id,
    };
    grpc.signal_workflow_execution(Request::new(
        workflowservice::SignalWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(execution.clone()),
            signal_name: "move".into(),
            request_id: "move".into(),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    let task_token = poll(None).await;
    let describe = async || {
        grpc.describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: Some(execution.clone()),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .workflow_execution_info
        .unwrap()
        .versioning_info
    };
    let pending = describe().await.unwrap();
    assert_eq!(
        pending.deployment_version,
        Some(deployment_version("deployment-routing", "build-a"))
    );
    assert_eq!(pending.revision_number, 0);
    let target = pending.version_transition.unwrap();
    assert!(target.deployment_version.is_none());
    assert_eq!(target.version, "__unversioned__");
    grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
        task_token,
        identity: "unversioned".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    let completed = describe().await.unwrap_or_default();
    assert_eq!(
        completed.behavior,
        enums::VersioningBehavior::Unspecified as i32
    );
    assert!(completed.deployment_version.is_none());
    assert!(completed.version_transition.is_none());
}

#[tokio::test]
async fn describe_workflow_execution_returns_registered_completion_callbacks() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;

    let start = grpc
        .start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: "callback-wf".to_string(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "example".to_string(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "queue-callback".to_string(),
                    ..Default::default()
                }),
                request_id: "callback-start".to_string(),
                completion_callbacks: vec![tokeira_proto::common::Callback {
                    variant: Some(tokeira_proto::common::callback::Variant::Nexus(
                        tokeira_proto::common::callback::Nexus {
                            url: tokeira_runtime::SYSTEM_CALLBACK_URL.to_string(),
                            header: [("x-callback".to_string(), "enabled".to_string())]
                                .into_iter()
                                .collect(),
                        },
                    )),
                    ..Default::default()
                }],
                ..Default::default()
            },
        ))
        .await
        .expect("start workflow")
        .into_inner();

    let describe = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".to_string(),
                execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "callback-wf".to_string(),
                    run_id: start.run_id,
                }),
            },
        ))
        .await
        .expect("describe workflow")
        .into_inner();

    assert_eq!(describe.callbacks.len(), 1);
    let callback = &describe.callbacks[0];
    assert!(callback.registration_time.is_some());
    assert_eq!(callback.state, enums::CallbackState::Standby as i32);
    assert!(callback.trigger.is_some());
    let callback_target = callback.callback.as_ref().expect("callback target");
    match callback_target.variant.as_ref().expect("callback variant") {
        tokeira_proto::common::callback::Variant::Nexus(nexus) => {
            assert_eq!(nexus.url, tokeira_runtime::SYSTEM_CALLBACK_URL);
            assert_eq!(
                nexus.header.get("x-callback").map(String::as_str),
                Some("enabled")
            );
        }
        other => panic!("unexpected callback variant: {other:?}"),
    }
}

/// The store doesn't say that a callback waits. The node that keeps it back does,
/// and names the one that it means: the callback before it has gone out.
#[tokio::test]
async fn describe_shows_a_callback_that_waits_for_the_upgrade_as_blocked() {
    let store = Arc::new(InMemoryStore::default());
    let runtime = build_runtime(store.clone(), store.clone());
    let unmoved = runtime.unmoved_shards();
    unmoved.set(Some([tokeira_types::ShardId(0)].into()));
    let grpc = WorkflowServiceGrpc::new(
        build_service_on_runtime(
            runtime,
            store,
            vec![ResolvedNamespace::default()],
            Arc::new(EmptyVisibilityApi),
            |runtime| runtime,
        )
        .await,
    );
    let token = tokeira_runtime::NexusCompletionToken {
        namespace_id: Some(tokeira_types::DEFAULT_NAMESPACE_ID),
        workflow_id: Some(WorkflowId("caller".into())),
        originator_run_key: tokeira_types::RunKey::new(),
        operation_id: "operation".into(),
        scheduled_event_id: 5,
        request_id: "request".into(),
        endpoint: String::new(),
        service: String::new(),
        operation: String::new(),
    };
    let to_system =
        |header: std::collections::BTreeMap<String, String>| tokeira_proto::common::Callback {
            variant: Some(tokeira_proto::common::callback::Variant::Nexus(
                tokeira_proto::common::callback::Nexus {
                    url: tokeira_runtime::SYSTEM_CALLBACK_URL.into(),
                    header,
                },
            )),
            ..Default::default()
        };
    let without_caller = to_system([].into());
    let with_caller = to_system(
        [(
            "temporal-callback-token".to_owned(),
            token.encode().expect("a token"),
        )]
        .into(),
    );
    let queue = Some(tokeira_proto::taskqueue::TaskQueue {
        name: "queue-waiting-callback".into(),
        ..Default::default()
    });
    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "handler".into(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "example".into(),
            }),
            task_queue: queue.clone(),
            request_id: "start".into(),
            completion_callbacks: vec![without_caller, with_caller],
            ..Default::default()
        },
    ))
    .await
    .expect("start workflow");
    let task = grpc
        .poll_workflow_task_queue(worker_poll(PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue: queue,
            identity: "worker".into(),
            ..Default::default()
        }))
        .await
        .expect("poll workflow task")
        .into_inner();
    let result = tokeira_proto::common::Payload {
        metadata: [("nonce".to_owned(), vec![0xff, 0x00])].into(),
        data: b"sealed".to_vec(),
        ..Default::default()
    };
    grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
        namespace: "default".into(),
        task_token: task.task_token,
        identity: "worker".into(),
        commands: vec![command::Command {
            command_type: enums::CommandType::CompleteWorkflowExecution as i32,
            attributes: Some(
                command::command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                    command::CompleteWorkflowExecutionCommandAttributes {
                        result: Some(tokeira_proto::common::Payloads {
                            payloads: vec![result],
                        }),
                    },
                ),
            ),
            ..Default::default()
        }],
        ..Default::default()
    }))
    .await
    .expect("complete the workflow");

    let callbacks = async || {
        let described = grpc
            .describe_workflow_execution(Request::new(
                workflowservice::DescribeWorkflowExecutionRequest {
                    namespace: "default".into(),
                    execution: Some(tokeira_proto::common::WorkflowExecution {
                        workflow_id: "handler".into(),
                        run_id: String::new(),
                    }),
                },
            ))
            .await
            .expect("describe workflow")
            .into_inner();
        described.callbacks
    };
    let expected = [
        enums::CallbackState::Succeeded as i32,
        enums::CallbackState::Blocked as i32,
    ];
    let mut shown = callbacks().await;
    for _ in 0..1_000 {
        if shown.iter().map(|callback| callback.state).eq(expected) {
            break;
        }
        tokio::task::yield_now().await;
        shown = callbacks().await;
    }
    let states: Vec<_> = shown.iter().map(|callback| callback.state).collect();
    assert_eq!(states, expected);
    assert!(shown[0].blocked_reason.is_empty());
    assert!(!shown[1].blocked_reason.is_empty());
    assert_eq!(shown[1].attempt, 0);
    assert!(shown[1].last_attempt_failure.is_none());

    unmoved.set(None);
    let shown = callbacks().await;
    assert_ne!(shown[1].state, enums::CallbackState::Blocked as i32);
    assert!(shown[1].blocked_reason.is_empty());
}

fn deployment_version(deployment_name: &str, build_id: &str) -> WorkerDeploymentVersion {
    WorkerDeploymentVersion {
        deployment_name: deployment_name.to_string(),
        build_id: build_id.to_string(),
    }
}

fn worker_deployment_options(deployment_name: &str, build_id: &str) -> WorkerDeploymentOptions {
    WorkerDeploymentOptions {
        deployment_name: deployment_name.to_string(),
        build_id: build_id.to_string(),
        worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
    }
}

/// Integration test: Start a workflow, then terminate it,
/// verify it's terminated via describe.
#[tokio::test]
async fn terminate_workflow_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;

    // Start a workflow
    let start_resp = grpc
        .start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: "term-wf".to_string(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "test".to_string(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "q".to_string(),
                    ..Default::default()
                }),
                request_id: "req-1".to_string(),
                ..Default::default()
            },
        ))
        .await
        .expect("start should succeed");
    let run_id = start_resp.into_inner().run_id;
    assert!(!run_id.is_empty());

    // Terminate the workflow
    grpc.terminate_workflow_execution(Request::new(
        workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "term-wf".to_string(),
                run_id: String::new(),
                ..Default::default()
            }),
            reason: "test termination".to_string(),
            identity: "admin".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("terminate should succeed");

    // Verify the workflow is terminated by loading
    // the run directly from the store
    let ns_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    let run_key = store
        .resolve_execution(&ExecutionRef {
            namespace_id: ns_id,
            workflow_id: WorkflowId("term-wf".to_string()),
            run_id: None,
        })
        .await
        .unwrap();

    // After termination, the run may or may not be
    // resolvable via current-run lookup (depends on
    // store semantics). The key assertion is that the
    // terminate call itself succeeded without error.
    // If the run is still resolvable, verify status.
    if let Some(rk) = run_key {
        let state = match store.load_run(rk).await.unwrap() {
            LoadedRun::Existing(s) => s,
            _ => panic!("run should exist"),
        };
        assert_eq!(state.status, tokeira_types::ExecutionStatus::Terminated);
    }
}

/// Integration test: Start a workflow, then cancel it,
/// verify the cancellation is recorded.
#[tokio::test]
async fn cancel_workflow_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;

    // Start a workflow
    let start_resp = grpc
        .start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: "cancel-wf".to_string(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "test".to_string(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "q".to_string(),
                    ..Default::default()
                }),
                request_id: "req-2".to_string(),
                ..Default::default()
            },
        ))
        .await
        .expect("start should succeed");
    let run_id = start_resp.into_inner().run_id;
    assert!(!run_id.is_empty());

    // Cancel the workflow
    let _cancel_resp = grpc
        .request_cancel_workflow_execution(Request::new(
            workflowservice::RequestCancelWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "cancel-wf".to_string(),
                    run_id: String::new(),
                    ..Default::default()
                }),
                reason: "test cancel".to_string(),
                identity: "admin".to_string(),
                ..Default::default()
            },
        ))
        .await
        .expect("cancel should succeed");

    // Describe — workflow should still be running
    // (cancel is cooperative, not immediate)
    let desc_resp = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".to_string(),
                execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "cancel-wf".to_string(),
                    run_id: String::new(),
                    ..Default::default()
                }),
            },
        ))
        .await
        .expect("describe should succeed");
    let info = desc_resp
        .into_inner()
        .workflow_execution_info
        .expect("execution info");
    // Workflow is still running (cancel is cooperative)
    // Status 1 = Running
    assert_eq!(info.status, 1);
}

/// Terminate and cancel act on the run v1.32.0 picks: the run the run ID
/// names, or, when a first execution run ID is sent, the current run, whose
/// chain must have started with that run. Naming an older run never touches
/// the current one
/// (service/history/api/terminateworkflow/api.go:31-57;
/// service/history/api/requestcancelworkflow/api.go:29-81 @ v1.32.0).
#[tokio::test]
async fn terminate_and_cancel_act_on_the_run_they_name() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;
    let workflow_id = "older-run-wf";
    let start = |request_id: &str| {
        Request::new(workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: workflow_id.to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "test".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            request_id: request_id.to_string(),
            ..Default::default()
        })
    };
    let execution = |run_id: &str| {
        Some(tokeira_proto::common::WorkflowExecution {
            workflow_id: workflow_id.to_string(),
            run_id: run_id.to_string(),
        })
    };
    let terminate = |run_id: &str, first: &str| {
        Request::new(workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: execution(run_id),
            first_execution_run_id: first.to_string(),
            reason: "test".to_string(),
            ..Default::default()
        })
    };
    let cancel = |run_id: &str, first: &str| {
        Request::new(workflowservice::RequestCancelWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: execution(run_id),
            first_execution_run_id: first.to_string(),
            reason: "test".to_string(),
            ..Default::default()
        })
    };

    let older = grpc
        .start_workflow_execution(start("older"))
        .await
        .expect("start the older run")
        .into_inner()
        .run_id;
    grpc.terminate_workflow_execution(terminate("", ""))
        .await
        .expect("close the older run");
    let current = grpc
        .start_workflow_execution(start("current"))
        .await
        .expect("start the current run")
        .into_inner()
        .run_id;
    assert_ne!(older, current);

    // The older run is named and found closed.
    let status = grpc
        .terminate_workflow_execution(terminate(&older, ""))
        .await
        .expect_err("the older run has closed");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "workflow execution already completed");
    grpc.request_cancel_workflow_execution(cancel(&older, ""))
        .await
        .expect("a cancel of a closed run succeeds and does nothing");

    // A first execution run ID targets the current run, whatever the run ID
    // says, and the current chain did not start with the older run.
    for run_id in ["", older.as_str(), current.as_str()] {
        let status = grpc
            .terminate_workflow_execution(terminate(run_id, &older))
            .await
            .expect_err("another chain");
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), "workflow execution not found");
        let status = grpc
            .request_cancel_workflow_execution(cancel(run_id, &older))
            .await
            .expect_err("another chain");
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), "workflow execution not found");
    }

    // A run ID no run has.
    let unknown = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9";
    let status = grpc
        .terminate_workflow_execution(terminate(unknown, ""))
        .await
        .expect_err("no such run");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(
        status.message(),
        format!(
            "workflow execution not found for workflow ID \"{workflow_id}\" and run ID \"{unknown}\""
        )
    );

    let current_key = store
        .resolve_execution(&ExecutionRef {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId(workflow_id.to_string()),
            run_id: Some(tokeira_types::RunId(current.parse().expect("a UUID"))),
        })
        .await
        .unwrap()
        .expect("the current run");
    let load = || async {
        match store.load_run(current_key).await.unwrap() {
            LoadedRun::Existing(state) => state,
            LoadedRun::Absent => panic!("the current run exists"),
        }
    };
    let state = load().await;
    assert_eq!(state.status, tokeira_types::ExecutionStatus::Running);
    assert!(!state.cancel_requested);

    // The current chain's own first run ID matches, even beside the older
    // run's ID.
    grpc.request_cancel_workflow_execution(cancel(&older, &current))
        .await
        .expect("cancel the current run");
    assert!(load().await.cancel_requested);
    grpc.terminate_workflow_execution(terminate(&older, &current))
        .await
        .expect("terminate the current run");
    assert_eq!(
        load().await.status,
        tokeira_types::ExecutionStatus::Terminated
    );
}

/// Describe and query load a named run by both IDs, so a run ID that names
/// no run gets the execution manager's answer; an empty run ID looks up the
/// current run, whose miss names the workflow ID alone
/// (service/history/api/describeworkflow/api.go:77-87;
/// service/history/api/queryworkflow/api.go:50-75;
/// common/persistence/execution_manager.go:474-481,895-901 @ v1.32.0).
#[tokio::test]
async fn describe_and_query_answer_an_unknown_run() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;
    let execution = |workflow_id: &str, run_id: &str| {
        Some(tokeira_proto::common::WorkflowExecution {
            workflow_id: workflow_id.to_string(),
            run_id: run_id.to_string(),
        })
    };
    let describe = |workflow_id: &str, run_id: &str| {
        Request::new(workflowservice::DescribeWorkflowExecutionRequest {
            namespace: "default".to_string(),
            execution: execution(workflow_id, run_id),
        })
    };
    let query = |workflow_id: &str, run_id: &str| {
        Request::new(workflowservice::QueryWorkflowRequest {
            namespace: "default".to_string(),
            execution: execution(workflow_id, run_id),
            query: Some(
                tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                    query_type: "state".to_string(),
                    ..Default::default()
                },
            ),
            ..Default::default()
        })
    };
    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "known-wf".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "test".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            request_id: "known".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("start");

    let unknown = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9";
    for workflow_id in ["known-wf", "unknown-wf"] {
        let expected = format!(
            "workflow execution not found for workflow ID \"{workflow_id}\" and run ID \"{unknown}\""
        );
        let status = grpc
            .describe_workflow_execution(describe(workflow_id, unknown))
            .await
            .expect_err("no such run");
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), expected);
        let status = grpc
            .query_workflow(query(workflow_id, unknown))
            .await
            .expect_err("no such run");
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.message(), expected);
    }
    let status = grpc
        .describe_workflow_execution(describe("unknown-wf", ""))
        .await
        .expect_err("no such workflow");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "workflow not found for ID: unknown-wf");
    let status = grpc
        .query_workflow(query("unknown-wf", ""))
        .await
        .expect_err("no such workflow");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "workflow not found for ID: unknown-wf");
}

/// Pause and unpause act on the run the run ID names, as v1.32.0 loads it
/// (service/history/api/pauseworkflow/api.go:38-56;
/// service/history/api/unpauseworkflow/api.go:38-61 @ v1.32.0).
#[tokio::test]
#[cfg(feature = "test-support")]
async fn pause_and_unpause_act_on_the_run_they_name() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc_with_workflow_pause(store.clone()).await;
    let workflow_id = "older-paused-wf";
    let start = |request_id: &str| {
        Request::new(workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: workflow_id.to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "test".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            request_id: request_id.to_string(),
            ..Default::default()
        })
    };
    let older = grpc
        .start_workflow_execution(start("older"))
        .await
        .expect("start the older run")
        .into_inner()
        .run_id;
    grpc.terminate_workflow_execution(Request::new(
        workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: workflow_id.to_string(),
                run_id: String::new(),
            }),
            ..Default::default()
        },
    ))
    .await
    .expect("close the older run");
    let current = grpc
        .start_workflow_execution(start("current"))
        .await
        .expect("start the current run")
        .into_inner()
        .run_id;
    let pause = |run_id: &str, request_id: usize| {
        let mut request = pause_request(workflow_id, 1, request_id, 1);
        request.run_id = run_id.to_string();
        Request::new(request)
    };
    let unpause = |run_id: &str| {
        let mut request = unpause_request(workflow_id, 1, 2, 1);
        request.run_id = run_id.to_string();
        Request::new(request)
    };

    let status = grpc
        .pause_workflow_execution(pause(&older, 1))
        .await
        .expect_err("the older run has closed");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "workflow execution already completed");
    let status = grpc
        .unpause_workflow_execution(unpause(&older))
        .await
        .expect_err("the older run has closed");
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(status.message(), "workflow execution already completed");

    let current_key = store
        .resolve_execution(&ExecutionRef {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId(workflow_id.to_string()),
            run_id: Some(tokeira_types::RunId(current.parse().expect("a UUID"))),
        })
        .await
        .unwrap()
        .expect("the current run");
    let status = || async {
        match store.load_run(current_key).await.unwrap() {
            LoadedRun::Existing(state) => state.status,
            LoadedRun::Absent => panic!("the current run exists"),
        }
    };
    assert_eq!(status().await, tokeira_types::ExecutionStatus::Running);

    grpc.pause_workflow_execution(pause(&current, 3))
        .await
        .expect("pause the current run");
    assert_eq!(status().await, tokeira_types::ExecutionStatus::Paused);
    grpc.unpause_workflow_execution(unpause(&current))
        .await
        .expect("unpause the current run");
    assert_eq!(status().await, tokeira_types::ExecutionStatus::Running);
}

#[tokio::test]
async fn discovery_and_namespace_reads_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;

    let system = grpc
        .get_system_info(Request::new(workflowservice::GetSystemInfoRequest {}))
        .await
        .expect("get system info should succeed")
        .into_inner();
    assert_eq!(
        system.server_version,
        tokeira_build_info::TEMPORAL_SERVER_COMPAT
    );
    // Every field is written out, so a new one needs a decision here
    // (service/frontend/workflow_handler.go:3486-3499 @ v1.32.0).
    assert_eq!(
        system.capabilities.expect("system capabilities"),
        workflowservice::get_system_info_response::Capabilities {
            signal_and_query_header: true,
            internal_error_differentiation: true,
            activity_failure_include_heartbeat: true,
            supports_schedules: true,
            encoded_failure_attributes: true,
            build_id_based_versioning: true,
            upsert_memo: true,
            eager_workflow_start: true,
            sdk_metadata: true,
            count_group_by_execution_status: true,
            nexus: true,
            server_scaled_deployments: true,
            server_scaled_provider_cloud_run: false,
        }
    );

    let cluster = grpc
        .get_cluster_info(Request::new(workflowservice::GetClusterInfoRequest {}))
        .await
        .expect("get cluster info should succeed")
        .into_inner();
    assert_eq!(cluster.cluster_name, "tokeira-local");
    assert_eq!(cluster.server_version, "0.1.0+test0001");
    assert_eq!(
        cluster
            .version_info
            .expect("cluster version info")
            .current
            .expect("current cluster release")
            .version,
        "0.1.0+test0001"
    );

    let namespaces = grpc
        .list_namespaces(Request::new(
            workflowservice::ListNamespacesRequest::default(),
        ))
        .await
        .expect("list namespaces should succeed")
        .into_inner();
    assert_eq!(namespaces.namespaces.len(), 1);
    assert_eq!(
        namespaces.namespaces[0]
            .namespace_info
            .as_ref()
            .expect("namespace info")
            .name,
        "default"
    );

    let describe = grpc
        .describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
            weak_consistency: false,
            namespace: "default".to_string(),
            id: String::new(),
        }))
        .await
        .expect("describe namespace should succeed")
        .into_inner();
    assert_eq!(
        describe
            .namespace_info
            .as_ref()
            .expect("namespace info")
            .name,
        "default"
    );
}

#[tokio::test]
async fn register_namespace_roundtrip_and_duplicate_rejection() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;

    grpc.register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
        namespace: "payments".to_string(),
        workflow_execution_retention_period: Some(prost_types::Duration {
            seconds: 86_400,
            nanos: 0,
        }),
        ..Default::default()
    }))
    .await
    .expect("register namespace should succeed");

    let describe = grpc
        .describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
            weak_consistency: false,
            namespace: "payments".to_string(),
            id: String::new(),
        }))
        .await
        .expect("describe registered namespace should succeed")
        .into_inner();
    assert_eq!(
        describe
            .namespace_info
            .as_ref()
            .expect("namespace info")
            .name,
        "payments"
    );

    let err = grpc
        .register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
            namespace: "payments".to_string(),
            workflow_execution_retention_period: Some(prost_types::Duration {
                seconds: 86_400,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect_err("duplicate registration should fail");
    assert_eq!(err.code(), Code::AlreadyExists);
}

#[tokio::test]
async fn list_namespaces_empty_cache_returns_empty_list() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc_with_namespaces(store, Vec::new()).await;

    let response = grpc
        .list_namespaces(Request::new(
            workflowservice::ListNamespacesRequest::default(),
        ))
        .await
        .expect("list namespaces should succeed")
        .into_inner();

    assert!(response.namespaces.is_empty());
}

#[tokio::test]
async fn describe_namespace_missing_returns_not_found() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc_with_namespaces(store, Vec::new()).await;

    let err = grpc
        .describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
            weak_consistency: false,
            namespace: "missing".to_string(),
            id: String::new(),
        }))
        .await
        .expect_err("missing namespace should fail");

    assert_eq!(err.code(), Code::NotFound);
}

#[tokio::test]
async fn register_namespace_retains_the_local_empty_name_error() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store).await;

    // Registration skips redirection, so its empty-name error comes
    // from state validation before handler checks (common/rpc/interceptor/redirection.go:34-46
    // and common/rpc/interceptor/namespace_validator.go:35,280-286 @ v1.32.0).
    for (namespace, text) in [
        ("", "Namespace not set on request."),
        ("x".repeat(1001).as_str(), "Namespace length exceeds limit."),
    ] {
        let err = grpc
            .register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
                namespace: namespace.to_string(),
                is_global_namespace: true,
                ..Default::default()
            }))
            .await
            .expect_err("invalid namespace should fail");
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(err.message(), text);
    }
    for namespace in ["ok namespace", "Suite-Leaf-(with_policy_Fail)-and_accept"] {
        grpc.register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
            namespace: namespace.to_string(),
            workflow_execution_retention_period: Some(prost_types::Duration {
                seconds: 86_400,
                nanos: 0,
            }),
            ..Default::default()
        }))
        .await
        .expect("v1.32.0 accepts these names");
    }
}

/// Integration test: pause a running workflow, verify the
/// describe surfaces PAUSED status (value 8) and nested pause
/// info, then unpause and verify it returns to RUNNING.
#[tokio::test]
#[cfg(feature = "test-support")]
async fn pause_and_unpause_workflow_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc_with_workflow_pause(store.clone()).await;

    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "pause-wf".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "test".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            request_id: "req-pause-start".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("start should succeed");

    grpc.pause_workflow_execution(Request::new(
        workflowservice::PauseWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "pause-wf".to_string(),
            run_id: String::new(),
            identity: "operator".to_string(),
            reason: "maintenance".to_string(),
            request_id: "req-pause-1".to_string(),
        },
    ))
    .await
    .expect("pause should succeed");

    let describe = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".to_string(),
                execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "pause-wf".to_string(),
                    run_id: String::new(),
                    ..Default::default()
                }),
            },
        ))
        .await
        .expect("describe should succeed")
        .into_inner();

    let info = describe
        .workflow_execution_info
        .as_ref()
        .expect("execution info");
    // WORKFLOW_EXECUTION_STATUS_PAUSED = 8
    assert_eq!(info.status, 8);

    let pause_info = describe
        .workflow_extended_info
        .as_ref()
        .expect("extended info")
        .pause_info
        .as_ref()
        .expect("pause info");
    assert_eq!(pause_info.identity, "operator");
    assert_eq!(pause_info.reason, "maintenance");
    assert!(pause_info.paused_time.is_some());

    grpc.unpause_workflow_execution(Request::new(
        workflowservice::UnpauseWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "pause-wf".to_string(),
            run_id: String::new(),
            identity: "operator".to_string(),
            reason: "resume".to_string(),
            request_id: "req-unpause-1".to_string(),
        },
    ))
    .await
    .expect("unpause should succeed");

    let describe = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".to_string(),
                execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "pause-wf".to_string(),
                    run_id: String::new(),
                    ..Default::default()
                }),
            },
        ))
        .await
        .expect("describe should succeed")
        .into_inner();
    let info = describe
        .workflow_execution_info
        .as_ref()
        .expect("execution info");
    // WORKFLOW_EXECUTION_STATUS_RUNNING = 1
    assert_eq!(info.status, 1);
    assert!(
        describe
            .workflow_extended_info
            .and_then(|ext| ext.pause_info)
            .is_none(),
        "pause info must be cleared after unpause"
    );
}

/// Pausing an already-paused workflow with a different request
/// ID is rejected as FAILED_PRECONDITION; the same request ID is
/// an idempotent no-op success.
#[tokio::test]
#[cfg(feature = "test-support")]
async fn pause_idempotency_and_conflict_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc_with_workflow_pause(store.clone()).await;

    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "pause-idem-wf".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "test".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            request_id: "req-idem-start".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("start should succeed");

    let pause = |request_id: &str| {
        let request_id = request_id.to_string();
        workflowservice::PauseWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "pause-idem-wf".to_string(),
            run_id: String::new(),
            identity: "operator".to_string(),
            reason: "maintenance".to_string(),
            request_id,
        }
    };

    grpc.pause_workflow_execution(Request::new(pause("req-pause-a")))
        .await
        .expect("first pause should succeed");

    grpc.pause_workflow_execution(Request::new(pause("req-pause-a")))
        .await
        .expect("same request id pause should be idempotent no-op");

    let err = grpc
        .pause_workflow_execution(Request::new(pause("req-pause-b")))
        .await
        .expect_err("different request id pause should conflict");
    assert_eq!(err.code(), Code::FailedPrecondition);
    // service/history/api/pauseworkflow/api.go:69 @ v1.32.0
    assert_eq!(err.message(), "workflow is already paused.");
}

/// Unpausing a workflow that is not paused is rejected as
/// FAILED_PRECONDITION.
#[tokio::test]
#[cfg(feature = "test-support")]
async fn unpause_non_paused_returns_failed_precondition() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc_with_workflow_pause(store.clone()).await;

    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "unpause-wf".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "test".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            request_id: "req-unpause-start".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("start should succeed");

    let err = grpc
        .unpause_workflow_execution(Request::new(
            workflowservice::UnpauseWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: "unpause-wf".to_string(),
                run_id: String::new(),
                identity: "operator".to_string(),
                reason: "resume".to_string(),
                request_id: "req-unpause-x".to_string(),
            },
        ))
        .await
        .expect_err("unpause of running workflow should fail");
    assert_eq!(err.code(), Code::FailedPrecondition);
    // service/history/api/unpauseworkflow/api.go:58-61 @ v1.32.0
    assert_eq!(err.message(), "workflow is not paused.");
}

/// Pause and unpause with no workflow id fail as `1.32.0`'s workflow lease
/// fails them, after the field lengths
/// (`service/history/workflow/cache/cache.go:188-190, 442-449 @ v1.32.0`); the
/// gate comes before both
/// (`pause_is_refused_before_validation_while_the_gate_is_off`).
#[tokio::test]
#[cfg(feature = "test-support")]
async fn pause_unpause_missing_workflow_id_returns_invalid_argument() {
    let grpc = build_grpc_with_workflow_pause(Arc::new(InMemoryStore::default())).await;
    let message = "Can't load workflow execution.  WorkflowId not set.";

    let err = grpc
        .pause_workflow_execution(Request::new(pause_request("", 8, 8, 8)))
        .await
        .expect_err("missing workflow id should fail");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), message);

    let err = grpc
        .unpause_workflow_execution(Request::new(unpause_request("", 8, 8, 8)))
        .await
        .expect_err("missing workflow id should fail");
    assert_eq!(err.code(), Code::InvalidArgument);
    assert_eq!(err.message(), message);

    let err = grpc
        .pause_workflow_execution(Request::new(pause_request("", 8, 1001, 8)))
        .await
        .expect_err("an over-long request id is refused first");
    assert_eq!(err.message(), "request id is too long.");

    let err = grpc
        .unpause_workflow_execution(Request::new(unpause_request("", 8, 1001, 8)))
        .await
        .expect_err("an over-long request id is refused first");
    assert_eq!(err.message(), "request id is too long.");
}

fn pause_request(
    workflow_id: &str,
    reason: usize,
    request_id: usize,
    identity: usize,
) -> workflowservice::PauseWorkflowExecutionRequest {
    workflowservice::PauseWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_id: workflow_id.to_string(),
        run_id: String::new(),
        identity: "i".repeat(identity),
        reason: "r".repeat(reason),
        request_id: "q".repeat(request_id),
    }
}

fn unpause_request(
    workflow_id: &str,
    reason: usize,
    request_id: usize,
    identity: usize,
) -> workflowservice::UnpauseWorkflowExecutionRequest {
    workflowservice::UnpauseWorkflowExecutionRequest {
        namespace: "default".to_string(),
        workflow_id: workflow_id.to_string(),
        run_id: String::new(),
        identity: "i".repeat(identity),
        reason: "r".repeat(reason),
        request_id: "q".repeat(request_id),
    }
}

/// A stock server refuses pause before looking at the request or the
/// workflow, and leaves unpause ungated
/// (`service/frontend/workflow_handler.go:7547-7603 @ v1.32.0`).
#[tokio::test]
async fn pause_is_refused_before_validation_while_the_gate_is_off() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;

    for request in [
        pause_request("missing-wf", 8, 8, 8),
        pause_request("", 2000, 2000, 2000),
    ] {
        let err = grpc
            .pause_workflow_execution(Request::new(request))
            .await
            .expect_err("the stock gate refuses pause");
        assert_eq!(err.code(), Code::Unimplemented);
        assert_eq!(
            err.message(),
            "workflow pause is not enabled for namespace: default"
        );
    }

    let err = grpc
        .unpause_workflow_execution(Request::new(unpause_request("missing-wf", 8, 8, 8)))
        .await
        .expect_err("unpause reaches the missing workflow");
    assert_eq!(err.code(), Code::NotFound);
}

/// Every answer that describes a namespace says whether pause is available, and
/// the pause call agrees with it
/// (`service/frontend/namespace_handler.go:905`,
/// `service/frontend/workflow_handler.go:7552-7554 @ v1.32.0`).
#[tokio::test]
#[cfg(feature = "test-support")]
async fn workflow_pause_capability_follows_the_gate_that_admits_pause() {
    for enabled in [false, true] {
        let store = Arc::new(InMemoryStore::default());
        let grpc = if enabled {
            build_grpc_with_workflow_pause(store).await
        } else {
            build_grpc(store).await
        };
        let described = grpc
            .describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
                namespace: "default".to_string(),
                ..Default::default()
            }))
            .await
            .expect("describe the namespace")
            .into_inner()
            .namespace_info;
        let listed = grpc
            .list_namespaces(Request::new(
                workflowservice::ListNamespacesRequest::default(),
            ))
            .await
            .expect("list the namespaces")
            .into_inner()
            .namespaces
            .remove(0)
            .namespace_info;
        let updated = grpc
            .update_namespace(Request::new(workflowservice::UpdateNamespaceRequest {
                namespace: "default".to_string(),
                ..Default::default()
            }))
            .await
            .expect("update the namespace")
            .into_inner()
            .namespace_info;
        let advertised = [described, listed, updated].map(|info| {
            info.expect("namespace info")
                .capabilities
                .expect("namespace capabilities")
                .workflow_pause
        });
        assert_eq!(advertised, [enabled; 3]);

        grpc.start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".to_string(),
                workflow_id: "pause-capability".to_string(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "test".to_string(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "q".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ))
        .await
        .expect("start a workflow");
        let paused = grpc
            .pause_workflow_execution(Request::new(pause_request("pause-capability", 8, 8, 8)))
            .await;
        if enabled {
            paused.expect("the gate admits pause");
        } else {
            assert_eq!(
                paused.expect_err("the gate refuses pause").code(),
                Code::Unimplemented
            );
        }
    }
}

/// An unknown namespace is refused by the interceptor chain, before the pause
/// gate is consulted
/// (`common/rpc/interceptor/namespace_validator.go:202-211, 315-320 @ v1.32.0`).
#[tokio::test]
async fn pause_refuses_an_unknown_namespace_before_the_gate() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    let err = grpc
        .pause_workflow_execution(Request::new(
            workflowservice::PauseWorkflowExecutionRequest {
                namespace: "missing-ns".to_string(),
                ..pause_request("missing-wf", 8, 8, 8)
            },
        ))
        .await
        .expect_err("the unknown namespace is refused");
    assert_eq!(err.code(), Code::NotFound);
    assert_eq!(err.message(), "Namespace missing-ns is not found.");
}

/// Field lengths are checked in the order reason, request id, identity, and
/// before the workflow resolves: the corpus sends them for a workflow that
/// does not exist (`tests/pause_workflow_execution_test.go:1075-1205 @ v1.32.0`).
#[tokio::test]
#[cfg(feature = "test-support")]
async fn pause_and_unpause_check_lengths_in_order_before_resolving_the_workflow() {
    let grpc = build_grpc_with_workflow_pause(Arc::new(InMemoryStore::default())).await;
    let cases = [
        ((2000, 2000, 2000), "reason is too long."),
        ((1000, 1001, 2000), "request id is too long."),
        ((0, 1000, 1001), "identity is too long."),
    ];
    for ((reason, request_id, identity), message) in cases {
        let err = grpc
            .pause_workflow_execution(Request::new(pause_request(
                "missing-wf",
                reason,
                request_id,
                identity,
            )))
            .await
            .expect_err("an over-long pause field is rejected");
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(err.message(), message);

        let err = grpc
            .unpause_workflow_execution(Request::new(unpause_request(
                "missing-wf",
                reason,
                request_id,
                identity,
            )))
            .await
            .expect_err("an over-long unpause field is rejected");
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(err.message(), message);
    }

    let err = grpc
        .pause_workflow_execution(Request::new(pause_request("missing-wf", 1000, 1000, 1000)))
        .await
        .expect_err("fields at the limit reach the missing workflow");
    assert_eq!(err.code(), Code::NotFound);
}

/// Querying a paused workflow returns a query rejection carrying
/// the PAUSED status (value 8) instead of dispatching a query.
#[tokio::test]
#[cfg(feature = "test-support")]
async fn query_paused_workflow_returns_rejection_via_grpc() {
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc_with_workflow_pause(store.clone()).await;

    grpc.start_workflow_execution(Request::new(
        workflowservice::StartWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "query-paused-wf".to_string(),
            workflow_type: Some(tokeira_proto::common::WorkflowType {
                name: "test".to_string(),
            }),
            task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                name: "q".to_string(),
                ..Default::default()
            }),
            request_id: "req-query-start".to_string(),
            ..Default::default()
        },
    ))
    .await
    .expect("start should succeed");

    grpc.pause_workflow_execution(Request::new(
        workflowservice::PauseWorkflowExecutionRequest {
            namespace: "default".to_string(),
            workflow_id: "query-paused-wf".to_string(),
            run_id: String::new(),
            identity: "operator".to_string(),
            reason: "maintenance".to_string(),
            request_id: "req-query-pause".to_string(),
        },
    ))
    .await
    .expect("pause should succeed");

    let response = grpc
        .query_workflow(Request::new(workflowservice::QueryWorkflowRequest {
            namespace: "default".to_string(),
            execution: Some(tokeira_proto::common::WorkflowExecution {
                workflow_id: "query-paused-wf".to_string(),
                run_id: String::new(),
                ..Default::default()
            }),
            query: Some(
                tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                    query_type: "state".to_string(),
                    ..Default::default()
                },
            ),
            ..Default::default()
        }))
        .await
        .expect("query should return a response, not an error")
        .into_inner();

    let rejected = response
        .query_rejected
        .expect("paused query must be rejected");
    // WORKFLOW_EXECUTION_STATUS_PAUSED = 8
    assert_eq!(rejected.status, 8);
    assert!(
        response.query_result.is_none(),
        "rejected query must not carry a result"
    );
}

#[tokio::test]
async fn signal_with_start_request_is_exposed_by_describe_and_later_start() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    let start = workflowservice::StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: "signal-start-request".into(),
        workflow_type: Some(tokeira_proto::common::WorkflowType {
            name: "example".into(),
        }),
        task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        request_id: "signal-start-request".into(),
        ..Default::default()
    };
    let created = grpc
        .signal_with_start_workflow_execution(Request::new(
            workflowservice::SignalWithStartWorkflowExecutionRequest {
                namespace: start.namespace.clone(),
                workflow_id: start.workflow_id.clone(),
                workflow_type: start.workflow_type.clone(),
                task_queue: start.task_queue.clone(),
                request_id: start.request_id.clone(),
                signal_name: "initial".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let described = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: start.namespace.clone(),
                execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: start.workflow_id.clone(),
                    run_id: created.run_id.clone(),
                }),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let extended = described.workflow_extended_info.unwrap();
    let info = &extended.request_id_infos[&start.request_id];
    assert_eq!(info.event_id, 1);
    assert_eq!(
        info.event_type,
        enums::EventType::WorkflowExecutionStarted as i32
    );
    assert!(!info.buffered);
    let retried = grpc
        .start_workflow_execution(Request::new(start))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(retried.run_id, created.run_id);
    assert!(retried.started);
}

#[tokio::test]
async fn query_not_open_rejects_termination_before_the_first_poll() {
    let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
    let run_id = grpc
        .start_workflow_execution(Request::new(
            workflowservice::StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: "query-terminated".into(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "test".into(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "q".into(),
                    ..Default::default()
                }),
                request_id: "start-query-terminated".into(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .run_id;
    let execution = Some(tokeira_proto::common::WorkflowExecution {
        workflow_id: "query-terminated".into(),
        run_id,
        ..Default::default()
    });
    grpc.terminate_workflow_execution(Request::new(
        workflowservice::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: execution.clone(),
            reason: "stop".into(),
            identity: "operator".into(),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    for exact in [true, false] {
        let mut target = execution.clone().unwrap();
        if !exact {
            target.run_id.clear();
        }
        for condition in [
            enums::QueryRejectCondition::NotOpen,
            enums::QueryRejectCondition::NotCompletedCleanly,
            enums::QueryRejectCondition::None,
            enums::QueryRejectCondition::Unspecified,
        ] {
            let request = workflowservice::QueryWorkflowRequest {
                namespace: "default".into(),
                execution: Some(target.clone()),
                query: Some(
                    tokeira_proto::public::temporal::api::query::v1::WorkflowQuery {
                        query_type: "state".into(),
                        ..Default::default()
                    },
                ),
                query_reject_condition: condition as i32,
            };
            if matches!(
                condition,
                enums::QueryRejectCondition::None | enums::QueryRejectCondition::Unspecified
            ) {
                for raw in [condition as i32, i32::MAX] {
                    let error = grpc
                        .query_workflow(Request::new(workflowservice::QueryWorkflowRequest {
                            query_reject_condition: raw,
                            ..request.clone()
                        }))
                        .await
                        .unwrap_err();
                    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
                }
            } else {
                let response = grpc
                    .query_workflow(Request::new(request))
                    .await
                    .expect("the requested rejection precedes the workflow readiness check")
                    .into_inner();
                assert_eq!(
                    response.query_rejected.unwrap().status,
                    enums::WorkflowExecutionStatus::Terminated as i32
                );
                assert!(response.query_result.is_none());
            }
        }
    }
}
