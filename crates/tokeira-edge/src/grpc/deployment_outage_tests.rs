//! What callers read when the store of the worker deployments doesn't answer.

use std::{fmt::Debug, sync::Arc};

use tokeira_proto::{
    public::temporal::api::{
        common::v1::{WorkflowExecution, WorkflowType},
        deployment::v1::WorkerDeploymentVersion,
        taskqueue::v1::TaskQueue,
        update::v1 as update,
        workflow::v1::{
            VersioningOverride,
            versioning_override::{self, PinnedOverride, PinnedOverrideBehavior},
        },
    },
    workflowservice::{
        ExecuteMultiOperationRequest, StartWorkflowExecutionRequest,
        UpdateWorkflowExecutionRequest,
        execute_multi_operation_request::{Operation as MultiOperation, operation::Operation},
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_runtime::{
    InMemoryNexusEndpointStore, NewManagerIdentity, NexusEndpointRegistry, WorkerComputeReconciler,
};
use tokeira_storage::{
    InMemoryStore, InMemoryWorkerComputeRepository, PersistenceCapacityExhausted,
    test_hooks::{TaskKey, in_task, repository::HookedRepository},
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, IncarnationId};
use tonic::{Code, Request, Status};

use super::*;
use crate::{
    InMemoryNamespaceCache, NamespaceCache as _, ResolvedNamespace,
    grpc::{
        resource_exhausted::{CAUSE_HEADER, SCOPE_HEADER},
        version_pollers::tests::{edge, runtime_with},
        workflow_service::WorkflowServiceGrpc,
    },
    workflow_service::{LogLines, Outage},
};

/// A node whose runs are within reach, and whose worker deployments are not.
fn node() -> Arc<TokeiraRuntime<InMemoryStore>> {
    let away = Arc::new(Outage::default());
    let store = Arc::new(InMemoryStore::default());
    let deployments = Arc::new(HookedRepository::new(store.clone(), away.clone()));
    let runtime = runtime_with(&store, 1, deployments.clone());
    let controllers =
        HookedRepository::new(Arc::new(InMemoryWorkerComputeRepository::default()), away);
    runtime
        .deployment_registry()
        .unwrap()
        .set_worker_compute_reconciler(WorkerComputeReconciler::new(
            deployments,
            Arc::new(controllers),
            NexusEndpointRegistry::new(Arc::new(InMemoryNexusEndpointStore::new())),
            IncarnationId::new(),
        ));
    runtime
}

fn adapter() -> RuntimeAdapter<InMemoryStore> {
    RuntimeAdapter::new(node())
}

fn name() -> DeploymentName {
    DeploymentName("orders".into())
}

fn build() -> Option<BuildId> {
    Some(BuildId("blue".into()))
}

fn refusal<T: Debug>(answer: EdgeResult<T>) -> Status {
    answer.expect_err("the store is away").into()
}

#[tokio::test]
async fn every_worker_deployment_call_asks_the_caller_to_try_again_later() {
    let api = adapter();
    let namespace_id = DEFAULT_NAMESPACE_ID;
    let key = || DeploymentKey {
        namespace_id,
        deployment_name: name(),
    };
    let describe_version = |deployment_name, build_id, version: &str| DescribeVersion {
        namespace_id,
        deployment_name,
        build_id,
        version: version.into(),
        report_task_queue_stats: false,
    };
    let answers = in_task(TaskKey::root("away"), async {
        [
            (
                "create deployment",
                refusal(
                    api.create_worker_deployment(CreateDeployment {
                        namespace_id,
                        deployment_name: name(),
                        request_id: "create".into(),
                        identity: "operator".into(),
                    })
                    .await,
                ),
            ),
            (
                "describe deployment",
                refusal(api.describe_worker_deployment(key()).await),
            ),
            (
                "delete deployment",
                refusal(
                    api.delete_worker_deployment(DeleteDeployment {
                        namespace_id,
                        deployment_name: name(),
                        conflict_token: None,
                    })
                    .await,
                ),
            ),
            (
                "create version",
                refusal(
                    api.create_worker_deployment_version(CreateVersion {
                        namespace_id,
                        deployment_name: name(),
                        build_id: BuildId("blue".into()),
                        compute_config: Default::default(),
                        request_id: "create".into(),
                        identity: "operator".into(),
                    })
                    .await,
                ),
            ),
            (
                "describe version",
                refusal(
                    api.describe_worker_deployment_version(describe_version(name(), build(), ""))
                        .await,
                ),
            ),
            (
                "describe version by its older string",
                refusal(
                    api.describe_worker_deployment_version(describe_version(
                        DeploymentName(String::new()),
                        None,
                        "orders.blue",
                    ))
                    .await,
                ),
            ),
            (
                "delete version",
                refusal(
                    api.delete_worker_deployment_version(DeleteVersion {
                        namespace_id,
                        deployment_name: name(),
                        build_id: build(),
                        version: String::new(),
                        skip_drainage: false,
                        conflict_token: None,
                        identity: "operator".into(),
                    })
                    .await,
                ),
            ),
            (
                "set current",
                refusal(
                    api.set_worker_deployment_current_version(SetCurrent {
                        namespace_id,
                        deployment_name: name(),
                        build_id: build(),
                        conflict_token: None,
                        identity: "operator".into(),
                        allow_no_pollers: false,
                        ignore_missing_task_queues: false,
                    })
                    .await,
                ),
            ),
            (
                "set ramping",
                refusal(
                    api.set_worker_deployment_ramping_version(SetRamping {
                        namespace_id,
                        deployment_name: name(),
                        build_id: build(),
                        ramping_percentage: 10.0,
                        conflict_token: None,
                        identity: "operator".into(),
                        allow_no_pollers: false,
                        ignore_missing_task_queues: false,
                    })
                    .await,
                ),
            ),
            (
                "update compute config",
                refusal(
                    api.update_worker_deployment_version_compute_config(UpdateComputeConfig {
                        namespace_id,
                        deployment_name: name(),
                        build_id: build(),
                        updates: Default::default(),
                        removals: ["main".to_owned()].into(),
                        request_id: "update".into(),
                        identity: "operator".into(),
                    })
                    .await,
                ),
            ),
            (
                "update metadata",
                refusal(
                    api.update_worker_deployment_version_metadata(UpdateMetadata {
                        namespace_id,
                        deployment_name: name(),
                        build_id: build(),
                        version: String::new(),
                        upsert_entries: Default::default(),
                        remove_entries: ["owner".to_owned()].into(),
                        identity: "operator".into(),
                    })
                    .await,
                ),
            ),
            (
                "set manager",
                refusal(
                    api.set_worker_deployment_manager(SetManager {
                        namespace_id,
                        deployment_name: name(),
                        new_manager_identity: Some(NewManagerIdentity::SelfIdentity),
                        conflict_token: None,
                        identity: "operator".into(),
                    })
                    .await,
                ),
            ),
        ]
    })
    .await;
    for (call, status) in &answers {
        assert_busy(call, status, "orders");
    }

    let listing = in_task(TaskKey::root("listing"), async {
        refusal(
            api.list_worker_deployments(ListDeployments {
                namespace_id,
                page_size: 10,
                next_page_token: String::new(),
            })
            .await,
        )
    })
    .await;
    assert_busy("list deployments", &listing, "");
}

fn assert_busy(call: &str, status: &Status, deployment_name: &str) {
    assert_eq!(status.code(), Code::ResourceExhausted, "{call}");
    assert_eq!(
        status.message(),
        format!(
            "too many requests issued to Worker Deployment '{deployment_name}'. \
             Please try again later"
        ),
        "{call}"
    );
    let sent = |header| status.metadata().get(header).unwrap().to_str().unwrap();
    assert_eq!(sent(CAUSE_HEADER), "BusyWorkflow", "{call}");
    assert_eq!(sent(SCOPE_HEADER), "Namespace", "{call}");
}

/// A start, an options update and a reset ask this before they pin a run to a version.
#[tokio::test]
async fn a_pin_that_cannot_be_checked_and_a_compute_check_are_unavailable() {
    let api = adapter();
    let (pin, compute) = in_task(TaskKey::root("away"), async {
        (
            refusal(
                api.validate_pinned_workflow_version(
                    DEFAULT_NAMESPACE_ID,
                    "queue".into(),
                    "orders".into(),
                    "blue".into(),
                )
                .await,
            ),
            refusal(
                api.validate_worker_deployment_version_compute_config(ValidateComputeConfig {
                    namespace_name: "default".into(),
                    namespace_id: DEFAULT_NAMESPACE_ID,
                    deployment_name: name(),
                    build_id: build(),
                    updates: Default::default(),
                    removals: Default::default(),
                    identity: "operator".into(),
                })
                .await,
            ),
        )
    })
    .await;
    assert_eq!(pin.code(), Code::Unavailable);
    assert_eq!(compute.code(), Code::Unavailable);
    // The same check inside the runtime, which reports it as a cause.
    let nested = EdgeError::from(anyhow::Error::new(RegistryError::StoreUnavailable(
        "gone".into(),
    )));
    assert_eq!(Status::from(nested).code(), Code::Unavailable);
}

/// The operator finds each failed start in the log, once, also the one inside an
/// update-with-start.
#[tokio::test]
async fn a_start_that_pins_a_version_is_unavailable_and_leaves_one_line() {
    let runtime = node();
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .unwrap();
    let grpc = WorkflowServiceGrpc::new(
        edge(&runtime, namespaces)
            .with_worker_deployment_runtime(Arc::new(RuntimeAdapter::new(runtime.clone()))),
    );
    let pinned = versioning_override::Override::Pinned(PinnedOverride {
        behavior: PinnedOverrideBehavior::Pinned as i32,
        version: Some(WorkerDeploymentVersion {
            deployment_name: "orders".into(),
            build_id: "blue".into(),
        }),
    });
    let start = StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: "pinned".into(),
        workflow_type: Some(WorkflowType {
            name: "workflow".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        request_id: "start".into(),
        versioning_override: Some(VersioningOverride {
            r#override: Some(pinned),
            ..Default::default()
        }),
        ..Default::default()
    };
    let update = UpdateWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_execution: Some(WorkflowExecution {
            workflow_id: "pinned".into(),
            run_id: String::new(),
        }),
        request: Some(update::Request {
            meta: Some(update::Meta {
                update_id: "update".into(),
                identity: "client".into(),
            }),
            input: Some(update::Input {
                name: "update".into(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    let both = ExecuteMultiOperationRequest {
        namespace: "default".into(),
        operations: [
            Operation::StartWorkflow(start.clone()),
            Operation::UpdateWorkflow(update),
        ]
        .map(|operation| MultiOperation {
            operation: Some(operation),
        })
        .into(),
        ..Default::default()
    };
    let lines = LogLines::default();
    let _collecting = lines.collect();
    in_task(TaskKey::root("starts"), async {
        let logged = || {
            let mut logged = lines.take();
            logged.retain(|line| line.contains("workflow start failed"));
            logged.len()
        };
        let alone = grpc.start_workflow_execution(Request::new(start)).await;
        assert_eq!(alone.unwrap_err().code(), Code::Unavailable);
        assert_eq!(logged(), 1);
        let updated = grpc.execute_multi_operation(Request::new(both)).await;
        assert_eq!(updated.unwrap_err().code(), Code::Unavailable);
        assert_eq!(logged(), 1);
    })
    .await;
}

#[test]
fn a_lost_race_is_busy_and_a_refused_connection_or_a_fault_keeps_its_answer() {
    for error in [
        RegistryError::ResourceExhausted("lost".into()),
        RegistryError::RoutingUnavailable,
    ] {
        let status = Status::from(deployment_call_error("orders", error));
        assert_busy("busy", &status, "orders");
    }
    let full = deployment_call_error("orders", PersistenceCapacityExhausted.into());
    assert!(matches!(full, EdgeError::PersistenceLimitExceeded));
    let fault = deployment_call_error("orders", RegistryError::Internal("broken record".into()));
    let fault = Status::from(fault);
    assert_eq!(fault.code(), Code::Internal);
    assert!(!fault.message().contains("broken record"));
}
