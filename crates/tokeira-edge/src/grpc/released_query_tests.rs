//! A query that waited for a workflow task goes to the workers that serve the run, when
//! a completion ends the task and none follows it.

use std::{sync::Arc, time::Duration};

use tokeira_proto::{
    enums::{VersioningBehavior, WorkerVersioningMode},
    public::temporal::api::{
        common::v1::WorkflowType, deployment::v1::WorkerDeploymentOptions, taskqueue::v1::TaskQueue,
    },
    workflowservice::{
        RespondWorkflowTaskCompletedRequest, StartWorkflowExecutionRequest,
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_runtime::{QueryResult, RegisterPolledDeployment, SetCurrent};
use tokeira_storage::{BuildId, DeploymentName, DeploymentTaskQueueType, InMemoryStore};
use tokeira_types::{
    DEFAULT_NAMESPACE_ID, DeploymentId, ExecutionRef, Payloads, QueueKey, TaskKind, TaskQueueName,
    WorkerIdentity, WorkflowId,
};
use tonic::Request;

use crate::{
    InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace,
    grpc::{
        version_pollers::tests::{edge, runtime},
        workflow_service::WorkflowServiceGrpc,
    },
};

/// The run belongs to a worker deployment, whose workers poll the queue of their version
/// (`service/history/api/queryworkflow/api.go:242-260,338-348 @ v1.32.0`).
#[tokio::test]
async fn a_completion_sends_a_waiting_query_to_the_runs_version() {
    let store = Arc::new(InMemoryStore::default());
    let runtime = runtime(&store, 1);
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .unwrap();
    let (_, service) = edge(&runtime, namespaces);
    let grpc = WorkflowServiceGrpc::new(service);
    let registry = runtime.deployment_registry().unwrap();
    registry
        .register_polled_deployment(RegisterPolledDeployment {
            namespace_id: DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentName("orders".into()),
            build_id: BuildId("blue".into()),
            task_queue: "queue".into(),
            task_queue_type: DeploymentTaskQueueType::Workflow,
            identity: "worker".into(),
        })
        .await
        .unwrap();
    registry
        .set_current_version(SetCurrent {
            namespace_id: DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentName("orders".into()),
            build_id: Some(BuildId("blue".into())),
            conflict_token: None,
            identity: "operator".into(),
            allow_no_pollers: true,
            ignore_missing_task_queues: true,
        })
        .await
        .unwrap();
    grpc.start_workflow_execution(Request::new(StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: "queried".into(),
        workflow_type: Some(WorkflowType {
            name: "workflow".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        request_id: "start".into(),
        ..Default::default()
    }))
    .await
    .unwrap();

    let queue = QueueKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        task_queue: TaskQueueName("queue".into()),
        task_kind: TaskKind::Workflow,
        deployment: Some(DeploymentId("orders".into())),
        build_id: Some(tokeira_types::BuildId("blue".into())),
    };
    let worker = WorkerIdentity("worker".into());
    let complete = async |another_task: bool| {
        let task = runtime
            .poll_workflow_task(queue.clone(), worker.clone(), Duration::from_secs(1))
            .await
            .unwrap()
            .expect("a workflow task of the run's version");
        let token = crate::task_token::encode(task.token, DEFAULT_NAMESPACE_ID).unwrap();
        let reply = Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token: token,
            versioning_behavior: VersioningBehavior::AutoUpgrade as i32,
            deployment_options: Some(WorkerDeploymentOptions {
                deployment_name: "orders".into(),
                build_id: "blue".into(),
                worker_versioning_mode: WorkerVersioningMode::Versioned as i32,
                ..Default::default()
            }),
            force_create_new_workflow_task: another_task,
            ..Default::default()
        });
        grpc.respond_workflow_task_completed(reply).await.unwrap();
        task.run_key
    };
    let run_key = complete(true).await;

    let answered = QueryResult::Completed {
        result: Payloads::default(),
    };
    let query = runtime.query_workflow(
        ExecutionRef {
            namespace_id: DEFAULT_NAMESPACE_ID,
            workflow_id: WorkflowId("queried".into()),
            run_id: None,
        },
        "state".into(),
        Payloads::default(),
        time::Duration::seconds(5),
    );
    let answer = async {
        while !runtime.buffered_queries().has_buffered(run_key) {
            tokio::task::yield_now().await;
        }
        complete(false).await;
        let query = runtime
            .broker()
            .poll_query_task(&queue, &worker, Duration::from_secs(1))
            .await
            .expect("the query reaches a worker of the run's version");
        query.response_tx.send(answered.clone()).unwrap();
    };
    let (result, ()) = tokio::join!(query, answer);
    assert_eq!(result.unwrap(), answered);
}
