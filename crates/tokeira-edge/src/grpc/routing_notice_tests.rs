//! A routing change on a node that isn't the home of the queue it concerns.

use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
};

use tokeira_proto::{
    common, enums,
    internal::runtime::workflow_task_dispatch_server::WorkflowTaskDispatch as _,
    public::temporal::api::deployment::v1::WorkerDeploymentOptions,
    taskqueue::TaskQueue,
    workflowservice::{
        PollWorkflowTaskQueueRequest, SetWorkerDeploymentCurrentVersionRequest,
        StartWorkflowExecutionRequest, workflow_service_server::WorkflowService as _,
    },
};
use tokeira_storage::InMemoryStore;
use tokeira_types::{DEFAULT_NAMESPACE_ID, TaskKind};
use tokio::time::Instant;

use super::*;
use crate::{
    InMemoryNamespaceCache, NamespaceCache as _, ResolvedNamespace,
    grpc::{
        runtime_adapter::RuntimeAdapter,
        version_pollers::tests::{
            Connections, Home, dispatch, edge, endpoint, node, records, routing, runtime, serve,
        },
        workflow_offer::PeerOfferEndpoint,
        workflow_service::WorkflowServiceGrpc,
    },
};

const QUEUE: &str = "orders";

async fn public_service(runtime: &Arc<TokeiraRuntime<InMemoryStore>>) -> WorkflowServiceGrpc {
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .unwrap();
    let deployments = Arc::new(RuntimeAdapter::new(runtime.clone()));
    let (_, workflow) = edge(runtime, namespaces);
    WorkflowServiceGrpc::new(workflow.with_worker_deployment_runtime(deployments))
}

fn queue() -> Option<TaskQueue> {
    Some(TaskQueue {
        name: QUEUE.into(),
        ..Default::default()
    })
}

fn blues_poll() -> Request<PollWorkflowTaskQueueRequest> {
    let mut request = Request::new(PollWorkflowTaskQueueRequest {
        namespace: "default".into(),
        task_queue: queue(),
        identity: "worker".into(),
        deployment_options: Some(WorkerDeploymentOptions {
            deployment_name: "orders".into(),
            build_id: "blue".into(),
            worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
        }),
        ..Default::default()
    });
    request
        .metadata_mut()
        .insert("grpc-timeout", "70S".parse().unwrap());
    request
}

#[tokio::test(start_paused = true)]
async fn a_poll_receives_the_tasks_of_a_change_that_another_node_serves() {
    let store = Arc::new(InMemoryStore::default());
    let [serving, home] = [(); 2].map(|()| runtime(&store, 1));
    let peer = endpoint();
    let homes = serve(dispatch(home.clone(), peer.clone()).into_service());
    serving
        .deployment_registry()
        .unwrap()
        .set_peer_poll_records(Arc::new(records(routing(2), peer, homes)));
    let [operator, worker] = [public_service(&serving).await, public_service(&home).await];

    let polling = tokio::spawn({
        let worker = worker.clone();
        async move { worker.poll_workflow_task_queue(blues_poll()).await }
    });
    let waits = || async {
        let queues = home.broker().queues_with_waiters().await;
        queues
            .iter()
            .any(|queue| queue.task_kind == TaskKind::Workflow && queue.task_queue.0 == QUEUE)
    };
    while !waits().await {
        tokio::task::yield_now().await;
    }
    worker
        .start_workflow_execution(Request::new(StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "waiting".into(),
            workflow_type: Some(common::WorkflowType {
                name: "example".into(),
            }),
            task_queue: queue(),
            request_id: "start".into(),
            ..Default::default()
        }))
        .await
        .unwrap();

    let changed = Instant::now();
    operator
        .set_worker_deployment_current_version(Request::new(
            SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: "orders".into(),
                build_id: "blue".into(),
                identity: "operator".into(),
                allow_no_pollers: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    let task = polling.await.unwrap().unwrap().into_inner();
    assert_eq!(task.workflow_execution.unwrap().workflow_id, "waiting");
    assert!(changed.elapsed().is_zero(), "{:?}", changed.elapsed());
    for node in [serving, home] {
        node.shutdown_handle().begin_shutdown();
    }
}

async fn tell_all(homes: Connections, peer: Arc<PeerOfferEndpoint>, nodes: u32) -> Duration {
    let started = Instant::now();
    records(routing(nodes), peer, homes)
        .tell_routing_changed(DEFAULT_NAMESPACE_ID)
        .await;
    started.elapsed()
}

#[tokio::test(start_paused = true)]
async fn every_other_node_is_told_once_and_at_the_same_time() {
    let peer = endpoint();
    // Each node holds its answer until the other one has been told.
    let home = Home::new(2);
    let mut homes = home.clone().serve(&peer);
    homes.insert(
        "node2.invalid".into(),
        home.clone().serve(&peer)["node1.invalid"].clone(),
    );
    // There is no connection to node 0, which is this one.
    let took = tell_all(homes, peer, 3).await;
    assert_eq!(home.calls.load(Ordering::SeqCst), 2);
    assert!(took.is_zero());
}

#[tokio::test(start_paused = true)]
async fn a_node_that_does_not_answer_is_told_again_a_few_times() {
    for (case, home, calls) in [
        ("answers late", Home::failing_first(1), 2),
        ("never answers", Home::failing_first(usize::MAX), ATTEMPTS),
        // It follows by its own reads, and telling it again changes nothing.
        ("an earlier release", Home::refusing(Code::Unimplemented), 1),
    ] {
        let peer = endpoint();
        let took = tell_all(home.clone().serve(&peer), peer, 2).await;
        assert_eq!(home.calls.load(Ordering::SeqCst), calls, "{case}");
        // Tokio's timers count whole milliseconds.
        let pauses = RETRY_DELAY * (calls as u32 - 1);
        assert!(took >= pauses, "{case}: {took:?}");
        assert!(
            took <= pauses + Duration::from_millis(5),
            "{case}: {took:?}"
        );
    }

    let homeless = routing(2);
    let mut snapshot = (*homeless.snapshot()).clone();
    snapshot.node_endpoints.remove(&node(1));
    homeless.replace_snapshot(snapshot);
    records(homeless, endpoint(), HashMap::new())
        .tell_routing_changed(DEFAULT_NAMESPACE_ID)
        .await;
}

#[tokio::test]
async fn a_notice_is_taken_from_a_peer_only_and_must_name_a_namespace() {
    let node = runtime(&Arc::new(InMemoryStore::default()), 1);
    let notice = |namespace_id: Vec<u8>| Request::new(FollowRoutingRequest { namespace_id });
    let named = DEFAULT_NAMESPACE_ID.0.as_bytes().to_vec();
    let service = dispatch(node.clone(), endpoint());
    service.follow_routing(notice(named.clone())).await.unwrap();
    let status = service.follow_routing(notice(vec![1])).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let status = service
        .with_peer(None)
        .follow_routing(notice(named))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unimplemented);
    node.shutdown_handle().begin_shutdown();
}
