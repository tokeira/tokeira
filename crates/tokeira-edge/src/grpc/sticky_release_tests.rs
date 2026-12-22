//! A worker's shutdown on a node that isn't the home of its sticky queue.

use std::{collections::HashMap, sync::Arc, time::Duration};

use tokeira_proto::workflowservice::{
    ShutdownWorkerRequest, workflow_service_server::WorkflowService as _,
};
use tokeira_storage::InMemoryStore;
use tokeira_types::{DEFAULT_NAMESPACE_ID, QueueKey, TaskKind};

use super::*;
use crate::{
    InMemoryNamespaceCache, NamespaceCache as _, ResolvedNamespace,
    grpc::{
        version_pollers::tests::{
            Home, dispatch, edge, endpoint, node, queue_on, records, routing, runtime, serve,
        },
        workflow_service::WorkflowServiceGrpc,
    },
};

fn sticky(queue: &str) -> QueueKey {
    QueueKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        task_queue: TaskQueueName(queue.into()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    }
}

fn worker() -> WorkerIdentity {
    WorkerIdentity("worker".into())
}

/// Stop the worker on node 0, which reaches the other homes through `homes`.
async fn shut_down(homes: Option<RemotePollRecords>, queue: &str) -> Result<(), Status> {
    let serving = runtime(&Arc::new(InMemoryStore::default()), 1);
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .unwrap();
    let (_, service) = edge(&serving, namespaces);
    let answer = WorkflowServiceGrpc::new(service.with_peer_poll_records(homes.map(Arc::new)))
        .shutdown_worker(Request::new(ShutdownWorkerRequest {
            namespace: "default".into(),
            sticky_task_queue: queue.into(),
            identity: worker().0,
            ..Default::default()
        }))
        .await;
    // Whatever the home says, this node gives the worker nothing more.
    assert!(
        serving
            .broker()
            .is_worker_denied(&sticky(queue), &worker())
            .await
    );
    serving.shutdown_handle().begin_shutdown();
    answer.map(|_| ())
}

#[tokio::test]
async fn a_shutdown_releases_the_sticky_queue_on_its_home() {
    let peer = endpoint();
    let home = runtime(&Arc::new(InMemoryStore::default()), 1);
    let homes = serve(dispatch(home.clone(), peer.clone()).into_service());
    let queue = queue_on(DEFAULT_NAMESPACE_ID, 1, 2);
    let polling = tokio::spawn({
        let (broker, queue) = (home.broker(), sticky(&queue));
        async move {
            broker
                .poll_workflow_task(&queue, &worker(), Duration::from_secs(600))
                .await
        }
    });

    shut_down(Some(records(routing(2), peer, homes)), &queue)
        .await
        .unwrap();
    // The worker's waiting poll ends there and then.
    assert!(polling.await.unwrap().unwrap().is_none());
    let broker = home.broker();
    assert!(broker.is_worker_denied(&sticky(&queue), &worker()).await);
    // A worker that starts again keeps its identity, and names a new sticky queue.
    for other in ["normal", "sticky-of-the-next-worker"] {
        assert!(!broker.is_worker_denied(&sticky(other), &worker()).await);
    }
    home.shutdown_handle().begin_shutdown();
}

#[tokio::test(start_paused = true)]
async fn a_shutdown_waits_for_the_home_no_longer_than_the_bound() {
    let queue = queue_on(DEFAULT_NAMESPACE_ID, 1, 2);
    let unavailable = "the node that serves the sticky task queue did not answer";
    // Accepts the connection and says nothing.
    let (silent, _connections) = tokio::sync::mpsc::unbounded_channel();
    let silent = HashMap::from([("node1.invalid".to_owned(), silent)]);
    let peer = endpoint();
    for (case, homes, expected) in [
        (
            "silent",
            silent,
            Err((Code::DeadlineExceeded, "context deadline exceeded")),
        ),
        (
            "never answers",
            Home::new(2).serve(&peer),
            Err((Code::DeadlineExceeded, "context deadline exceeded")),
        ),
        (
            "fails",
            Home::refusing(Code::Internal).serve(&peer),
            Err((Code::Unavailable, unavailable)),
        ),
        // The worker didn't fail to authenticate, this node did.
        (
            "refuses this node",
            Home::new(1).serve(&endpoint()),
            Err((Code::Unavailable, unavailable)),
        ),
        (
            "an earlier release",
            Home::refusing(Code::Unimplemented).serve(&peer),
            Ok(()),
        ),
    ] {
        let started = tokio::time::Instant::now();
        let answer = shut_down(Some(records(routing(2), peer.clone(), homes)), &queue).await;
        let answer = answer.map_err(|status| (status.code(), status.message().to_owned()));
        let expected = expected.map_err(|(code, text)| (code, text.to_owned()));
        assert_eq!(answer, expected, "{case}");
        // Tokio's timers count whole milliseconds.
        assert!(started.elapsed() <= ANSWER_TIMEOUT + Duration::from_millis(2));
    }
}

#[tokio::test]
async fn a_queue_with_no_other_home_needs_no_call() {
    let [here, there] = [0, 1].map(|id| queue_on(DEFAULT_NAMESPACE_ID, id, 2));
    let records = |routing| records(routing, endpoint(), HashMap::new());
    shut_down(None, &there).await.unwrap();
    shut_down(Some(records(routing(2))), &here).await.unwrap();

    let homeless = routing(2);
    let mut snapshot = (*homeless.snapshot()).clone();
    snapshot.node_endpoints.remove(&node(1));
    homeless.replace_snapshot(snapshot);
    let status = shut_down(Some(records(homeless)), &there)
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert_eq!(status.message(), "Not enough hosts to serve the request");
}
