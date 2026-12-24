//! The question about pollers over the real unary transport, without a socket.

use std::{
    collections::HashMap,
    io,
    sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use tokeira_auth::peer::{PeerMaterial, PeerVerifier};
use tokeira_proto::internal::runtime::{
    FollowRoutingRequest, FollowRoutingResponse, OfferWorkflowTaskRequest,
    OfferWorkflowTaskResponse, PriorityBand, ReadVersionQueuesResponse, ReleaseStickyQueueRequest,
    ReleaseStickyQueueResponse, StartWorkflowTaskRequest, StartWorkflowTaskResponse,
    TaskQueueMemory, VersionQueueMemory,
    workflow_task_dispatch_server::{WorkflowTaskDispatch, WorkflowTaskDispatchServer},
};
use tokeira_runtime::{
    DeleteVersion, DeploymentRegistry, LaneConfig, RegisterPolledDeployment, RegistryError,
    TimerScannerConfig, WorkerRegistry, WorkerVersionQueue, WorkflowTimeoutScannerConfig,
};
use tokeira_storage::{InMemoryStore, WorkerDeploymentRepository};
use tokeira_types::{
    BundleOwner, DeploymentId, NodeEndpoint, PlacementConfig, RoutingSnapshot, ShardEpoch, ShardId,
    TaskQueueName, WorkerIdentity, WorkerTaskClass,
};
use tokio::{io::DuplexStream, sync::Barrier};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{Code, Response, transport::Server};

use super::*;
use crate::{
    EdgeError, EdgeInterceptors, InMemoryNamespaceCache, WorkflowService,
    grpc::{
        peer_transport::test_io::ClientIo,
        runtime_adapter::{RuntimeAdapter, registry_error_to_edge},
        workflow_dispatch::WorkflowTaskDispatchGrpc,
        workflow_offer::{MAX_OFFER_REQUEST_BYTES, OfferGate},
    },
};

pub(in crate::grpc) type Connections =
    HashMap<String, tokio::sync::mpsc::UnboundedSender<io::Result<DuplexStream>>>;

pub(in crate::grpc) fn endpoint() -> Arc<PeerOfferEndpoint> {
    let material = PeerMaterial::generate().unwrap();
    Arc::new(PeerOfferEndpoint::new(
        PeerVerifier::new(material.profile().clone()).unwrap(),
        material.signer(material.profile()).unwrap(),
    ))
}

pub(in crate::grpc) fn node(id: u32) -> IncarnationId {
    IncarnationId(Uuid::from_u128(u128::from(id)))
}

/// `nodes` nodes own one bundle each. This node is node 0.
pub(in crate::grpc) fn routing(nodes: u32) -> Arc<RoutingCache> {
    let placement = PlacementConfig {
        shard_count: nodes,
        bundle_count: nodes,
        partition_count: nodes,
        hash_version: 1,
    };
    let mut snapshot = RoutingSnapshot::new(placement);
    for id in 0..nodes {
        let owner = BundleOwner {
            node_id: node(id),
            epoch: ShardEpoch::ZERO,
        };
        snapshot.execution_bundle_owners.insert(ShardId(id), owner);
        let endpoint = NodeEndpoint {
            host: format!("node{id}.invalid"),
            port: 7233,
        };
        snapshot.node_endpoints.insert(node(id), endpoint);
    }
    let cache = Arc::new(RoutingCache::new(placement));
    cache.replace_snapshot(snapshot);
    cache
}

/// A queue whose home is `node` among `nodes`.
pub(in crate::grpc) fn queue_on(ns: NamespaceId, node: u32, nodes: u32) -> String {
    (0..)
        .map(|index| format!("q{index}"))
        .find(|queue| workflow_queue_partition(ns, queue, nodes).0 == node)
        .unwrap()
}

pub(in crate::grpc) fn records(
    routing: Arc<RoutingCache>,
    peer: Arc<PeerOfferEndpoint>,
    homes: Connections,
) -> RemotePollRecords {
    RemotePollRecords::new(routing, node(0), peer).with_peer_connector(Arc::new(move |endpoint| {
        let home = homes[endpoint.uri().host().unwrap()].clone();
        endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
            let (client, server) = tokio::io::duplex(4096);
            home.send(Ok(server)).unwrap();
            std::future::ready(Ok::<_, io::Error>(ClientIo(client)))
        }))
    }))
}

fn builds<const N: usize>(names: [&str; N]) -> BTreeSet<BuildId> {
    names.map(|name| BuildId(name.into())).into()
}

fn workflow_queue(name: &str) -> VersionTaskQueue {
    VersionTaskQueue {
        name: name.into(),
        task_queue_type: DeploymentTaskQueueType::Workflow,
    }
}

/// Answers "build 0" once every home has the question. For the statistics of a
/// queue "q7", it answers seven tasks in the band of the queue's type.
#[derive(Clone, Debug)]
pub(in crate::grpc) struct Home {
    together: Arc<Barrier>,
    refusal: Option<Code>,
    /// How many notices of new routing it fails to take in first.
    failures: usize,
    queues: Arc<Mutex<Vec<String>>>,
    pub(in crate::grpc) calls: Arc<AtomicUsize>,
}

impl Home {
    pub(in crate::grpc) fn new(homes: usize) -> Self {
        Self {
            together: Arc::new(Barrier::new(homes)),
            refusal: None,
            failures: 0,
            queues: Arc::default(),
            calls: Arc::default(),
        }
    }

    pub(in crate::grpc) fn refusing(code: Code) -> Self {
        Self {
            refusal: Some(code),
            ..Self::new(1)
        }
    }

    pub(in crate::grpc) fn failing_first(failures: usize) -> Self {
        Self {
            failures,
            ..Self::new(1)
        }
    }

    pub(in crate::grpc) fn serve(self, peer: &Arc<PeerOfferEndpoint>) -> Connections {
        let service = WorkflowTaskDispatchServer::new(self)
            .max_decoding_message_size(MAX_OFFER_REQUEST_BYTES);
        serve(OfferGate::new(service, Some(peer.clone())))
    }
}

/// Serve node 1. Other nodes can be added to the connections.
pub(in crate::grpc) fn serve<S>(service: S) -> Connections
where
    S: tower::Service<
            http::Request<tonic::body::Body>,
            Response = http::Response<tonic::body::Body>,
            Error = std::convert::Infallible,
        > + tonic::server::NamedService
        + Clone
        + Send
        + Sync
        + 'static,
    S::Future: Send + 'static,
{
    let (send, receive) = tokio::sync::mpsc::unbounded_channel();
    let incoming = UnboundedReceiverStream::new(receive);
    tokio::spawn(
        Server::builder()
            .add_service(service)
            .serve_with_incoming(incoming),
    );
    HashMap::from([("node1.invalid".to_owned(), send)])
}

#[tonic::async_trait]
impl WorkflowTaskDispatch for Home {
    async fn find_polled_builds(
        &self,
        request: Request<FindPolledBuildsRequest>,
    ) -> Result<Response<FindPolledBuildsResponse>, Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(code) = self.refusal {
            return Err(Status::new(code, "refused"));
        }
        let request = request.into_inner();
        self.queues.lock().unwrap().extend(
            [
                request.workflow_task_queues,
                request.activity_task_queues,
                request.nexus_task_queues,
            ]
            .concat(),
        );
        self.together.wait().await;
        Ok(Response::new(FindPolledBuildsResponse { polled: vec![0] }))
    }

    async fn read_version_queues(
        &self,
        request: Request<ReadVersionQueuesRequest>,
    ) -> Result<Response<ReadVersionQueuesResponse>, Status> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(code) = self.refusal {
            return Err(Status::new(code, "refused"));
        }
        let request = request.into_inner();
        let queues = [
            request.workflow_task_queues,
            request.activity_task_queues,
            request.nexus_task_queues,
        ];
        let answer = |(priority_key, names): (i32, Vec<String>)| {
            names.into_iter().map(move |name| VersionQueueMemory {
                unversioned: Some(TaskQueueMemory {
                    bands: vec![PriorityBand {
                        priority_key,
                        count: name[1..].parse().unwrap(),
                        ..Default::default()
                    }],
                    ..Default::default()
                }),
                version: None,
            })
        };
        Ok(Response::new(ReadVersionQueuesResponse {
            queues: (1..).zip(queues).flat_map(answer).collect(),
        }))
    }

    async fn release_sticky_queue(
        &self,
        _: Request<ReleaseStickyQueueRequest>,
    ) -> Result<Response<ReleaseStickyQueueResponse>, Status> {
        if let Some(code) = self.refusal {
            return Err(Status::new(code, "refused"));
        }
        self.together.wait().await;
        Ok(Response::new(ReleaseStickyQueueResponse {}))
    }

    async fn follow_routing(
        &self,
        _: Request<FollowRoutingRequest>,
    ) -> Result<Response<FollowRoutingResponse>, Status> {
        let earlier = self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(code) = self.refusal {
            return Err(Status::new(code, "refused"));
        }
        if earlier < self.failures {
            return Err(Status::unavailable("the new routing can't be read"));
        }
        self.together.wait().await;
        Ok(Response::new(FollowRoutingResponse {}))
    }

    async fn start_workflow_task(
        &self,
        _: Request<StartWorkflowTaskRequest>,
    ) -> Result<Response<StartWorkflowTaskResponse>, Status> {
        unreachable!()
    }

    async fn offer_workflow_task(
        &self,
        _: Request<OfferWorkflowTaskRequest>,
    ) -> Result<Response<OfferWorkflowTaskResponse>, Status> {
        unreachable!()
    }
}

#[tokio::test]
async fn the_homes_are_asked_at_the_same_time_and_this_node_is_not() {
    let (ns, peer) = (NamespaceId::new(), endpoint());
    let home = Home::new(2);
    let mut homes = home.clone().serve(&peer);
    homes.insert(
        "node2.invalid".into(),
        home.clone().serve(&peer)["node1.invalid"].clone(),
    );
    let [here, first, second] = [0, 1, 2].map(|id| queue_on(ns, id, 3));

    // Each home holds its answer until the other one has been asked.
    let answer = records(routing(3), peer, homes)
        .recently_polled(
            ns,
            &DeploymentName("d".into()),
            &builds(["a", "b"]),
            &[
                workflow_queue(&here),
                workflow_queue(&first),
                VersionTaskQueue {
                    task_queue_type: DeploymentTaskQueueType::Nexus,
                    ..workflow_queue(&second)
                },
            ]
            .into(),
        )
        .await;
    assert_eq!(answer.polled, builds(["a"]));
    assert_eq!(answer.unanswered, BTreeSet::new());
    let asked: BTreeSet<_> = home.queues.lock().unwrap().iter().cloned().collect();
    assert_eq!(asked, [first, second].into());
}

#[tokio::test(start_paused = true)]
async fn a_home_that_gives_no_answer_is_reported_in_time() {
    let ns = NamespaceId::new();
    let queue = workflow_queue(&queue_on(ns, 1, 2));
    // The first accepts the connection and says nothing, the second holds the
    // question, and the third is a node that doesn't know it.
    for case in 0..3 {
        let peer = endpoint();
        let (silent, _connections) = tokio::sync::mpsc::unbounded_channel();
        let homes = match case {
            0 => HashMap::from([("node1.invalid".to_owned(), silent)]),
            1 => Home::new(2).serve(&peer),
            _ => Home {
                refusal: Some(Code::Unimplemented),
                ..Home::new(1)
            }
            .serve(&peer),
        };
        let started = tokio::time::Instant::now();
        let answer = records(routing(2), peer, homes)
            .recently_polled(
                ns,
                &DeploymentName("d".into()),
                &builds(["a"]),
                &[queue.clone()].into(),
            )
            .await;
        assert_eq!(answer.polled, BTreeSet::new(), "{case}");
        assert_eq!(answer.unanswered, [queue.clone()].into(), "{case}");
        // Tokio's timers count whole milliseconds.
        assert!(started.elapsed() <= ANSWER_TIMEOUT + Duration::from_millis(2));
    }
}

#[tokio::test]
async fn a_home_without_a_route_is_reported() {
    let ns = NamespaceId::new();
    let routing = routing(2);
    let mut snapshot = (*routing.snapshot()).clone();
    snapshot.node_endpoints.remove(&node(1));
    routing.replace_snapshot(snapshot);
    let queue = workflow_queue(&queue_on(ns, 1, 2));
    let answer = records(routing, endpoint(), HashMap::new())
        .recently_polled(
            ns,
            &DeploymentName("d".into()),
            &builds(["a"]),
            &[workflow_queue(&queue_on(ns, 0, 2)), queue.clone()].into(),
        )
        .await;
    assert_eq!(answer.unanswered, [queue].into());
}

// The largest question that a deployment can need: 100 versions with 100 queues,
// all with the longest names that Temporal accepts.
#[tokio::test]
async fn the_largest_question_fits_the_receivers_limit() {
    let (ns, peer) = (NamespaceId::new(), endpoint());
    let home = Home::new(1);
    let homes = home.clone().serve(&peer);
    let builds = (0..100).map(|index| BuildId(format!("{index:0>480}")));
    let queues: BTreeSet<String> = (0..)
        .map(|index| format!("{index:0>1000}"))
        .filter(|queue| workflow_queue_partition(ns, queue, 2).0 == 1)
        .take(100)
        .collect();
    let answer = records(routing(2), peer, homes)
        .recently_polled(
            ns,
            &DeploymentName("d".repeat(480)),
            &builds.collect(),
            &queues.iter().map(|queue| workflow_queue(queue)).collect(),
        )
        .await;
    assert_eq!(answer.unanswered, BTreeSet::new());
    let asked: BTreeSet<_> = home.queues.lock().unwrap().iter().cloned().collect();
    assert_eq!(asked, queues);
    assert_eq!(home.calls.load(Ordering::SeqCst), 9);
}

pub(in crate::grpc) fn runtime(
    store: &Arc<InMemoryStore>,
    placement: u32,
) -> Arc<TokeiraRuntime<InMemoryStore>> {
    runtime_with(store, placement, store.clone())
}

/// [`runtime`] for a node that reaches the worker deployments through `deployments`.
pub(in crate::grpc) fn runtime_with(
    store: &Arc<InMemoryStore>,
    placement: u32,
    deployments: Arc<dyn WorkerDeploymentRepository>,
) -> Arc<TokeiraRuntime<InMemoryStore>> {
    Arc::new(
        TokeiraRuntime::new(
            store.clone(),
            1,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
        .with_queue_placement(placement, placement)
        .with_worker_deployment_repository(deployments),
    )
}

pub(in crate::grpc) fn dispatch(
    runtime: Arc<TokeiraRuntime<InMemoryStore>>,
    peer: Arc<PeerOfferEndpoint>,
) -> WorkflowTaskDispatchGrpc<InMemoryStore> {
    let (interceptors, workflow) = edge(&runtime, Arc::new(InMemoryNamespaceCache::new()));
    WorkflowTaskDispatchGrpc::new(runtime, interceptors, workflow).with_peer(Some(peer))
}

pub(in crate::grpc) fn edge(
    runtime: &Arc<TokeiraRuntime<InMemoryStore>>,
    namespaces: Arc<InMemoryNamespaceCache>,
) -> (Arc<EdgeInterceptors>, WorkflowService) {
    let interceptors = Arc::new(EdgeInterceptors::permissive(namespaces.clone()));
    let workflow = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
        Arc::new(RuntimeAdapter::new(runtime.clone())),
        Arc::new(crate::InMemoryExecutionResolver::new()),
        Arc::new(crate::EmptyVisibilityApi),
        runtime.repo().clone(),
        Arc::new(crate::InMemoryOperatorApi::new("test", "test")),
        namespaces,
        interceptors.clone(),
        crate::PollerRegistry::default(),
        crate::PendingQueryStore::default(),
        runtime.buffered_queries(),
        runtime.broker(),
        crate::LongPollGate::new(None),
        Arc::new(crate::LocalOnlyRouter),
        crate::HistoryWaitRegistry::default(),
    );
    (interceptors, workflow)
}

#[tokio::test]
async fn a_delete_asks_the_node_that_received_the_polls() {
    for (kind, queue_type) in [
        (WorkerTaskClass::Workflow, DeploymentTaskQueueType::Workflow),
        (WorkerTaskClass::Activity, DeploymentTaskQueueType::Activity),
        (WorkerTaskClass::Nexus, DeploymentTaskQueueType::Nexus),
    ] {
        let (ns, peer) = (NamespaceId::new(), endpoint());
        let store = Arc::new(InMemoryStore::default());
        // The runtime holds bundle 0, so it is home to every queue of a placement
        // with one bundle, and to only some of a larger one.
        let home = runtime(&store, 1);
        let elsewhere = runtime(&store, 64);
        let queue = queue_on(ns, 1, 2);
        let registry = home.deployment_registry().unwrap();
        for build in ["polled", "idle"] {
            let poll = RegisterPolledDeployment {
                namespace_id: ns,
                deployment_name: DeploymentName("d".into()),
                build_id: BuildId(build.into()),
                task_queue: queue.clone(),
                task_queue_type: queue_type,
                identity: "worker".into(),
            };
            registry.register_polled_deployment(poll).await.unwrap();
        }
        home.worker_registry().register(
            WorkerVersionQueue {
                namespace_id: ns,
                task_queue: TaskQueueName(queue.clone()),
                task_class: kind,
                deployment: DeploymentId("d".into()),
                build_id: tokeira_types::BuildId("polled".into()),
            },
            WorkerIdentity("worker".into()),
            registry.now(),
        );
        assert_ne!(workflow_queue_partition(ns, &queue, 64).0, 0);

        let delete = async |receiver: &Arc<TokeiraRuntime<InMemoryStore>>, build: &str| {
            let homes = serve(dispatch(receiver.clone(), peer.clone()).into_service());
            let serving = DeploymentRegistry::new(store.clone(), WorkerRegistry::default());
            serving.set_peer_poll_records(Arc::new(records(routing(2), peer.clone(), homes)));
            serving
                .delete_version(DeleteVersion {
                    namespace_id: ns,
                    deployment_name: DeploymentName("d".into()),
                    build_id: Some(BuildId(build.into())),
                    version: String::new(),
                    skip_drainage: false,
                    conflict_token: None,
                    identity: String::new(),
                })
                .await
        };
        assert!(matches!(
            delete(&home, "polled").await,
            Err(RegistryError::FailedPrecondition(text)) if text.ends_with("active pollers")
        ));
        // A node that isn't the queue's home doesn't answer for it, not even with
        // "nobody polls".
        let refused = delete(&elsewhere, "idle").await.unwrap_err();
        assert!(matches!(refused, RegistryError::PollersUnknown(_)));
        let EdgeError::ServiceUnavailable(text) = registry_error_to_edge(refused) else {
            panic!("a missing answer can be retried")
        };
        assert_eq!(
            text,
            "cannot tell whether version 'd:idle' has active pollers, because the node that serves \
             one of its task queues did not answer; try again"
        );
        delete(&home, "idle").await.unwrap();
        home.shutdown_handle().begin_shutdown();
        elsewhere.shutdown_handle().begin_shutdown();
    }
}
