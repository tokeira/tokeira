//! A routing change on a node that isn't the home of the queue it concerns.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use tokeira_proto::{
    common, enums,
    internal::runtime::workflow_task_dispatch_server::WorkflowTaskDispatch as _,
    public::temporal::api::deployment::v1::WorkerDeploymentOptions,
    taskqueue::TaskQueue,
    workflowservice::{
        PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
        SetWorkerDeploymentCurrentVersionRequest, StartWorkflowExecutionRequest,
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_runtime::RegisterPolledDeployment;
use tokeira_storage::{
    BuildId, ConflictToken, DeploymentCasResult, DeploymentKey, DeploymentName,
    DeploymentTaskQueueType, InMemoryStore, StoredWorkerDeployment, WorkerDeploymentRepository,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, TaskKind};
use tokio::{
    sync::{mpsc, watch},
    task::JoinHandle,
    time::Instant,
};
use tonic::Response;

use super::*;
use crate::{
    InMemoryNamespaceCache, NamespaceCache as _, ResolvedNamespace,
    grpc::{
        runtime_adapter::RuntimeAdapter,
        version_pollers::tests::{
            Connections, Home, dispatch, edge, endpoint, node, records, routing, runtime,
            runtime_with, serve,
        },
        workflow_offer::{OFFER_TIMEOUT, PeerOfferEndpoint},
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

fn poll(build: &str) -> Request<PollWorkflowTaskQueueRequest> {
    let mut request = Request::new(PollWorkflowTaskQueueRequest {
        namespace: "default".into(),
        task_queue: queue(),
        identity: "worker".into(),
        deployment_options: Some(WorkerDeploymentOptions {
            deployment_name: "orders".into(),
            build_id: build.into(),
            worker_versioning_mode: enums::WorkerVersioningMode::Versioned as i32,
        }),
        ..Default::default()
    });
    request
        .metadata_mut()
        .insert("grpc-timeout", "70S".parse().unwrap());
    request
}

fn start(workflow: &str) -> Request<StartWorkflowExecutionRequest> {
    Request::new(StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: workflow.into(),
        workflow_type: Some(common::WorkflowType {
            name: "example".into(),
        }),
        task_queue: queue(),
        request_id: "start".into(),
        ..Default::default()
    })
}

/// Have `node` know blue, as if a worker of it had polled there.
async fn register_blue(node: &TokeiraRuntime<InMemoryStore>) {
    node.deployment_registry()
        .unwrap()
        .register_polled_deployment(RegisterPolledDeployment {
            namespace_id: DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentName("orders".into()),
            build_id: BuildId("blue".into()),
            task_queue: QUEUE.into(),
            task_queue_type: DeploymentTaskQueueType::Workflow,
            identity: "worker".into(),
        })
        .await
        .unwrap();
}

async fn make_current(operator: &WorkflowServiceGrpc, build: &str) {
    operator
        .set_worker_deployment_current_version(Request::new(
            SetWorkerDeploymentCurrentVersionRequest {
                namespace: "default".into(),
                deployment_name: "orders".into(),
                build_id: build.into(),
                identity: "operator".into(),
                allow_no_pollers: true,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
}

/// Have `node` tell the other ones of `nodes` about the changes that it stores.
fn connect(
    node: &TokeiraRuntime<InMemoryStore>,
    nodes: u32,
    peer: Arc<PeerOfferEndpoint>,
    homes: Connections,
) {
    node.deployment_registry()
        .unwrap()
        .set_peer_poll_records(Arc::new(records(routing(nodes), peer, homes)));
}

/// Give every task that is ready to run its turn, without moving the clock.
async fn settle() {
    for _ in 0..1_000 {
        tokio::task::yield_now().await;
    }
}

/// The worker deployments behind a database whose answers are held back. A listing
/// is as old as the question, however late its answer comes.
struct HeldListings {
    store: Arc<InMemoryStore>,
    held: watch::Sender<bool>,
    waiting: AtomicUsize,
}

impl HeldListings {
    fn open(store: &Arc<InMemoryStore>) -> Arc<Self> {
        Arc::new(Self {
            store: store.clone(),
            held: watch::Sender::new(false),
            waiting: AtomicUsize::new(0),
        })
    }

    /// How many reads have been held back so far.
    fn waiting(&self) -> usize {
        self.waiting.load(Ordering::SeqCst)
    }

    async fn until_waiting(&self, reads: usize) {
        for _ in 0..100_000 {
            if self.waiting() >= reads {
                return;
            }
            tokio::task::yield_now().await;
        }
        panic!("{} instead of {reads} reads of the listing", self.waiting());
    }
}

#[async_trait::async_trait]
impl WorkerDeploymentRepository for HeldListings {
    async fn load_deployment(
        &self,
        key: &DeploymentKey,
    ) -> anyhow::Result<Option<StoredWorkerDeployment>> {
        self.store.load_deployment(key).await
    }

    async fn put_deployment(
        &self,
        record: StoredWorkerDeployment,
        expected: Option<ConflictToken>,
    ) -> anyhow::Result<DeploymentCasResult> {
        self.store.put_deployment(record, expected).await
    }

    async fn delete_deployment(
        &self,
        key: &DeploymentKey,
        expected: ConflictToken,
    ) -> anyhow::Result<DeploymentCasResult> {
        self.store.delete_deployment(key, expected).await
    }

    async fn count_deployments(
        &self,
        namespace_id: NamespaceId,
        limit: usize,
    ) -> anyhow::Result<usize> {
        self.store.count_deployments(namespace_id, limit).await
    }

    async fn list_deployments(
        &self,
        namespace_id: NamespaceId,
        after: Option<&DeploymentName>,
        limit: usize,
    ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
        self.store
            .list_deployments(namespace_id, after, limit)
            .await
    }

    async fn list_all_for_namespace(
        &self,
        namespace_id: NamespaceId,
    ) -> anyhow::Result<Vec<StoredWorkerDeployment>> {
        let listing = self.store.list_all_for_namespace(namespace_id).await;
        let mut held = self.held.subscribe();
        if *held.borrow() {
            self.waiting.fetch_add(1, Ordering::SeqCst);
        }
        held.wait_for(|held| !held).await?;
        listing
    }
}

type Polling = JoinHandle<Result<Response<PollWorkflowTaskQueueResponse>, Status>>;

/// Have a worker of `build` wait on `home`, and a workflow task that isn't for it.
async fn wait_for_a_change(
    home: &TokeiraRuntime<InMemoryStore>,
    worker: &WorkflowServiceGrpc,
    build: &'static str,
) -> Polling {
    let polling = tokio::spawn({
        let worker = worker.clone();
        async move { worker.poll_workflow_task_queue(poll(build)).await }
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
        .start_workflow_execution(start("waiting"))
        .await
        .unwrap();
    polling
}

#[tokio::test(start_paused = true)]
async fn a_poll_receives_the_tasks_of_a_change_that_another_node_serves() {
    let store = Arc::new(InMemoryStore::default());
    let [serving, home] = [(); 2].map(|()| runtime(&store, 1));
    let peer = endpoint();
    let homes = serve(dispatch(home.clone(), peer.clone()).into_service());
    connect(&serving, 2, peer, homes);
    let [operator, worker] = [public_service(&serving).await, public_service(&home).await];
    let polling = wait_for_a_change(&home, &worker, "blue").await;

    let changed = Instant::now();
    make_current(&operator, "blue").await;
    let task = polling.await.unwrap().unwrap().into_inner();
    assert_eq!(task.workflow_execution.unwrap().workflow_id, "waiting");
    assert!(changed.elapsed().is_zero(), "{:?}", changed.elapsed());
    for node in [serving, home] {
        node.shutdown_handle().begin_shutdown();
    }
}

// The notice itself is cut off after half a second. What it began must go on, because
// the node has no routing to go by until then.
#[tokio::test(start_paused = true)]
async fn a_slow_read_after_a_notice_refuses_no_start_and_no_poll() {
    let store = Arc::new(InMemoryStore::default());
    let listings = HeldListings::open(&store);
    let serving = runtime(&store, 1);
    let home = runtime_with(&store, 1, listings.clone());
    register_blue(&serving).await;
    let peer = endpoint();
    let homes = serve(dispatch(home.clone(), peer.clone()).into_service());
    connect(&serving, 2, peer, homes);
    let [operator, worker] = [public_service(&serving).await, public_service(&home).await];

    listings.held.send_replace(true);
    make_current(&operator, "blue").await;
    listings.until_waiting(1).await;
    tokio::time::advance(OFFER_TIMEOUT + Duration::from_millis(1)).await;
    settle().await;
    let starting = tokio::spawn({
        let worker = worker.clone();
        async move { worker.start_workflow_execution(start("meanwhile")).await }
    });
    let polling = tokio::spawn(async move { worker.poll_workflow_task_queue(poll("blue")).await });
    settle().await;

    let released = Instant::now();
    listings.held.send_replace(false);
    starting.await.unwrap().unwrap();
    let task = polling.await.unwrap().unwrap().into_inner();
    assert_eq!(task.workflow_execution.unwrap().workflow_id, "meanwhile");
    assert!(released.elapsed().is_zero(), "{:?}", released.elapsed());
    for node in [serving, home] {
        node.shutdown_handle().begin_shutdown();
    }
}

// The answer to a notice is cut off while the node still reads. It isn't told again,
// so what the notice began must also move the tasks that wait there.
#[tokio::test(start_paused = true)]
async fn a_second_change_during_a_slow_read_decides_where_the_waiting_tasks_go() {
    let store = Arc::new(InMemoryStore::default());
    let listings = HeldListings::open(&store);
    let serving = runtime(&store, 1);
    let home = runtime_with(&store, 1, listings.clone());
    register_blue(&serving).await;
    let peer = endpoint();
    let homes = serve(dispatch(home.clone(), peer.clone()).into_service());
    connect(&serving, 2, peer, homes);
    let [operator, worker] = [public_service(&serving).await, public_service(&home).await];
    let polling = wait_for_a_change(&home, &worker, "green").await;

    listings.held.send_replace(true);
    for (reads, build) in [(1, "blue"), (2, "green")] {
        make_current(&operator, build).await;
        listings.until_waiting(reads).await;
        for pause in [OFFER_TIMEOUT, RETRY_DELAY] {
            tokio::time::advance(pause + Duration::from_millis(1)).await;
            settle().await;
        }
        assert_eq!(listings.waiting(), reads, "{build}");
    }

    let released = Instant::now();
    listings.held.send_replace(false);
    let task = polling.await.unwrap().unwrap().into_inner();
    assert_eq!(task.workflow_execution.unwrap().workflow_id, "waiting");
    assert!(released.elapsed().is_zero(), "{:?}", released.elapsed());
    for node in [serving, home] {
        node.shutdown_handle().begin_shutdown();
    }
}

#[tokio::test(start_paused = true)]
async fn a_node_that_stops_ends_the_read_that_a_notice_began() {
    let store = Arc::new(InMemoryStore::default());
    let listings = HeldListings::open(&store);
    let node = runtime_with(&store, 1, listings.clone());
    listings.held.send_replace(true);
    let service = dispatch(node.clone(), endpoint());
    let following = tokio::spawn(async move {
        let namespace_id = DEFAULT_NAMESPACE_ID.0.as_bytes().to_vec();
        let notice = Request::new(FollowRoutingRequest { namespace_id });
        service.follow_routing(notice).await
    });
    listings.until_waiting(1).await;

    let stopped = Instant::now();
    node.shutdown_handle().begin_shutdown();
    let status = following.await.unwrap().unwrap_err();
    assert_eq!(status.code(), Code::Unavailable);
    assert!(stopped.elapsed().is_zero(), "{:?}", stopped.elapsed());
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
        ("can't read at first", Home::failing_first(1), 2),
        ("never can read", Home::failing_first(usize::MAX), ATTEMPTS),
        // It follows by its own reads, and telling it again changes nothing.
        ("an earlier release", Home::refusing(Code::Unimplemented), 1),
        ("still reads", Home::refusing(Code::DeadlineExceeded), 1),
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

#[tokio::test(start_paused = true)]
async fn a_node_that_hangs_holds_up_neither_the_change_nor_the_other_nodes() {
    let peer = endpoint();
    let healthy = Home::new(1);
    let mut homes = healthy.clone().serve(&peer);
    // This one takes the connection and never says a word.
    let (hangs, _connections) = mpsc::unbounded_channel();
    homes.insert("node2.invalid".into(), hangs);
    let took = tell_all(homes.clone(), peer.clone(), 3).await;
    let attempts = ATTEMPTS as u32;
    let limit = ANSWER_TIMEOUT * attempts + RETRY_DELAY * (attempts - 1);
    assert!(took >= limit, "{took:?}");
    assert!(took <= limit + Duration::from_millis(10), "{took:?}");
    assert_eq!(healthy.calls.load(Ordering::SeqCst), 1);

    let serving = runtime(&Arc::new(InMemoryStore::default()), 1);
    connect(&serving, 3, peer, homes);
    let operator = public_service(&serving).await;
    let changed = Instant::now();
    make_current(&operator, "blue").await;
    while healthy.calls.load(Ordering::SeqCst) == 1 {
        tokio::task::yield_now().await;
    }
    assert!(changed.elapsed().is_zero(), "{:?}", changed.elapsed());
    serving.shutdown_handle().begin_shutdown();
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
