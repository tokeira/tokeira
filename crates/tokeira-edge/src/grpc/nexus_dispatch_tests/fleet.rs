//! Three nodes in this process: real runtimes on one store, with the public and the
//! internal services, on a network in memory and a paused clock.

use std::{
    collections::{HashMap, HashSet},
    io,
    sync::Mutex,
};

use tokeira_auth::{AuthError, ClaimMapper, Claims, DefaultAuthorizer, Role, WorkerScope};
use tokeira_clock::Clock;
use tokeira_kernel::{
    HistoryEvent, LoadedRun, PendingNexusOperation, StartRequest, TerminateRequest,
    VersioningOverride,
};
use tokeira_proto::{
    enums::{CommandType, VersioningBehavior, WorkerVersioningMode},
    failure::{Failure, NexusHandlerFailureInfo, failure::FailureInfo},
    public::temporal::api::{
        command::v1::{
            Command, RequestCancelNexusOperationCommandAttributes,
            ScheduleNexusOperationCommandAttributes, command::Attributes,
        },
        deployment::v1::WorkerDeploymentOptions,
        nexus::v1 as nexus_v1,
        taskqueue::v1::TaskQueue,
    },
    workflowservice::{self as public, workflow_service_server::WorkflowService as _},
};
use tokeira_runtime::{
    LaneConfig, NexusCompletionDeps, NexusEndpointRegistry, NexusEndpointSpec,
    NexusEndpointSpecTarget, NoopNexusHttpClient, RegisterPolledDeployment, SetCurrent,
    aggregate_queue_samples,
};
use tokeira_storage::{
    BuildId, CommitResult, DeploymentName, DeploymentTaskQueueType, InMemoryStore,
    InMemoryWorkerComputeRepository, LeaseRepository as _, ProvenancePut,
    WorkerDeploymentRepository, WorkerTaskProvenance, WorkerTaskProvenanceError,
    WorkerTaskProvenanceStore,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook,
        repository::HookedRepository,
    },
};
use tokeira_types::{
    BundleOwner, ControllerInstanceKey, DEFAULT_NAMESPACE_ID, DeploymentId, NodeEndpoint,
    RequestContext, RequestId, RoutingSnapshot, RunId, RunKey, ShardEpoch, WorkflowId,
};
use tokio::{
    io::{DuplexStream, copy_bidirectional, duplex},
    sync::{Notify, mpsc::UnboundedSender, watch},
    task::AbortHandle,
    time::timeout_at,
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::transport::server::Router;

use super::*;
use crate::{
    CacheBackedRouter, EdgeInterceptors, EmptyVisibilityApi, HistoryWaitRegistry,
    InMemoryExecutionResolver, InMemoryOperatorApi, LongPollGate, PendingQueryStore,
    PollerRegistry,
    grpc::{
        nexus_completion::tests::{SHARDS, endpoint, placement, start_request},
        peer_transport::test_io::ClientIo,
        runtime_adapter::RuntimeAdapter,
        workflow_service::WorkflowServiceGrpc,
    },
    interceptors::PolicyAuthenticator,
    namespace_cache::{InMemoryNamespaceCache, NamespaceCache as _, ResolvedNamespace},
    nexus_http::{NexusHttpHandler, PermissiveNexusHttpAuthorizer},
};

#[path = "query_tests.rs"]
mod query_tests;

/// The node that has the caller's run, the one where the workers poll, and a third.
pub(super) const CALLER: usize = 0;
pub(super) const HOME: usize = 1;
pub(super) const OTHER: usize = 2;
const NODES: usize = 3;

/// The endpoint whose workers poll the fleet's queue.
pub(super) const ENDPOINT: &str = "handlers";

/// The deployment that a worker with a build belongs to.
const DEPLOYMENT: &str = "handlers";

type Runtime = TokeiraRuntime<InMemoryStore>;

/// A worker's credential names the only build that the worker may serve. A call without
/// a credential may do everything.
struct Builds {
    queue: String,
}

#[async_trait]
impl ClaimMapper for Builds {
    async fn get_claims(&self, build: &str, _extra: &str) -> Result<Claims, AuthError> {
        if build.is_empty() {
            return Ok(Claims {
                system: Role::ADMIN,
                ..Default::default()
            });
        }
        let scope = WorkerScope::try_new(
            "default".into(),
            vec![self.queue.clone()],
            DEPLOYMENT.into(),
            build.into(),
        );
        Ok(Claims {
            subject: format!("worker of {build}"),
            auth_type: "test".into(),
            worker_scope: Some(scope.unwrap()),
            ..Default::default()
        })
    }
}

/// The wall clock of a paused test. It follows the test's own time.
#[derive(Debug)]
struct TestTime {
    began: Instant,
    at: time::OffsetDateTime,
}

impl Clock for TestTime {
    fn now(&self) -> time::OffsetDateTime {
        self.at + self.began.elapsed()
    }
}

/// Let the clock run for `time`.
pub(super) async fn pass(time: Duration) {
    let _ = timeout_at(Instant::now() + time, pending::<()>()).await;
}

/// Let the clock run until `found` has something, for up to a minute.
pub(super) async fn eventually<T>(what: &str, mut found: impl AsyncFnMut() -> Option<T>) -> T {
    for _ in 0..6_000 {
        if let Some(found) = found().await {
            return found;
        }
        pass(Duration::from_millis(10)).await;
    }
    panic!("{what} didn't come");
}

/// Leads an address to the server behind it.
#[derive(Default)]
struct Network {
    servers: Mutex<HashMap<String, UnboundedSender<io::Result<DuplexStream>>>>,
    wires: Mutex<HashMap<String, Vec<AbortHandle>>>,
    /// Addresses that let a dial wait for ever.
    silent: Mutex<HashSet<String>>,
}

impl Network {
    fn serve(&self, address: String, server: Router) {
        let (send, receive) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(server.serve_with_incoming(UnboundedReceiverStream::new(receive)));
        self.servers.lock().unwrap().insert(address, send);
    }

    fn dial(&self, address: &str) -> io::Result<ClientIo> {
        let refused = || io::Error::from(io::ErrorKind::ConnectionRefused);
        let servers = self.servers.lock().unwrap();
        let server = servers.get(address).ok_or_else(refused)?;
        let (client, mut near) = duplex(64 * 1024);
        let (mut far, accepted) = duplex(64 * 1024);
        server.send(Ok(accepted)).map_err(|_| refused())?;
        let wire = tokio::spawn(async move {
            let _ = copy_bidirectional(&mut near, &mut far).await;
        });
        let mut wires = self.wires.lock().unwrap();
        wires
            .entry(address.to_owned())
            .or_default()
            .push(wire.abort_handle());
        Ok(ClientIo(client))
    }

    fn connector(self: &Arc<Self>) -> PeerConnector {
        let network = self.clone();
        Arc::new(move |endpoint| {
            let network = network.clone();
            let address = endpoint.uri().authority().unwrap().to_string();
            endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
                let (network, address) = (network.clone(), address.clone());
                async move {
                    if network.silent.lock().unwrap().contains(&address) {
                        pending::<()>().await;
                    }
                    network.dial(&address)
                }
            }))
        })
    }

    fn break_wires(&self, address: &str) {
        for wire in self
            .wires
            .lock()
            .unwrap()
            .remove(address)
            .unwrap_or_default()
        {
            wire.abort();
        }
    }
}

/// Fails every read of a deployment, so a node never learns the versions of a namespace.
#[derive(Debug)]
struct Unreadable;

#[async_trait]
impl StoreHook for Unreadable {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
    }

    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}

    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

/// What a node writes down about the tasks that it gives to workers with a credential. A
/// test can hold up the deletion of such a record.
#[derive(Default)]
pub(super) struct Records {
    store: InMemoryStore,
    held: watch::Sender<bool>,
    deletion: Notify,
}

impl Records {
    pub(super) fn hold_deletions(&self, held: bool) {
        self.held.send_replace(held);
    }

    /// Resolves when the node deletes a record.
    pub(super) async fn deletion(&self) {
        self.deletion.notified().await;
    }
}

#[async_trait]
impl WorkerTaskProvenanceStore for Records {
    async fn put(
        &self,
        record: WorkerTaskProvenance,
    ) -> Result<ProvenancePut, WorkerTaskProvenanceError> {
        self.store.put(record).await
    }

    async fn get(
        &self,
        token: [u8; 32],
    ) -> Result<Option<WorkerTaskProvenance>, WorkerTaskProvenanceError> {
        self.store.get(token).await
    }

    async fn delete(&self, token: [u8; 32]) -> Result<(), WorkerTaskProvenanceError> {
        self.deletion.notify_one();
        let mut held = self.held.subscribe();
        drop(held.wait_for(|held| !held).await);
        self.store.delete(token).await
    }

    async fn delete_expired(
        &self,
        now: time::OffsetDateTime,
        limit: usize,
    ) -> Result<usize, WorkerTaskProvenanceError> {
        self.store.delete_expired(now, limit).await
    }
}

pub(super) struct Node {
    pub(super) id: IncarnationId,
    pub(super) endpoints: NexusEndpointRegistry,
    pub(super) runtime: Arc<Runtime>,
    pub(super) long_polls: LongPollGate,
    pub(super) waiters: NexusHttpWaiterRegistry,
    queries: PendingQueryStore,
    pub(super) records: Arc<Records>,
    routes: Arc<RoutingCache>,
    pub(super) peers: Arc<PeerNexusTasks>,
    pub(super) grpc: WorkflowServiceGrpc,
    pub(super) http: NexusHttpHandler,
}

fn address(node: usize) -> NodeEndpoint {
    NodeEndpoint {
        host: format!("node-{node}.invalid"),
        port: 7233,
    }
}

/// What a node of the fleet can do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Release {
    Current,
    /// Lacks the call with a Nexus task.
    Earlier,
    /// Can't read which workers a queue's tasks are for, so a task waits before it gets
    /// into its queue.
    WithoutVersions,
}

pub(super) struct Fleet {
    pub(super) nodes: Vec<Node>,
    pub(super) store: Arc<InMemoryStore>,
    pub(super) clock: Arc<dyn Clock>,
    /// The workers' queue. It is at home at [`HOME`], and everything else at [`CALLER`].
    pub(super) queue: String,
    /// The build that the caller's run is pinned to.
    pub(super) caller_build: Option<&'static str>,
    pub(super) peer: Arc<PeerOfferEndpoint>,
    network: Arc<Network>,
    routes: Mutex<RoutingSnapshot>,
}

fn bundle_of(queue: &str) -> ShardId {
    let partition = tokeira_types::workflow_queue_partition(DEFAULT_NAMESPACE_ID, queue, SHARDS);
    tokeira_types::bundle_for_partition(partition, SHARDS)
}

/// A queue whose bundle holds neither the caller's run nor its workflow tasks.
fn queue_apart() -> String {
    let start = start_request();
    let run = tokeira_types::execution_home_bundle(
        DEFAULT_NAMESPACE_ID.0.as_bytes(),
        start.workflow_id.0.as_bytes(),
        SHARDS,
    );
    let tasks = bundle_of(&start.task_queue.0);
    (0..)
        .map(|number| format!("handlers-{number}"))
        .find(|queue| ![run, tasks].contains(&bundle_of(queue)))
        .unwrap()
}

/// The public service of a node, with the runtime's own broker for Nexus tasks.
fn service(
    runtime: &Arc<Runtime>,
    store: &Arc<InMemoryStore>,
    namespaces: &Arc<InMemoryNamespaceCache>,
    endpoints: &NexusEndpointRegistry,
    waiters: &NexusHttpWaiterRegistry,
    records: &Arc<Records>,
    long_polls: &LongPollGate,
    router: CacheBackedRouter,
    builds: Builds,
) -> WorkflowService {
    let credentials =
        PolicyAuthenticator::new(Arc::new(builds), Arc::new(DefaultAuthorizer), false);
    WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
        Arc::new(RuntimeAdapter::new(runtime.clone())),
        Arc::new(InMemoryExecutionResolver::new()),
        Arc::new(EmptyVisibilityApi),
        store.clone(),
        Arc::new(InMemoryOperatorApi::new("fleet", "test")),
        namespaces.clone(),
        Arc::new(
            EdgeInterceptors::configured(namespaces.clone(), Arc::new(credentials), false)
                .with_clock(runtime.clock().clone()),
        ),
        PollerRegistry::default(),
        PendingQueryStore::default(),
        Default::default(),
        runtime.broker(),
        runtime.nexus_task_broker(),
        long_polls.clone(),
        Arc::new(router),
        HistoryWaitRegistry::default(),
        runtime.worker_registry(),
        runtime.heartbeat_store(),
        Default::default(),
        Arc::new(tokeira_runtime::InMemoryTaskQueueConfigStore::default()),
        Default::default(),
    )
    .with_nexus_registry(endpoints.clone())
    .with_nexus_http_waiters(waiters.clone())
    .with_worker_task_provenance(records.clone())
}

impl Fleet {
    pub(super) async fn new() -> Self {
        Self::of([Release::Current; NODES]).await
    }

    pub(super) async fn of(releases: [Release; NODES]) -> Self {
        let clock: Arc<dyn Clock> = Arc::new(TestTime {
            began: Instant::now(),
            at: time::OffsetDateTime::now_utc(),
        });
        let store = Arc::new(InMemoryStore::with_shard_count(SHARDS).with_clock(clock.clone()));
        let queue = queue_apart();
        // Made by none of the nodes, which each look it up for themselves.
        NexusEndpointRegistry::new(store.clone())
            .create(
                NexusEndpointSpec {
                    name: ENDPOINT.into(),
                    description: Vec::new(),
                    target: NexusEndpointSpecTarget::Worker {
                        namespace_name: "default".into(),
                        namespace_id: DEFAULT_NAMESPACE_ID.0.to_string(),
                        task_queue: queue.clone(),
                    },
                },
                0,
            )
            .await
            .unwrap();
        let namespaces = Arc::new(InMemoryNamespaceCache::new());
        namespaces
            .insert(ResolvedNamespace::default())
            .await
            .unwrap();
        let peer = endpoint();
        let mut routes = RoutingSnapshot::new(placement());
        let network = Arc::<Network>::default();
        let mut nodes = Vec::new();
        for (index, release) in releases.into_iter().enumerate() {
            let id = IncarnationId(Uuid::from_u128(index as u128 + 1));
            let endpoints = NexusEndpointRegistry::new(store.clone());
            routes.node_endpoints.insert(id, address(index));
            let runtime = TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
                store.clone(),
                1,
                LaneConfig {
                    controller_managed_placement: true,
                    ..Default::default()
                },
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
                endpoints.clone(),
                Arc::new(NoopNexusHttpClient),
                NexusCompletionDeps::default(),
                SHARDS,
                format!("node-{index}"),
                address(index).as_authority(),
                false,
                None,
                clock.clone(),
            );
            let deployments: Arc<dyn WorkerDeploymentRepository> = match release {
                Release::WithoutVersions => Arc::new(HookedRepository::new(
                    store.as_ref().clone(),
                    Arc::new(Unreadable),
                )),
                Release::Current | Release::Earlier => store.clone(),
            };
            let runtime = Arc::new(runtime.with_worker_deployment_repository(deployments));
            let cache = Arc::new(RoutingCache::new(placement()));
            let waiters = NexusHttpWaiterRegistry::default();
            let records = Arc::<Records>::default();
            let long_polls = LongPollGate::new(None);
            let homes = runtime.clone();
            let service = Arc::new(service(
                &runtime,
                &store,
                &namespaces,
                &endpoints,
                &waiters,
                &records,
                &long_polls,
                CacheBackedRouter::new(cache.clone(), id, move |home| {
                    homes.holds_execution_home(home)
                }),
                Builds {
                    queue: queue.clone(),
                },
            ));
            let queries = service.pending_queries.clone();
            let grpc = WorkflowServiceGrpc::new(service.as_ref().clone())
                .with_peer_connector(network.connector());
            let mut server =
                tonic::transport::Server::builder().add_service(grpc.clone().into_service());
            if release != Release::Earlier {
                let dispatch = NexusDispatchGrpc::new(
                    runtime.clone(),
                    waiters.clone(),
                    long_polls.clone(),
                    Some(peer.clone()),
                );
                let queries =
                    QueryDispatchGrpc::new(runtime.clone(), long_polls.clone(), Some(peer.clone()));
                server = server
                    .add_service(dispatch.into_service())
                    .add_service(queries.into_service());
            }
            network.serve(address(index).as_authority(), server);
            let peers = Arc::new(
                PeerNexusTasks::new(id, cache.clone(), peer.clone(), &service)
                    .with_peer_connector(network.connector()),
            );
            runtime.join_nexus_fleet(peers.clone());
            let http = NexusHttpHandler::new(
                namespaces.clone(),
                endpoints.clone(),
                runtime.nexus_task_broker(),
                waiters.clone(),
                Arc::new(PermissiveNexusHttpAuthorizer),
            )
            .with_completion_service(service)
            .with_clock(clock.clone());
            nodes.push(Node {
                id,
                endpoints,
                runtime,
                long_polls,
                waiters,
                queries,
                records,
                routes: cache,
                peers,
                grpc,
                http,
            });
        }
        let fleet = Self {
            nodes,
            store,
            clock,
            queue,
            caller_build: None,
            peer,
            network,
            routes: Mutex::new(routes),
        };
        for bundle in (0..SHARDS).map(ShardId) {
            let owner = if bundle == fleet.home_bundle() {
                HOME
            } else {
                CALLER
            };
            let epoch = fleet.nodes[owner]
                .runtime
                .acquire_shard(bundle)
                .await
                .unwrap();
            fleet.name(bundle, Some((owner, epoch)));
        }
        fleet.tell_routes();
        fleet
    }

    pub(super) fn home_bundle(&self) -> ShardId {
        bundle_of(&self.queue)
    }

    fn name(&self, bundle: ShardId, owner: Option<(usize, ShardEpoch)>) {
        let mut routes = self.routes.lock().unwrap();
        match owner {
            Some((node, epoch)) => {
                let node_id = self.nodes[node].id;
                routes
                    .execution_bundle_owners
                    .insert(bundle, BundleOwner { node_id, epoch });
            }
            None => {
                routes.execution_bundle_owners.remove(&bundle);
            }
        }
    }

    /// Bring every node's routes up to date.
    pub(super) fn tell_routes(&self) {
        let routes = self.routes.lock().unwrap().clone();
        for node in &self.nodes {
            node.routes.replace_snapshot(routes.clone());
        }
    }

    /// `node` gives the workers' queue up in order. The routes stay as they are until
    /// [`Self::tell_routes`].
    pub(super) async fn give_up_queue(&self, node: usize) {
        let bundle = self.home_bundle();
        let epoch = self.routes.lock().unwrap().execution_bundle_owners[&bundle].epoch;
        self.nodes[node].runtime.relinquish_shard(bundle).await;
        self.store
            .relinquish_bundle(bundle, format!("node-{node}"), epoch)
            .await
            .unwrap();
        self.name(bundle, None);
    }

    /// `node` takes the workers' queue. As for giving it up, the routes don't tell yet.
    pub(super) async fn take_queue(&self, node: usize) {
        let bundle = self.home_bundle();
        let epoch = self.nodes[node]
            .runtime
            .acquire_shard(bundle)
            .await
            .unwrap();
        self.name(bundle, Some((node, epoch)));
    }

    /// Move the workers' queue, and tell every node at once.
    pub(super) async fn move_queue(&self, from: usize, to: usize) {
        self.give_up_queue(from).await;
        self.take_queue(to).await;
        self.tell_routes();
    }

    /// The queue has no home from here on, and every node knows it.
    pub(super) async fn leave_queue(&self, node: usize) {
        self.give_up_queue(node).await;
        self.tell_routes();
    }

    /// Give the queue's tasks to the workers of `build` from here on.
    pub(super) async fn deploy(&self, build: &str) {
        self.deploy_kind(build, DeploymentTaskQueueType::Nexus)
            .await;
    }

    async fn deploy_kind(&self, build: &str, kind: DeploymentTaskQueueType) {
        let registry = self.nodes[HOME].runtime.deployment_registry().unwrap();
        let deployment_name = DeploymentName(DEPLOYMENT.into());
        let build_id = BuildId(build.into());
        registry
            .register_polled_deployment(RegisterPolledDeployment {
                namespace_id: DEFAULT_NAMESPACE_ID,
                deployment_name: deployment_name.clone(),
                build_id: build_id.clone(),
                task_queue: self.queue.clone(),
                task_queue_type: kind,
                identity: "worker".into(),
            })
            .await
            .unwrap();
        registry
            .set_current_version(SetCurrent {
                namespace_id: DEFAULT_NAMESPACE_ID,
                deployment_name,
                build_id: Some(build_id),
                conflict_token: None,
                identity: "operator".into(),
                allow_no_pollers: true,
                ignore_missing_task_queues: true,
            })
            .await
            .unwrap();
    }

    /// Tasks that wait for the queue's workers of `build`, as all nodes together report
    /// them.
    pub(super) async fn demand(&self, build: &str) -> u64 {
        let now = self.clock.now();
        let mut samples = Vec::new();
        for node in &self.nodes {
            let sampler = node.runtime.worker_compute_queue_sampler(
                Arc::new(InMemoryWorkerComputeRepository::default()),
                node.id,
            );
            let shards = node.runtime.active_shards();
            samples.extend(sampler.sample_once(&shards, now).await.unwrap());
        }
        let version = ControllerInstanceKey {
            namespace_id: DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentId(DEPLOYMENT.into()),
            build_id: tokeira_types::BuildId(build.into()),
        };
        let demand = aggregate_queue_samples(&version, &samples, now);
        demand.nexus.unwrap().backlog_count
    }

    /// Break the connections to `node`, and let both ends notice. New ones are made at once.
    pub(super) async fn break_connections(&self, node: usize) {
        self.network.break_wires(&address(node).as_authority());
        pass(Duration::from_millis(10)).await;
    }

    /// Nobody reaches `node` any more.
    pub(super) fn cut_off(&self, node: usize) {
        let address = address(node).as_authority();
        self.network.servers.lock().unwrap().remove(&address);
        self.network.break_wires(&address);
    }

    /// `node` is gone, and nothing at its address refuses a connection.
    pub(super) fn silence(&self, node: usize) {
        self.cut_off(node);
        let address = address(node).as_authority();
        self.network.silent.lock().unwrap().insert(address);
    }

    /// Put `server` in the place of `node`.
    pub(super) fn replace(&self, node: usize, server: Router) {
        self.cut_off(node);
        self.network.serve(address(node).as_authority(), server);
    }

    /// A client of `node` that brings no credential of its own.
    pub(super) fn client(&self, node: usize) -> NexusTaskDispatchClient<PeerChannel> {
        let channels = PeerChannels::with_connector(self.network.connector());
        NexusTaskDispatchClient::new(channels.get(&address(node).as_authority()).unwrap())
    }

    /// The home of the workers' queue as [`CALLER`] sees it.
    pub(super) fn home(&self) -> NexusTaskHome {
        self.nodes[CALLER].peers.home(self.home_bundle()).unwrap()
    }

    /// Start the caller's run and have it schedule an operation.
    pub(super) async fn schedule(&self) -> RunKey {
        self.schedule_many(1).await
    }

    /// As [`Self::schedule`], for `count` operations.
    pub(super) async fn schedule_many(&self, count: usize) -> RunKey {
        self.schedule_in(start_request(), count).await
    }

    /// Have so many runs schedule `count` operations that none of them has more than it may.
    pub(super) async fn schedule_in_runs(&self, count: usize) -> Vec<RunKey> {
        const AT_MOST: usize = 30;
        let mut runs = Vec::new();
        let mut numbers = 0u128..;
        while runs.len() * AT_MOST < count {
            let number = numbers.next().unwrap();
            let mut start = start_request();
            start.workflow_id = WorkflowId(format!("caller-{number}"));
            start.run_id = RunId(Uuid::from_u128(100 + number));
            start.run_key = RunKey::derive(DEFAULT_NAMESPACE_ID, &start.workflow_id, start.run_id);
            let bundle = tokeira_types::execution_home_bundle(
                DEFAULT_NAMESPACE_ID.0.as_bytes(),
                start.workflow_id.0.as_bytes(),
                SHARDS,
            );
            // The caller's node has every bundle but this one.
            if bundle != self.home_bundle() {
                let left = count - runs.len() * AT_MOST;
                runs.push(self.schedule_in(start, left.min(AT_MOST)).await);
            }
        }
        runs
    }

    async fn schedule_in(&self, mut start: StartRequest, count: usize) -> RunKey {
        if let Some(build) = self.caller_build {
            start.deployment = Some(DeploymentId(DEPLOYMENT.into()));
            start.build_id = Some(tokeira_types::BuildId(build.into()));
            start.versioning_override = Some(VersioningOverride::Pinned {
                version: WorkerDeploymentVersionRef {
                    deployment_name: DEPLOYMENT.into(),
                    build_id: build.into(),
                },
            });
        }
        let run = start.run_key;
        self.nodes[CALLER]
            .runtime
            .start_workflow(start)
            .await
            .unwrap();
        let command = Command {
            command_type: CommandType::ScheduleNexusOperation.into(),
            attributes: Some(Attributes::ScheduleNexusOperationCommandAttributes(
                ScheduleNexusOperationCommandAttributes {
                    endpoint: ENDPOINT.into(),
                    service: "service".into(),
                    operation: "do".into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        };
        self.decide(vec![command; count]).await;
        run
    }

    /// Have the run ask for the end of the operation that it scheduled.
    pub(super) async fn cancel(&self, run: RunKey) {
        let scheduled_event_id = self.operation(run).await.unwrap().scheduled_event_id;
        self.decide(vec![Command {
            command_type: CommandType::RequestCancelNexusOperation.into(),
            attributes: Some(Attributes::RequestCancelNexusOperationCommandAttributes(
                RequestCancelNexusOperationCommandAttributes { scheduled_event_id },
            )),
            ..Default::default()
        }])
        .await;
    }

    /// End `run`, and with it the operations that it waits for.
    pub(super) async fn terminate(&self, run: RunKey) {
        let now = self.clock.now();
        let terminate = TerminateRequest {
            reason: "the test ends it".into(),
            details: None,
            identity: "test".into(),
            links: Vec::new(),
            first_execution_run_id: None,
            request: RequestContext {
                // The run's start has the usual id of a request without a caller.
                request_id: RequestId("the end".into()),
                ..RequestContext::unattributed(now)
            },
            now,
        };
        let ended = self.nodes[CALLER]
            .runtime
            .submit(run, tokeira_kernel::Command::Terminate(terminate))
            .await;
        assert!(matches!(ended, Ok(CommitResult::Applied { .. })));
    }

    /// Answer the run's next workflow task with `commands`.
    async fn decide(&self, commands: Vec<Command>) {
        let caller = &self.nodes[CALLER].grpc;
        let mut poll = Request::new(public::PollWorkflowTaskQueueRequest {
            namespace: "default".into(),
            task_queue: queue(&start_request().task_queue.0),
            identity: "worker".into(),
            deployment_options: self.caller_build.map(options_of),
            ..Default::default()
        });
        poll.set_timeout(Duration::from_secs(10));
        let task = caller
            .poll_workflow_task_queue(poll)
            .await
            .unwrap()
            .into_inner();
        assert!(!task.task_token.is_empty(), "the run has a workflow task");
        caller
            .respond_workflow_task_completed(Request::new(
                public::RespondWorkflowTaskCompletedRequest {
                    namespace: "default".into(),
                    identity: "worker".into(),
                    task_token: task.task_token,
                    commands,
                    deployment_options: self.caller_build.map(options_of),
                    versioning_behavior: match self.caller_build {
                        Some(_) => VersioningBehavior::Pinned.into(),
                        None => VersioningBehavior::Unspecified.into(),
                    },
                    ..Default::default()
                },
            ))
            .await
            .unwrap();
    }

    /// The operations that `run` waits for.
    pub(super) async fn operations(&self, run: RunKey) -> Vec<PendingNexusOperation> {
        let LoadedRun::Existing(run) = self.store.load_run(run).await.unwrap() else {
            panic!("the run is stored");
        };
        run.pending_nexus_operations.into_values().collect()
    }

    /// The only one of them.
    pub(super) async fn operation(&self, run: RunKey) -> Option<PendingNexusOperation> {
        self.operations(run).await.pop()
    }

    pub(super) async fn history(&self, run: RunKey) -> Vec<HistoryEvent> {
        self.store.read_history(run, 0, 64).await.unwrap()
    }
}

fn queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.into(),
        ..Default::default()
    })
}

impl Node {
    /// The node begins to stop: its open calls no longer wait, in the order in which the
    /// engine ends their waits. It keeps its shards until the test takes them.
    pub(super) async fn begin_stop(&self) {
        self.long_polls.stop();
        self.runtime.stop_polls().await;
    }

    /// A worker's poll of `name` at this node. It ends empty after `wait`.
    pub(super) async fn poll(
        &self,
        name: &str,
        wait: Duration,
    ) -> Option<public::PollNexusTaskQueueResponse> {
        self.poll_of(None, name, wait).await
    }

    /// As [`Self::poll`], by a worker that has a credential for `build` alone.
    pub(super) async fn poll_of(
        &self,
        build: Option<&str>,
        name: &str,
        wait: Duration,
    ) -> Option<public::PollNexusTaskQueueResponse> {
        let mut poll = Request::new(public::PollNexusTaskQueueRequest {
            namespace: "default".into(),
            task_queue: queue(name),
            identity: "worker".into(),
            worker_instance_key: "instance".into(),
            deployment_options: build.map(options_of),
            ..Default::default()
        });
        bring_credential(&mut poll, build);
        // The server ends a poll a second before the worker does.
        poll.set_timeout(wait + Duration::from_secs(1));
        let task = self
            .grpc
            .poll_nexus_task_queue(poll)
            .await
            .unwrap()
            .into_inner();
        (!task.task_token.is_empty()).then_some(task)
    }

    /// Give a worker's answer to this node.
    pub(super) async fn answer(
        &self,
        task_token: Vec<u8>,
        response: nexus_v1::response::Variant,
    ) -> Result<(), Status> {
        self.answer_of(None, task_token, response).await
    }

    /// As [`Self::answer`], by a worker that has a credential for `build` alone.
    pub(super) async fn answer_of(
        &self,
        build: Option<&str>,
        task_token: Vec<u8>,
        response: nexus_v1::response::Variant,
    ) -> Result<(), Status> {
        let mut answer = Request::new(public::RespondNexusTaskCompletedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token,
            response: Some(nexus_v1::Response {
                variant: Some(response),
            }),
            ..Default::default()
        });
        bring_credential(&mut answer, build);
        self.grpc
            .respond_nexus_task_completed(answer)
            .await
            .map(drop)
    }

    /// As [`Self::answer_of`], by a worker whose handler has failed.
    pub(super) async fn fail_of(
        &self,
        build: Option<&str>,
        task_token: Vec<u8>,
    ) -> Result<(), Status> {
        let failed = FailureInfo::NexusHandlerFailureInfo(NexusHandlerFailureInfo {
            r#type: "INTERNAL".into(),
            ..Default::default()
        });
        let mut answer = Request::new(public::RespondNexusTaskFailedRequest {
            namespace: "default".into(),
            identity: "worker".into(),
            task_token,
            failure: Some(Failure {
                failure_info: Some(failed),
                ..Default::default()
            }),
            ..Default::default()
        });
        bring_credential(&mut answer, build);
        self.grpc.respond_nexus_task_failed(answer).await.map(drop)
    }
}

/// What a worker of `build` says about itself.
fn options_of(build: &str) -> WorkerDeploymentOptions {
    WorkerDeploymentOptions {
        deployment_name: DEPLOYMENT.into(),
        build_id: build.into(),
        worker_versioning_mode: WorkerVersioningMode::Versioned.into(),
    }
}

fn bring_credential<T>(request: &mut Request<T>, build: Option<&str>) {
    if let Some(build) = build {
        let credential = build.parse().unwrap();
        request.metadata_mut().insert("authorization", credential);
    }
}

/// The operation has succeeded with `payload`.
pub(super) fn done(payload: Option<tokeira_proto::common::Payload>) -> nexus_v1::response::Variant {
    use nexus_v1::start_operation_response::{Sync, Variant};
    nexus_v1::response::Variant::StartOperation(nexus_v1::StartOperationResponse {
        variant: Some(Variant::SyncSuccess(Sync {
            payload,
            ..Default::default()
        })),
    })
}

/// The operation has begun and reports its end later.
pub(super) fn begun() -> nexus_v1::response::Variant {
    use nexus_v1::start_operation_response::{Async, Variant};
    nexus_v1::response::Variant::StartOperation(nexus_v1::StartOperationResponse {
        variant: Some(Variant::AsyncSuccess(Async {
            operation_token: "token".into(),
            ..Default::default()
        })),
    })
}

/// The worker has got the wish to cancel.
pub(super) fn canceling() -> nexus_v1::response::Variant {
    nexus_v1::response::Variant::CancelOperation(nexus_v1::CancelOperationResponse {})
}
