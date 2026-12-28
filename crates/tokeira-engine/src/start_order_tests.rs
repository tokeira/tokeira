//! A node records this release's migrations as the last thing that can fail.
//!
//! Earlier releases can't start on the store after that. A node that fails to
//! start must therefore leave them unrecorded, and a node that has recorded them
//! must be able to serve. Each shard then answers as soon as the node has it,
//! and a node with a listener listens before that. What comes due before must
//! not be lost meanwhile.
//!
//! The nodes are those that `tokeirad` and the embedded engine build for DSQL,
//! on an in-memory store and with their sockets on loopback.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    net::{SocketAddr, TcpListener},
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Result;
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt as _, Full};
use hyper::{Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use prost::Message as _;
use time::OffsetDateTime;
use tokeira_chasm::{
    BusinessIdPolicy, ChasmNode, Component as _, ExecutionKey, Library as _, LifecycleState,
    NodeMetadata, Registry, TaskOutcome, archetype_id_for_fqn,
};
use tokeira_chasm_activity::{
    ActivityEvent, ActivityExecution, ActivityLibrary, ActivityState, ActivityStatus,
    CallbackSpec as Destination, CallbackTarget, DELIVER_CALLBACK_TASK_ID,
    retryable_delivery_failure,
};
use tokeira_clock::{Clock, system_clock};
use tokeira_edge::{CallbackResponse, nexus_http::MAX_NEXUS_PAYLOAD_BYTES};
use tokeira_kernel::{
    BasicKernel, CallbackSpec, CallbackState, Command, CompletionCallback, Kernel as _, LoadedRun,
    NexusOperationResolvedRequest, NexusResolution, PendingNexusOperation, StartRequest,
    StartWorkflowTaskRequest, TerminateRequest, WorkflowCommand, WorkflowState,
    WorkflowTaskCompletedRequest, WorkflowTaskCompletionLimits,
};
use tokeira_projection::{InMemoryVisibilityStore, VisibilitySink, VisibilityStore as _};
use tokeira_proto::{
    common::{Execution, WorkflowExecution},
    enums::{
        CallbackState as WireCallbackState, ExecutionType, NexusOperationCancellationState,
        PendingNexusOperationState,
    },
    failure::Failure,
    operatorservice::{
        CreateNexusEndpointRequest, DeleteNamespaceRequest, GetNexusEndpointRequest,
        operator_service_client::OperatorServiceClient,
    },
    public::temporal::api::nexus::v1::{EndpointSpec, EndpointTarget, endpoint_target},
    taskqueue::TaskQueue,
    workflowservice::{
        DescribeNamespaceRequest, DescribeTaskQueueRequest, DescribeWorkflowExecutionRequest,
        GetSystemInfoRequest, PollNexusTaskQueueRequest, PollWorkflowTaskQueueRequest,
        PollWorkflowTaskQueueResponse, RegisterNamespaceRequest, StartBatchOperationRequest,
        StartWorkflowExecutionRequest, start_batch_operation_request::Operation,
        workflow_service_client::WorkflowServiceClient,
    },
};
use tokeira_runtime::{
    CALLBACK_ATTEMPT_TIMEOUT, CALLBACK_ATTEMPTS_AT_ONCE, NexusCompletionToken,
    RuntimeShutdownHandle, SYSTEM_CALLBACK_URL, ScheduleAction, ScheduleEntry, ScheduleId,
    ScheduleInfo, ScheduleState, ScheduleStore, StartWorkflowAction,
    TEMPORAL_CALLBACK_TOKEN_HEADER,
    chasm::{
        ChasmEngine, CollectingDispatchSink, CollectingVisibilitySink, Engine as _, TypedEngine,
    },
    construction::RuntimeConstruction,
};
use tokeira_storage::{
    BatchCursor, BatchOperationCreate, BatchOperationKey, BatchOperationRecord,
    BatchOperationRepository as _, BatchOperationState, BatchOperationType, ChasmNodeRepository,
    CommitResult, ControlRepository, CurrentRun, ExpectedVersion, InMemoryChasmNodeStore,
    InMemoryStore, InMemoryWorkerComputeRepository, LeaseAfterWrite, LeaseClaim, LeaseRepository,
    NamespaceDeletion, NamespaceRepository, NamespaceState, NewBatchOperation, NodeWrite,
    RunRepository, SharedForms, SharedFormsHandle, StoredBatchRequest, StoredNamespace,
    WORKER_COMPUTE_RECORD_FORMAT_VERSION, WorkerComputeControllerRecord, WorkerComputeRepository,
    WorkerTaskProvenance, WorkerTaskProvenanceStore as _, WriteFence,
    schedule::{ScheduleLoad, ScheduleName, ScheduleRepository as _},
    tokio_store_clock,
};
use tokeira_types::{
    BuildId, ControllerInstanceKey, DEFAULT_NAMESPACE_ID, DeploymentId, NamespaceId, Payloads,
    RequestContext, RunKey, ShardEpoch, ShardId, TaskQueueName, WorkerComputeControllerLifecycle,
    WorkerIdentity, WorkerTaskClass, WorkerTaskOrigin, WorkflowId, WorkflowTaskToken, WorkflowType,
    execution_home_bundle,
};
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::TcpStream,
    sync::{Notify, mpsc, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;
use tonic::{
    client::GrpcService,
    codegen::{Body, StdError},
    transport::Channel,
};
use uuid::Uuid;

use super::{
    COMPLETIONS_THAT_WAIT, ChasmExtensions, ConstructedStack, EarlyCompletions,
    LONGEST_WAIT_FOR_SHARDS, NoConnectionHeadroom, StackTransport, TokeiraConfig,
    alone::{AloneStart, ShardTake, ShardTakes},
    build_service_stack_with_storage,
    connection::tests::accepts_nobody,
    membership_stop_tests::{Controller, SHARDS, announce_owner, node_config, sized_config},
    peer::{
        self,
        delivery_harness::{Repository, TakeCall},
    },
    successor::other_holder,
    tests::boot_start_request,
};

/// How often [`let_others_run`] does so. A node's client needs about ten round
/// trips on loopback to register with its controller.
const TURNS: usize = 5_000;

/// Let every other task do what it can, with the sockets polled each time.
pub(super) async fn let_others_run() {
    for _ in 0..TURNS {
        tokio::task::yield_now().await;
    }
}

/// Let `step` go by so many `times`, with the others running after each.
async fn let_time_pass(step: Duration, times: usize) {
    tokio::time::pause();
    for _ in 0..times {
        tokio::time::advance(step).await;
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }
    tokio::time::resume();
}

/// Let less time go by than a recovery may wait for one answer of the store.
async fn let_an_answer_take_long() {
    let_time_pass(Duration::from_secs(1), 20).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Node {
    Listener,
    Fleet,
    Embedded,
}

/// The start lists the namespaces twice: early, and again among the last things
/// it does, by when all of its background work has begun.
#[derive(Debug)]
struct Namespaces {
    inner: InMemoryStore,
    listings: AtomicUsize,
    held: Option<Arc<Held>>,
}

/// Holds a start at its second listing.
#[derive(Debug, Default)]
struct Held {
    reached: Notify,
    go_on: Notify,
}

#[async_trait]
impl NamespaceRepository for Namespaces {
    async fn create_namespace(&self, record: StoredNamespace) -> Result<StoredNamespace> {
        self.inner.create_namespace(record).await
    }

    async fn load_namespace(&self, name: &str) -> Result<Option<StoredNamespace>> {
        self.inner.load_namespace(name).await
    }

    async fn load_namespace_by_id(&self, id: NamespaceId) -> Result<Option<StoredNamespace>> {
        self.inner.load_namespace_by_id(id).await
    }

    async fn list_namespaces(&self) -> Result<Vec<StoredNamespace>> {
        if self.listings.fetch_add(1, Ordering::SeqCst) > 0 {
            let_others_run().await;
            if let Some(held) = &self.held {
                held.reached.notify_one();
                held.go_on.notified().await;
            }
        }
        self.inner.list_namespaces().await
    }

    async fn replace_namespace(
        &self,
        record: StoredNamespace,
        expected_revision: u64,
    ) -> Result<StoredNamespace> {
        self.inner
            .replace_namespace(record, expected_revision)
            .await
    }

    async fn delete_namespace(&self, record: &StoredNamespace) -> Result<bool> {
        self.inner.delete_namespace(record).await
    }
}

/// What a start finds beside its runs.
#[derive(Clone, Default)]
pub(super) struct Stores {
    components: Arc<InMemoryChasmNodeStore>,
    visibility: InMemoryVisibilityStore,
    controllers: Option<Arc<InMemoryWorkerComputeRepository>>,
    /// Where the upgrade's end is recorded, if not in the store of the runs.
    control: Option<Arc<dyn ControlRepository>>,
    /// The node's clock, if not the system's.
    clock: Option<Arc<dyn Clock>>,
    held: Option<Arc<Held>>,
}

impl Stores {
    /// Empty ones, with the upgrade's end recorded in `control`.
    pub(super) fn with_control(control: Arc<dyn ControlRepository>) -> Self {
        Self {
            control: Some(control),
            ..Self::default()
        }
    }

    /// Empty ones, for a node that goes by `clock`.
    pub(super) fn with_clock(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock: Some(clock),
            ..Self::default()
        }
    }
}

/// Start `node` as on a DSQL store whose migrations `repository` prepares, and
/// which holds the standalone activities in `components`.
pub(super) async fn start(
    node: Node,
    addr: SocketAddr,
    config: TokeiraConfig,
    repository: Arc<Repository<InMemoryStore>>,
    components: Arc<InMemoryChasmNodeStore>,
) -> Result<ConstructedStack> {
    let stores = Stores {
        components,
        ..Stores::default()
    };
    let alone = AloneStart::default();
    start_with(node, addr, config, repository, stores, alone).await
}

/// [`start`] on more than activities. `alone` tells how far it has got.
pub(super) async fn start_with(
    node: Node,
    addr: SocketAddr,
    config: TokeiraConfig,
    repository: Arc<Repository<InMemoryStore>>,
    stores: Stores,
    alone: AloneStart,
) -> Result<ConstructedStack> {
    let mut stack = build_with(node, addr, config, repository, stores, alone).await?;
    if let ConstructedStack::Embedded(engine) = &mut stack
        && let Some(last_steps) = engine.last_steps.take()
    {
        let in_a_day = tokio::time::Instant::now() + Duration::from_secs(86_400);
        last_steps.run(in_a_day).await?;
    }
    Ok(stack)
}

/// The part of [`start_with`] that an embedded engine does within its host's time
/// limit. It leaves the last steps to the caller.
pub(super) async fn build_with(
    node: Node,
    addr: SocketAddr,
    config: TokeiraConfig,
    repository: Arc<Repository<InMemoryStore>>,
    stores: Stores,
    alone: AloneStart,
) -> Result<ConstructedStack> {
    let store = InMemoryStore::clone(&repository.inner);
    let control = stores.control.unwrap_or_else(|| Arc::new(store.clone()));
    let visibility = stores.visibility;
    let client_sink = Arc::new(VisibilitySink::new(visibility.clone()));
    let controllers = stores
        .controllers
        .map(|controllers| controllers as Arc<dyn WorkerComputeRepository>);
    let peer = match node {
        Node::Fleet => Some(peer::bootstrap(config.infrastructure.peer.as_ref())?),
        Node::Listener | Node::Embedded => None,
    };
    Box::pin(build_service_stack_with_storage(
        match node {
            Node::Listener | Node::Fleet => StackTransport::Network(addr),
            Node::Embedded => StackTransport::Embedded,
        },
        Arc::new(config),
        repository,
        control,
        true,
        Arc::new(store.clone()),
        controllers,
        Arc::new(store.clone()),
        Arc::new(Namespaces {
            inner: store.clone(),
            listings: AtomicUsize::new(0),
            held: stores.held,
        }),
        Arc::new(store.clone()),
        store.shared_forms().clone(),
        Arc::new(store.clone()),
        Arc::new(store.clone()),
        Arc::new(store.clone()),
        store,
        visibility.clone(),
        move || VisibilitySink::new(visibility.clone()),
        client_sink,
        None,
        Some("a DSQL cluster".to_owned()),
        stores.components,
        false,
        Arc::new(NoConnectionHeadroom),
        None,
        ChasmExtensions::default(),
        peer,
        stores.clock.unwrap_or_else(system_clock),
        RuntimeConstruction::default(),
        CancellationToken::new(),
        alone,
    ))
    .await
}

pub(super) fn repository() -> Arc<Repository<InMemoryStore>> {
    Arc::new(Repository::new(Arc::new(InMemoryStore::with_shard_count(
        SHARDS,
    ))))
}

/// One that 0.9.1 has served, whose upgrade is still to come.
async fn previous_repository() -> Arc<Repository<InMemoryStore>> {
    let store = InMemoryStore::with_shard_count(SHARDS)
        .with_shared_forms(SharedFormsHandle::new(SharedForms::Previous));
    store.make_previous_store().await;
    Arc::new(Repository::new(Arc::new(store)))
}

pub(super) fn standalone_config(callbacks: SocketAddr) -> TokeiraConfig {
    let mut config = sized_config();
    config.policy.nexus_completion.http_addr = callbacks.to_string();
    config.policy.nexus_completion.system_callback_url = format!("http://{callbacks}");
    config
}

/// An address at which nobody listens, and that the system gives to nobody else.
///
/// For port 0 the system picks a port that it gives to the next connection as well, from
/// 32768 up on Linux and from 49152 up on macOS. Among many tests at once another process
/// could have it before the node does, and then the node doesn't start. These ports are
/// lower, and each process begins at its own.
pub(super) fn free_addr() -> SocketAddr {
    const FIRST: u32 = 20_000;
    const PORTS: u32 = 12_000;
    // More than a test asks for. The tests that run together have neighbouring ids.
    const EACH: u32 = 16;
    static ASKED: AtomicU32 = AtomicU32::new(0);
    let own = std::process::id().wrapping_mul(EACH);
    (0..PORTS)
        .map(|_| {
            let port = own.wrapping_add(ASKED.fetch_add(1, Ordering::Relaxed)) % PORTS;
            let port = u16::try_from(FIRST + port).expect("below 32000");
            SocketAddr::from(([127, 0, 0, 1], port))
        })
        .find(|addr| TcpListener::bind(addr).is_ok())
        .expect("a free loopback port")
}

/// Activities of which one can't be served. The start finds that in its pass
/// over them, which is the last thing it does before an embedded engine records,
/// and before a node reserves its gRPC address.
pub(super) async fn unserviceable() -> Arc<InMemoryChasmNodeStore> {
    let store = InMemoryChasmNodeStore::new();
    let archetype = archetype_id_for_fqn(ActivityExecution::FQN);
    let root = NodeWrite {
        encoded_path: Vec::new(),
        node: ChasmNode {
            metadata: NodeMetadata::new(
                archetype,
                Some(LifecycleState::Running),
                Default::default(),
            ),
            data: None,
        },
        expected: ExpectedVersion::Absent,
    };
    let current = CurrentRun {
        run_id: "run".into(),
        status: LifecycleState::Running,
        request_id: String::new(),
        vt_epoch: Default::default(),
    };
    let key = ExecutionKey::new("ns", "stored", "run");
    store
        .persist_new_execution(&key, archetype, vec![root], current, None)
        .await
        .expect("the store takes it");
    Arc::new(store)
}

#[tokio::test]
async fn a_failure_before_self_assignment_leaves_the_schema_unrecorded() {
    let any: SocketAddr = "127.0.0.1:0".parse().expect("an address");
    let occupied = TcpListener::bind(any).expect("a loopback port");
    let occupied = (occupied.local_addr().expect("its address"), occupied);

    for (node, address_taken) in [
        (Node::Listener, false),
        (Node::Listener, true),
        (Node::Fleet, false),
        (Node::Fleet, true),
        (Node::Embedded, false),
    ] {
        let controller = Controller::start().await;
        let directory = tempfile::tempdir().expect("a directory");
        let directory = directory.path().canonicalize().expect("its real path");
        let config = match node {
            Node::Fleet => node_config(&controller, &directory),
            Node::Listener | Node::Embedded => standalone_config(any),
        };
        let repository = repository();
        let (addr, components, reason) = if address_taken {
            let reason = "failed to bind tokeirad gRPC listener";
            (occupied.0, Arc::default(), reason)
        } else {
            (any, unserviceable().await, "root component data is missing")
        };
        let finished = finished_replaced_run(&components).await;
        let stored = Arc::clone(&components);
        let error = start(node, addr, config, Arc::clone(&repository), stored)
            .await
            .expect_err("the start fails");

        assert!(format!("{error:#}").contains(reason), "{node:?}: {error:#}");
        assert_eq!(
            repository.preparations.load(Ordering::SeqCst),
            0,
            "{node:?} without {reason:?}"
        );
        let leases = repository.list_bundle_leases().await.expect("the leases");
        assert!(leases.is_empty(), "{node:?}: {leases:?}");
        // A controller offers shards as soon as it knows a node.
        assert_eq!(controller.calls(), 0, "{node:?}: {reason}");
        // To take a finished run out of the scan is a write too, so that is left to a
        // start that succeeds.
        let scanned = components
            .scan_current_executions(LifecycleState::Running, None, 10)
            .await
            .expect("the store reads");
        let kept = scanned
            .iter()
            .any(|run| run.replaced && run.key == finished);
        assert!(kept, "{node:?}: {reason}: {scanned:?}");
    }
}

#[tokio::test]
async fn an_embedded_engine_records_the_schema_once_it_is_complete() {
    let repository = repository();
    let any = "127.0.0.1:0".parse().expect("an address");
    let stack = start(
        Node::Embedded,
        any,
        standalone_config(any),
        Arc::clone(&repository),
        Arc::default(),
    )
    .await
    .expect("the engine starts");
    assert_eq!(repository.preparations.load(Ordering::SeqCst), 1);
    let ConstructedStack::Embedded(stack) = stack else {
        panic!("an engine without a listener");
    };
    stack.background_cancel.cancel();
}

/// Stop a node and wait until its server has ended, if it has one.
pub(super) async fn stop(stack: ConstructedStack) {
    match stack {
        ConstructedStack::Network((server, _, stop, background, _, _, membership, _)) => {
            let stopped = stop.run(server, membership, None, &background).await;
            stopped.server.expect("the server stops cleanly");
        }
        ConstructedStack::Embedded(stack) => stack.background_cancel.cancel(),
    }
}

/// Wait until so many shards of the node answer.
pub(super) async fn until_answering(alone: &AloneStart, shards: u32) {
    let mut stage = alone.watch();
    let reached = stage.wait_for(|stage| stage.answering() == shards as usize);
    drop(reached.await.expect("the start's handle is open"));
}

/// Workers that wait for a task of a queue which gets none, each on a connection
/// of its own.
pub(super) struct WaitingWorkers(
    JoinSet<Result<tonic::Response<PollWorkflowTaskQueueResponse>, tonic::Status>>,
);

impl WaitingWorkers {
    /// So many of them at `node`, which knows them all.
    pub(super) async fn at(node: SocketAddr, count: usize) -> Self {
        let connect = async || {
            WorkflowServiceClient::connect(format!("http://{node}"))
                .await
                .expect("the node accepts")
        };
        let task_queue = Some(TaskQueue {
            name: "idle".into(),
            ..Default::default()
        });
        let mut polls = JoinSet::new();
        for worker in 0..count {
            let mut poll = tonic::Request::new(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: task_queue.clone(),
                identity: format!("worker-{worker}"),
                ..Default::default()
            });
            // As Temporal's SDK for Go does.
            poll.set_timeout(Duration::from_secs(70));
            let mut client = connect().await;
            polls.spawn(async move { client.poll_workflow_task_queue(poll).await });
        }
        let mut client = connect().await;
        settled(async || {
            let queue = DescribeTaskQueueRequest {
                namespace: "default".into(),
                task_queue: task_queue.clone(),
                ..Default::default()
            };
            let described = client.describe_task_queue(queue).await;
            let pollers = described.expect("its description").into_inner().pollers;
            (pollers.len() == count).then_some(())
        })
        .await;
        Self(polls)
    }

    /// Each has got its answer, and in that no task.
    pub(super) async fn are_answered(self) {
        for answer in self.0.join_all().await {
            let answer = answer.expect("the poll is answered").into_inner();
            assert!(answer.task_token.is_empty());
        }
    }
}

/// Send a completion with `header` to a node's callback address, as a server
/// elsewhere does. Returns the answer as it comes.
async fn complete(callbacks: SocketAddr, mut header: BTreeMap<String, String>) -> String {
    let state = ("nexus-operation-state".to_owned(), "succeeded".to_owned());
    header.extend([state]);
    post_completion(callbacks, header, "").await
}

async fn post_completion(
    callbacks: SocketAddr,
    header: BTreeMap<String, String>,
    body: &str,
) -> String {
    let mut request = format!(
        "POST /nexus/callback HTTP/1.1\r\nhost: node\r\nconnection: close\r\n\
         content-length: {}\r\n",
        body.len()
    );
    for (name, value) in header {
        request.push_str(&format!("{name}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.push_str(body);
    let mut node = TcpStream::connect(callbacks)
        .await
        .expect("the callback server listens");
    node.write_all(request.as_bytes())
        .await
        .expect("it reads the request");
    let mut answer = String::new();
    node.read_to_string(&mut answer).await.expect("it answers");
    answer
}

/// A start can wait for minutes until an older process is gone. A client that
/// calls the node meanwhile gets no connection on which it would wait for an
/// answer, and a health check that only connects doesn't pass. Nor does the node
/// take a completion that it would lose if its start failed. Once it can't fail
/// any more, nobody waits for its last shard.
#[tokio::test]
async fn a_node_refuses_connections_until_its_start_can_no_longer_fail() {
    let (grpc, callbacks) = (free_addr(), free_addr());
    let repository = repository();
    let (asked, go_on) = repository.pause_preparation();
    let last = repository.hold_takes(TakeCall::Recover, ShardId(SHARDS - 1));
    let alone = AloneStart::default();
    let mut starting = tokio::spawn(start_with(
        Node::Listener,
        grpc,
        standalone_config(callbacks),
        Arc::clone(&repository),
        Stores::default(),
        alone.clone(),
    ));
    tokio::select! {
        asked = asked => asked.expect("the node comes to record"),
        // The repository outlives a start that has failed, so nothing else ends the wait.
        ended = &mut starting => panic!("it ends early: {:?}", ended.map(Result::err)),
    }
    let other = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let connection = async {
        let addr = other.local_addr().expect("its address");
        TcpStream::connect(addr).await.expect("this one listens");
    };
    accepts_nobody(grpc, accepts_nobody(callbacks, connection)).await;
    assert!(!alone.takes_shards());

    go_on.send(()).expect("the node waits");
    let stack = starting
        .await
        .expect("the start doesn't panic")
        .expect("the node starts");
    let ConstructedStack::Network((_, bound, ..)) = &stack else {
        panic!("a node with a listener");
    };
    assert_eq!(*bound, grpc);
    until_answering(&alone, SHARDS - 1).await;
    // Without a token it is wrong whoever holds the shards.
    let answer = complete(callbacks, BTreeMap::new()).await;
    assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
    WorkflowServiceClient::connect(format!("http://{grpc}"))
        .await
        .expect("the node accepts")
        .get_system_info(GetSystemInfoRequest::default())
        .await
        .expect("the node answers");
    assert!(alone.watch().borrow().shards_wait());

    last.send_replace(true);
    until_answering(&alone, SHARDS).await;
    let leases = repository.list_bundle_leases().await.expect("the leases");
    let taken = leases.iter().filter(|lease| !lease.is_free());
    assert_eq!(taken.count(), SHARDS as usize);
    stop(stack).await;
}

/// Start a workflow whose home is `shard` of `shards`, in the default namespace.
/// `client` calls a node over a connection, or an engine without one.
pub(super) async fn start_workflow_in<T>(
    client: &mut WorkflowServiceClient<T>,
    shard: ShardId,
    shards: u32,
) -> Result<(), tonic::Status>
where
    T: GrpcService<tonic::body::Body, Error: Into<StdError>>,
    T::ResponseBody: Body<Data = Bytes, Error: Into<StdError> + Send> + Send + 'static,
{
    let namespace = DescribeNamespaceRequest {
        namespace: "default".into(),
        ..Default::default()
    };
    let described = client.describe_namespace(namespace).await?.into_inner();
    let namespace = described.namespace_info.expect("the namespace's info").id;
    let namespace: Uuid = namespace.parse().expect("a UUID");
    let run = Uuid::new_v4();
    let workflow = (0..)
        .map(|index| format!("{run}-{index}"))
        .find(|id| execution_home_bundle(namespace.as_bytes(), id.as_bytes(), shards) == shard)
        .expect("a workflow of every shard");
    let request = StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: workflow.clone(),
        workflow_type: Some(tokeira_proto::common::WorkflowType {
            name: "type".into(),
        }),
        task_queue: Some(TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        request_id: workflow,
        ..Default::default()
    };
    client.start_workflow_execution(request).await.map(drop)
}

/// Have a client begin two things that go on for long after its calls are answered: a
/// namespace to be removed in a year, and the batch `slow`, whose targets take 20 seconds
/// at a batch's pace.
pub(super) async fn begin_long_work<T>(channel: T)
where
    T: GrpcService<tonic::body::Body, Error: Into<StdError>> + Clone,
    T::ResponseBody: Body<Data = Bytes, Error: Into<StdError> + Send> + Send + 'static,
{
    let days = |days: i64| {
        Some(prost_types::Duration {
            seconds: days * 86_400,
            nanos: 0,
        })
    };
    let mut client = WorkflowServiceClient::new(channel.clone());
    let registration = RegisterNamespaceRequest {
        namespace: "unwanted".into(),
        workflow_execution_retention_period: days(1),
        ..Default::default()
    };
    let registered = client.register_namespace(registration).await;
    registered.expect("the namespace is new");
    let deletion = DeleteNamespaceRequest {
        namespace: "unwanted".into(),
        namespace_delete_delay: days(365),
        ..Default::default()
    };
    let deleted = OperatorServiceClient::new(channel)
        .delete_namespace(deletion)
        .await;
    deleted.expect("the namespace is deleted");
    let batch = StartBatchOperationRequest {
        namespace: "default".into(),
        job_id: "slow".into(),
        reason: "a test".into(),
        target_executions: (0..1_000)
            .map(|index| Execution {
                r#type: ExecutionType::Workflow as i32,
                business_id: format!("workflow-{index}"),
                run_id: String::new(),
            })
            .collect(),
        operation: Some(Operation::CancellationOperation(Default::default())),
        ..Default::default()
    };
    let begun = client.start_batch_operation(batch).await;
    begun.expect("the batch begins");
}

#[tokio::test]
async fn a_shard_answers_as_soon_as_it_is_recovered() {
    let repository = repository();
    let recovery = repository.hold_takes(TakeCall::Recover, ShardId(3));
    let alone = AloneStart::default();
    let any = "127.0.0.1:0".parse().expect("an address");
    let stack = start_with(
        Node::Listener,
        any,
        standalone_config(any),
        Arc::clone(&repository),
        Stores::default(),
        alone.clone(),
    )
    .await
    .expect("the node starts");
    let ConstructedStack::Network((_, bound, ..)) = &stack else {
        panic!("a node with a listener");
    };
    let mut client = WorkflowServiceClient::connect(format!("http://{bound}"))
        .await
        .expect("the node accepts");
    until_answering(&alone, 3).await;

    let started = start_workflow_in(&mut client, ShardId(1), SHARDS).await;
    started.expect("shard 1 answers");
    let refused = start_workflow_in(&mut client, ShardId(3), SHARDS).await;
    let refused = refused.expect_err("shard 3 isn't recovered");
    // Clients try again after exactly this answer.
    assert_eq!(refused.code(), tonic::Code::Unavailable, "{refused}");
    assert_eq!(
        refused.message(),
        "shard unavailable, please backoff and retry"
    );

    recovery.send_replace(true);
    until_answering(&alone, SHARDS).await;
    let started = start_workflow_in(&mut client, ShardId(3), SHARDS).await;
    started.expect("shard 3 answers");
    stop(stack).await;
}

/// The shard of the run that waits for a Nexus operation, and that of the run
/// whose close completes it.
const CALLER: ShardId = ShardId(1);
const HANDLER: ShardId = ShardId(0);

/// A failed attempt is the last one here, so it can't hide behind a retry.
fn single_attempt_config() -> TokeiraConfig {
    with_single_attempts(standalone_config(
        "127.0.0.1:0".parse().expect("an address"),
    ))
}

fn with_single_attempts(mut config: TokeiraConfig) -> TokeiraConfig {
    config.policy.nexus_completion.retry_max_attempts = 1;
    config
        .policy
        .compatibility
        .enable_standalone_activity_callbacks = true;
    config
}

fn start_on(shard: ShardId) -> StartRequest {
    (0..)
        .map(|index| boot_start_request(DEFAULT_NAMESPACE_ID, index))
        .find(|start| {
            let workflow = start.workflow_id.0.as_bytes();
            execution_home_bundle(start.namespace_id.0.as_bytes(), workflow, SHARDS) == shard
        })
        .expect("a workflow of every shard")
}

/// Commit a run's next transition, as the process before this one did.
async fn advance(store: &InMemoryStore, run: LoadedRun, command: Command) -> WorkflowState {
    let transition = BasicKernel.apply(run, command).expect("a legal command");
    let run_key = transition.next_state.run_key;
    let CommitResult::Applied { new_state } = store
        .commit_transition(run_key, transition, WriteFence::Unfenced)
        .await
        .expect("the store commits")
    else {
        panic!("nobody else writes");
    };
    new_state
}

/// Answer the run's open workflow task with `commands`.
async fn decide(
    store: &InMemoryStore,
    caller: WorkflowState,
    commands: Vec<WorkflowCommand>,
    now: OffsetDateTime,
) -> WorkflowState {
    let worker = WorkerIdentity("worker".into());
    let task = caller.pending_workflow_task.as_ref().expect("an open task");
    let started = StartWorkflowTaskRequest {
        worker_version: None,
        logical_seq: task.logical_seq,
        worker_identity: worker.clone(),
        request_id: format!("start-task-{}", task.logical_seq.0),
        history_size_bytes: 0,
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        deployment_transition: None,
        deployment_transition_revision_number: None,
        polled_task_queue: caller.task_queue.clone(),
        now,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
    };
    let caller = advance(
        store,
        LoadedRun::Existing(caller),
        Command::WorkflowTaskStarted(started),
    )
    .await;
    let task = caller.pending_workflow_task.as_ref().expect("its task");
    let completed = WorkflowTaskCompletedRequest {
        client_discards_speculative_with_events: false,
        token: WorkflowTaskToken {
            run_key: caller.run_key,
            logical_seq: task.logical_seq,
            started_event_id: task.started_event_id.expect("a started task"),
            attempt: task.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        identity: worker,
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: Default::default(),
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands,
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: WorkflowTaskCompletionLimits {
            pending_nexus_operations: usize::MAX,
            ..Default::default()
        },
        delivered_update_ids: Vec::new(),
        request: RequestContext::unattributed(now),
        now,
        command_annotations: Default::default(),
        command_sizes: Vec::new(),
    };
    advance(
        store,
        LoadedRun::Existing(caller),
        Command::WorkflowTaskCompleted(completed),
    )
    .await
}

/// Store what `start` begins, with `operations` scheduled Nexus operations.
async fn calling(store: &InMemoryStore, start: StartRequest, operations: usize) -> WorkflowState {
    let now = start.now;
    let caller = advance(store, LoadedRun::Absent, Command::Start(start)).await;
    let commands = (0..operations)
        .map(|index| WorkflowCommand::ScheduleNexusOperation {
            operation_id: format!("operation-{index}"),
            endpoint: "endpoint".into(),
            service: "service".into(),
            operation: "operation".into(),
            input: Payloads::default(),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
        })
        .collect();
    let caller = decide(store, caller, commands, now).await;
    assert_eq!(caller.pending_nexus_operations.len(), operations);
    caller
}

/// Store that the handler has accepted the operation.
async fn accept(
    store: &InMemoryStore,
    caller: WorkflowState,
    operation: &PendingNexusOperation,
    now: OffsetDateTime,
) -> WorkflowState {
    let accepted = NexusOperationResolvedRequest {
        operation_id: operation.operation_id.clone(),
        scheduled_event_id: operation.scheduled_event_id,
        expected_attempt: None,
        resolution: NexusResolution::Started {
            operation_token: "running".into(),
            links: Vec::new(),
        },
        now,
    };
    advance(
        store,
        LoadedRun::Existing(caller),
        Command::NexusOperationResolved(accepted),
    )
    .await
}

/// Store a run that waits for `operations` started Nexus operations. Returns it
/// with the header of the callback that completes each.
async fn waiting_caller(
    store: &InMemoryStore,
    operations: usize,
) -> (RunKey, Vec<BTreeMap<String, String>>) {
    let start = start_on(CALLER);
    let now = start.now;
    let mut caller = calling(store, start, operations).await;
    let mut headers = Vec::new();
    let scheduled: Vec<_> = caller.pending_nexus_operations.values().cloned().collect();
    for operation in scheduled {
        // Started, so that only its callback can still complete it.
        caller = accept(store, caller, &operation, now).await;
        let token = NexusCompletionToken {
            namespace_id: Some(caller.namespace_id),
            workflow_id: Some(caller.workflow_id.clone()),
            originator_run_key: caller.run_key,
            operation_id: operation.operation_id.clone(),
            scheduled_event_id: operation.scheduled_event_id,
            request_id: operation.operation_id,
            endpoint: operation.endpoint,
            service: operation.service,
            operation: operation.operation,
        }
        .encode()
        .expect("a token");
        headers.push(BTreeMap::from([(
            TEMPORAL_CALLBACK_TOKEN_HEADER.to_owned(),
            token,
        )]));
    }
    (caller.run_key, headers)
}

/// Store a run that has closed and still owes a callback to each of `targets`,
/// like one of a process that ended before it could send them.
async fn closed_handler(
    store: &InMemoryStore,
    targets: Vec<(String, BTreeMap<String, String>)>,
) -> RunKey {
    let mut start = start_on(HANDLER);
    let now = start.now;
    start.completion_callbacks = targets
        .into_iter()
        .map(|(url, header)| CompletionCallback {
            spec: CallbackSpec::Nexus { url, header },
            links: Vec::new(),
            trigger: Default::default(),
            registration_time: Some(now),
            state: CallbackState::Standby,
            attempt: 0,
            last_attempt_failure: None,
            next_attempt_at: None,
            last_attempt_complete_time: None,
        })
        .collect();
    let handler = advance(store, LoadedRun::Absent, Command::Start(start)).await;
    let closed = TerminateRequest {
        first_execution_run_id: None,
        reason: String::new(),
        details: None,
        identity: String::new(),
        links: Vec::new(),
        request: RequestContext::unattributed(now),
        now,
    };
    advance(
        store,
        LoadedRun::Existing(handler),
        Command::Terminate(closed),
    )
    .await
    .run_key
}

/// An address that isn't the node's. It accepts every callback, and tells when
/// one has come.
async fn elsewhere() -> (String, mpsc::UnboundedReceiver<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let url = format!(
        "http://{}/callback",
        listener.local_addr().expect("its address")
    );
    let (came, arrivals) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        while let Ok((connection, _)) = listener.accept().await {
            let came = came.clone();
            let service = service_fn(move |request: Request<Incoming>| {
                let came = came.clone();
                async move {
                    let _ = request.into_body().collect().await;
                    let _ = came.send(());
                    Ok::<_, Infallible>(Response::new(Full::<Bytes>::default()))
                }
            });
            tokio::spawn(http1::Builder::new().serve_connection(TokioIo::new(connection), service));
        }
    });
    (url, arrivals)
}

async fn stored(store: &InMemoryStore, run: RunKey) -> WorkflowState {
    let LoadedRun::Existing(state) = store.load_run(run).await.expect("the store reads") else {
        panic!("a stored run");
    };
    state
}

/// The state of each of a run's callbacks, and how often it has been tried.
async fn callbacks(store: &InMemoryStore, run: RunKey) -> Vec<(CallbackState, u32)> {
    let callbacks = stored(store, run).await.completion_callbacks;
    callbacks
        .into_iter()
        .map(|c| (c.state, c.attempt))
        .collect()
}

/// The same, once every callback has been tried.
async fn tried(store: &InMemoryStore, run: RunKey) -> Vec<(CallbackState, u32)> {
    settled(async || {
        let callbacks = callbacks(store, run).await;
        callbacks.iter().all(|c| c.1 > 0).then_some(callbacks)
    })
    .await
}

async fn open_operations(store: &InMemoryStore, run: RunKey) -> usize {
    stored(store, run).await.pending_nexus_operations.len()
}

/// Read until there is an answer. The other tasks run between two reads.
async fn settled<T>(mut read: impl AsyncFnMut() -> Option<T>) -> T {
    let reading = async {
        loop {
            if let Some(settled) = read().await {
                return settled;
            }
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(Duration::from_secs(30), reading)
        .await
        .expect("it settles")
}

/// Hold the recovery of the caller's shard and that of another, which a callback
/// to the caller doesn't need.
fn hold_two(repository: &Repository<InMemoryStore>) -> [watch::Sender<bool>; 2] {
    let hold = |shard| repository.hold_takes(TakeCall::Recover, shard);
    [hold(CALLER), hold(ShardId(SHARDS - 1))]
}

/// A shard fires its callbacks as soon as it is active. The run that one is for
/// may be on a shard that the node has yet to take. However many there are and
/// however long that takes, they wait for that shard and for no other. Callbacks to
/// other addresses don't wait.
#[tokio::test]
async fn a_node_sends_itself_no_callback_until_it_has_the_callers_shard() {
    const MANY: usize = CALLBACK_ATTEMPTS_AT_ONCE + 1;
    const { assert!(MANY > COMPLETIONS_THAT_WAIT) };
    for (node, owed) in [(Node::Listener, MANY), (Node::Embedded, 1)] {
        let repository = repository();
        let store = InMemoryStore::clone(&repository.inner);
        let (caller, headers) = waiting_caller(&store, owed).await;
        let (url, mut arrivals) = elsewhere().await;
        let mut targets: Vec<_> = headers
            .into_iter()
            .map(|header| (SYSTEM_CALLBACK_URL.to_owned(), header))
            .collect();
        targets.push((url, BTreeMap::new()));
        let handler = closed_handler(&store, targets).await;

        let [recovery, other] = hold_two(&repository);
        let starting = tokio::spawn(start(
            node,
            "127.0.0.1:0".parse().expect("an address"),
            single_attempt_config(),
            Arc::clone(&repository),
            Arc::default(),
        ));
        arrivals.recv().await.expect("the other address is there");
        // Its answer has to be in before time goes by, or the call may time out.
        settled(async || {
            let callbacks = callbacks(&store, handler).await;
            (callbacks[owed] == (CallbackState::Succeeded, 1)).then_some(())
        })
        .await;
        let_others_run().await;
        let_an_answer_take_long().await;
        let during = callbacks(&store, handler).await;
        let untouched = vec![(CallbackState::Scheduled, 0); owed];
        assert_eq!(during[..owed], untouched, "{node:?}");

        recovery.send_replace(true);
        let arrived = vec![(CallbackState::Succeeded, 1); owed + 1];
        assert_eq!(tried(&store, handler).await, arrived, "{node:?}");
        assert_eq!(open_operations(&store, caller).await, 0, "{node:?}");
        other.send_replace(true);
        let stack = starting.await.expect("the start doesn't panic");
        stop(stack.expect("the node starts")).await;
    }
}

/// An activity can close while a node takes its shards. Its callback to the node
/// itself has to wait for them, and the timeouts of other activities don't.
#[tokio::test]
async fn activities_time_out_while_a_node_takes_its_shards() {
    for node in [Node::Listener, Node::Embedded] {
        time_out_during_the_take(node).await;
    }
}

async fn time_out_during_the_take(node: Node) {
    let repository = repository();
    let store = InMemoryStore::clone(&repository.inner);
    let (caller, headers) = waiting_caller(&store, 2).await;
    let components = Arc::new(InMemoryChasmNodeStore::new());
    let before = earlier_engine(&components);
    let mut activities = Vec::new();
    // The second is due in a later pass of the sweep than the first.
    for (header, due) in headers.into_iter().zip([1, 2_000_000_000]) {
        let state = ActivityState {
            schedule_to_close_nanos: due,
            ..Default::default()
        };
        let [attached, scheduled, _] = closed_with_callback(header);
        let id = format!("due-{due}");
        activities.push(store_activity(&before, &id, state, &[attached, scheduled]).await);
    }

    let [recovery, other] = hold_two(&repository);
    // An embedded engine's start waits for the shards that are held.
    let starting = tokio::spawn(start(
        node,
        "127.0.0.1:0".parse().expect("an address"),
        single_attempt_config(),
        Arc::clone(&repository),
        components,
    ));
    for key in &activities {
        settled(async || {
            let activity = stored_activity(&before, key).await;
            activity.status().is_terminal().then_some(())
        })
        .await;
    }
    let_others_run().await;
    for key in &activities {
        let callback = activity_callback(&before, key).await;
        assert_eq!(callback, (WireCallbackState::Scheduled, 0), "{node:?}");
    }

    recovery.send_replace(true);
    for key in &activities {
        let callback = tried_callback(&before, key).await;
        assert_eq!(callback, (WireCallbackState::Succeeded, 1), "{node:?}");
    }
    assert_eq!(open_operations(&store, caller).await, 0, "{node:?}");
    other.send_replace(true);
    let stack = starting.await.expect("the start doesn't panic");
    stop(stack.expect("the node starts")).await;
}

/// A node can stop while it takes its shards, as one does that has lost its claim
/// on the store. The host of an embedded engine can give up a start that waits for
/// a shard. The callbacks to that shard have cost no attempt then, and the next
/// start sends them.
#[tokio::test]
async fn a_start_that_is_given_up_leaves_its_callbacks_to_the_next() {
    for node in [Node::Listener, Node::Embedded] {
        let repository = repository();
        let store = InMemoryStore::clone(&repository.inner);
        let (caller, mut headers) = waiting_caller(&store, 2).await;
        let (url, mut arrivals) = elsewhere().await;
        let own = (SYSTEM_CALLBACK_URL.to_owned(), headers.remove(0));
        let handler = closed_handler(&store, vec![own, (url, BTreeMap::new())]).await;
        let components = Arc::new(InMemoryChasmNodeStore::new());
        let before = earlier_engine(&components);
        let events = closed_with_callback(headers.remove(0));
        let activity = store_activity(&before, "activity", ActivityState::default(), &events).await;
        let begin = || {
            tokio::spawn(start(
                node,
                "127.0.0.1:0".parse().expect("an address"),
                single_attempt_config(),
                Arc::clone(&repository),
                Arc::clone(&components),
            ))
        };

        let recovery = repository.hold_takes(TakeCall::Recover, CALLER);
        let given_up = begin();
        arrivals.recv().await.expect("the other address is there");
        let_others_run().await;
        if node == Node::Embedded {
            given_up.abort();
            let ended = given_up.await.expect_err("it waits for the shard");
            assert!(ended.is_cancelled());
        } else {
            let stack = given_up.await.expect("the start doesn't panic");
            stop(stack.expect("the node starts")).await;
        }
        // For the next start. The first no longer takes the shard.
        recovery.send_replace(true);
        let_others_run().await;
        let left = callbacks(&store, handler).await;
        assert_eq!(left[0], (CallbackState::Scheduled, 0), "{node:?}");
        let left = activity_callback(&before, &activity).await;
        assert_eq!(left, (WireCallbackState::Scheduled, 0), "{node:?}");

        let stack = begin().await.expect("the start doesn't panic");
        let arrived = tried(&store, handler).await;
        assert_eq!(arrived[0], (CallbackState::Succeeded, 1), "{node:?}");
        let arrived = tried_callback(&before, &activity).await;
        assert_eq!(arrived, (WireCallbackState::Succeeded, 1), "{node:?}");
        assert_eq!(open_operations(&store, caller).await, 0, "{node:?}");
        stop(stack.expect("the node starts")).await;
    }
}

/// A server elsewhere can complete an operation before the node has the shard of
/// the run that waits for it.
#[tokio::test]
async fn a_completion_from_outside_waits_until_the_node_has_its_shard() {
    let repository = repository();
    let store = InMemoryStore::clone(&repository.inner);
    let (caller, mut headers) = waiting_caller(&store, 1).await;
    let address = free_addr();
    let [recovery, other] = hold_two(&repository);
    let looked_up = repository.next_load(caller);
    let stack = start(
        Node::Listener,
        "127.0.0.1:0".parse().expect("an address"),
        standalone_config(address),
        Arc::clone(&repository),
        Arc::default(),
    )
    .await
    .expect("the node starts");
    let completing = tokio::spawn(complete(address, headers.remove(0)));
    looked_up.await.expect("the completion asks for its run");
    let_others_run().await;
    assert!(!completing.is_finished(), "it waits for the shard");
    recovery.send_replace(true);

    let answer = completing.await.expect("no panic");
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    assert_eq!(open_operations(&store, caller).await, 0);
    other.send_replace(true);
    stop(stack).await;
}

/// The sender would otherwise try the same completion again and again. The messages are
/// v1.32.0's (`common/nexus/nexusrpc/completion.go:236-267 @ v1.32.0`), and one that can
/// be read completes the operation in the form that v1.32.0 posts. The node runs alone, so no
/// older node is left to send one again, although it has just taken over the store of one.
#[tokio::test]
async fn a_node_reads_a_failure_of_v1_32_0_and_refuses_what_it_cannot_read_for_good() {
    let repository = previous_repository().await;
    let store = InMemoryStore::clone(&repository.inner);
    let (caller, mut headers) = waiting_caller(&store, 1).await;
    let address = free_addr();
    let any = "127.0.0.1:0".parse().expect("an address");
    let config = standalone_config(address);
    let stack = start(Node::Listener, any, config, repository, Arc::default())
        .await
        .expect("the node starts");
    let mut header = headers.remove(0);
    let own = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    header.extend([
        own("nexus-operation-state", "failed"),
        own("content-type", "application/json"),
    ]);
    let failure = r#"{"message":"no stock","metadata":{"type":"temporal.api.failure.v1.Failure"},"details":{}}"#;
    let too_long = format!("{failure}{}", " ".repeat(MAX_NEXUS_PAYLOAD_BYTES));
    let largest = &too_long[..MAX_NEXUS_PAYLOAD_BYTES];
    let bad = [
        (
            own("nexus-operation-close-time", "soon"),
            failure,
            "failed to parse operation close time header",
        ),
        (
            own("nexus-link", "mine"),
            failure,
            "failed to decode links from request headers",
        ),
        (
            own("x-tenant", "a"),
            &too_long[..=MAX_NEXUS_PAYLOAD_BYTES],
            "failed to read Failure from request body",
        ),
    ];
    for (own, body, message) in bad {
        let mut header = header.clone();
        header.extend([own]);
        let answer = post_completion(address, header, body).await;
        assert!(answer.starts_with("HTTP/1.1 400 "), "{answer}");
        assert!(
            answer.contains(&format!(r#"{{"message":"{message}""#)),
            "{answer}"
        );
        assert_eq!(open_operations(&store, caller).await, 1);
    }
    let answer = post_completion(address, header, largest).await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    assert_eq!(open_operations(&store, caller).await, 0);
    stop(stack).await;
}

/// The sender may be 0.9.1, whose form of a failure can be too large where the one that this
/// release sends for it later isn't. 0.9.1 tries again after a 413 only. It can reach the node
/// through a shared address before the node's start is over.
#[tokio::test]
async fn a_failure_over_the_limit_may_come_again_while_an_upgrade_goes_on() {
    let controller = Controller::start().await;
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    let address = free_addr();
    let mut config = node_config(&controller, &directory);
    config.policy.nexus_completion.http_addr = address.to_string();
    let too_long = " ".repeat(MAX_NEXUS_PAYLOAD_BYTES + 1);
    let answers = async || {
        for (state, status) in [("failed", 413), ("canceled", 413), ("succeeded", 400)] {
            let header = BTreeMap::from([("nexus-operation-state".to_owned(), state.to_owned())]);
            let answer = post_completion(address, header, &too_long).await;
            let expected = format!("HTTP/1.1 {status} ");
            assert!(answer.starts_with(&expected), "{state}: {answer}");
        }
    };
    let held = Arc::new(Held::default());
    let stores = Stores {
        held: Some(Arc::clone(&held)),
        ..Stores::default()
    };
    let any = "127.0.0.1:0".parse().expect("an address");
    let repository = previous_repository().await;
    let alone = AloneStart::default();
    let starting = start_with(Node::Fleet, any, config, repository, stores, alone);
    let meanwhile = async {
        held.reached.notified().await;
        answers().await;
        held.go_on.notify_one();
        Ok(())
    };
    let (stack, ()) = tokio::try_join!(starting, meanwhile).expect("the node starts");
    answers().await;
    stop(stack).await;
}

/// The shard that a callback needs may be on another node for good, so a node in
/// a fleet neither holds its own callbacks back nor lets a completion wait.
#[tokio::test]
async fn a_node_in_a_fleet_waits_for_no_shards() {
    let mut controller = Controller::start().await;
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    let address = free_addr();
    let mut config = node_config(&controller, &directory);
    config.policy.nexus_completion.http_addr = address.to_string();
    config.policy.nexus_completion.system_callback_url = format!("http://{address}");
    config.policy.nexus_completion.retry_max_attempts = 1;
    let repository = repository();
    let store = InMemoryStore::clone(&repository.inner);
    let (caller, headers) = waiting_caller(&store, 1).await;
    let own = (SYSTEM_CALLBACK_URL.to_owned(), headers[0].clone());
    let handler = closed_handler(&store, vec![own]).await;
    let any = "127.0.0.1:0".parse().expect("an address");
    let stack = start(Node::Fleet, any, config, repository, Arc::default())
        .await
        .expect("the node starts");
    let membership = controller.membership().await;
    membership.offer([HANDLER.0]);

    // Nobody has the caller's shard, so the only attempt has failed.
    let ended = vec![(CallbackState::Failed, 1)];
    assert_eq!(tried(&store, handler).await, ended);
    let soon = LONGEST_WAIT_FOR_SHARDS / 5;
    let answer = tokio::time::timeout(soon, complete(address, headers[0].clone()))
        .await
        .expect("a completion gets its answer at once");
    assert!(answer.starts_with("HTTP/1.1 503 "), "{answer}");
    assert_eq!(open_operations(&store, caller).await, 1);
    stop(stack).await;
}

/// An address that never answers holds up neither the start of a node, nor the timeouts
/// of other activities, nor the callbacks to other addresses. Half of its callbacks are
/// due for the scan of the start, and half for the timer pass.
#[tokio::test]
async fn a_node_works_on_beside_a_thousand_callbacks_to_a_silent_address() {
    let controller = Controller::start().await;
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    // The system takes the connections, and nobody reads from them.
    let listener = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
    let silent = format!("http://{}", listener.local_addr().expect("its address"));
    // Half of what one attempt takes that gets no answer.
    let soon = Duration::from_secs(5);

    for node in [Node::Listener, Node::Embedded, Node::Fleet] {
        let own = free_addr();
        let mut config = match node {
            Node::Fleet => node_config(&controller, &directory),
            Node::Listener | Node::Embedded => standalone_config(own),
        };
        config.policy.nexus_completion.http_addr = own.to_string();
        config.policy.nexus_completion.system_callback_url = format!("http://{own}");
        let repository = repository();
        let (_, mut headers) = waiting_caller(&repository.inner, 1).await;
        let components = Arc::new(InMemoryChasmNodeStore::new());
        let before = earlier_engine(&components);
        let events = closed_with_callback_to(&silent, BTreeMap::new());
        for index in 0..1_000 {
            let id = format!("silent-{index}");
            let key = store_activity(&before, &id, ActivityState::default(), &events).await;
            if index % 2 == 0 {
                // The next attempt is due already.
                let failed = retryable_delivery_failure(Vec::new(), 1);
                end_first_attempt(&before, &key, failed).await;
            }
        }
        let events = closed_with_callback(headers.remove(0));
        let answered = store_activity(&before, "answered", ActivityState::default(), &events).await;
        // The timer pass goes by deadline and then by key, so it comes to this one last.
        let state = ActivityState {
            schedule_to_close_nanos: 1,
            ..Default::default()
        };
        let timed = store_activity(&before, "timed", state, &[ActivityEvent::Scheduled]).await;

        let any = "127.0.0.1:0".parse().expect("an address");
        let started = start(node, any, config, repository, components);
        let stack = tokio::time::timeout(soon, started)
            .await
            .unwrap_or_else(|_| panic!("{node:?}: the start waits for no receiver"))
            .expect("the node starts");
        let timed_out = settled(async || {
            let activity = stored_activity(&before, &timed).await;
            activity.status().is_terminal().then_some(())
        });
        tokio::time::timeout(soon, timed_out)
            .await
            .unwrap_or_else(|_| panic!("{node:?}: the timeout fires on time"));
        let callback = tokio::time::timeout(soon, tried_callback(&before, &answered))
            .await
            .unwrap_or_else(|_| panic!("{node:?}: another address gets its callback"));
        if node == Node::Fleet {
            // Nobody has the caller's shard, and that is what the node itself answered:
            // no callback went to its address before it listened there.
            assert_eq!(callback, (WireCallbackState::BackingOff, 1));
            let activity = stored_activity(&before, &answered).await;
            let failure = activity.callbacks[0].last_attempt_failure.as_slice();
            let failure = Failure::decode(failure).expect("a failure").message;
            assert!(failure.contains("UNAVAILABLE"), "{failure}");
        } else {
            assert_eq!(callback, (WireCallbackState::Succeeded, 1), "{node:?}");
        }
        tokio::time::timeout(soon, stop(stack))
            .await
            .unwrap_or_else(|_| panic!("{node:?}: the stop waits for no receiver"));
    }
}

/// A completion can reach any node of a fleet, and only the owner of the caller's
/// shard can record it.
#[tokio::test]
async fn a_completion_finds_the_owner_of_its_run_in_a_fleet() {
    let mut controller = Controller::start().await;
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    let mut config = node_config(&controller, &directory);
    let repository = repository();
    let store = InMemoryStore::clone(&repository.inner);
    let (caller, headers) = waiting_caller(&store, 1).await;
    let any = "127.0.0.1:0".parse().expect("an address");
    let start_node = |config| {
        let repository = Arc::clone(&repository);
        start(Node::Fleet, any, config, repository, Arc::default())
    };

    let owner = start_node(config.clone()).await.expect("the owner starts");
    let ConstructedStack::Network((_, owner_address, ..)) = &owner else {
        panic!("a node with a listener");
    };
    let membership = controller.membership().await;
    membership.offer([CALLER.0]);
    let _routes_of_the_owner = controller.subscription().await;

    let address = free_addr();
    config.policy.nexus_completion.http_addr = address.to_string();
    config.policy.nexus_completion.system_callback_url = format!("http://{address}");
    let other = start_node(config).await.expect("the other node starts");
    let answer = complete(address, headers[0].clone()).await;
    assert!(answer.starts_with("HTTP/1.1 503 "), "{answer}");
    announce_owner(&controller.subscription().await, CALLER.0, *owner_address);

    // The sender tries again until the node knows the owner, which has the shard.
    let answer = settled(async || {
        let answer = complete(address, headers[0].clone()).await;
        (!answer.starts_with("HTTP/1.1 503 ")).then_some(answer)
    })
    .await;
    assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
    assert_eq!(open_operations(&store, caller).await, 0);
    let answer = complete(address, headers[0].clone()).await;
    assert!(answer.starts_with("HTTP/1.1 404 "), "{answer}");
    stop(other).await;
    stop(owner).await;
}

fn answered(status: u16) -> CallbackResponse {
    CallbackResponse { status, body: None }
}

/// So many of the shards answer, and the others wait for their first take.
fn recovered(answering: u32, shards: u32) -> ShardTakes {
    let mut takes = ShardTakes::all_waiting(shards);
    for shard in (0..answering).map(ShardId) {
        takes.set(shard, ShardTake::Recovered);
    }
    takes
}

/// It is answered as soon as the one shard that it needs has been recovered. If
/// that one can't be, the sender learns it once each shard has been tried.
#[tokio::test(start_paused = true)]
async fn a_completion_is_tried_with_each_shard_that_is_recovered() {
    let second = Duration::from_secs(1);
    for (needs, status, tries) in [(1, 200, 1), (3, 200, 3), (5, 503, 5)] {
        let alone = AloneStart::default();
        alone.recorded(5);
        alone.publish(recovered(1, 5));
        let early = EarlyCompletions::new(alone.clone(), CancellationToken::new());
        let tried = AtomicUsize::new(0);
        let resolve = || {
            tried.fetch_add(1, Ordering::SeqCst);
            let answers = alone.watch().borrow().answering() >= needs;
            std::future::ready(answered(if answers { 200 } else { 503 }))
        };
        let recovering = async {
            for answering in 2..5 {
                tokio::time::sleep(second).await;
                alone.publish(recovered(answering, 5));
            }
            tokio::time::sleep(second).await;
            let mut takes = recovered(4, 5);
            let (error, since) = ("refused".into(), tokio::time::Instant::now());
            takes.set(ShardId(4), ShardTake::Failed { error, since });
            alone.publish(takes);
        };
        let (answer, ()) = tokio::join!(early.answer(resolve), recovering);
        assert_eq!(answer.status, status, "{needs}");
        assert_eq!(tried.load(Ordering::SeqCst), tries, "{needs}");
        assert_eq!(early.places.available_permits(), COMPLETIONS_THAT_WAIT);
    }
}

#[tokio::test(start_paused = true)]
async fn a_completion_waits_for_the_shards_and_no_longer() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Take {
        Over,
        EndsDuringTheTry,
        EndsLater,
        NodeStops,
        NeverEnds,
    }
    let later = Duration::from_secs(3);
    for (take, first, status, tries, waited) in [
        (Take::Over, 503, 503, 1, Duration::ZERO),
        (Take::EndsDuringTheTry, 503, 200, 2, Duration::ZERO),
        (Take::EndsLater, 503, 200, 2, later),
        (Take::EndsLater, 404, 404, 1, Duration::ZERO),
        (Take::NodeStops, 503, 503, 1, later),
        (Take::NeverEnds, 503, 503, 1, LONGEST_WAIT_FOR_SHARDS),
    ] {
        let (alone, cancel) = (AloneStart::default(), CancellationToken::new());
        alone.recorded(1);
        let recover = || alone.publish(recovered(1, 1));
        let early = EarlyCompletions::new(alone.clone(), cancel.clone());
        if take == Take::Over {
            recover();
        }
        let tried = AtomicUsize::new(0);
        let resolve = || {
            let first_try = tried.fetch_add(1, Ordering::SeqCst) == 0;
            if take == Take::EndsDuringTheTry {
                recover();
            }
            std::future::ready(answered(if first_try { first } else { 200 }))
        };
        let began = tokio::time::Instant::now();
        let answering = async {
            let answer = early.answer(resolve).await;
            (answer.status, began.elapsed())
        };
        let ending = async {
            tokio::time::sleep(later).await;
            match take {
                Take::EndsLater => recover(),
                Take::NodeStops => cancel.cancel(),
                _ => {}
            }
        };
        let (answer, ()) = tokio::join!(answering, ending);
        assert_eq!(answer, (status, waited), "{take:?}");
        assert_eq!(tried.load(Ordering::SeqCst), tries, "{take:?}");
        // The sender still listens when the answer comes.
        assert!(waited < CALLBACK_ATTEMPT_TIMEOUT);
    }
}

/// Each completion that waits keeps its request in memory, so one too many gets
/// its answer at once.
#[tokio::test(start_paused = true)]
async fn only_so_many_completions_wait() {
    let alone = AloneStart::default();
    alone.recorded(1);
    let early = EarlyCompletions::new(alone.clone(), CancellationToken::new());
    let mut waiting = JoinSet::new();
    for _ in 0..COMPLETIONS_THAT_WAIT {
        let (early, alone) = (early.clone(), alone.clone());
        waiting.spawn(async move {
            let resolve = || {
                let answers = alone.watch().borrow().answering() == 1;
                std::future::ready(answered(if answers { 200 } else { 503 }))
            };
            early.answer(resolve).await
        });
    }
    while early.places.available_permits() > 0 {
        tokio::task::yield_now().await;
    }
    let began = tokio::time::Instant::now();
    for status in [200, 503] {
        let answer = early.answer(|| std::future::ready(answered(status))).await;
        assert_eq!(answer.status, status);
    }
    assert_eq!(began.elapsed(), Duration::ZERO);

    alone.publish(recovered(1, 1));
    while let Some(answer) = waiting.join_next().await {
        assert_eq!(answer.expect("no panic").status, 200);
    }
    assert_eq!(early.places.available_permits(), COMPLETIONS_THAT_WAIT);
}

/// The engine of an earlier process on `components`. It delivers nothing, like
/// one that ends before it can.
fn earlier_engine(components: &Arc<InMemoryChasmNodeStore>) -> Arc<ChasmEngine> {
    let mut registry = Registry::builder();
    ActivityLibrary::register(&mut registry).expect("the library");
    Arc::new(ChasmEngine::new(
        Arc::clone(components) as Arc<dyn ChasmNodeRepository>,
        Arc::new(registry.build()),
        Arc::new(CollectingDispatchSink::default()),
        Arc::new(CollectingVisibilitySink::default()),
    ))
}

/// Store an activity to which `events` have happened.
async fn store_activity(
    engine: &Arc<ChasmEngine>,
    id: &str,
    state: ActivityState,
    events: &[ActivityEvent],
) -> ExecutionKey {
    let run = Uuid::new_v4().to_string();
    let key = ExecutionKey::new(DEFAULT_NAMESPACE_ID.0.to_string(), id, run);
    let state = ActivityState {
        activity_id: id.into(),
        task_queue: "queue".into(),
        ..state
    };
    TypedEngine::<ActivityExecution>::new(Arc::clone(engine))
        .start_with(
            key.clone(),
            state,
            None,
            BusinessIdPolicy::default(),
            |activity, ctx| {
                events
                    .iter()
                    .try_for_each(|event| activity.apply(event.clone(), ctx))
            },
        )
        .await
        .expect("the activity is stored");
    key
}

async fn stored_activity(engine: &ChasmEngine, key: &ExecutionKey) -> ActivityState {
    let root = engine.read_component(key).await.expect("the activity");
    let data = root.data.expect("its data");
    ActivityState::decode(data.as_slice()).expect("its state")
}

/// The state of an activity's callback, and how often it has been tried.
async fn activity_callback(engine: &ChasmEngine, key: &ExecutionKey) -> (WireCallbackState, i32) {
    let callback = &stored_activity(engine, key).await.callbacks[0];
    (callback.state(), callback.attempt)
}

/// The same, once the callback has been tried.
async fn tried_callback(engine: &ChasmEngine, key: &ExecutionKey) -> (WireCallbackState, i32) {
    settled(async || {
        let callback = activity_callback(engine, key).await;
        (callback.1 > 0).then_some(callback)
    })
    .await
}

/// Record how the first attempt at an activity's callback ended.
async fn end_first_attempt(engine: &ChasmEngine, key: &ExecutionKey, outcome: TaskOutcome) {
    let root = engine.root_node(key).await.expect("the store reads");
    let tasks = root
        .expect("the activity")
        .metadata
        .outbox
        .side_effect_tasks;
    engine
        .apply_side_effect_outcome(key, DELIVER_CALLBACK_TASK_ID, tasks[0].id, outcome)
        .await
        .expect("the store commits");
}

/// Store an activity that lost its ID to a newer one while its callback was due, and
/// whose callback has been sent since. The scan still lists it, with nothing left to do.
async fn finished_replaced_run(components: &Arc<InMemoryChasmNodeStore>) -> ExecutionKey {
    let engine = earlier_engine(components);
    let events = closed_with_callback(BTreeMap::new());
    let old = store_activity(&engine, "again", ActivityState::default(), &events).await;
    let newer = [ActivityEvent::Scheduled];
    store_activity(&engine, "again", ActivityState::default(), &newer).await;
    let sent = TaskOutcome::Completed {
        payload: Vec::new(),
    };
    end_first_attempt(&engine, &old, sent).await;
    let root = engine.root_node(&old).await.expect("the store reads");
    let state = root.expect("the activity").metadata.lifecycle_state;
    assert!(state.is_some_and(LifecycleState::is_closed), "{state:?}");
    old
}

/// What has happened to an activity that is closed and whose callback, with
/// `header`, is still due.
fn closed_with_callback(header: BTreeMap<String, String>) -> [ActivityEvent; 3] {
    closed_with_callback_to(SYSTEM_CALLBACK_URL, header)
}

fn closed_with_callback_to(url: &str, header: BTreeMap<String, String>) -> [ActivityEvent; 3] {
    [
        ActivityEvent::CallbacksAttached {
            request_id: "attach".into(),
            callbacks: vec![Destination {
                target: CallbackTarget::Nexus {
                    url: url.to_owned(),
                    header,
                },
                links: Vec::new(),
            }],
            max_callbacks: 1,
        },
        ActivityEvent::Scheduled,
        ActivityEvent::Terminated {
            reason: String::new(),
            identity: String::new(),
            request_id: "terminate".into(),
        },
    ]
}

/// A start goes over the standalone activities before it takes its shards. The
/// callback of one that had closed is for a run on such a shard.
#[tokio::test]
async fn a_start_delivers_the_callback_of_an_activity_at_its_first_attempt() {
    for node in [Node::Listener, Node::Embedded] {
        let repository = repository();
        let store = InMemoryStore::clone(&repository.inner);
        let (caller, mut headers) = waiting_caller(&store, 1).await;
        let components = Arc::new(InMemoryChasmNodeStore::new());
        let before = earlier_engine(&components);
        let state = ActivityState {
            start_to_close_nanos: 1_000_000_000,
            ..Default::default()
        };
        let events = closed_with_callback(headers.remove(0));
        let key = store_activity(&before, "activity", state, &events).await;

        let any = "127.0.0.1:0".parse().expect("an address");
        let stack = start(
            node,
            any,
            single_attempt_config(),
            Arc::clone(&repository),
            components,
        )
        .await
        .expect("the node starts");
        let callback = tried_callback(&before, &key).await;
        assert_eq!(callback, (WireCallbackState::Succeeded, 1), "{node:?}");
        assert_eq!(open_operations(&store, caller).await, 0, "{node:?}");
        stop(stack).await;
    }
}

/// The loops that write in the background, each by what [`Work`] has for it.
const LOOPS: [&str; 8] = [
    "a deleted namespace",
    "a schedule that nobody drives",
    "a batch that nobody works",
    "a worker controller without its version",
    "an activity past its timeout",
    "an activity that no list shows",
    "an undelivered callback",
    "the expired origin of a task",
];

/// Something to do for the first pass of every one of [`LOOPS`].
struct Work {
    stores: Stores,
    store: InMemoryStore,
    activities: Arc<ChasmEngine>,
    timed_out: ExecutionKey,
    unlisted: ExecutionKey,
    undelivered: ExecutionKey,
    deleted: NamespaceId,
    origin: WorkerTaskProvenance,
}

impl Work {
    /// Leave it in `store` and in stores of its own, as an earlier process did.
    async fn left_in(store: &InMemoryStore) -> Self {
        let now = OffsetDateTime::now_utc();
        let controllers = Arc::new(InMemoryWorkerComputeRepository::default());
        let stores = Stores {
            controllers: Some(Arc::clone(&controllers)),
            ..Stores::default()
        };

        let activities = earlier_engine(&stores.components);
        let overdue = ActivityState {
            schedule_to_close_nanos: 1,
            ..Default::default()
        };
        let any = ActivityState::default;
        let scheduled = [ActivityEvent::Scheduled];
        let timed_out = store_activity(&activities, "timed-out", overdue, &scheduled).await;
        let unlisted = store_activity(&activities, "unlisted", any(), &scheduled).await;
        let (_, mut headers) = waiting_caller(store, 1).await;
        let closed = closed_with_callback(headers.remove(0));
        let undelivered = store_activity(&activities, "undelivered", any(), &closed).await;

        let deleted = NamespaceId::new();
        store
            .create_namespace(StoredNamespace {
                namespace_id: deleted,
                name: "deleted".into(),
                description: String::new(),
                owner_email: String::new(),
                data: BTreeMap::new(),
                is_global: false,
                visibility_enabled: true,
                state: NamespaceState::Deleted,
                deletion: Some(NamespaceDeletion {
                    delay: time::Duration::ZERO,
                    remove_after: None,
                }),
                retention: time::Duration::DAY,
                revision: 0,
            })
            .await
            .expect("the namespace is stored");

        store_schedule(store).await;
        give_up_batch(store).await;

        let version = ControllerInstanceKey {
            namespace_id: DEFAULT_NAMESPACE_ID,
            deployment_name: DeploymentId("deployment".into()),
            build_id: BuildId("build".into()),
        };
        let controller = WorkerComputeControllerRecord {
            format_version: WORKER_COMPUTE_RECORD_FORMAT_VERSION,
            key: version.clone(),
            namespace_name: "default".into(),
            revision: 0,
            lifecycle: WorkerComputeControllerLifecycle::Active,
            slot: None,
            owner: None,
            owner_epoch: 0,
            lease_until: None,
            groups: BTreeMap::new(),
            next_metrics_poll_at: None,
            reconciled_at: now,
            provider_check: None,
        };
        controllers
            .admit_controller(controller, 1, now)
            .await
            .expect("the controller is stored");

        let origin = WorkerTaskProvenance {
            token_digest: [1; 32],
            origin: WorkerTaskOrigin {
                namespace_id: DEFAULT_NAMESPACE_ID,
                normal_task_queue: TaskQueueName("queue".into()),
                task_class: WorkerTaskClass::Workflow,
                deployment: version.deployment_name,
                build_id: version.build_id,
            },
            expires_at: now - time::Duration::HOUR,
            created_at: now - time::Duration::DAY,
        };
        store.put(origin.clone()).await.expect("it is stored");
        Self {
            stores,
            store: store.clone(),
            activities,
            timed_out,
            unlisted,
            undelivered,
            deleted,
            origin,
        }
    }

    /// Those of [`LOOPS`] that have done theirs.
    async fn begun(&self) -> Vec<&'static str> {
        let deleted = self.store.load_namespace_by_id(self.deleted).await;
        let deletion = deleted.expect("the store reads").map(|it| it.deletion);
        let name = ScheduleName {
            namespace_id: DEFAULT_NAMESPACE_ID,
            schedule_id: SCHEDULE.to_owned(),
        };
        let ScheduleLoad::Found(schedule) =
            (self.store.load_schedule(&name).await).expect("the store reads")
        else {
            panic!("the schedule is gone");
        };
        let batch = self.store.load_batch_operation(&given_up_batch()).await;
        let controllers = self.stores.controllers.as_ref().expect("the controllers");
        let controllers = controllers.list_controllers(DEFAULT_NAMESPACE_ID).await;
        let controllers = controllers.expect("the store reads");
        let timed_out = stored_activity(&self.activities, &self.timed_out).await;
        let unlisted = RunKey(self.unlisted.run_id.parse().expect("a UUID"));
        let undelivered = stored_activity(&self.activities, &self.undelivered).await;
        // The store refuses it while it has another under the same digest. Once
        // that is gone it takes this one, which lasts for as long as the test.
        let next_origin = WorkerTaskProvenance {
            expires_at: self.origin.expires_at + time::Duration::DAY,
            ..self.origin.clone()
        };
        let done = [
            deletion.is_none_or(|it| it.is_some_and(|it| it.remove_after.is_some())),
            // Each claim counts one up.
            schedule.head.lease.epoch > 0,
            batch.expect("the store reads").is_none(),
            controllers[0].lifecycle == WorkerComputeControllerLifecycle::Inactive,
            timed_out.status() == ActivityStatus::TimedOut,
            self.stores.visibility.get_row(unlisted).await.is_some(),
            undelivered.callbacks[0].attempt > 0,
            self.store.put(next_origin).await.is_ok(),
        ];
        let begun = LOOPS.into_iter().zip(done);
        begun
            .filter_map(|(name, done)| done.then_some(name))
            .collect()
    }

    /// [`Self::begun`], once that is all of them or half a minute has passed.
    async fn begun_in_time(&self) -> Vec<&'static str> {
        let all = async {
            while self.begun().await.len() < LOOPS.len() {
                tokio::task::yield_now().await;
            }
        };
        let _ = tokio::time::timeout(Duration::from_secs(30), all).await;
        self.begun().await
    }
}

fn given_up_batch() -> BatchOperationKey {
    BatchOperationKey {
        namespace_id: NamespaceId(Uuid::from_u128(1)),
        job_id: "given-up".into(),
    }
}

/// Leave [`given_up_batch`] as a node does that stops while it works it. Its namespace is
/// gone, so whoever looks for abandoned batches removes it.
async fn give_up_batch(store: &InMemoryStore) {
    let owner = "earlier".to_owned();
    let new = NewBatchOperation {
        key: given_up_batch(),
        owner: owner.clone(),
        request: StoredBatchRequest {
            start_request: Vec::new(),
            identity: String::new(),
            principal: None,
        },
        record: BatchOperationRecord {
            incarnation: Uuid::new_v4(),
            operation_type: BatchOperationType::Cancel,
            state: BatchOperationState::Running,
            start_time: OffsetDateTime::now_utc(),
            close_time: None,
            total: None,
            completed: 0,
            failed: 0,
            cursor: BatchCursor::default(),
            stop: None,
        },
    };
    let created = store.create_batch_operation(&new).await;
    let BatchOperationCreate::Created(row) = created.expect("the store writes") else {
        panic!("the job exists");
    };
    let claim = LeaseClaim {
        owner,
        epoch: row.lease.epoch,
    };
    let release = LeaseAfterWrite::Release;
    let released = store
        .commit_batch_operation(&row.version(), &claim, &row.record, release)
        .await;
    released
        .expect("the store writes")
        .applied()
        .expect("it holds the lease");
}

/// The ID of the schedule that [`store_schedule`] leaves.
const SCHEDULE: &str = "undriven";

/// Leave a schedule that no node drives, so the next look for schedules claims it.
/// It may start nothing.
async fn store_schedule(store: &InMemoryStore) {
    let schedule = ScheduleEntry {
        schedule_id: ScheduleId(SCHEDULE.into()),
        namespace_id: DEFAULT_NAMESPACE_ID,
        namespace: "default".into(),
        spec: Default::default(),
        action: ScheduleAction {
            start_workflow: Some(StartWorkflowAction {
                workflow_id: WorkflowId("workflow".into()),
                workflow_type: WorkflowType("type".into()),
                task_queue: TaskQueueName("queue".into()),
                input: Payloads::default(),
                header: None,
                workflow_execution_timeout: None,
                workflow_run_timeout: None,
                workflow_task_timeout: None,
                retry_policy: None,
                memo: Default::default(),
                search_attributes: Default::default(),
                search_attribute_clears: Default::default(),
                user_metadata: None,
                priority: None,
            }),
            described: None,
        },
        policies: Default::default(),
        state: ScheduleState {
            limited_actions: true,
            ..Default::default()
        },
        info: ScheduleInfo::new(OffsetDateTime::UNIX_EPOCH),
        memo: Default::default(),
        search_attributes: Default::default(),
        last_completion_result: None,
        continued_failure: None,
        conflict_token: Vec::new(),
    };
    let tasks = RuntimeShutdownHandle::new();
    ScheduleStore::new(Arc::new(store.clone()), "nobody", false, tasks)
        .create(schedule)
        .await
        .expect("a new schedule");
}

/// Until the recording a process of an earlier release may be serving on the
/// store, and it may take long to go.
#[tokio::test]
async fn background_work_waits_for_the_recording() {
    for node in [Node::Listener, Node::Embedded] {
        let repository = repository();
        let work = Work::left_in(&repository.inner).await;
        let mut config = single_attempt_config();
        config.policy.worker_compute.enabled = true;
        let (asked, go_on) = repository.pause_preparation();
        let starting = tokio::spawn(start_with(
            node,
            "127.0.0.1:0".parse().expect("an address"),
            config,
            Arc::clone(&repository),
            work.stores.clone(),
            AloneStart::default(),
        ));
        asked.await.expect("the node comes to record");
        let_time_pass(Duration::from_secs(60), 60).await;
        assert_eq!(work.begun().await, [""; 0], "{node:?}");

        go_on.send(()).expect("the node waits");
        let stack = starting
            .await
            .expect("the start doesn't panic")
            .expect("the node starts");
        assert_eq!(work.begun_in_time().await, LOOPS, "{node:?}");
        stop(stack).await;
    }
}

/// A successor that can't record builds again later on the same connections. A
/// loop left from the first build would write under the claim of the second, so
/// the build waits for its loops. The runtime's lanes end right after it.
#[tokio::test]
async fn a_build_that_a_successor_gives_up_leaves_no_loop() {
    let any = "127.0.0.1:0".parse().expect("an address");
    let repository = repository();
    let work = Work::left_in(&repository.inner).await;
    repository.refuse_as_held_by("an-engine");
    let mut config = single_attempt_config();
    config.policy.worker_compute.enabled = true;
    config.runtime.successor = true;
    let start = AloneStart::default();
    let build = || {
        start_with(
            Node::Listener,
            any,
            config.clone(),
            Arc::clone(&repository),
            work.stores.clone(),
            start.clone(),
        )
    };

    let tasks = || {
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    };
    let before = tasks();
    let error = build().await.expect_err("it doesn't wait");
    assert_eq!(other_holder(&error), Some("an-engine"), "{error:#}");
    start.end_build().await.expect("each of its loops ends");
    let_others_run().await;
    assert_eq!(tasks(), before);
    assert_eq!(work.begun().await, [""; 0]);

    let stack = build().await.expect("nobody holds the claim any more");
    assert_eq!(work.begun_in_time().await, LOOPS);
    stop(stack).await;
}

/// 0.9.1 can release its claim an instant before it lets go of the callback
/// address. A successor on the same host waits that long. Any other start tells
/// its operator at once.
#[tokio::test(start_paused = true)]
async fn a_callback_address_freed_late_is_found() {
    let any = "127.0.0.1:0".parse().expect("an address");
    let old_process = || {
        let old = TcpListener::bind("127.0.0.1:0").expect("a loopback port");
        let callbacks = old.local_addr().expect("its address");
        (old, callbacks)
    };
    let successor = async || {
        let alone = AloneStart::default();
        alone.listen(any, SHARDS).await.expect("a loopback port");
        alone
    };
    // Returns the seconds as well.
    let start = async |callbacks, alone, repository| {
        let config = standalone_config(callbacks);
        let began = tokio::time::Instant::now();
        let stores = Stores::default();
        let built = start_with(Node::Listener, any, config, repository, stores, alone).await;
        (built, began.elapsed().as_secs())
    };

    let (old, callbacks) = old_process();
    let ends = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_secs(2)).await;
        drop(old);
    });
    let (built, seconds) = start(callbacks, successor().await, repository()).await;
    let stack = built.expect("the address is free by then");
    assert_eq!(seconds, 2);
    ends.await.expect("no panic");
    stop(stack).await;

    for (alone, wanted) in [(successor().await, 5), (AloneStart::default(), 0)] {
        let ((_old, callbacks), repository) = (old_process(), repository());
        let (built, seconds) = start(callbacks, alone, Arc::clone(&repository)).await;
        let error = format!("{:#}", built.expect_err("the address stays taken"));
        assert!(error.contains(&callbacks.to_string()), "{error}");
        assert_eq!(seconds, wanted, "{error}");
        assert_eq!(repository.preparations.load(Ordering::SeqCst), 0);
    }
}

fn creation_of(name: &str, target: endpoint_target::Variant) -> CreateNexusEndpointRequest {
    CreateNexusEndpointRequest {
        spec: Some(EndpointSpec {
            name: name.into(),
            description: None,
            target: Some(EndpointTarget {
                variant: Some(target),
            }),
        }),
    }
}

/// The store keeps the endpoints, so the next node on it has them.
#[tokio::test]
async fn a_nexus_endpoint_outlives_the_node_that_made_it() {
    let repository = repository();
    let begin = async || {
        let any = "127.0.0.1:0".parse().expect("an address");
        let config = single_attempt_config();
        let built = start(
            Node::Listener,
            any,
            config,
            repository.clone(),
            Arc::default(),
        );
        let stack = built.await.expect("the node starts");
        let ConstructedStack::Network((_, bound, ..)) = &stack else {
            panic!("a node with a listener");
        };
        let client = OperatorServiceClient::connect(format!("http://{bound}")).await;
        (stack, client.expect("the node accepts"))
    };

    let (stack, mut client) = begin().await;
    let target = endpoint_target::Variant::External(endpoint_target::External {
        url: "https://payments.test".into(),
    });
    let creation = creation_of("payments", target);
    let created = client.create_nexus_endpoint(creation.clone()).await;
    let created = created.expect("the name is free").into_inner().endpoint;
    let id = created.as_ref().expect("the new endpoint").id.clone();
    drop(client);
    stop(stack).await;

    let (stack, mut client) = begin().await;
    let read = client.get_nexus_endpoint(GetNexusEndpointRequest { id });
    let read = read.await.expect("the endpoint is there").into_inner();
    assert_eq!(read.endpoint, created);
    let again = client.create_nexus_endpoint(creation).await;
    let again = again.expect_err("the name is taken");
    assert_eq!(again.code(), tonic::Code::AlreadyExists);
    drop(client);
    stop(stack).await;
}

/// What a client reads about a run's two Nexus operations: the state of the first
/// one's start and that of the second one's cancellation, each with the reason if
/// the node holds it back.
async fn start_and_cancellation(
    client: &mut WorkflowServiceClient<Channel>,
    workflow: &str,
) -> [(i32, String); 2] {
    let request = DescribeWorkflowExecutionRequest {
        namespace: "default".into(),
        execution: Some(WorkflowExecution {
            workflow_id: workflow.into(),
            run_id: String::new(),
        }),
    };
    let described = client.describe_workflow_execution(request).await;
    let mut operations = described
        .expect("its description")
        .into_inner()
        .pending_nexus_operations;
    operations.sort_by_key(|operation| operation.scheduled_event_id);
    let [first, second] = <[_; 2]>::try_from(operations).expect("two operations");
    let cancellation = second.cancellation_info.expect("it is to be canceled");
    [
        (first.state, first.blocked_reason),
        (cancellation.state, cancellation.blocked_reason),
    ]
}

/// 0.9.1 ran alone and had the endpoint in its memory. What it leaves behind waits
/// where everybody can see it, until an operator has created the endpoint again.
#[tokio::test]
async fn operations_of_the_release_before_wait_visibly_for_their_endpoint() {
    let clock = tokio_store_clock();
    let store = InMemoryStore::with_shard_count(SHARDS)
        .with_clock(Arc::clone(&clock))
        .with_shared_forms(SharedFormsHandle::new(SharedForms::Previous));
    store.make_previous_store().await;
    let now = clock.now();
    let begun = StartRequest {
        now,
        ..start_on(CALLER)
    };
    let workflow = begun.workflow_id.0.clone();
    let caller = calling(&store, begun, 2).await;
    let operation = caller.pending_nexus_operations["operation-1"].clone();
    let caller = accept(&store, caller, &operation, now).await;
    let scheduled_event_id = operation.scheduled_event_id;
    let cancel = WorkflowCommand::CancelNexusOperation { scheduled_event_id };
    let run = decide(&store, caller, vec![cancel], now).await.run_key;

    let stores = Stores {
        clock: Some(clock),
        ..Stores::default()
    };
    let built = start_with(
        Node::Listener,
        "127.0.0.1:0".parse().expect("an address"),
        single_attempt_config(),
        Arc::new(Repository::new(Arc::new(store.clone()))),
        stores,
        AloneStart::default(),
    );
    let stack = built.await.expect("the node starts");
    let ConstructedStack::Network((_, bound, ..)) = &stack else {
        panic!("a node with a listener");
    };
    let node = format!("http://{bound}");
    let operator = OperatorServiceClient::connect(node.clone()).await;
    let mut operator = operator.expect("the node accepts");
    let mut client = WorkflowServiceClient::connect(node)
        .await
        .expect("the node accepts");

    let held = [
        PendingNexusOperationState::Blocked as i32,
        NexusOperationCancellationState::Blocked as i32,
    ]
    .map(|state| (state, "endpoint not registered".to_owned()));
    settled(async || {
        let shown = start_and_cancellation(&mut client, &workflow).await;
        (shown == held).then_some(())
    })
    .await;
    settled(async || {
        let upgrade = store.upgrade_rows().await.expect("the store reads");
        upgrade.finished.then_some(())
    })
    .await;
    let waiting = stored(&store, run).await;
    let_time_pass(Duration::from_secs(1), 100).await;
    assert_eq!(start_and_cancellation(&mut client, &workflow).await, held);
    assert_eq!(stored(&store, run).await, waiting);

    let target = endpoint_target::Variant::Worker(endpoint_target::Worker {
        namespace: "default".into(),
        task_queue: "handlers".into(),
    });
    let created = operator.create_nexus_endpoint(creation_of("endpoint", target));
    created.await.expect("the name is free");
    let mut seconds = 0;
    while start_and_cancellation(&mut client, &workflow).await == held {
        assert!(seconds <= 30, "they still wait");
        let_time_pass(Duration::from_secs(1), 1).await;
        seconds += 1;
    }
    // A worker gets both, and nothing holds them any more.
    for _ in 0..2 {
        let mut poll = tonic::Request::new(PollNexusTaskQueueRequest {
            namespace: "default".into(),
            task_queue: Some(TaskQueue {
                name: "handlers".into(),
                ..Default::default()
            }),
            identity: "handler".into(),
            ..Default::default()
        });
        poll.set_timeout(Duration::from_secs(30));
        let task = client.poll_nexus_task_queue(poll).await;
        let task = task.expect("the poll is answered").into_inner();
        assert!(!task.task_token.is_empty());
    }
    let free = [
        PendingNexusOperationState::Scheduled as i32,
        NexusOperationCancellationState::Scheduled as i32,
    ]
    .map(|state| (state, String::new()));
    assert_eq!(start_and_cancellation(&mut client, &workflow).await, free);
    drop((client, operator));
    stop(stack).await;
}

/// A node with a controller shares the store with other nodes at any time, so
/// its background work has nothing to wait for, not even its first shard.
#[tokio::test]
async fn a_fleet_node_begins_its_background_work_at_once() {
    let controller = Controller::start().await;
    let directory = tempfile::tempdir().expect("a directory");
    let directory = directory.path().canonicalize().expect("its real path");
    let repository = repository();
    let work = Work::left_in(&repository.inner).await;
    let mut config = with_single_attempts(node_config(&controller, &directory));
    config.policy.worker_compute.enabled = true;
    let stack = start_with(
        Node::Fleet,
        "127.0.0.1:0".parse().expect("an address"),
        config,
        Arc::clone(&repository),
        work.stores.clone(),
        AloneStart::default(),
    )
    .await
    .expect("the node starts");
    assert_eq!(work.begun_in_time().await, LOOPS);
    assert_eq!(repository.preparations.load(Ordering::SeqCst), 0);
    stop(stack).await;
}

/// All three work on runs of any shard, and what they do for one that isn't
/// recovered would only fail. The other loops begin with the recording.
#[tokio::test]
async fn deletions_schedules_and_batches_wait_for_each_shard() {
    let repository = repository();
    let work = Work::left_in(&repository.inner).await;
    let recovery = repository.hold_takes(TakeCall::Recover, ShardId(SHARDS - 1));
    let mut config = single_attempt_config();
    config.policy.worker_compute.enabled = true;
    let stack = start_with(
        Node::Listener,
        "127.0.0.1:0".parse().expect("an address"),
        config,
        Arc::clone(&repository),
        work.stores.clone(),
        AloneStart::default(),
    )
    .await
    .expect("the node starts");
    let [_deletions, _schedules, _batches, others @ ..] = LOOPS;
    settled(async || (work.begun().await.len() >= others.len()).then_some(())).await;
    let_an_answer_take_long().await;
    assert_eq!(work.begun().await, others);

    recovery.send_replace(true);
    assert_eq!(work.begun_in_time().await, LOOPS);
    stop(stack).await;
}
