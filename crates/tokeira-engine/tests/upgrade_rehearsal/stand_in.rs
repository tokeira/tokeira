//! A fleet for the kit's own tests: several addresses in front of one engine
//! in memory, of which only one takes a call for a shard.
//!
//! It refuses as a fleet does, with the same status and text, and a test says
//! which address owns which shard, when a shard is refused by all, and which
//! call fails once. Calls that carry only a task's token are taken by every
//! address: a real node refuses those too, but the token is the engine's own
//! and says nothing here.

use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard},
    task::{Context as TaskContext, Poll},
    time::Duration,
};

use anyhow::Result;
use bytes::Bytes;
use prost::Message;
use tokeira_config::StartAdmission;
use tokeira_engine::{Engine, InProcessGrpcRequest, TemporalEndpoint, TokeiraConfig};
use tokeira_proto::public::temporal::api::{
    common::v1::WorkflowExecution,
    taskqueue::v1::TaskQueue,
    workflowservice::v1::{
        DescribeNamespaceRequest, DescribeNamespaceResponse, DescribeWorkflowExecutionRequest,
        GetWorkflowExecutionHistoryRequest, PollActivityTaskQueueRequest,
        PollNexusTaskQueueRequest, PollWorkflowTaskQueueRequest, SignalWorkflowExecutionRequest,
        StartWorkflowExecutionRequest, TerminateWorkflowExecutionRequest,
        UpdateWorkflowExecutionRequest,
    },
};
use tokeira_types::{
    NamespaceId, bundle_for_partition, execution_home_bundle, workflow_queue_partition,
};
use tokio::{net::TcpListener, task::JoinSet, time::Instant};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{Status, body::Body};
use uuid::Uuid;

use crate::{
    listener_support::{RawCodec, WORKFLOW_SERVICE},
    texts,
};

const PARTITIONS: u32 = 4;

/// Who owns what, and what is refused.
#[derive(Debug)]
struct Rules {
    /// The address that owns each shard, by its place in the list.
    owners: Vec<usize>,
    /// Shards that every address refuses, and until when.
    refused: BTreeMap<u32, Instant>,
    /// Refuse this shard for so long after its next call of this name was
    /// taken.
    after_next: Vec<(&'static str, u32, Duration)>,
    /// Calls to fail once with INTERNAL, by name.
    broken: Vec<String>,
}

#[derive(Debug)]
struct Shared {
    endpoint: TemporalEndpoint,
    shards: u32,
    addresses: Vec<String>,
    rules: Mutex<Rules>,
    /// The IDs of the namespaces that were asked for.
    namespaces: Mutex<BTreeMap<String, NamespaceId>>,
}

/// Where a call has to go.
enum Home {
    Shard(u32),
    Anywhere,
}

impl Shared {
    fn rules(&self) -> MutexGuard<'_, Rules> {
        self.rules.lock().expect("no panic holds the rules")
    }

    async fn engine<Req: Message, Resp: Message + Default>(
        &self,
        rpc: &str,
        request: &Req,
    ) -> Result<Resp, Status> {
        let answer = self
            .endpoint
            .call(InProcessGrpcRequest {
                service: WORKFLOW_SERVICE.to_owned(),
                rpc: rpc.to_owned(),
                headers: http::HeaderMap::new(),
                proto: request.encode_to_vec().into(),
            })
            .await?;
        Resp::decode(answer.proto.as_slice()).map_err(|error| Status::internal(error.to_string()))
    }

    async fn namespace(&self, name: &str) -> Result<NamespaceId, Status> {
        let known = |shared: &Self| {
            let known = shared.namespaces.lock().expect("no panic holds the names");
            known.get(name).copied()
        };
        if let Some(id) = known(self) {
            return Ok(id);
        }
        let request = DescribeNamespaceRequest {
            namespace: name.to_owned(),
            ..Default::default()
        };
        let answer: DescribeNamespaceResponse = self.engine("DescribeNamespace", &request).await?;
        let id = answer.namespace_info.unwrap_or_default().id;
        let id = Uuid::parse_str(&id).map_err(|error| Status::internal(error.to_string()))?;
        self.namespaces
            .lock()
            .expect("no panic holds the names")
            .insert(name.to_owned(), NamespaceId(id));
        Ok(NamespaceId(id))
    }

    async fn run(
        &self,
        namespace: &str,
        execution: Option<WorkflowExecution>,
    ) -> Result<Home, Status> {
        let id = execution.unwrap_or_default().workflow_id;
        let namespace = self.namespace(namespace).await?;
        let shard = execution_home_bundle(namespace.0.as_bytes(), id.as_bytes(), self.shards);
        Ok(Home::Shard(shard.0))
    }

    async fn queue(&self, namespace: &str, queue: Option<TaskQueue>) -> Result<Home, Status> {
        let namespace = self.namespace(namespace).await?;
        let name = queue.unwrap_or_default().name;
        let partition = workflow_queue_partition(namespace, &name, PARTITIONS);
        Ok(Home::Shard(bundle_for_partition(partition, self.shards).0))
    }

    /// The shard a node would look at for this call.
    async fn home(&self, rpc: &str, body: &Bytes) -> Result<Home, Status> {
        fn read<T: Message + Default>(body: &Bytes) -> Result<T, Status> {
            T::decode(body.clone()).map_err(|error| Status::invalid_argument(error.to_string()))
        }
        match rpc {
            "StartWorkflowExecution" => {
                let call: StartWorkflowExecutionRequest = read(body)?;
                let run = WorkflowExecution {
                    workflow_id: call.workflow_id,
                    ..Default::default()
                };
                self.run(&call.namespace, Some(run)).await
            }
            "SignalWorkflowExecution" => {
                let call: SignalWorkflowExecutionRequest = read(body)?;
                self.run(&call.namespace, call.workflow_execution).await
            }
            "UpdateWorkflowExecution" => {
                let call: UpdateWorkflowExecutionRequest = read(body)?;
                self.run(&call.namespace, call.workflow_execution).await
            }
            "DescribeWorkflowExecution" => {
                let call: DescribeWorkflowExecutionRequest = read(body)?;
                self.run(&call.namespace, call.execution).await
            }
            "GetWorkflowExecutionHistory" => {
                let call: GetWorkflowExecutionHistoryRequest = read(body)?;
                self.run(&call.namespace, call.execution).await
            }
            "TerminateWorkflowExecution" => {
                let call: TerminateWorkflowExecutionRequest = read(body)?;
                self.run(&call.namespace, call.workflow_execution).await
            }
            "PollWorkflowTaskQueue" => {
                let call: PollWorkflowTaskQueueRequest = read(body)?;
                self.queue(&call.namespace, call.task_queue).await
            }
            "PollActivityTaskQueue" => {
                let call: PollActivityTaskQueueRequest = read(body)?;
                self.queue(&call.namespace, call.task_queue).await
            }
            "PollNexusTaskQueue" => {
                let call: PollNexusTaskQueueRequest = read(body)?;
                self.queue(&call.namespace, call.task_queue).await
            }
            _ => Ok(Home::Anywhere),
        }
    }

    async fn answer(
        &self,
        node: usize,
        service: String,
        rpc: String,
        request: tonic::Request<Bytes>,
    ) -> Result<tonic::Response<Bytes>, Status> {
        let (metadata, _, body) = request.into_parts();
        let home = self.home(&rpc, &body).await?;
        if let Home::Shard(shard) = home {
            let rules = self.rules();
            let owner = rules.owners[shard as usize];
            let until = rules.refused.get(&shard);
            if owner != node || until.is_some_and(|until| Instant::now() < *until) {
                let target = &self.addresses[owner];
                return Err(Status::unavailable(texts::owned_elsewhere(target)));
            }
        }
        {
            let mut rules = self.rules();
            if let Some(place) = rules.broken.iter().position(|name| *name == rpc) {
                rules.broken.remove(place);
                // The code of a conflict with a changing schema: the one
                // reason for which such an answer can be excused.
                return Err(Status::internal("broken for this test (OC001)"));
            }
        }
        let answer = self
            .endpoint
            .call(InProcessGrpcRequest {
                service,
                rpc: rpc.clone(),
                headers: metadata.into_headers(),
                proto: body,
            })
            .await?;
        if let Home::Shard(shard) = home {
            let mut rules = self.rules();
            let asked = |(name, next, _): &(&str, u32, Duration)| *name == rpc && *next == shard;
            if let Some(place) = rules.after_next.iter().position(asked) {
                let (_, _, long) = rules.after_next.remove(place);
                rules.refused.insert(shard, Instant::now() + long);
            }
        }
        Ok(tonic::Response::new(answer.proto.into()))
    }
}

/// One address of the fleet.
#[derive(Clone, Debug)]
struct Door {
    shared: Arc<Shared>,
    node: usize,
}

impl tower::Service<http::Request<Body>> for Door {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut TaskContext<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let Self { shared, node } = self.clone();
        let path = request.uri().path().trim_start_matches('/').to_owned();
        Box::pin(async move {
            let (service, rpc) = path.split_once('/').unwrap_or((path.as_str(), ""));
            let (service, rpc) = (service.to_owned(), rpc.to_owned());
            let answer = tower::service_fn(move |request: tonic::Request<Bytes>| {
                let (shared, service, rpc) = (Arc::clone(&shared), service.clone(), rpc.clone());
                async move { shared.answer(node, service, rpc, request).await }
            });
            Ok(tonic::server::Grpc::new(RawCodec)
                .unary(answer, request)
                .await)
        })
    }
}

/// The fleet. It goes when this value does.
#[derive(Debug)]
pub(crate) struct StandIn {
    shared: Arc<Shared>,
    /// Held before the engine, so that the addresses close first.
    _doors: JoinSet<()>,
    _engine: Engine,
}

impl StandIn {
    /// Starts `nodes` addresses that deal out `shards` shards in turn. The
    /// shards are the addresses' own: an engine in memory has a single one, so
    /// it takes whatever they let through.
    pub(crate) async fn start(nodes: usize, shards: u32) -> Result<Self> {
        let mut config = TokeiraConfig::default();
        // The start limit reacts to the load of the machine that runs the
        // tests; these tests are about the kit.
        config.emergency.start_admission = StartAdmission::Off;
        let engine = Engine::start_with_config(config).await?;
        let mut listeners = Vec::new();
        for _ in 0..nodes {
            listeners.push(TcpListener::bind("127.0.0.1:0").await?);
        }
        let addresses = listeners
            .iter()
            .map(|listener| Ok(listener.local_addr()?.to_string()))
            .collect::<Result<Vec<_>>>()?;
        let shared = Arc::new(Shared {
            endpoint: engine.endpoint(),
            shards,
            addresses,
            rules: Mutex::new(Rules {
                owners: (0..shards as usize).map(|shard| shard % nodes).collect(),
                refused: BTreeMap::new(),
                after_next: Vec::new(),
                broken: Vec::new(),
            }),
            namespaces: Mutex::default(),
        });
        let mut doors = JoinSet::new();
        for (node, listener) in listeners.into_iter().enumerate() {
            let door = Door {
                shared: Arc::clone(&shared),
                node,
            };
            doors.spawn(async move {
                tonic::transport::Server::builder()
                    .serve_with_incoming(door, TcpListenerStream::new(listener))
                    .await
                    .expect("the stand-in serves until it is dropped");
            });
        }
        Ok(Self {
            shared,
            _doors: doors,
            _engine: engine,
        })
    }

    pub(crate) fn addresses(&self) -> &[String] {
        &self.shared.addresses
    }

    /// Gives a shard to another address, from the next call on.
    pub(crate) fn give(&self, shard: u32, node: usize) {
        self.shared.rules().owners[shard as usize] = node;
    }

    /// Has every address refuse a shard for `long`, from the moment its next
    /// call of this name is taken. So the silence begins with a call that
    /// counts, and its length doesn't hang on when the test asked for it.
    pub(crate) fn refuse_after_next(&self, rpc: &'static str, shard: u32, long: Duration) {
        self.shared.rules().after_next.push((rpc, shard, long));
    }

    /// Whether every refusal that was asked for is over.
    pub(crate) fn takes_all(&self) -> bool {
        let rules = self.shared.rules();
        let now = Instant::now();
        rules.after_next.is_empty() && rules.refused.values().all(|until| *until < now)
    }

    /// Fails the next call of this name with INTERNAL.
    pub(crate) fn break_next(&self, rpc: &str) {
        self.shared.rules().broken.push(rpc.to_owned());
    }
}
