//! What the stop of a node does to its clients' calls, its background work and
//! its claim on the store, and in which order.
//!
//! The nodes are those that `tokeirad` and the embedded engine build, on an
//! in-memory store. Clients reach them through pipes in memory or in process, so
//! the tests run on a paused clock: it moves only once nobody has anything left
//! to do, and then to the next timer.

use std::{collections::BTreeMap, convert::Infallible, io, sync::atomic::Ordering};

use hyper_util::rt::TokioIo;
use prost::Message;
use tokeira_proto::{
    common::{ActivityType, Payloads, WorkflowExecution, WorkflowType},
    enums::{
        CommandType, PendingActivityState, PendingWorkflowTaskState, TaskQueueKind,
        UpdateWorkflowExecutionLifecycleStage,
    },
    public::temporal::api::{
        command::v1::{
            Command, ScheduleActivityTaskCommandAttributes,
            command::Attributes as CommandAttributes,
        },
        update::v1::{Input, Meta, Request as UpdateRequest, UpdateRef, WaitPolicy},
    },
    taskqueue::TaskQueue,
    workflowservice::{
        DescribeActivityExecutionRequest, DescribeActivityExecutionResponse,
        DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse,
        ExecuteMultiOperationRequest, ExecuteMultiOperationResponse,
        GetWorkflowExecutionHistoryRequest, GetWorkflowExecutionHistoryResponse,
        PollActivityExecutionRequest, PollActivityExecutionResponse, PollActivityTaskQueueRequest,
        PollActivityTaskQueueResponse, PollNexusTaskQueueRequest, PollNexusTaskQueueResponse,
        PollWorkflowExecutionUpdateRequest, PollWorkflowExecutionUpdateResponse,
        PollWorkflowTaskQueueRequest, PollWorkflowTaskQueueResponse,
        RequestCancelWorkflowExecutionRequest, RequestCancelWorkflowExecutionResponse,
        RespondActivityTaskCompletedByIdRequest, RespondActivityTaskCompletedByIdResponse,
        RespondWorkflowTaskCompletedRequest, RespondWorkflowTaskCompletedResponse,
        SignalWorkflowExecutionRequest, SignalWorkflowExecutionResponse,
        StartActivityExecutionRequest, StartActivityExecutionResponse,
        StartWorkflowExecutionRequest, StartWorkflowExecutionResponse,
        TerminateWorkflowExecutionRequest, TerminateWorkflowExecutionResponse,
        UpdateWorkflowExecutionRequest, UpdateWorkflowExecutionResponse,
        execute_multi_operation_request::{self, operation::Operation},
    },
};
use tokeira_storage::{
    InMemoryStore,
    dsql::{DsqlConnectionDirector, OwnershipAdmissionGate, OwnershipAdmissionState},
    tokio_store_clock,
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, IncarnationId, RunId, RunKey, WorkflowId};
use tokio::{
    io::{AsyncWriteExt as _, DuplexStream, duplex},
    sync::mpsc,
    time::{Instant, sleep},
};
use tonic::{
    Code,
    client::Grpc,
    codegen::http::uri::PathAndQuery,
    transport::{Channel, Endpoint},
};
use tonic_prost::ProstCodec;
use tower::service_fn;
use uuid::Uuid;

use super::*;
use crate::{
    ChasmExtensions, ConstructedStack, EmbeddedOwnership, EmbeddedShutdownCoordinator, Engine,
    EngineStartupReport, InProcessGrpcRequest, NodeTransport, StackTransport, TemporalEndpoint,
    build_in_memory_stack,
    listener::ListenerRegistry,
    membership_stop_tests::{Log, OpenCall},
    node_claim::test_row::TestRow,
    peer::delivery_harness::Repository,
    start_order_tests::{Node, repository, standalone_config, start},
};

const NAMESPACE: &str = "default";
const WORKFLOW: &str = "waited-for";
const SERVICE: &str = "temporal.api.workflowservice.v1.WorkflowService";
/// Within it, on the paused clock, every call has come as far as its wait.
const SETTLED: Duration = Duration::from_secs(1);
/// The deadline that Temporal's Go SDK gives a task poll.
const CALLER_WAITS: Duration = Duration::from_secs(70);

/// A node that `tokeirad` would build, reached through pipes.
struct PipedNode {
    stop: ServerStop,
    server: JoinHandle<Result<()>>,
    background: CancellationToken,
    membership: MembershipStop,
    incoming: mpsc::Sender<DuplexStream>,
}

impl PipedNode {
    async fn start() -> Self {
        let (incoming, accepted) = mpsc::channel(8);
        let mut config = tokeira_config::TokeiraConfig::default();
        config.infrastructure.placement.node_port = Some(7233);
        let stack = build_in_memory_stack(
            StackTransport::Provided {
                transport: NodeTransport {
                    incoming: accepted,
                    peers: Arc::new(|_| unreachable!("the node is on its own")),
                    controller: None,
                },
                node_id: IncarnationId::new(),
            },
            Arc::new(config),
            InMemoryStore::default(),
            false,
            ChasmExtensions::default(),
            None,
            tokio_store_clock(),
        )
        .await
        .expect("the node starts");
        let ConstructedStack::Network((server, _, stop, background, _, _, membership, _)) = stack
        else {
            panic!("a node with a listener");
        };
        Self {
            stop,
            server,
            background,
            membership,
            incoming,
        }
    }

    async fn connect(&self) -> Channel {
        let incoming = self.incoming.clone();
        let connector = service_fn(move |_: http::Uri| {
            let incoming = incoming.clone();
            async move {
                let (client, server) = duplex(64 * 1024);
                incoming
                    .send(server)
                    .await
                    .map_err(|_| io::Error::from(io::ErrorKind::ConnectionRefused))?;
                Ok::<_, io::Error>(TokioIo::new(client))
            }
        });
        Endpoint::from_static("http://node")
            .connect_with_connector(connector)
            .await
            .expect("the node accepts")
    }

    async fn stop(self) -> Stopped {
        self.stop
            .run(self.server, self.membership, None, &self.background)
            .await
    }
}

type Answer<Resp> = JoinHandle<Result<Resp, Status>>;

fn call<Req, Resp>(channel: &Channel, rpc: &'static str, request: Req) -> Answer<Resp>
where
    Req: Message + 'static,
    Resp: Message + Default + 'static,
{
    let mut client = Grpc::new(channel.clone());
    tokio::spawn(async move {
        client
            .ready()
            .await
            .map_err(|error| Status::from_error(error.into()))?;
        let path = PathAndQuery::try_from(format!("/{SERVICE}/{rpc}")).expect("a path");
        let mut request = tonic::Request::new(request);
        request.set_timeout(CALLER_WAITS);
        client
            .unary(request, path, ProstCodec::default())
            .await
            .map(tonic::Response::into_inner)
    })
}

fn queue(name: &str) -> Option<TaskQueue> {
    Some(TaskQueue {
        name: name.to_owned(),
        ..Default::default()
    })
}

fn execution(workflow_id: &str) -> Option<WorkflowExecution> {
    Some(WorkflowExecution {
        workflow_id: workflow_id.to_owned(),
        run_id: String::new(),
    })
}

fn start_workflow(workflow_id: &str, task_queue: &str) -> StartWorkflowExecutionRequest {
    StartWorkflowExecutionRequest {
        namespace: NAMESPACE.to_owned(),
        workflow_id: workflow_id.to_owned(),
        workflow_type: Some(WorkflowType {
            name: "Waits".to_owned(),
        }),
        task_queue: queue(task_queue),
        request_id: format!("start-{workflow_id}"),
        ..Default::default()
    }
}

fn poll_workflow(task_queue: &str) -> PollWorkflowTaskQueueRequest {
    PollWorkflowTaskQueueRequest {
        namespace: NAMESPACE.to_owned(),
        task_queue: queue(task_queue),
        identity: "worker".to_owned(),
        ..Default::default()
    }
}

fn poll_activity(task_queue: &str) -> PollActivityTaskQueueRequest {
    PollActivityTaskQueueRequest {
        namespace: NAMESPACE.to_owned(),
        task_queue: queue(task_queue),
        identity: "worker".to_owned(),
        ..Default::default()
    }
}

fn signal() -> SignalWorkflowExecutionRequest {
    SignalWorkflowExecutionRequest {
        namespace: NAMESPACE.to_owned(),
        workflow_execution: execution(WORKFLOW),
        signal_name: "go".to_owned(),
        request_id: "signal".to_owned(),
        ..Default::default()
    }
}

fn accepted() -> Option<WaitPolicy> {
    Some(WaitPolicy {
        lifecycle_stage: UpdateWorkflowExecutionLifecycleStage::Accepted as i32,
    })
}

fn update(update_id: &str) -> UpdateWorkflowExecutionRequest {
    UpdateWorkflowExecutionRequest {
        namespace: NAMESPACE.to_owned(),
        workflow_execution: execution(WORKFLOW),
        wait_policy: accepted(),
        request: Some(UpdateRequest {
            meta: Some(Meta {
                update_id: update_id.to_owned(),
                identity: "caller".to_owned(),
            }),
            input: Some(Input {
                name: "change".to_owned(),
                args: Some(Payloads::default()),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// What a caller gets, in a form that can be compared.
type Seen = Result<String, (Code, String)>;

fn see<Resp: std::fmt::Debug + Send + 'static>(answer: Answer<Resp>) -> JoinHandle<Seen> {
    tokio::spawn(async move {
        match answer.await.expect("the caller isn't cancelled") {
            Ok(answer) => Ok(format!("{answer:?}")),
            Err(status) => Err((status.code(), status.message().to_owned())),
        }
    })
}

/// Everything that a client can wait for on a node whose workflow and activity
/// have no worker.
struct Waits {
    history: Vec<u8>,
    activity: String,
    description: Vec<u8>,
}

impl Waits {
    async fn prepare(channel: &Channel) -> Self {
        let started: Answer<StartWorkflowExecutionResponse> = call(
            channel,
            "StartWorkflowExecution",
            start_workflow(WORKFLOW, "unserved"),
        );
        started.await.expect("a caller").expect("it starts");
        // The one that others poll for has to be there.
        let _known: Answer<UpdateWorkflowExecutionResponse> =
            call(channel, "UpdateWorkflowExecution", update("known"));
        sleep(SETTLED).await;
        let history: Answer<GetWorkflowExecutionHistoryResponse> = call(
            channel,
            "GetWorkflowExecutionHistory",
            Self::next_history(Vec::new()),
        );
        let history = history.await.expect("a caller").expect("its history");
        let started: Answer<StartActivityExecutionResponse> = call(
            channel,
            "StartActivityExecution",
            StartActivityExecutionRequest {
                namespace: NAMESPACE.to_owned(),
                activity_id: "standalone".to_owned(),
                request_id: "standalone".to_owned(),
                activity_type: Some(ActivityType {
                    name: "Waits".to_owned(),
                }),
                task_queue: queue("unserved"),
                start_to_close_timeout: Some(prost_types::Duration {
                    seconds: 10,
                    nanos: 0,
                }),
                ..Default::default()
            },
        );
        let activity = started.await.expect("a caller").expect("it starts").run_id;
        let described: Answer<DescribeActivityExecutionResponse> = call(
            channel,
            "DescribeActivityExecution",
            Self::next_description(&activity, Vec::new()),
        );
        let described = described.await.expect("a caller").expect("its description");
        assert!(!history.next_page_token.is_empty() && !described.long_poll_token.is_empty());
        Self {
            history: history.next_page_token,
            activity,
            description: described.long_poll_token,
        }
    }

    fn next_history(next_page_token: Vec<u8>) -> GetWorkflowExecutionHistoryRequest {
        GetWorkflowExecutionHistoryRequest {
            namespace: NAMESPACE.to_owned(),
            execution: execution(WORKFLOW),
            wait_new_event: true,
            next_page_token,
            ..Default::default()
        }
    }

    fn next_description(
        activity_run: &str,
        long_poll_token: Vec<u8>,
    ) -> DescribeActivityExecutionRequest {
        DescribeActivityExecutionRequest {
            namespace: NAMESPACE.to_owned(),
            activity_id: "standalone".to_owned(),
            run_id: activity_run.to_owned(),
            long_poll_token,
            ..Default::default()
        }
    }

    /// Every call that only waits. Its client asks again after an empty answer.
    fn begin(&self, channel: &Channel) -> BTreeMap<&'static str, JoinHandle<Seen>> {
        let sticky = PollWorkflowTaskQueueRequest {
            task_queue: Some(TaskQueue {
                name: "sticky".to_owned(),
                kind: TaskQueueKind::Sticky as i32,
                normal_name: "idle".to_owned(),
            }),
            ..poll_workflow("sticky")
        };
        BTreeMap::from([
            (
                "a workflow poll",
                see::<PollWorkflowTaskQueueResponse>(call(
                    channel,
                    "PollWorkflowTaskQueue",
                    poll_workflow("idle"),
                )),
            ),
            (
                "a sticky workflow poll",
                see::<PollWorkflowTaskQueueResponse>(call(
                    channel,
                    "PollWorkflowTaskQueue",
                    sticky,
                )),
            ),
            (
                "an activity poll",
                see::<PollActivityTaskQueueResponse>(call(
                    channel,
                    "PollActivityTaskQueue",
                    poll_activity("idle"),
                )),
            ),
            (
                "a Nexus poll",
                see::<PollNexusTaskQueueResponse>(call(
                    channel,
                    "PollNexusTaskQueue",
                    PollNexusTaskQueueRequest {
                        namespace: NAMESPACE.to_owned(),
                        task_queue: queue("idle"),
                        identity: "worker".to_owned(),
                        ..Default::default()
                    },
                )),
            ),
            (
                "a history poll",
                see::<GetWorkflowExecutionHistoryResponse>(call(
                    channel,
                    "GetWorkflowExecutionHistory",
                    Self::next_history(self.history.clone()),
                )),
            ),
            (
                "a poll for an update",
                see::<PollWorkflowExecutionUpdateResponse>(call(
                    channel,
                    "PollWorkflowExecutionUpdate",
                    PollWorkflowExecutionUpdateRequest {
                        namespace: NAMESPACE.to_owned(),
                        update_ref: Some(UpdateRef {
                            workflow_execution: execution(WORKFLOW),
                            update_id: "known".to_owned(),
                        }),
                        identity: "caller".to_owned(),
                        wait_policy: accepted(),
                    },
                )),
            ),
            (
                "a poll for an activity's outcome",
                see::<PollActivityExecutionResponse>(call(
                    channel,
                    "PollActivityExecution",
                    PollActivityExecutionRequest {
                        namespace: NAMESPACE.to_owned(),
                        activity_id: "standalone".to_owned(),
                        run_id: self.activity.clone(),
                    },
                )),
            ),
            (
                "a poll for an activity's next state",
                see::<DescribeActivityExecutionResponse>(call(
                    channel,
                    "DescribeActivityExecution",
                    Self::next_description(&self.activity, self.description.clone()),
                )),
            ),
            (
                "an update that waits for its worker",
                see::<UpdateWorkflowExecutionResponse>(call(
                    channel,
                    "UpdateWorkflowExecution",
                    update("waited-for"),
                )),
            ),
        ])
    }
}

async fn answers(calls: BTreeMap<&'static str, JoinHandle<Seen>>) -> BTreeMap<&'static str, Seen> {
    let mut answers = BTreeMap::new();
    for (name, call) in calls {
        answers.insert(name, call.await.expect("no panic"));
    }
    answers
}

#[tokio::test(start_paused = true)]
async fn a_stop_ends_every_open_poll() {
    let node = PipedNode::start().await;
    let channel = node.connect().await;
    let waits = Waits::prepare(&channel).await;
    let of_its_own_time = answers(waits.begin(&channel)).await;
    for (name, answer) in &of_its_own_time {
        assert!(answer.is_ok(), "{name}: {answer:?}");
    }

    let calls = waits.begin(&channel);
    sleep(SETTLED).await;
    for (name, call) in &calls {
        assert!(!call.is_finished(), "{name} is still waiting");
    }
    let began = Instant::now();
    let stopped = node.stop().await;
    assert_eq!(answers(calls).await, of_its_own_time);
    assert!(began.elapsed() < SETTLED, "took {:?}", began.elapsed());
    stopped.server.expect("the server stops cleanly");
}

#[tokio::test(start_paused = true)]
async fn a_poll_after_the_stop_is_refused() {
    let node = PipedNode::start().await;
    let channel = node.connect().await;
    let waits = Waits::prepare(&channel).await;
    let refused = |answers: BTreeMap<&'static str, Seen>| {
        for (name, answer) in answers {
            assert!(
                matches!(answer, Err((Code::Unavailable, _))),
                "{name}: {answer:?}"
            );
        }
    };

    // On a connection whose client doesn't know yet that the node stops.
    node.stop.waits.end().await;
    let began = Instant::now();
    let mut late = waits.begin(&channel);
    late.insert(
        "an update that starts its workflow",
        see::<ExecuteMultiOperationResponse>(call(
            &channel,
            "ExecuteMultiOperation",
            ExecuteMultiOperationRequest {
                namespace: NAMESPACE.to_owned(),
                operations: [
                    Operation::StartWorkflow(start_workflow("another", "unserved")),
                    Operation::UpdateWorkflow(UpdateWorkflowExecutionRequest {
                        workflow_execution: execution("another"),
                        ..update("first")
                    }),
                ]
                .map(|operation| execute_multi_operation_request::Operation {
                    operation: Some(operation),
                })
                .into(),
                ..Default::default()
            },
        )),
    );
    refused(answers(late).await);
    assert!(began.elapsed() < SETTLED, "took {:?}", began.elapsed());
    // And once the client has been told.
    node.stop().await.server.expect("it stops cleanly");
    refused(answers(waits.begin(&channel)).await);

    let engine = Engine::start().await.expect("the engine starts");
    let endpoint = engine.endpoint();
    let coordinator = engine
        .shutdown_coordinator
        .as_ref()
        .expect("nobody has shut it down");
    let deadline = std::time::Instant::now() + CALLER_WAITS;
    assert!(coordinator.end_calls(&engine.listeners, deadline).await);
    for _ in 0..2 {
        let refused: Result<PollWorkflowTaskQueueResponse, _> =
            in_process(&endpoint, "PollWorkflowTaskQueue", poll_workflow("idle")).await;
        assert_eq!(
            refused.expect_err("nobody is served").code(),
            Code::Unavailable
        );
        assert!(endpoint.is_shutdown());
    }
    engine.shutdown().await.expect("it shuts down cleanly");
}

#[tokio::test(start_paused = true)]
async fn a_stop_waits_five_seconds_for_a_call() {
    let log = Log::start();
    let node = PipedNode::start().await;
    let call = OpenCall::on(node.connect().await).await;

    let began = Instant::now();
    let stopped = node.stop().await;
    assert_eq!(began.elapsed(), Duration::from_secs(5));
    stopped.server.expect("a call that is left is no failure");
    let dropped = call
        .answer
        .await
        .expect("no panic")
        .expect_err("the call never ended");
    assert_eq!(dropped.code(), Code::Unavailable, "{dropped:?}");

    let log = log.of("open_calls=");
    let [line] = &log[..] else {
        panic!("one line: {log:?}");
    };
    assert!(line.contains("open_calls=1 "), "{line}");
}

/// The server waits for the end of each connection too, and a client that has
/// gone silent never answers its farewell. No caller sees a call fail then.
#[tokio::test(start_paused = true)]
async fn a_silent_client_is_no_open_call() {
    let log = Log::start();
    let node = PipedNode::start().await;
    let (mut client, server) = duplex(64 * 1024);
    node.incoming.send(server).await.expect("the node accepts");
    let empty_settings = b"\0\0\0\x04\0\0\0\0\0";
    let greeting = [b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n", &empty_settings[..]].concat();
    client.write_all(&greeting).await.expect("an open pipe");
    sleep(SETTLED).await;

    let began = Instant::now();
    let stopped = node.stop().await;
    let waited = REQUEST_DRAIN_TIMEOUT + SERVER_CLOSE_TIMEOUT;
    assert_eq!(began.elapsed(), waited);
    stopped.server.expect("a silent client is no failure");
    drop(client);
    let log = log.of("calls were still open");
    assert!(log.is_empty(), "{log:?}");
}

fn open_gate() -> OwnershipAdmissionGate {
    OwnershipAdmissionGate::new(OwnershipAdmissionState::Open)
}

/// A loop that is stopped by its token may be in the middle of a commit. It must
/// not be dropped there: its place in the gate would be free at once, and the
/// database would still run the commit.
#[tokio::test(start_paused = true)]
async fn background_work_finishes_its_statement_before_the_release() {
    let (row, gate) = (TestRow::default(), open_gate());
    let claim = row.claim(&gate);
    let accepting = CancellationToken::new();
    let background = CancellationToken::new();
    let work = tokio::spawn({
        let (row, gate, background) = (row.clone(), gate.clone(), background.clone());
        async move {
            let committing = async {
                let statement = gate.admit().expect("the node is serving");
                sleep(Duration::from_secs(2)).await;
                row.note("commit");
                drop(statement);
                std::future::pending::<()>().await;
            };
            tokio::select! {
                () = committing => {}
                () = background.cancelled() => row.note("cancellation"),
            }
        }
    });
    let server = tokio::spawn({
        let accepting = accepting.clone();
        async move {
            accepting.cancelled().await;
            Ok(())
        }
    });
    let storage = NodeStorage {
        director: DsqlConnectionDirector::unconnected_for_tests(),
        claim: Some(claim),
    };
    sleep(SETTLED).await;

    let stopped = ServerStop::without_calls(accepting)
        .run(
            server,
            MembershipStop::default(),
            Some(storage),
            &background,
        )
        .await;
    stopped.server.expect("the server ends");
    stopped.claim.expect("the claim is given back");
    work.await.expect("the loop ends");
    assert_eq!(row.events(), ["commit", "release", "cancellation"]);
}

#[tokio::test]
async fn a_dropped_call_is_told_that_the_node_stops() {
    let request = |grpc: bool| {
        let mut request = Request::builder().uri("/anything");
        if grpc {
            request = request.header(CONTENT_TYPE, "application/grpc");
        }
        request.body(Body::empty()).expect("a request")
    };
    let calls = OpenCalls::new(CancellationToken::new(), "stopping");
    let mut parked = calls.layer(service_fn(|_: Request<Body>| {
        std::future::pending::<Result<Response<Body>, Infallible>>()
    }));
    let mut answered = calls.layer(service_fn(|_: Request<Body>| {
        std::future::ready(Ok::<_, Infallible>(Response::new(Body::empty())))
    }));

    let open = [true, false].map(|grpc| parked.call(request(grpc)));
    let answered_in_time = answered.call(request(true));
    assert_eq!(calls.count(), 3);
    calls.drop_all();
    let answer = answered_in_time.await.expect("no error");
    assert!(answer.headers().get("grpc-status").is_none());
    for (grpc, call) in [true, false].into_iter().zip(open) {
        let late = answered.call(request(grpc));
        for told in [call.await, late.await] {
            let told = told.expect("no error");
            if grpc {
                assert_eq!(told.headers()["grpc-status"], "14");
            } else {
                assert_eq!(told.status(), StatusCode::SERVICE_UNAVAILABLE);
            }
        }
    }
    assert_eq!(calls.count(), 0);
}

async fn in_process<Req, Resp>(
    endpoint: &TemporalEndpoint,
    rpc: &'static str,
    request: Req,
) -> Result<Resp, Status>
where
    Req: Message,
    Resp: Message + Default,
{
    let timeout = format!("{}S", CALLER_WAITS.as_secs());
    let answer = endpoint
        .call(InProcessGrpcRequest {
            service: SERVICE.to_owned(),
            rpc: rpc.to_owned(),
            headers: http::HeaderMap::from_iter([(
                http::HeaderName::from_static("grpc-timeout"),
                http::HeaderValue::try_from(timeout).expect("a header value"),
            )]),
            proto: request.encode_to_vec().into(),
        })
        .await?;
    Ok(Resp::decode(answer.proto.as_slice()).expect("the engine's own encoding"))
}

fn spawn_in_process<Req, Resp>(engine: &Engine, rpc: &'static str, request: Req) -> Answer<Resp>
where
    Req: Message + 'static,
    Resp: Message + Default + 'static,
{
    let endpoint = engine.endpoint();
    tokio::spawn(async move { in_process(&endpoint, rpc, request).await })
}

/// The embedded engine on `repository`, as on a DSQL store that `ownership`
/// holds.
async fn engine_on(
    repository: &Arc<Repository<InMemoryStore>>,
    ownership: Option<EmbeddedOwnership>,
) -> Engine {
    let any = "127.0.0.1:0".parse().expect("an address");
    let stack = start(
        Node::Embedded,
        any,
        standalone_config(any),
        Arc::clone(repository),
        Arc::default(),
    )
    .await
    .expect("the engine starts");
    let ConstructedStack::Embedded(stack) = stack else {
        panic!("an engine without a listener");
    };
    stack.engine_tasks.close_registration();
    Engine {
        start_limit: stack.start_limit,
        component_visibility_store: stack.component_visibility_store,
        chasm_engine: stack.chasm_engine,
        registry: stack.registry,
        endpoint: TemporalEndpoint {
            service: stack.service.clone(),
            shutdown: stack.background_cancel.clone(),
        },
        background_cancel: stack.background_cancel,
        log_broadcast: stack.log_broadcast,
        snapshot_policy: None,
        recovery_task: stack.recovery_task,
        startup_report: EngineStartupReport::in_memory(),
        shutdown_coordinator: Some(EmbeddedShutdownCoordinator {
            service: stack.service,
            call_waits: stack.call_waits,
            runtime_tasks: stack.runtime_tasks,
            engine_tasks: stack.engine_tasks,
            shard_cleanup: stack.shard_cleanup,
            director: None,
            ownership,
        }),
        listeners: ListenerRegistry::default(),
    }
}

/// Start the workflow of these tests on `engine`, and name its run.
async fn started(engine: &Engine) -> RunKey {
    let started: StartWorkflowExecutionResponse = in_process(
        &engine.endpoint(),
        "StartWorkflowExecution",
        start_workflow(WORKFLOW, "unserved"),
    )
    .await
    .expect("it starts");
    RunKey::derive(
        DEFAULT_NAMESPACE_ID,
        &WorkflowId(WORKFLOW.to_owned()),
        RunId(Uuid::parse_str(&started.run_id).expect("a run id")),
    )
}

#[tokio::test(start_paused = true)]
async fn an_embedded_shutdown_lets_a_commit_finish() {
    let (row, gate) = (TestRow::default(), open_gate());
    let repository = repository();
    let ownership = EmbeddedOwnership {
        claim: row.claim(&gate),
        gate: gate.clone(),
    };
    let engine = engine_on(&repository, Some(ownership)).await;
    let (committing, go_on) = repository.pause_commit(started(&engine).await);
    let signalled: Answer<SignalWorkflowExecutionResponse> =
        spawn_in_process(&engine, "SignalWorkflowExecution", signal());
    committing.await.expect("the signal comes to its commit");
    let statement = gate.admit().expect("the engine is serving");
    let commit = tokio::spawn({
        let row = row.clone();
        async move {
            sleep(Duration::from_secs(2)).await;
            row.note("commit");
            drop(statement);
            go_on.send(()).expect("the signal waits for its commit");
        }
    });

    engine.shutdown().await.expect("no cleanup fails");
    signalled
        .await
        .expect("the caller isn't cancelled")
        .expect("the caller learns that its signal was taken");
    commit.await.expect("no panic");
    assert_eq!(row.events(), ["commit", "release"]);
}

/// The same through a listener. Its sockets are real, so the commit ends once
/// the shutdown is seen to have begun, and not after a time.
#[tokio::test]
async fn an_embedded_shutdown_lets_a_listeners_commit_finish() {
    let (row, gate) = (TestRow::default(), open_gate());
    let repository = repository();
    let ownership = EmbeddedOwnership {
        claim: row.claim(&gate),
        gate: gate.clone(),
    };
    let engine = engine_on(&repository, Some(ownership)).await;
    let any = "127.0.0.1:0".parse().expect("an address");
    let listener = engine.listen(any).await.expect("a loopback port");
    let channel = Endpoint::from_shared(format!("http://{}", listener.bound_addr()))
        .expect("the listener's address")
        .connect()
        .await
        .expect("the listener accepts");
    let (committing, go_on) = repository.pause_commit(started(&engine).await);
    let signalled: Answer<SignalWorkflowExecutionResponse> =
        call(&channel, "SignalWorkflowExecution", signal());
    committing.await.expect("the signal comes to its commit");
    let statement = gate.admit().expect("the engine is serving");
    let commit = tokio::spawn({
        let (row, endpoint) = (row.clone(), engine.endpoint());
        async move {
            while !endpoint.is_shutdown() {
                tokio::task::yield_now().await;
            }
            row.note("commit");
            drop(statement);
            go_on.send(()).expect("the signal waits for its commit");
        }
    });

    engine.shutdown().await.expect("no cleanup fails");
    signalled
        .await
        .expect("the caller isn't cancelled")
        .expect("the caller learns that its signal was taken");
    commit.await.expect("no panic");
    assert_eq!(row.events(), ["commit", "release"]);
}

/// The store refuses every statement once the node's gate is closed. A client
/// tries again after UNAVAILABLE, and finds the next node.
#[tokio::test(start_paused = true)]
async fn a_refused_statement_is_unavailable() {
    let repository = repository();
    let engine = engine_on(&repository, None).await;
    started(&engine).await;
    let endpoint = engine.endpoint();
    let task: PollWorkflowTaskQueueResponse = in_process(
        &endpoint,
        "PollWorkflowTaskQueue",
        poll_workflow("unserved"),
    )
    .await
    .expect("the workflow's first task");
    assert!(!task.task_token.is_empty());

    repository.closed.store(true, Ordering::SeqCst);
    let refused = BTreeMap::from([
        (
            "a start",
            see::<StartWorkflowExecutionResponse>(spawn_in_process(
                &engine,
                "StartWorkflowExecution",
                start_workflow("another", "unserved"),
            )),
        ),
        (
            "a signal",
            see::<SignalWorkflowExecutionResponse>(spawn_in_process(
                &engine,
                "SignalWorkflowExecution",
                signal(),
            )),
        ),
        (
            "a completed task",
            see::<RespondWorkflowTaskCompletedResponse>(spawn_in_process(
                &engine,
                "RespondWorkflowTaskCompleted",
                RespondWorkflowTaskCompletedRequest {
                    namespace: NAMESPACE.to_owned(),
                    identity: "worker".to_owned(),
                    task_token: task.task_token,
                    ..Default::default()
                },
            )),
        ),
        (
            "a completed activity",
            see::<RespondActivityTaskCompletedByIdResponse>(spawn_in_process(
                &engine,
                "RespondActivityTaskCompletedById",
                RespondActivityTaskCompletedByIdRequest {
                    namespace: NAMESPACE.to_owned(),
                    identity: "worker".to_owned(),
                    workflow_id: WORKFLOW.to_owned(),
                    activity_id: "any".to_owned(),
                    ..Default::default()
                },
            )),
        ),
        (
            "a cancellation",
            see::<RequestCancelWorkflowExecutionResponse>(spawn_in_process(
                &engine,
                "RequestCancelWorkflowExecution",
                RequestCancelWorkflowExecutionRequest {
                    namespace: NAMESPACE.to_owned(),
                    workflow_execution: execution(WORKFLOW),
                    ..Default::default()
                },
            )),
        ),
        (
            "a termination",
            see::<TerminateWorkflowExecutionResponse>(spawn_in_process(
                &engine,
                "TerminateWorkflowExecution",
                TerminateWorkflowExecutionRequest {
                    namespace: NAMESPACE.to_owned(),
                    workflow_execution: execution(WORKFLOW),
                    ..Default::default()
                },
            )),
        ),
        (
            "an update",
            see::<UpdateWorkflowExecutionResponse>(spawn_in_process(
                &engine,
                "UpdateWorkflowExecution",
                update("refused"),
            )),
        ),
        (
            "a description",
            see::<DescribeWorkflowExecutionResponse>(spawn_in_process(
                &engine,
                "DescribeWorkflowExecution",
                describe(),
            )),
        ),
        (
            "a history",
            see::<GetWorkflowExecutionHistoryResponse>(spawn_in_process(
                &engine,
                "GetWorkflowExecutionHistory",
                GetWorkflowExecutionHistoryRequest {
                    namespace: NAMESPACE.to_owned(),
                    execution: execution(WORKFLOW),
                    ..Default::default()
                },
            )),
        ),
    ]);
    let wrong: BTreeMap<_, _> = answers(refused)
        .await
        .into_iter()
        .filter(|(_, answer)| !matches!(answer, Err((Code::Unavailable, _))))
        .collect();
    assert_eq!(wrong, BTreeMap::new());
}

fn describe() -> DescribeWorkflowExecutionRequest {
    DescribeWorkflowExecutionRequest {
        namespace: NAMESPACE.to_owned(),
        execution: execution(WORKFLOW),
    }
}

/// What a worker is waiting for when the node stops.
#[derive(Clone, Copy, Debug)]
enum Matched {
    WorkflowTask,
    ActivityTask,
}

impl Matched {
    /// Have a task of the kind matched with a waiting poll, and stop after
    /// `turns` of the other tasks. Returns whether the poll had its answer by
    /// then, whether that was a task, and whether the store has it as started.
    async fn stopped_after(self, turns: usize) -> (bool, bool, bool) {
        let repository = repository();
        let engine = engine_on(&repository, None).await;
        let endpoint = engine.endpoint();
        let first_task = match self {
            Self::WorkflowTask => None,
            Self::ActivityTask => {
                started(&engine).await;
                let task: PollWorkflowTaskQueueResponse = in_process(
                    &endpoint,
                    "PollWorkflowTaskQueue",
                    poll_workflow("unserved"),
                )
                .await
                .expect("the workflow's first task");
                Some(task.task_token)
            }
        };
        let poll = match self {
            Self::WorkflowTask => {
                let poll: Answer<PollWorkflowTaskQueueResponse> =
                    spawn_in_process(&engine, "PollWorkflowTaskQueue", poll_workflow("unserved"));
                tokio::spawn(
                    async move { poll.await.expect("no panic").map(|task| task.task_token) },
                )
            }
            Self::ActivityTask => {
                let poll: Answer<PollActivityTaskQueueResponse> =
                    spawn_in_process(&engine, "PollActivityTaskQueue", poll_activity("unserved"));
                tokio::spawn(
                    async move { poll.await.expect("no panic").map(|task| task.task_token) },
                )
            }
        };
        sleep(SETTLED).await;
        assert!(!poll.is_finished(), "{self:?}: the poll waits");

        repository.turns.store(1, Ordering::SeqCst);
        let scheduled = tokio::spawn({
            let endpoint = endpoint.clone();
            async move {
                match first_task {
                    None => in_process::<_, StartWorkflowExecutionResponse>(
                        &endpoint,
                        "StartWorkflowExecution",
                        start_workflow(WORKFLOW, "unserved"),
                    )
                    .await
                    .map(|_| ()),
                    Some(task_token) => in_process::<_, RespondWorkflowTaskCompletedResponse>(
                        &endpoint,
                        "RespondWorkflowTaskCompleted",
                        schedule_activity(task_token),
                    )
                    .await
                    .map(|_| ()),
                }
            }
        });
        for _ in 0..turns {
            tokio::task::yield_now().await;
        }
        let answered = poll.is_finished();
        let coordinator = engine
            .shutdown_coordinator
            .as_ref()
            .expect("nobody has shut it down");
        coordinator.call_waits.end().await;
        let token = poll
            .await
            .expect("no panic")
            .unwrap_or_else(|status| panic!("{self:?} after {turns} turns: {status:?}"));
        scheduled
            .await
            .expect("no panic")
            .expect("a stop doesn't refuse the call that schedules it");

        let described: DescribeWorkflowExecutionResponse =
            in_process(&endpoint, "DescribeWorkflowExecution", describe())
                .await
                .expect("its description");
        let started = match self {
            Self::WorkflowTask => {
                described
                    .pending_workflow_task
                    .expect("its first task is pending")
                    .state
                    == PendingWorkflowTaskState::Started as i32
            }
            Self::ActivityTask => {
                described.pending_activities[0].state == PendingActivityState::Started as i32
            }
        };
        engine.shutdown().await.expect("it shuts down cleanly");
        (answered, !token.is_empty(), started)
    }
}

fn schedule_activity(task_token: Vec<u8>) -> RespondWorkflowTaskCompletedRequest {
    let seconds = |seconds| Some(prost_types::Duration { seconds, nanos: 0 });
    RespondWorkflowTaskCompletedRequest {
        namespace: NAMESPACE.to_owned(),
        identity: "worker".to_owned(),
        task_token,
        commands: vec![Command {
            command_type: CommandType::ScheduleActivityTask as i32,
            attributes: Some(CommandAttributes::ScheduleActivityTaskCommandAttributes(
                ScheduleActivityTaskCommandAttributes {
                    activity_id: "scheduled".to_owned(),
                    activity_type: Some(ActivityType {
                        name: "Waits".to_owned(),
                    }),
                    task_queue: queue("unserved"),
                    schedule_to_close_timeout: seconds(120),
                    start_to_close_timeout: seconds(60),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }],
        ..Default::default()
    }
}

/// Whatever the stop meets on the way from a task to the worker that waits for
/// it, a task that the store has as started is one that the worker has. One that
/// isn't started is offered again by the node that has the run next.
#[tokio::test(start_paused = true)]
async fn a_task_matched_during_the_stop_is_delivered() {
    for matched in [Matched::WorkflowTask, Matched::ActivityTask] {
        let (mut delivered, mut left) = (0, 0);
        for turns in 0.. {
            assert!(turns < 1_000, "{matched:?}: the poll is never answered");
            let (answered, has_task, started) = matched.stopped_after(turns).await;
            assert_eq!(
                has_task, started,
                "{matched:?} after {turns} turns: the worker has it, and the store says started"
            );
            if answered {
                assert!(has_task, "{matched:?}: a poll that nothing stopped");
                break;
            }
            if has_task {
                delivered += 1;
            } else {
                left += 1;
            }
        }
        assert!(
            delivered > 0 && left > 0,
            "{matched:?}: the stop came before and after the match: {left} and {delivered}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn an_unreleased_claim_ends_the_process() {
    let gate = open_gate();
    let _statement = gate.admit().unwrap();
    let row = TestRow::default();
    let storage = NodeStorage {
        director: DsqlConnectionDirector::unconnected_for_tests(),
        claim: Some(row.claim(&gate)),
    };
    let stopped = ServerStop::without_calls(CancellationToken::new())
        .run(
            tokio::spawn(async { Ok(()) }),
            MembershipStop::default(),
            Some(storage),
            &CancellationToken::new(),
        )
        .await;
    assert!(stopped.claim.unwrap_err().is::<crate::node_claim::Loss>());
    assert!(row.events().is_empty());
}

/// How a process that serves comes to its end, and what goes on in it then.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum End {
    /// It is told to stop.
    Stop,
    /// Another process asks for its claim.
    Handover,
    /// It is told to stop while the calls of its handover end.
    StopInTheDrain,
    /// It is told to stop while the tasks of the stack that handed over end.
    StopInTheJoin,
    /// A client doesn't close its connection at the handover, and a task of the
    /// stack takes [`JOIN`].
    SlowHandover,
}

const JOIN: Duration = Duration::from_secs(3);

/// Serve under the claim on `row` until `end`. Returns what serving came to and
/// when, with the claim's gate.
async fn drain_as(
    start: &crate::AloneStart,
    end: End,
    readiness: &crate::observability::TokeiradReadiness,
    row: &TestRow,
) -> (Result<Option<Instant>>, Instant, OwnershipAdmissionGate) {
    let gate = open_gate();
    start.recorded(0);
    let mut storage = Some(NodeStorage {
        director: DsqlConnectionDirector::unconnected_for_tests(),
        claim: Some(row.for_start(&gate, Some(start), None)),
    });
    row.request(Some("new"));
    let accepting = CancellationToken::new();
    let background = CancellationToken::new();
    let tasks = crate::RuntimeShutdownHandle::new();
    if end != End::Stop {
        start.builds([tasks.clone(), crate::RuntimeShutdownHandle::new()]);
        let (ending, stop) = (tasks.cancellation_token(), start.stop().clone());
        drop(tasks.spawn(async move {
            ending.cancelled().await;
            match end {
                End::StopInTheJoin => stop.cancel(),
                End::SlowHandover => sleep(JOIN).await,
                End::Stop | End::Handover | End::StopInTheDrain => {}
            }
        }));
    }
    let waits = CallWaits {
        edge: LongPollGate::new(None),
        end_polls: Arc::new({
            let (row, accepting, gate) = (row.clone(), accepting.clone(), gate.clone());
            move || {
                assert!(accepting.is_cancelled());
                assert!(gate.admit().is_ok());
                row.note("polls");
                Box::pin(std::future::ready(()))
            }
        }),
    };
    let drivers = crate::RuntimeShutdownHandle::new();
    let server_stop = ServerStop::new(
        accepting.clone(),
        waits,
        OpenCalls::new(CancellationToken::new(), "stop"),
        drivers.clone(),
        None,
    );
    let server = tokio::spawn({
        let (row, stop) = (row.clone(), start.stop().clone());
        async move {
            accepting.cancelled().await;
            row.note("calls");
            // The last call creates a batch, whose lease has to be given up as well.
            let created = row.clone();
            drop(drivers.spawn(async move {
                sleep(Duration::from_millis(1)).await;
                created.note("drivers");
            }));
            match end {
                End::StopInTheDrain => stop.cancel(),
                End::SlowHandover => std::future::pending().await,
                End::Stop | End::Handover | End::StopInTheJoin => {}
            }
            Ok(())
        }
    });
    let stack = (
        server,
        "127.0.0.1:0".parse().unwrap(),
        server_stop,
        background.clone(),
        tokio::sync::broadcast::channel(1).0,
        None,
        MembershipStop::default(),
        None,
    );
    if end == End::Stop {
        start.stop().cancel();
    }
    let serving = crate::serve_stack(start, readiness, None, stack, &mut storage);
    // The next renewal, all of the drain, and the claim's end without an answer.
    let served = tokio::time::timeout(Duration::from_secs(100), serving)
        .await
        .expect("the next renewal ends service");
    let ended = Instant::now();
    assert!(background.is_cancelled());
    assert!(gate.admit().is_err());
    // Only a process that goes on has to wait for them.
    if matches!(served, Ok(Some(_))) {
        assert_eq!(tasks.remaining_tasks(), 0);
    }
    if let Some(storage) = storage {
        storage.close().await;
    }
    (served, ended, gate)
}

#[tokio::test(start_paused = true)]
async fn a_handover_is_the_same_stop() {
    for (end, goes_on) in [
        (End::Stop, false),
        (End::Handover, true),
        (End::StopInTheDrain, false),
        // The loop around this looks at the signal once more.
        (End::StopInTheJoin, true),
    ] {
        let (start, row) = (crate::AloneStart::default(), TestRow::default());
        let readiness = crate::observability::TokeiradReadiness::new();
        let (served, ..) = drain_as(&start, end, &readiness, &row).await;
        assert_eq!(served.unwrap().is_some(), goes_on, "{end:?}");
        assert_eq!(
            row.events(),
            ["polls", "calls", "drivers", "release"],
            "{end:?}"
        );
        assert_eq!(start.stop().is_cancelled(), end != End::Handover);
    }
}

/// While the store doesn't answer, no lease can be given up. The drivers of schedules and
/// batches then get what the calls have left of their time, and the stop goes on.
#[tokio::test(start_paused = true)]
async fn drivers_that_wait_for_the_store_get_no_time_of_their_own() {
    for calls_end in [true, false] {
        let waits = CallWaits {
            edge: LongPollGate::new(None),
            end_polls: Arc::new(|| Box::pin(std::future::ready(()))),
        };
        let drivers = crate::RuntimeShutdownHandle::new();
        drop(drivers.spawn(std::future::pending::<()>()));
        let stop = ServerStop::new(
            CancellationToken::new(),
            waits,
            OpenCalls::new(CancellationToken::new(), "stop"),
            drivers,
            None,
        );
        let server = tokio::spawn(async move {
            if !calls_end {
                std::future::pending::<()>().await;
            }
            Ok(())
        });
        let begun = Instant::now();
        let background = CancellationToken::new();
        let drain = stop.drain(server, MembershipStop::default(), None, &background);
        let (_, went_on) = drain.await;
        let late = (went_on - begun).abs_diff(REQUEST_DRAIN_TIMEOUT);
        // The two clocks that the wait is counted on differ by a little.
        assert!(late < Duration::from_millis(100), "{calls_end}: {late:?}");
    }
}

/// The next process then has to wait until the claim has expired. A process that
/// stood by meanwhile, or took the store back, would hide that.
#[tokio::test(start_paused = true)]
async fn a_handover_without_a_release_ends_the_process() {
    let row = TestRow::unreachable();
    let start = crate::AloneStart::default();
    let readiness = crate::observability::TokeiradReadiness::new();
    let (served, ..) = drain_as(&start, End::Handover, &readiness, &row).await;
    let error = served.unwrap_err();
    assert_eq!(
        error.downcast_ref(),
        Some(&crate::node_claim::Loss::Unreleased)
    );
    let error = error.to_string();
    assert!(
        error.starts_with("this process couldn't give up its hold on the store"),
        "{error}"
    );
    assert_eq!(row.events(), ["polls", "calls", "drivers"]);
}

/// A slow end of the old stack doesn't keep the store free for longer.
#[tokio::test(start_paused = true)]
async fn the_wait_for_a_successor_begins_with_the_release() {
    let (start, row) = (crate::AloneStart::default(), TestRow::default());
    let readiness = crate::observability::TokeiradReadiness::new();
    let (served, ended, _) = drain_as(&start, End::SlowHandover, &readiness, &row).await;
    let released = served.unwrap().expect("nobody stops it");
    assert_eq!(ended - released, SERVER_CLOSE_TIMEOUT + JOIN);
}

#[tokio::test(start_paused = true)]
async fn a_late_successor_costs_one_gap_more() {
    let old = crate::AloneStart::default();
    let readiness = crate::observability::TokeiradReadiness::new();
    let row = TestRow::default();
    let (released, _, previous) = drain_as(&old, End::Handover, &readiness, &row).await;
    let released = released.unwrap().unwrap();
    let addr = "127.0.0.1:7233".parse().unwrap();
    let returning = old.after_handover(released, addr, 1);
    let row = TestRow::default();
    let (gate, claim) = crate::successor::wait_for_claim(
        &returning,
        |_, _| std::future::ready(Err(anyhow::anyhow!("unexpected request"))),
        || std::future::ready(Ok(tokeira_storage::dsql::ClaimsLook::Free)),
        |_| {
            assert_eq!(released.elapsed(), Duration::from_secs(10));
            assert!(previous.admit().is_err());
            let gate = open_gate();
            let claim = row.for_start(&gate, Some(&returning), None);
            let acquired = crate::node_claim::Attempt::Acquired {
                quiescence_deadline: None,
            };
            std::future::ready(Ok((acquired, Some((gate, claim)))))
        },
        |_| std::future::ready(()),
        || std::future::ready(Ok(())),
    )
    .await
    .unwrap()
    .unwrap();
    let mut storage = Some(NodeStorage {
        director: DsqlConnectionDirector::unconnected_for_tests(),
        claim: Some(claim),
    });
    let node = PipedNode::start().await;
    let channel = node.connect().await;
    let background = node.background.clone();
    let stack = (
        node.server,
        addr,
        node.stop,
        node.background,
        tokio::sync::broadcast::channel(1).0,
        None,
        node.membership,
        None,
    );
    returning.recorded(1);
    let (listening, started) = tokio::sync::oneshot::channel();
    let serving = crate::serve_stack(&returning, &readiness, Some(listening), stack, &mut storage);
    let late = async {
        tokio::time::advance(Duration::from_secs(2)).await;
        assert_eq!(old.owner(), returning.owner());
        row.request(Some("new"));
        assert_eq!(
            crate::upgrade_readiness::tests::readyz(&readiness).await.0,
            StatusCode::SERVICE_UNAVAILABLE
        );
        let mut takes = crate::alone::ShardTakes::all_waiting(1);
        takes.set(crate::ShardId(0), crate::alone::ShardTake::Recovered);
        returning.publish(takes);
        assert_eq!(started.await.unwrap(), addr);
        assert_eq!(
            crate::upgrade_readiness::tests::readyz(&readiness).await.0,
            StatusCode::OK
        );
        assert!(gate.admit().is_ok());
        let answered: Answer<tokeira_proto::workflowservice::GetSystemInfoResponse> = call(
            &channel,
            "GetSystemInfo",
            tokeira_proto::workflowservice::GetSystemInfoRequest::default(),
        );
        answered.await.unwrap().unwrap();
        background.cancelled().await;
    };
    let (second, ()) = tokio::time::timeout(Duration::from_secs(40), async {
        tokio::join!(serving, late)
    })
    .await
    .unwrap();
    assert!(second.unwrap().is_some());
    assert!(gate.admit().is_err());
    assert_eq!(row.events(), ["release"]);
    storage.unwrap().close().await;
}
