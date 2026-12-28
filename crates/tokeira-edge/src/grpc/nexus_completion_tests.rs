//! Completions between two nodes on one store. The nodes talk over a real HTTP/2
//! connection in memory, and only one of them has the caller's shard.

use std::{
    io,
    sync::atomic::{AtomicUsize, Ordering},
};

use tokeira_auth::peer::{PeerMaterial, PeerVerifier};
use tokeira_kernel::{
    BasicKernel, Command, HistoryEvent, HistoryEventKind, Kernel as _, Link, LoadedRun,
    PendingNexusOperation, StartRequest,
};
use tokeira_runtime::{
    LaneConfig, NexusCompletionDeps, NexusEndpointRegistry, NoopNexusHttpClient,
    nexus_content_type_header,
};
use tokeira_storage::{CommitResult, InMemoryStore, WriteFence};
use tokeira_types::{
    BundleOwner, DEFAULT_NAMESPACE_ID, Memo, NodeEndpoint, Payloads, PlacementConfig,
    RequestContext, RoutingSnapshot, RunId, SearchAttributes, ShardEpoch, TaskQueueName,
    WorkflowType, execution_home_bundle,
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{
    Code,
    transport::{Server, server::Router},
};

use super::*;
use crate::{
    grpc::{
        outbound_delivery::OutboundDeliveryGrpc,
        peer_transport::{PeerChannel, test_io::ClientIo},
    },
    nexus_callback::handle_nexus_callback_with_start,
};

pub(in crate::grpc) const SHARDS: u32 = 8;
const OPERATION: &str = "operation";
/// The node that a completion reaches, and the one that has the caller's shard.
const HERE: IncarnationId = IncarnationId(Uuid::from_u128(1));
const OWNER: IncarnationId = IncarnationId(Uuid::from_u128(2));

const SUCCEEDED: (&str, &[u8]) = ("succeeded", br#""done""#);
const FAILED: (&str, &[u8]) = (
    "failed",
    br#"{"message":"boom","metadata":{"type":"nexus.OperationError"},"details":{"state":"failed"}}"#,
);
const CANCELED: (&str, &[u8]) = (
    "canceled",
    br#"{"message":"stop","metadata":{"type":"nexus.OperationError"},"details":{"state":"canceled"}}"#,
);
/// Only the node that finds the operation can tell that this failure is malformed.
const MALFORMED: (&str, &[u8]) = (
    "failed",
    br#"{"metadata":{"type":"nexus.HandlerError"},"details":{"encodedAttributes":"!"}}"#,
);

type Node = TokeiraRuntime<InMemoryStore>;

fn node(store: &Arc<InMemoryStore>, name: &str) -> Arc<Node> {
    Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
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
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        SHARDS,
        name.to_owned(),
        format!("{name}:1"),
        false,
        None,
        tokeira_clock::system_clock(),
    ))
}

pub(in crate::grpc) fn endpoint() -> Arc<PeerOfferEndpoint> {
    let material = PeerMaterial::generate().unwrap();
    Arc::new(PeerOfferEndpoint::new(
        PeerVerifier::new(material.profile().clone()).unwrap(),
        material.signer(material.profile()).unwrap(),
    ))
}

pub(in crate::grpc) fn start_request() -> StartRequest {
    let workflow_id = WorkflowId("caller".into());
    let run_id = RunId(Uuid::from_u128(3));
    let now = time::OffsetDateTime::now_utc();
    StartRequest {
        advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
        initiator: None,
        run_key: RunKey::derive(DEFAULT_NAMESPACE_ID, &workflow_id, run_id),
        namespace_id: DEFAULT_NAMESPACE_ID,
        workflow_id,
        run_id,
        workflow_type: WorkflowType("workflow".into()),
        task_queue: TaskQueueName("queue".into()),
        deployment: None,
        build_id: None,
        versioning_override: None,
        workflow_start_delay: None,
        client_cron_schedule: None,
        completion_callbacks: Vec::new(),
        user_metadata: None,
        links: Vec::new(),
        on_conflict_options: None,
        priority: None,
        input: Payloads::default(),
        header: None,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
        workflow_execution_timeout: None,
        workflow_run_timeout: None,
        workflow_task_timeout: time::Duration::seconds(10),
        retry_policy: None,
        conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
        reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
        attempt: 1,
        continued_execution_run_id: None,
        first_execution_run_id: None,
        parent_run_key: None,
        parent_workflow_id: None,
        parent_run_id: None,
        parent_namespace_id: None,
        parent_namespace_name: None,
        parent_initiated_event_id: 0,
        root_workflow_id: None,
        root_run_id: None,
        original_execution_run_id: Some(run_id),
        continued_failure: None,
        last_completion_result: None,
        first_run_started_at: None,
        request: RequestContext::unattributed(now),
        now,
        cron_schedule: None,
        eager_execution_accepted: false,
        reserved_poller_identity: None,
        inherited_versioning_info: None,
    }
}

/// Store a run that waits for an operation, which nobody has reported as started.
async fn waiting_caller(store: &InMemoryStore) -> NexusCompletionToken {
    let start = start_request();
    let token = NexusCompletionToken {
        namespace_id: Some(start.namespace_id),
        workflow_id: Some(start.workflow_id.clone()),
        originator_run_key: start.run_key,
        operation_id: OPERATION.into(),
        scheduled_event_id: 0,
        request_id: OPERATION.into(),
        endpoint: "endpoint".into(),
        service: "service".into(),
        operation: "do".into(),
    };
    let mut stored = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(start))
        .unwrap();
    let run = &mut stored.next_state;
    run.last_event_id += 1;
    let scheduled = HistoryEvent {
        event_id: run.last_event_id,
        happened_at: run.started_at,
        kind: HistoryEventKind::NexusOperationScheduled {
            workflow_task_completed_event_id: 0,
            operation_id: token.operation_id.clone(),
            endpoint: token.endpoint.clone(),
            endpoint_id: String::new(),
            service: token.service.clone(),
            operation: token.operation.clone(),
            input: Payloads::default(),
            nexus_header: Default::default(),
            schedule_to_close_timeout: None,
            schedule_to_start_timeout: None,
            start_to_close_timeout: None,
        },
        event_group_markers: Vec::new(),
        user_metadata: None,
    };
    let pending = PendingNexusOperation {
        delivery_stopped: false,
        operation_id: token.operation_id.clone(),
        scheduled_event_id: scheduled.event_id,
        endpoint: token.endpoint.clone(),
        service: token.service.clone(),
        operation: token.operation.clone(),
        schedule_to_close_timeout: None,
        schedule_to_start_timeout: None,
        start_to_close_timeout: None,
        scheduled_at: scheduled.happened_at,
        started: false,
        started_at: None,
        // The next delivery is an hour away. One that is due would go to an endpoint
        // that doesn't exist and end the operation before its completion comes.
        attempt: 1,
        last_attempt_complete_time: None,
        last_attempt_failure: None,
        next_attempt_at: Some(scheduled.happened_at + time::Duration::hours(1)),
        operation_token: String::new(),
        input: Payloads::default(),
        cancellation: None,
    };
    run.pending_nexus_operations
        .insert(pending.operation_id.clone(), pending);
    let token = NexusCompletionToken {
        scheduled_event_id: scheduled.event_id,
        ..token
    };
    stored.history_events.push(scheduled);
    stored.event_principals.push(None);
    let committed = store
        .commit_transition(token.originator_run_key, stored, WriteFence::Unfenced)
        .await
        .unwrap();
    assert!(matches!(committed, CommitResult::Applied { .. }));
    token
}

struct Fleet {
    store: Arc<InMemoryStore>,
    token: NexusCompletionToken,
    peer: Arc<PeerOfferEndpoint>,
    /// Has the caller's shard.
    owner: Arc<Node>,
}

impl Fleet {
    async fn new() -> Self {
        let store = Arc::new(InMemoryStore::with_shard_count(SHARDS));
        let token = waiting_caller(&store).await;
        let workflow = token.workflow_id.as_ref().unwrap();
        let home = execution_home_bundle(
            DEFAULT_NAMESPACE_ID.0.as_bytes(),
            workflow.0.as_bytes(),
            SHARDS,
        );
        let owner = node(&store, "owner");
        owner.acquire_shard(home).await.unwrap();
        Self {
            store,
            token,
            peer: endpoint(),
            owner,
        }
    }

    /// The service of a node on this fleet's store.
    fn service(&self, node: &Arc<Node>) -> NexusCompletionGrpc {
        NexusCompletionGrpc::new(node.clone(), Some(self.peer.clone()))
    }

    /// Routes that say that `owner` has every shard.
    fn routes(&self, owner: IncarnationId) -> RoutingSnapshot {
        let mut routes = RoutingSnapshot::new(placement());
        for shard in 0..SHARDS {
            let owner = BundleOwner {
                node_id: owner,
                epoch: ShardEpoch(1),
            };
            routes.execution_bundle_owners.insert(ShardId(shard), owner);
        }
        for node in [HERE, OWNER] {
            let address = NodeEndpoint {
                host: "node.invalid".into(),
                port: 7233,
            };
            routes.node_endpoints.insert(node, address);
        }
        routes
    }

    /// A node without shards that knows `routes` and reaches others by `connector`.
    fn here(
        &self,
        routes: RoutingSnapshot,
        connector: PeerConnector,
    ) -> RuntimeAdapter<InMemoryStore> {
        let cache = Arc::new(RoutingCache::new(placement()));
        cache.replace_snapshot(routes);
        let owners = RemoteNexusCompletions::new(HERE, cache, self.peer.clone())
            .with_peer_connector(connector);
        RuntimeAdapter::new(node(&self.store, "here")).with_nexus_completions(owners)
    }

    /// What the run's history has after the event that scheduled the operation.
    async fn recorded(&self) -> Vec<HistoryEvent> {
        self.store
            .read_history(
                self.token.originator_run_key,
                self.token.scheduled_event_id,
                64,
            )
            .await
            .unwrap()
    }
}

pub(in crate::grpc) fn placement() -> PlacementConfig {
    PlacementConfig {
        shard_count: SHARDS,
        bundle_count: SHARDS,
        partition_count: SHARDS,
        hash_version: 1,
    }
}

/// Run `server` in this process, and reach it whatever address is asked for.
fn connect_to(server: Router) -> PeerConnector {
    let (send, receive) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(server.serve_with_incoming(UnboundedReceiverStream::new(receive)));
    Arc::new(move |endpoint| {
        let send = send.clone();
        endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
            let (client, server) = tokio::io::duplex(64 * 1024);
            send.send(Ok::<_, io::Error>(server)).unwrap();
            std::future::ready(Ok::<_, io::Error>(ClientIo(client)))
        }))
    })
}

fn unreachable() -> PeerConnector {
    Arc::new(|endpoint| {
        endpoint.connect_with_connector_lazy(tower::service_fn(|_| {
            std::future::ready(Err::<ClientIo, _>(io::Error::from(
                io::ErrorKind::ConnectionRefused,
            )))
        }))
    })
}

/// A node of an earlier release: it serves its peers, and lacks this service.
fn earlier_release(fleet: &Fleet) -> PeerConnector {
    let outbound = OutboundDeliveryGrpc::new(fleet.owner.clone(), Some(fleet.peer.clone()));
    connect_to(Server::builder().add_service(outbound.into_service()))
}

fn client(connector: PeerConnector) -> NexusCompletionDeliveryClient<PeerChannel> {
    let channel = PeerChannels::with_connector(connector)
        .get("node.invalid:7233")
        .unwrap();
    NexusCompletionDeliveryClient::new(channel)
}

/// An owner of which the test decides what comes back.
struct Owner {
    answer: Answer,
    asked: Arc<AtomicUsize>,
}

enum Answer {
    Own(NexusCompletionGrpc),
    /// The first is lost on its way back.
    LostOnce(NexusCompletionGrpc),
    Outcome(i32),
    Fails(Code),
    Never,
}

#[tonic::async_trait]
impl NexusCompletionDelivery for Owner {
    async fn complete_nexus_operation(
        &self,
        request: Request<wire::CompleteNexusOperationRequest>,
    ) -> Result<Response<wire::CompleteNexusOperationResponse>, Status> {
        let earlier = self.asked.fetch_add(1, Ordering::SeqCst);
        match &self.answer {
            Answer::Own(node) => node.complete_nexus_operation(request).await,
            Answer::LostOnce(node) => {
                let answer = node.complete_nexus_operation(request).await;
                assert!(answer.is_ok(), "{answer:?}");
                if earlier == 0 {
                    return Err(Status::unknown("connection reset"));
                }
                answer
            }
            Answer::Outcome(outcome) => Ok(Response::new(wire::CompleteNexusOperationResponse {
                outcome: *outcome,
                detail: String::new(),
            })),
            Answer::Fails(code) => Err(Status::new(*code, "no answer")),
            Answer::Never => std::future::pending().await,
        }
    }
}

/// Serve `answer`. Returns how to reach it and how often it has been asked.
fn owner_that(fleet: &Fleet, answer: Answer) -> (PeerConnector, Arc<AtomicUsize>) {
    let asked = Arc::<AtomicUsize>::default();
    let owner = Owner {
        answer,
        asked: asked.clone(),
    };
    let service = OfferGate::new(
        NexusCompletionDeliveryServer::new(owner),
        Some(fleet.peer.clone()),
    );
    let connector = connect_to(Server::builder().add_service(service));
    (connector, asked)
}

fn activity_link() -> Link {
    Link::Activity {
        namespace: "handlers".into(),
        activity_id: "activity".into(),
        run_id: "run".into(),
    }
}

fn started_at() -> time::OffsetDateTime {
    time::OffsetDateTime::UNIX_EPOCH + time::Duration::nanoseconds(1_700_000_000_123_456_789)
}

/// Bring a completion to `node`, as its callback address does.
async fn complete(
    node: &dyn WorkflowRuntimeApi,
    token: &NexusCompletionToken,
    (state, body): (&str, &[u8]),
) -> CallbackResponse {
    handle_nexus_callback_with_start(
        node,
        None,
        Some(&token.encode().unwrap()),
        Some("handler-token"),
        Some(state),
        &nexus_content_type_header(Some("application/json")),
        body,
        CallbackStart {
            links: vec![activity_link()],
            time: Some(started_at()),
        },
    )
    .await
}

// The owner answers and records as if the completion had come to it first, once,
// and gives the 404 of an operation that is already complete to whoever repeats it.
#[tokio::test]
async fn a_completion_at_the_wrong_node_is_as_good_as_at_the_owner() {
    for (completion, status) in [
        (SUCCEEDED, 200),
        (FAILED, 200),
        (CANCELED, 200),
        (MALFORMED, 400),
    ] {
        for names_the_workflow in [true, false] {
            let case = format!("{completion:?}, names the workflow: {names_the_workflow}");
            let (direct, hopped) = (Fleet::new().await, Fleet::new().await);
            let mut token = hopped.token.clone();
            if !names_the_workflow {
                // An operation that an earlier release scheduled has such a token.
                (token.namespace_id, token.workflow_id) = (None, None);
            }
            let owner = RuntimeAdapter::new(direct.owner.clone());
            let service = hopped.service(&hopped.owner).into_service();
            let here = hopped.here(
                hopped.routes(OWNER),
                connect_to(Server::builder().add_service(service)),
            );
            for expected in [status, if status == 200 { 404 } else { status }] {
                let answer = complete(&here, &token, completion).await;
                assert_eq!(answer.status, expected, "{case}");
                assert_eq!(answer, complete(&owner, &token, completion).await, "{case}");
            }

            let (direct, hopped) = (direct.recorded().await, hopped.recorded().await);
            let kinds = |events: &[HistoryEvent]| -> Vec<_> {
                events.iter().map(|event| event.kind.clone()).collect()
            };
            assert_eq!(kinds(&hopped), kinds(&direct), "{case}");
            if status != 200 {
                assert!(hopped.is_empty(), "{case}");
                continue;
            }
            assert_eq!(hopped.len(), 2, "{case}");
            let HistoryEventKind::NexusOperationStarted {
                operation_token,
                links,
                ..
            } = &hopped[0].kind
            else {
                panic!("{case}: {:?}", hopped[0]);
            };
            assert_eq!(operation_token, "handler-token", "{case}");
            assert_eq!(links, &[activity_link()], "{case}");
            assert_eq!(hopped[0].happened_at, started_at(), "{case}");
        }
    }
}

// The 404 for an operation that the run doesn't have is the owner's own.
#[tokio::test]
async fn an_unknown_operation_gets_the_owners_404() {
    let fleet = Fleet::new().await;
    let (connector, asked) = owner_that(&fleet, Answer::Own(fleet.service(&fleet.owner)));
    let here = fleet.here(fleet.routes(OWNER), connector);
    let own = &fleet.token;
    let tokens = [
        NexusCompletionToken {
            operation_id: "other".into(),
            request_id: "other".into(),
            ..own.clone()
        },
        NexusCompletionToken {
            scheduled_event_id: own.scheduled_event_id + 1,
            ..own.clone()
        },
        NexusCompletionToken {
            namespace_id: Some(NamespaceId(Uuid::from_u128(4))),
            ..own.clone()
        },
        NexusCompletionToken {
            workflow_id: Some(WorkflowId("other".into())),
            ..own.clone()
        },
    ];
    for token in &tokens {
        let answer = complete(&here, token, SUCCEEDED).await;
        assert_eq!(answer.status, 404, "{token:?}");
    }
    assert_eq!(asked.load(Ordering::SeqCst), tokens.len());
    assert!(fleet.recorded().await.is_empty());
}

// The sender whose answer was lost tries again and learns that nothing is left to do.
#[tokio::test]
async fn a_completion_whose_answer_is_lost_is_recorded_once() {
    let fleet = Fleet::new().await;
    let (connector, asked) = owner_that(&fleet, Answer::LostOnce(fleet.service(&fleet.owner)));
    let here = fleet.here(fleet.routes(OWNER), connector);
    assert_eq!(complete(&here, &fleet.token, SUCCEEDED).await.status, 503);
    let recorded = fleet.recorded().await;
    assert_eq!(recorded.len(), 2, "{recorded:?}");
    assert_eq!(complete(&here, &fleet.token, SUCCEEDED).await.status, 404);
    assert_eq!(asked.load(Ordering::SeqCst), 2);
    assert_eq!(fleet.recorded().await, recorded);
}

// Whatever isn't the owner's answer leaves the operation open and the sender trying.
#[tokio::test]
async fn without_an_answer_of_the_owner_the_sender_tries_again() {
    let fleet = Fleet::new().await;
    let shardless = node(&fleet.store, "shardless");
    let own = || Answer::Own(fleet.service(&fleet.owner));
    let without_owner = RoutingSnapshot::new(placement());
    let mut without_address = fleet.routes(OWNER);
    without_address.node_endpoints.remove(&OWNER);
    for (case, routes, answer, times) in [
        ("no node has the shard", without_owner, own(), 0),
        ("this node is to have it", fleet.routes(HERE), own(), 0),
        ("the owner has no address", without_address, own(), 0),
        (
            "the owner has just lost it",
            fleet.routes(OWNER),
            Answer::Own(fleet.service(&shardless)),
            1,
        ),
        ("no outcome", fleet.routes(OWNER), Answer::Outcome(0), 1),
        (
            "a later release's outcome",
            fleet.routes(OWNER),
            Answer::Outcome(99),
            1,
        ),
        (
            "a proxy's not found",
            fleet.routes(OWNER),
            Answer::Fails(Code::NotFound),
            1,
        ),
        (
            "the call is malformed",
            fleet.routes(OWNER),
            Answer::Fails(Code::InvalidArgument),
            1,
        ),
    ] {
        let (connector, asked) = owner_that(&fleet, answer);
        let here = fleet.here(routes, connector);
        let answer = complete(&here, &fleet.token, SUCCEEDED).await;
        assert_eq!(answer.status, 503, "{case}");
        assert_eq!(asked.load(Ordering::SeqCst), times, "{case}");
        assert!(fleet.recorded().await.is_empty(), "{case}");
    }

    let strangers = NexusCompletionGrpc::new(fleet.owner.clone(), Some(endpoint()));
    let alone = NexusCompletionGrpc::new(fleet.owner.clone(), None);
    for (case, connector) in [
        ("the owner can't be reached", unreachable()),
        (
            "the owner is of an earlier release",
            earlier_release(&fleet),
        ),
        (
            "the owner is of another fleet",
            connect_to(Server::builder().add_service(strangers.into_service())),
        ),
        (
            "the owner has no fleet",
            connect_to(Server::builder().add_service(alone.into_service())),
        ),
    ] {
        let here = fleet.here(fleet.routes(OWNER), connector);
        let answer = complete(&here, &fleet.token, SUCCEEDED).await;
        assert_eq!(answer.status, 503, "{case}");
        assert!(fleet.recorded().await.is_empty(), "{case}");
    }

    // A node on its own has nobody to ask.
    let alone = RuntimeAdapter::new(shardless);
    let answer = complete(&alone, &fleet.token, SUCCEEDED).await;
    assert_eq!(answer.status, 503);
    // Nothing of all this has used up the operation.
    let owner = RuntimeAdapter::new(fleet.owner.clone());
    let answer = complete(&owner, &fleet.token, SUCCEEDED).await;
    assert_eq!(answer.status, 200);
}

// During an upgrade the owner can be a node that has never heard of the call.
#[tokio::test]
async fn an_earlier_release_says_that_it_doesnt_know_the_call() {
    let fleet = Fleet::new().await;
    let now = fleet.peer.unix_seconds().unwrap();
    let credential = fleet.peer.signer().nexus_completion_token_at(now).unwrap();
    let mut request = Request::new(wire::CompleteNexusOperationRequest::default());
    request
        .metadata_mut()
        .insert("authorization", credential.authorization().parse().unwrap());
    let refused = client(earlier_release(&fleet))
        .complete_nexus_operation(request)
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::Unimplemented, "{refused:?}");
}

#[tokio::test(start_paused = true)]
async fn an_owner_that_never_answers_costs_the_sender_five_seconds() {
    let fleet = Fleet::new().await;
    let (connector, asked) = owner_that(&fleet, Answer::Never);
    let here = fleet.here(fleet.routes(OWNER), connector);
    let began = tokio::time::Instant::now();
    assert_eq!(complete(&here, &fleet.token, SUCCEEDED).await.status, 503);
    let waited = began.elapsed();
    let around = Duration::from_secs(5)..Duration::from_secs(6);
    assert!(around.contains(&waited), "{waited:?}");
    assert_eq!(asked.load(Ordering::SeqCst), 1);
}

// The callback address accepts such a body, so the owner has to read it too.
#[tokio::test]
async fn the_largest_body_reaches_the_owner() {
    let fleet = Fleet::new().await;
    let service = fleet.service(&fleet.owner).into_service();
    let here = fleet.here(
        fleet.routes(OWNER),
        connect_to(Server::builder().add_service(service)),
    );
    let mut token = fleet.token.clone();
    (token.operation_id, token.request_id) = ("other".into(), "other".into());
    let body = vec![b'x'; MAX_NEXUS_PAYLOAD_BYTES];
    let answer = complete(&here, &token, ("succeeded", &body)).await;
    assert_eq!(answer.status, 404, "the owner has judged it");
}

#[tokio::test]
async fn only_a_peers_credential_for_completions_opens_the_service() {
    let fleet = Fleet::new().await;
    let service = fleet.service(&fleet.owner).into_service();
    let connector = connect_to(Server::builder().add_service(service));
    let now = fleet.peer.unix_seconds().unwrap();
    let signer = fleet.peer.signer();
    let stranger = endpoint();
    for (case, credential) in [
        ("none", None),
        ("an offer's", Some(signer.token_at(now))),
        ("a delivery's", Some(signer.outbound_token_at(now))),
        ("a start's", Some(signer.activity_start_token_at(now))),
        (
            "another fleet's",
            Some(stranger.signer().nexus_completion_token_at(now)),
        ),
        ("its own", Some(signer.nexus_completion_token_at(now))),
    ] {
        // The run key is no UUID, which only an admitted call gets to hear.
        let mut request = Request::new(wire::CompleteNexusOperationRequest::default());
        if let Some(credential) = credential {
            let credential = credential.unwrap().authorization().parse().unwrap();
            request.metadata_mut().insert("authorization", credential);
        }
        let status = client(connector.clone())
            .complete_nexus_operation(request)
            .await
            .unwrap_err();
        let refused = matches!(
            status.code(),
            Code::Unauthenticated | Code::PermissionDenied
        );
        assert_eq!(refused, case != "its own", "{case}: {status:?}");
        assert!(
            refused || status.code() == Code::InvalidArgument,
            "{status:?}"
        );
    }
}
