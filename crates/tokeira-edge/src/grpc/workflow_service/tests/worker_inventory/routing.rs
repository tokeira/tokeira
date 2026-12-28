//! Two independent registries reached over the real unary gRPC transport.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use std::{io, sync::Arc};
use time::{Duration, OffsetDateTime};
use tokeira_auth::{
    Authorizer, AuthzDecision, AuthzError, CallTarget, Claims, DefaultAuthorizer, WorkerScope,
};
use tokeira_kernel::WorkerDeploymentVersionRef;
use tokeira_proto::workflowservice::{
    CountWorkersRequest, DescribeWorkerRequest, ListWorkersRequest, PollWorkflowTaskQueueRequest,
    RecordWorkerHeartbeatRequest, ShutdownWorkerRequest,
    workflow_service_server::WorkflowService as _,
};
use tokeira_runtime::{
    DEFAULT_ENTRY_TTL, DEFAULT_MAX_ENTRIES, DEFAULT_MIN_EVICT_AGE, NexusQueueKey,
};
use tokeira_types::{
    BundleOwner, DEFAULT_NAMESPACE_ID, IncarnationId, NodeEndpoint, PlacementConfig, QueueKey,
    RoutingSnapshot, RunKey, ShardEpoch, ShardId, TaskKind, TaskQueueName, WorkerIdentity,
};
use tokio::{
    sync::Notify,
    time::{Instant, timeout},
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tonic::{Code, Request, transport::Server};
use uuid::Uuid;

use super::{
    super::{
        BlockingPollRuntime, FailingHeartbeatStore, LocalOnlyRouter, PollNoneRuntime,
        PollerRegistry, enqueue_test_workflow_nexus_task, named_task_queue, nexus_test_service,
        scoped_deployment_options, scoped_worker_test_service, with_grpc_timeout,
        worker_service_with_parts, worker_service_with_router,
    },
    WorkflowServiceGrpc, describe, heartbeat, list_and_count, nexus_poll_request, record,
};
use crate::{
    Action, CacheBackedRouter, RoutingCache,
    grpc::{
        peer_transport::test_io::ClientIo,
        worker_registry::Registry,
        workflow_offer::{MAX_OFFER_HANDLERS, OUTBOUND_TIMEOUT},
    },
};

fn placement(owner: u128) -> RoutingSnapshot {
    let mut snapshot = RoutingSnapshot::new(PlacementConfig {
        shard_count: 1,
        bundle_count: 1,
        partition_count: 1,
        hash_version: 1,
    });
    for id in [1, 2] {
        snapshot.node_endpoints.insert(
            IncarnationId(Uuid::from_u128(id)),
            NodeEndpoint {
                host: format!("node{id}.invalid"),
                port: 7233,
            },
        );
    }
    snapshot.execution_bundle_owners.insert(
        ShardId(0),
        BundleOwner {
            node_id: IncarnationId(Uuid::from_u128(owner)),
            epoch: ShardEpoch(1),
        },
    );
    snapshot
}

async fn nodes() -> (WorkflowServiceGrpc, WorkflowServiceGrpc, Arc<RoutingCache>) {
    let snapshot = placement(1);
    let cache = Arc::new(RoutingCache::new(snapshot.placement_config));
    cache.replace_snapshot(snapshot);
    let service = |id| {
        worker_service_with_router(
            None,
            Arc::new(CacheBackedRouter::new(
                cache.clone(),
                IncarnationId(Uuid::from_u128(id)),
                |_| false,
            )),
        )
    };
    let (owner, _) = service(1).await;
    let (remote, _) = service(2).await;
    let remote = connect(&owner, remote);
    (owner, remote, cache)
}

fn connect(owner: &WorkflowServiceGrpc, remote: WorkflowServiceGrpc) -> WorkflowServiceGrpc {
    connect_with_headers(owner, remote, |_| {})
}

fn connect_with_headers(
    owner: &WorkflowServiceGrpc,
    remote: WorkflowServiceGrpc,
    edit: impl Fn(&mut http::HeaderMap) + Clone + Send + Sync + 'static,
) -> WorkflowServiceGrpc {
    let (send, receive) = tokio::sync::mpsc::unbounded_channel();
    tokio::spawn(
        Server::builder()
            .layer(tower::ServiceBuilder::new().map_request(
                move |mut request: http::Request<_>| {
                    edit(request.headers_mut());
                    request
                },
            ))
            .add_service(owner.clone().into_service())
            .serve_with_incoming(UnboundedReceiverStream::new(receive)),
    );
    remote.with_peer_connector(Arc::new(move |endpoint| {
        assert_eq!(endpoint.uri().host(), Some("node1.invalid"));
        let send = send.clone();
        endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
            let (client, server) = tokio::io::duplex(4096);
            send.send(Ok::<_, io::Error>(server)).unwrap();
            std::future::ready(Ok::<_, io::Error>(ClientIo(client)))
        }))
    }))
}

#[tokio::test]
async fn list_and_count_workers_on_another_node() {
    let (owner, remote, _) = nodes().await;
    let worker = heartbeat("a", "q1");
    record(
        &owner,
        vec![worker.clone(), heartbeat("b", "temporal-sys-q")],
    )
    .await;
    let query = Request::new(CountWorkersRequest {
        namespace: "default".into(),
        query: "SELECT * FROM workers".into(),
        ..Default::default()
    });
    assert_eq!(
        remote.count_workers(query).await.unwrap_err().code(),
        Code::Unknown
    );
    let page = list_and_count(&remote, "TaskQueue='q1'", false).await;
    assert_eq!(page.workers_info.len(), 1);
    assert_eq!(
        page.workers_info[0].worker_heartbeat.as_ref(),
        Some(&worker)
    );
    assert_eq!(list_and_count(&remote, "", true).await.workers.len(), 2);
}

#[tokio::test]
async fn describe_worker_on_another_node() {
    let (owner, remote, _) = nodes().await;
    let worker = heartbeat("a", "q1");
    record(&owner, vec![worker.clone()]).await;
    assert_eq!(describe(&remote, "a").await, worker);
    let store = owner.inner.heartbeat_store();
    let seen = store.list_workers(&DEFAULT_NAMESPACE_ID).unwrap()[0].last_seen;
    for (age, expected) in [(Duration::minutes(5), 1), (Duration::minutes(6), 0)] {
        store
            .maintain(
                seen + age,
                DEFAULT_ENTRY_TTL,
                DEFAULT_MIN_EVICT_AGE,
                DEFAULT_MAX_ENTRIES,
            )
            .unwrap();
        assert_eq!(
            list_and_count(&remote, "", false).await.workers.len(),
            expected
        );
    }
    let error = remote
        .describe_worker(Request::new(DescribeWorkerRequest {
            namespace: "default".into(),
            worker_instance_key: "a".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(error.message(), "Worker a not found");
}

#[tokio::test]
async fn heartbeat_and_shutdown_reach_the_owner_from_another_node() {
    let (owner, remote, _) = nodes().await;
    let mut worker = heartbeat("a", "q1");
    record(&remote, vec![worker.clone()]).await;
    assert_eq!(describe(&owner, "a").await, worker);
    worker.status = 3;
    remote
        .shutdown_worker(Request::new(ShutdownWorkerRequest {
            namespace: "default".into(),
            worker_heartbeat: Some(worker),
            ..Default::default()
        }))
        .await
        .unwrap();
    assert!(list_and_count(&owner, "", true).await.workers.is_empty());
}

#[tokio::test]
async fn nexus_heartbeat_crosses_nodes_even_if_version_validation_fails() {
    let (owner, remote, _) = nodes().await;
    let worker = heartbeat("nexus", "nexus-q");
    let mut poll = nexus_poll_request("70S");
    poll.get_mut().worker_heartbeat.push(worker.clone());
    let mut options = scoped_deployment_options();
    options.build_id = "__reserved".into();
    poll.get_mut().deployment_options = Some(options);
    assert_eq!(
        remote.poll_nexus_task_queue(poll).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    drain_forwards(&remote).await;
    assert_eq!(describe(&owner, "nexus").await, worker);
}

#[tokio::test(start_paused = true)]
async fn nexus_observation_cannot_take_a_task_on_an_owner_that_ignores_the_marker() {
    let (owner, broker) = nexus_test_service(Arc::new(PollNoneRuntime));
    let (entry, _) = worker_service_with_router(None, Arc::new(LocalOnlyRouter)).await;
    let remote = connect_with_headers(&owner, remote_registry(entry), |headers| {
        headers.remove("x-tokeira-worker-registry-forwarded");
    });
    enqueue_test_workflow_nexus_task(&broker, RunKey::new()).await;
    let worker = heartbeat("nexus", "nexus-q");
    let mut poll = nexus_poll_request("70S");
    poll.get_mut().worker_heartbeat.push(worker.clone());
    let response = remote
        .poll_nexus_task_queue(poll)
        .await
        .unwrap()
        .into_inner();
    assert!(response.task_token.is_empty());
    drain_forwards(&remote).await;
    assert_eq!(describe(&owner, "nexus").await, worker);
    let delivery = owner
        .poll_nexus_task_queue(nexus_poll_request("70S"))
        .await
        .unwrap()
        .into_inner();
    assert!(!delivery.task_token.is_empty());
    assert!(delivery.request.is_some());
}

#[tokio::test]
async fn moving_the_registry_starts_empty_until_the_next_heartbeat() {
    let (owner, remote, cache) = nodes().await;
    record(&remote, vec![heartbeat("a", "q")]).await;
    cache.replace_snapshot(placement(2));
    assert!(list_and_count(&remote, "", true).await.workers.is_empty());
    let error = remote
        .describe_worker(Request::new(DescribeWorkerRequest {
            namespace: "default".into(),
            worker_instance_key: "a".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    assert_eq!(
        error.message(),
        format!("Namespace {} is not found.", DEFAULT_NAMESPACE_ID.0)
    );
    record(&remote, vec![heartbeat("a", "q")]).await;
    assert_eq!(list_and_count(&remote, "", true).await.workers.len(), 1);
    cache.invalidate_bundle(ShardId(0));
    for node in [&owner, &remote] {
        let count = Request::new(CountWorkersRequest {
            namespace: "default".into(),
            ..Default::default()
        });
        assert_eq!(
            node.count_workers(count).await.unwrap_err().code(),
            Code::Unavailable
        );
    }
}

#[tokio::test(start_paused = true)]
async fn registry_read_bounds_a_silent_peer_and_rejects_a_second_hop() {
    let (_, remote, _) = nodes().await;
    let remote = remote.with_peer_connector(Arc::new(|endpoint| {
        endpoint.connect_with_connector_lazy(tower::service_fn(|_| {
            std::future::pending::<Result<ClientIo, io::Error>>()
        }))
    }));
    let mut list = Request::new(ListWorkersRequest {
        namespace: "default".into(),
        ..Default::default()
    });
    list.metadata_mut()
        .insert("x-tokeira-worker-registry-forwarded", "1".parse().unwrap());
    assert_eq!(
        remote.list_workers(list).await.unwrap_err().code(),
        Code::Unavailable
    );
    let mut short = Request::new(CountWorkersRequest {
        namespace: "default".into(),
        ..Default::default()
    });
    short.set_timeout(std::time::Duration::from_millis(25));
    let start = tokio::time::Instant::now();
    assert_eq!(
        remote.count_workers(short).await.unwrap_err().code(),
        Code::DeadlineExceeded
    );
    assert!(start.elapsed() < std::time::Duration::from_secs(1));
    for _ in 0..2 {
        let count = Request::new(CountWorkersRequest {
            namespace: "default".into(),
            ..Default::default()
        });
        let start = Instant::now();
        let error = remote.count_workers(count).await.unwrap_err();
        assert!(
            matches!(error.code(), Code::Unavailable | Code::DeadlineExceeded),
            "{error:?}"
        );
        assert!(start.elapsed() <= OUTBOUND_TIMEOUT);
    }
}

async fn drain_forwards(grpc: &WorkflowServiceGrpc) {
    let _slots = grpc
        .inner
        .inventory
        .nexus_forward_slots()
        .acquire_many(MAX_OFFER_HANDLERS as u32)
        .await
        .unwrap();
}

fn remote_registry(mut grpc: WorkflowServiceGrpc) -> WorkflowServiceGrpc {
    let snapshot = placement(1);
    let cache = Arc::new(RoutingCache::new(snapshot.placement_config));
    cache.replace_snapshot(snapshot);
    grpc.inner.inventory = Registry::new(
        Arc::new(CacheBackedRouter::new(
            cache,
            IncarnationId(Uuid::from_u128(2)),
            |_| false,
        )),
        grpc.inner.heartbeat_store(),
    );
    grpc
}

fn silent_owner(grpc: WorkflowServiceGrpc) -> (WorkflowServiceGrpc, Arc<Notify>) {
    let grpc = remote_registry(grpc);
    let dialed = Arc::new(Notify::new());
    let signal = dialed.clone();
    let grpc = grpc.with_peer_connector(Arc::new(move |endpoint| {
        let signal = signal.clone();
        endpoint.connect_with_connector_lazy(tower::service_fn(move |_| {
            signal.notify_one();
            std::future::pending::<Result<ClientIo, io::Error>>()
        }))
    }));
    (grpc, dialed)
}

#[tokio::test(start_paused = true)]
async fn shutdown_cancels_and_unloads_while_the_registry_is_silent() {
    let ready = Arc::new(Notify::new());
    let (grpc, broker) = worker_service_with_parts(
        None,
        Arc::new(LocalOnlyRouter),
        Arc::new(BlockingPollRuntime {
            ready: ready.clone(),
            release: Arc::new(Notify::new()),
        }),
        PollerRegistry::default(),
    )
    .await;
    let (grpc, dialed) = silent_owner(grpc);
    let poll = tokio::spawn({
        let grpc = grpc.clone();
        async move {
            grpc.poll_workflow_task_queue(with_grpc_timeout(
                PollWorkflowTaskQueueRequest {
                    namespace: "default".into(),
                    task_queue: named_task_queue(Some("queue")),
                    identity: "worker".into(),
                    ..Default::default()
                },
                "70S",
            ))
            .await
        }
    });
    ready.notified().await;
    let start = Instant::now();
    let shutdown = tokio::spawn(async move {
        grpc.shutdown_worker(Request::new(ShutdownWorkerRequest {
            namespace: "default".into(),
            task_queue: "queue".into(),
            sticky_task_queue: "sticky".into(),
            identity: "worker".into(),
            worker_heartbeat: Some(heartbeat("key", "queue")),
            ..Default::default()
        }))
        .await
    });
    dialed.notified().await;
    timeout(OUTBOUND_TIMEOUT / 2, poll)
        .await
        .expect("poll cancelled before heartbeat timeout")
        .unwrap()
        .unwrap();
    let sticky = QueueKey {
        namespace_id: DEFAULT_NAMESPACE_ID,
        task_queue: TaskQueueName("sticky".into()),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    assert!(
        broker
            .is_worker_denied(&sticky, &WorkerIdentity("worker".into()))
            .await
    );
    assert!(!shutdown.is_finished());
    assert!(start.elapsed() < OUTBOUND_TIMEOUT);
    shutdown.await.unwrap().unwrap();
    assert_eq!(start.elapsed(), OUTBOUND_TIMEOUT);
}

async fn assert_nexus_registers_while_silent(scoped: bool) {
    let pollers = PollerRegistry::default();
    let policy = scoped.then(|| {
        (
            Claims {
                subject: "worker".into(),
                auth_type: "jwt".into(),
                worker_scope: Some(
                    WorkerScope::try_new(
                        "default".into(),
                        vec!["queue".into()],
                        "deployment-a".into(),
                        "build-a".into(),
                    )
                    .unwrap(),
                ),
                ..Default::default()
            },
            Arc::new(DefaultAuthorizer) as Arc<dyn Authorizer>,
        )
    });
    let (grpc, _) = worker_service_with_parts(
        policy,
        Arc::new(LocalOnlyRouter),
        Arc::new(PollNoneRuntime),
        pollers.clone(),
    )
    .await;
    let (grpc, dialed) = silent_owner(grpc);
    let mut request = nexus_poll_request("70S");
    let req = request.get_mut();
    req.task_queue = named_task_queue(Some("queue"));
    req.worker_instance_key = "key".into();
    req.worker_heartbeat.push(heartbeat("key", "queue"));
    req.deployment_options = Some(scoped_deployment_options());
    let key = NexusQueueKey::from_version(
        DEFAULT_NAMESPACE_ID,
        TaskQueueName("queue".into()),
        Some(&WorkerDeploymentVersionRef {
            deployment_name: "deployment-a".into(),
            build_id: "build-a".into(),
        }),
    );
    let start = Instant::now();
    let poll = tokio::spawn(async move { grpc.poll_nexus_task_queue(request).await });
    timeout(OUTBOUND_TIMEOUT / 2, dialed.notified())
        .await
        .expect("heartbeat was sent");
    let now = OffsetDateTime::now_utc();
    let probe = pollers.register_nexus(key, WorkerIdentity(String::new()), now, Default::default());
    assert_eq!(probe.recent_count(now), 1);
    assert_eq!(start.elapsed(), std::time::Duration::ZERO);
    tokio::time::advance(OUTBOUND_TIMEOUT).await;
    let response = poll.await.unwrap().unwrap().into_inner();
    assert!(response.task_token.is_empty());
}

#[tokio::test(start_paused = true)]
async fn ordinary_nexus_registers_while_the_registry_is_silent() {
    assert_nexus_registers_while_silent(false).await;
}

#[tokio::test(start_paused = true)]
async fn scoped_nexus_registers_while_the_registry_is_silent() {
    assert_nexus_registers_while_silent(true).await;
}

#[tokio::test(start_paused = true)]
async fn scoped_nexus_observation_reaches_the_owner_under_heartbeat_admission() {
    let (owner, ..) = scoped_worker_test_service().await;
    let (entry, ..) = scoped_worker_test_service().await;
    let remote = connect(&owner, remote_registry(entry));
    let mut request = nexus_poll_request("70S");
    let req = request.get_mut();
    req.task_queue = named_task_queue(Some("queue"));
    req.worker_instance_key = "key".into();
    req.worker_heartbeat.push(heartbeat("key", "queue"));
    req.deployment_options = Some(scoped_deployment_options());
    remote.poll_nexus_task_queue(request).await.unwrap();
    drain_forwards(&remote).await;
    let workers = owner
        .inner
        .heartbeat_store()
        .list_workers(&DEFAULT_NAMESPACE_ID)
        .unwrap();
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].worker_instance_key.0, "key");
    assert_eq!(workers[0].task_queue.0, "queue");
    assert_eq!(workers[0].deployment_name.as_deref(), Some("deployment-a"));
    assert_eq!(workers[0].build_id.as_deref(), Some("build-a"));
}

struct OuterActionsOnly;

impl Authorizer for OuterActionsOnly {
    fn authorize(
        &self,
        _: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<AuthzDecision, AuthzError> {
        if target.namespace == Some("default")
            && [Action::PollNexusTaskQueue, Action::ShutdownWorker]
                .iter()
                .any(|action| action.api_name() == target.api_name)
        {
            Ok(AuthzDecision::Allow { principal: None })
        } else {
            Ok(AuthzDecision::Deny { reason: None })
        }
    }
}

#[tokio::test]
async fn owner_allows_shutdown_but_requires_record_permission_for_remote_nexus() {
    let (owner, _) = worker_service_with_parts(
        Some((Claims::default(), Arc::new(OuterActionsOnly))),
        Arc::new(LocalOnlyRouter),
        Arc::new(PollNoneRuntime),
        PollerRegistry::default(),
    )
    .await;
    let (entry, _) = worker_service_with_router(None, Arc::new(LocalOnlyRouter)).await;
    let remote = connect(&owner, remote_registry(entry));
    let worker = heartbeat("key", "nexus-q");
    let recorder = DebuggingRecorder::new();
    let _guard = ::metrics::set_default_local_recorder(&recorder);
    let direct = RecordWorkerHeartbeatRequest {
        namespace: "default".into(),
        worker_heartbeat: vec![worker.clone()],
        ..Default::default()
    };
    assert_eq!(
        remote
            .record_worker_heartbeat(Request::new(direct.clone()))
            .await
            .unwrap_err()
            .code(),
        Code::PermissionDenied
    );
    assert_eq!(store_errors(&recorder), 0);
    let (mut local, _) = worker_service_with_router(None, Arc::new(LocalOnlyRouter)).await;
    local.inner = local
        .inner
        .with_heartbeat_store(Arc::new(FailingHeartbeatStore));
    assert_eq!(
        local
            .record_worker_heartbeat(Request::new(direct))
            .await
            .unwrap_err()
            .code(),
        Code::Internal
    );
    assert_eq!(store_errors(&recorder), 1);
    remote
        .shutdown_worker(Request::new(ShutdownWorkerRequest {
            namespace: "default".into(),
            worker_heartbeat: Some(worker),
            ..Default::default()
        }))
        .await
        .unwrap();
    let store = owner.inner.heartbeat_store();
    assert_eq!(store.list_workers(&DEFAULT_NAMESPACE_ID).unwrap().len(), 1);
    let mut request = nexus_poll_request("70S");
    request
        .get_mut()
        .worker_heartbeat
        .push(heartbeat("other", "nexus-q"));
    let mut options = scoped_deployment_options();
    options.build_id = "__reserved".into();
    request.get_mut().deployment_options = Some(options);
    assert_eq!(
        remote
            .poll_nexus_task_queue(request)
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );
    drain_forwards(&remote).await;
    assert_eq!(store.list_workers(&DEFAULT_NAMESPACE_ID).unwrap().len(), 1);
    assert_eq!(store_errors(&recorder), 1);
}

fn store_errors(recorder: &DebuggingRecorder) -> u64 {
    recorder
        .snapshotter()
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| {
            key.key().name() == tokeira_runtime::metrics::WORKER_HEARTBEATS_REJECTED_TOTAL
                && key
                    .key()
                    .labels()
                    .any(|l| l.key() == "reason" && l.value() == "store_error")
        })
        .map(|(.., value)| match value {
            DebugValue::Counter(count) => count,
            other => panic!("unexpected metric {other:?}"),
        })
        .sum()
}

#[tokio::test(start_paused = true)]
async fn nexus_forwards_stop_at_capacity_and_expire_with_the_caller() {
    let (grpc, _) = worker_service_with_router(None, Arc::new(LocalOnlyRouter)).await;
    let (grpc, dialed) = silent_owner(grpc);
    let start = Instant::now();
    for _ in 0..=MAX_OFFER_HANDLERS {
        let mut request = nexus_poll_request("3S");
        request
            .get_mut()
            .worker_heartbeat
            .push(heartbeat("key", "nexus-q"));
        let mut options = scoped_deployment_options();
        options.build_id = "__reserved".into();
        request.get_mut().deployment_options = Some(options);
        assert_eq!(
            grpc.poll_nexus_task_queue(request)
                .await
                .unwrap_err()
                .code(),
            Code::InvalidArgument
        );
    }
    assert_eq!(
        grpc.inner
            .inventory
            .nexus_forward_slots()
            .available_permits(),
        0
    );
    assert_eq!(start.elapsed(), std::time::Duration::ZERO);
    dialed.notified().await;
    drain_forwards(&grpc).await;
    assert_eq!(start.elapsed(), std::time::Duration::from_secs(3));
}
