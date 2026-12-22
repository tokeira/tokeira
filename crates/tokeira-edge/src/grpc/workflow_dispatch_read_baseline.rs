//! Remote-start read budgets across two runtimes and the authenticated owner.
//!
//! The offer is already at the queue home: publication and recovery are outside
//! this measurement. The socket matrix uses the gRPC endpoint; the sandbox
//! matrix calls the same handler in process. Observation follows spawned lanes.

use super::*;
use crate::{EdgeContext, InMemoryNamespaceCache, NamespaceCache, ResolvedNamespace};
use proptest::prelude::*;
use std::collections::BTreeMap;
use tokeira_kernel::{BasicKernel, Command, Kernel, LoadedRun, SignalRequest, TerminateRequest};
use tokeira_runtime::{
    ActivityTimeoutScannerConfig, LaneConfig, NexusCompletionDeps, NexusEndpointRegistry,
    NexusTimeoutScannerConfig, NoopNexusHttpClient, TaskSource, TimerScannerConfig,
    WorkflowTimeoutScannerConfig,
};
#[cfg(feature = "dsql-integration")]
use tokeira_storage::{
    ConnectionDirector,
    dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig, ReservoirConfig},
};
use tokeira_storage::{
    InMemoryStore, LeaseRepository, WriteFence,
    read_probe::{ReadProbe, ReadReport},
};
use tokeira_types::{
    BundleOwner, IncarnationId, NodeEndpoint, PlacementConfig, RequestContext, RoutingSnapshot,
    StickyAffinity, bundle_for_partition, execution_home_bundle, workflow_queue_partition,
};
use tokio_stream::wrappers::ReceiverStream;
use tokio_util::sync::CancellationToken;

pub(super) fn runtime<R: RunRepository + 'static>(
    repo: Arc<R>,
    identity: &str,
) -> Arc<TokeiraRuntime<R>> {
    Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
        repo,
        1,
        LaneConfig::default(),
        TimerScannerConfig::default(),
        WorkflowTimeoutScannerConfig::default(),
        ActivityTimeoutScannerConfig::default(),
        NexusTimeoutScannerConfig::default(),
        NexusEndpointRegistry::default(),
        Arc::new(NoopNexusHttpClient),
        NexusCompletionDeps::default(),
        8,
        identity.into(),
        "127.0.0.1:0".into(),
        false,
        None,
        tokeira_clock::system_clock(),
    ))
}

pub(super) async fn stop<R: RunRepository + 'static>(runtime: &TokeiraRuntime<R>) {
    let shutdown = runtime.shutdown_handle();
    shutdown.begin_shutdown();
    shutdown
        .wait(std::time::Instant::now() + Duration::from_secs(10))
        .await
        .unwrap();
}

fn assert_start_reads(
    report: &ReadReport,
    sticky: bool,
    warm: bool,
    conflict: bool,
) -> BTreeMap<(&'static str, &'static str), usize> {
    let _ = sticky;
    let mut expected = BTreeMap::from([(("execution-owner/preparation", "logical"), 1)]);
    for (phase, present) in [
        ("execution-owner/admission-cache", !warm),
        ("execution-owner/lane-cache-or-retry", conflict),
    ] {
        if present {
            expected.insert((phase, "logical"), 1);
        }
    }
    // The probe follows a run across tasks, so discovery hydration can overlap
    // a slow remote start. Keep those unscoped reads in the reported evidence,
    // but outside the start metric (queue-home-delivery design, counting method).
    // Compare every scoped phase, rather than a total that can hide a missing
    // read in one phase behind an extra read in another.
    let actual = report
        .counts
        .iter()
        .filter(|((phase, kind), _)| {
            *kind == "logical"
                && !matches!(
                    *phase,
                    "outside-start"
                        | "normal-discovery"
                        | "publication-fallback"
                        | "sticky-recovery"
                        | "sticky-recovery-fallback"
                )
        })
        .map(|(key, count)| (*key, *count))
        .collect::<BTreeMap<_, _>>();
    assert_eq!(actual, expected, "{report:?}");
    actual
}

#[test]
fn read_baseline_separates_background_reads_and_rejects_extra_start_reads() {
    let report = ReadReport {
        attempt: "overlapping-discovery".into(),
        counts: BTreeMap::from([
            (("execution-owner/preparation", "logical"), 1),
            (("execution-owner/admission-cache", "logical"), 1),
            (("outside-start", "logical"), 1),
        ]),
    };
    let measured = assert_start_reads(&report, false, false, false);
    assert_eq!(measured.values().sum::<usize>(), 2);
    assert_eq!(report.counts[&("outside-start", "logical")], 1);
    for phase in ["execution-owner/preparation", "unexpected-start-phase"] {
        let mut extra = report.clone();
        *extra.counts.entry((phase, "logical")).or_default() += 1;
        assert!(
            std::panic::catch_unwind(|| assert_start_reads(&extra, false, false, false)).is_err()
        );
    }
    let mut misplaced = report.clone();
    misplaced
        .counts
        .remove(&("execution-owner/preparation", "logical"));
    misplaced
        .counts
        .insert(("execution-owner/metadata", "logical"), 2);
    assert!(
        std::panic::catch_unwind(|| assert_start_reads(&misplaced, false, false, false)).is_err()
    );
}

pub(super) async fn owner_service<R: RunRepository + 'static>(
    repo: Arc<R>,
    owner: Arc<TokeiraRuntime<R>>,
    auth: Arc<dyn crate::interceptors::Authenticator>,
) -> WorkflowTaskDispatchGrpc<R> {
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .unwrap();
    namespaces
        .insert(ResolvedNamespace::active("other"))
        .await
        .unwrap();
    let interceptors = Arc::new(EdgeInterceptors::configured(
        namespaces.clone(),
        auth,
        false,
    ));
    let workflow = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
        Arc::new(crate::grpc::runtime_adapter::RuntimeAdapter::new(
            owner.clone(),
        )),
        Arc::new(crate::InMemoryExecutionResolver::new()),
        Arc::new(crate::EmptyVisibilityApi),
        repo.clone(),
        Arc::new(crate::InMemoryOperatorApi::new("test", "test")),
        namespaces,
        interceptors.clone(),
        crate::PollerRegistry::default(),
        crate::PendingQueryStore::default(),
        owner.buffered_queries(),
        owner.broker(),
        crate::LongPollGate::new(None),
        Arc::new(crate::LocalOnlyRouter),
        crate::HistoryWaitRegistry::default(),
    );
    WorkflowTaskDispatchGrpc::new(owner.clone(), interceptors, workflow)
}

async fn case<R: RunRepository + LeaseRepository + 'static>(
    repo: Arc<R>,
    sticky: bool,
    warm: bool,
    conflict: bool,
    split: bool,
    sockets: bool,
) -> ReadReport {
    let context = EdgeContext {
        request_id: crate::request_id::RequestId::new("read-baseline"),
        claims: None,
        auth_principal: None,
        namespace: Some(crate::namespace_cache::ResolvedNamespace::default()),
        received_at: time::OffsetDateTime::now_utc(),
        is_long_poll: false,
    };
    let mut dto = super::tests::start_dto();
    dto.task_queue = "read-baseline".into();
    let mut request = crate::translate::to_internal::start_request(
        dto,
        &context,
        time::OffsetDateTime::now_utc(),
    )
    .unwrap();
    let normal = QueueKey {
        namespace_id: request.namespace_id,
        task_queue: request.task_queue.clone(),
        task_kind: TaskKind::Workflow,
        deployment: None,
        build_id: None,
    };
    let selected = if sticky {
        QueueKey {
            task_queue: TaskQueueName("read-baseline-sticky".into()),
            ..normal.clone()
        }
    } else {
        normal.clone()
    };
    let queue_home = bundle_for_partition(
        workflow_queue_partition(selected.namespace_id, &selected.task_queue.0, 8),
        8,
    );
    let execution_home = (0..100)
        .find_map(|index| {
            request.workflow_id.0 = format!("read-baseline-{}-{index}", request.run_key.0);
            let home = execution_home_bundle(
                request.namespace_id.0.as_bytes(),
                request.workflow_id.0.as_bytes(),
                8,
            );
            (home != queue_home).then_some(home)
        })
        .unwrap();
    let key = request.run_key;
    let mut initial = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(request))
        .unwrap();
    if split {
        initial.next_state.last_completion_result =
            Some(tokeira_types::Payloads(vec![tokeira_types::Payload::new(
                vec![42; 1024 * 1024],
            )]));
    }
    let worker = WorkerIdentity("read-worker".into());
    let deadline = time::OffsetDateTime::now_utc() + time::Duration::minutes(5);
    if sticky {
        initial.next_state.sticky = Some(StickyAffinity {
            worker_identity: worker.clone(),
            sticky_queue: selected.task_queue.clone(),
            schedule_to_start_timeout: time::Duration::minutes(5),
        });
        initial
            .next_state
            .pending_workflow_task
            .as_mut()
            .unwrap()
            .schedule_to_start_deadline = Some(deadline);
    }
    repo.commit_transition(key, initial, WriteFence::Unfenced)
        .await
        .unwrap();
    let owner = runtime(repo.clone(), "read-owner");
    let queue_runtime = runtime(repo.clone(), "read-queue");
    let epoch = owner.acquire_shard(execution_home).await.unwrap();
    let queue_epoch = queue_runtime.acquire_shard(queue_home).await.unwrap();
    if warm {
        let now = time::OffsetDateTime::now_utc();
        owner
            .submit(
                key,
                Command::Signal(SignalRequest {
                    signal_name: "prime-cache".into(),
                    input: Default::default(),
                    header: None,
                    links: Vec::new(),
                    request: RequestContext {
                        request_id: tokeira_types::RequestId("baseline-prime".into()),
                        ..RequestContext::unattributed(now)
                    },
                    now,
                }),
            )
            .await
            .unwrap();
    }

    let service = owner_service(
        repo.clone(),
        owner.clone(),
        Arc::new(super::tests::WorkerAuth::default()),
    )
    .await;
    let cancel = CancellationToken::new();
    let (address, transport) = if sockets {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let accept_cancel = cancel.clone();
        let (send, receive) = tokio::sync::mpsc::channel(4);
        let accept = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = accept_cancel.cancelled() => break,
                    socket = listener.accept() => if send.send(socket.map(|(socket, _)| socket)).await.is_err() { break; },
                }
            }
        });
        let server_cancel = cancel.clone();
        let server_service = service.clone();
        let server = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_service(server_service.into_service())
                .serve_with_incoming_shutdown(
                    ReceiverStream::new(receive),
                    server_cancel.cancelled(),
                )
                .await
                .unwrap();
        });
        (address, Some((accept, server)))
    } else {
        ("127.0.0.1:1".parse().unwrap(), None)
    };
    let placement = PlacementConfig {
        shard_count: 8,
        bundle_count: 8,
        partition_count: 8,
        hash_version: 1,
    };
    let cache = Arc::new(RoutingCache::new(placement));
    let mut snapshot = RoutingSnapshot::new(placement);
    let node = IncarnationId(uuid::Uuid::new_v4());
    snapshot.execution_bundle_owners.insert(
        execution_home,
        BundleOwner {
            node_id: node,
            epoch,
        },
    );
    snapshot.node_endpoints.insert(
        node,
        NodeEndpoint {
            host: address.ip().to_string(),
            port: address.port(),
        },
    );
    cache.replace_snapshot(snapshot);
    if sockets {
        queue_runtime.set_workflow_task_starter(Arc::new(RemoteWorkflowTaskStarter::new(cache)));
    } else {
        queue_runtime.set_workflow_task_starter(Arc::new(InProcessStarter(service)));
    }
    let broker = queue_runtime.broker();
    broker
        .poll_workflow_task(&selected, &worker, Duration::ZERO)
        .await
        .unwrap();
    broker
        .publish_workflow_task_at_home(
            DispatchableWorkflowTask {
                run_key: key,
                logical_seq: LogicalTaskSeq::ONE,
                queue: selected.clone(),
                sticky_preferred: sticky.then(|| worker.clone()),
                normal_queue: sticky.then(|| normal.clone()),
                sticky_deadline: sticky.then_some(deadline),
                priority: None,
                order: None,
            },
            TaskSource::Default,
            None,
            Some(execution_home),
        )
        .await;
    let attempt = format!("sticky={sticky},warm={warm},conflict={conflict}");
    let probe = ReadProbe::start(key, attempt);
    if conflict {
        probe.inject_conflicts(1);
    }
    let mut headers = HeaderMap::new();
    headers.insert("authorization", "Bearer synthetic-worker".parse().unwrap());
    let forwarded = ForwardedPoll {
        headers,
        namespace: "default".into(),
        sticky,
        normal_task_queue: sticky.then(|| normal.task_queue.0.clone()),
        scoped_versioned: false,
        decorations: Arc::new(Mutex::new(None)),
    };
    let stamp = tokeira_kernel::WorkerVersionStamp {
        build_id: "b".into(),
        use_versioning: false,
    };
    let started = tokeira_runtime::scope_worker_stamp(
        Some(stamp.clone()),
        FORWARDED_POLL.scope(
            forwarded,
            queue_runtime.poll_workflow_task(selected, worker, Duration::from_secs(5)),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(started.run_key, key);
    let report = probe.report();
    drop(probe);
    let event = repo
        .read_history_event(key, started.token.started_event_id)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        event.kind,
        tokeira_kernel::HistoryEventKind::WorkflowTaskStarted { worker_version: Some(build), .. }
        if build == stamp
    ));
    let now = time::OffsetDateTime::now_utc();
    owner
        .submit(
            key,
            Command::Terminate(TerminateRequest {
                first_execution_run_id: None,
                reason: "baseline fixture cleanup".into(),
                details: None,
                identity: "read-baseline".into(),
                links: Vec::new(),
                request: RequestContext {
                    request_id: tokeira_types::RequestId("baseline-cleanup".into()),
                    ..RequestContext::unattributed(now)
                },
                now,
            }),
        )
        .await
        .unwrap();
    cancel.cancel();
    if let Some((accept, server)) = transport {
        accept.await.unwrap();
        server.await.unwrap();
    }
    stop(&queue_runtime).await;
    stop(&owner).await;
    let LoadedRun::Existing(state) = repo.load_run(key).await.unwrap() else {
        panic!("started run missing")
    };
    assert!(matches!(
        repo.delete_run_for_bundle(
            key,
            execution_home,
            tokeira_storage::DeleteRunRequest {
                expected_seq: state.transition_seq,
                deleted_at: time::OffsetDateTime::now_utc(),
            },
            WriteFence::Unfenced
        )
        .await
        .unwrap(),
        tokeira_storage::DeleteRunResult::Deleted { .. }
    ));
    repo.relinquish_bundle(execution_home, "read-owner".into(), epoch)
        .await
        .unwrap();
    repo.relinquish_bundle(queue_home, "read-queue".into(), queue_epoch)
        .await
        .unwrap();
    report
}

// Feature: queue-home-delivery, Property 6: Fewer reads without weakened start checks.
#[tokio::test]
async fn queue_home_delivery_exploration_read_baseline() {
    let subscriber = tracing_subscriber::fmt().with_test_writer().finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    for sticky in [false, true] {
        for warm in [false, true] {
            for conflict in [false, true] {
                let report = case(
                    Arc::new(InMemoryStore::with_shard_count(8)),
                    sticky,
                    warm,
                    conflict,
                    false,
                    true,
                )
                .await;
                assert_start_reads(&report, sticky, warm, conflict);
                let owner_loads: usize = report
                    .counts
                    .iter()
                    .filter(|((phase, kind), _)| {
                        phase.starts_with("execution-owner/") && *kind == "logical"
                    })
                    .map(|(_, count)| *count)
                    .sum();
                assert_eq!(
                    report
                        .counts
                        .get(&("queue-home/resolve", "logical"))
                        .copied()
                        .unwrap_or(0),
                    0
                );
                assert_eq!(owner_loads, 1 + usize::from(!warm) + usize::from(conflict));
                tracing::info!(?report, "queue-home delivery read baseline");
            }
        }
    }
}

// Feature: queue-home-delivery, Property 6: Fewer reads without weakened start checks.
#[cfg(feature = "dsql-integration")]
#[tokio::test]
async fn queue_home_delivery_live_read_baseline() -> Result<()> {
    let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let subscriber = tracing_subscriber::fmt()
        .with_test_writer()
        .without_time()
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let store = DsqlStore::from_database_url_for_tests(
        url,
        DsqlPoolConfig {
            migration: MigrationConfig {
                migrations_dir: std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            reservoir: ReservoirConfig::default(),
            shard_count: 8,
            ..DsqlPoolConfig::default()
        },
    )
    .await?;
    {
        let mut permit = ConnectionDirector::acquire(
            store.connection_director(),
            tokeira_storage::DbClass::Maintenance,
        )
        .await?;
        store
            .migration_runner()
            .apply_connection(permit.connection()?)
            .await?;
    }
    tokeira_storage::prepare_execution_placement(store.run_repository()).await?;
    let (director, repo, _, _, _) = store.into_parts();
    let repo = Arc::new(repo);
    let mut executed = 0;
    for split in [false, true] {
        for sticky in [false, true] {
            for warm in [false, true] {
                for conflict in [false, true] {
                    let report = case(repo.clone(), sticky, warm, conflict, split, true).await;
                    let logical = assert_start_reads(&report, sticky, warm, conflict);
                    for ((purpose, _), count) in &logical {
                        assert_eq!(
                            report.counts.get(&(*purpose, "sql/hot-state-fast")),
                            Some(count),
                            "{report:?}"
                        );
                        for operation in [
                            "sql/begin-read-snapshot",
                            "sql/hot-state-snapshot",
                            "sql/value-parts",
                            "sql/commit-read-snapshot",
                        ] {
                            assert_eq!(
                                report
                                    .counts
                                    .get(&(*purpose, operation))
                                    .copied()
                                    .unwrap_or(0),
                                if split { *count } else { 0 },
                                "{report:?}"
                            );
                        }
                    }
                    tracing::info!(split, ?report, "executed DSQL remote-start read baseline");
                    executed += 1;
                }
            }
        }
    }
    assert_eq!(executed, 16);
    director.shutdown().await?;
    Ok(())
}

struct InProcessStarter<R: RunRepository + 'static>(WorkflowTaskDispatchGrpc<R>);

impl<R: RunRepository + 'static> std::fmt::Debug for InProcessStarter<R> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("InProcessStarter")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl<R: RunRepository + 'static> WorkflowTaskStarter for InProcessStarter<R> {
    async fn start(
        &self,
        _home: ShardId,
        task: DispatchableWorkflowTask,
        worker: WorkerIdentity,
    ) -> Result<StartedWorkflowTask> {
        let context = FORWARDED_POLL.try_with(Clone::clone)?;
        let mut request = Request::new(StartWorkflowTaskRequest {
            run_key: task.run_key.0.as_bytes().to_vec(),
            logical_seq: task.logical_seq.0,
            namespace: context.namespace,
            task_queue: task.queue.task_queue.0,
            deployment: task.queue.deployment.map(|v| v.0),
            build_id: task.queue.build_id.map(|v| v.0),
            worker_identity: worker.0,
            sticky: context.sticky,
            normal_task_queue: context.normal_task_queue,
            scoped_versioned: context.scoped_versioned,
        });
        *request.metadata_mut() = super::super::peer_transport::start_metadata(context.headers);
        let response = self.0.start_workflow_task(request).await?.into_inner();
        Ok(serde_json::from_slice(&response.started_task_json)?)
    }
}

// Feature: queue-home-delivery, Property 6. Every phase meets the preparation budget.
#[tokio::test]
async fn queue_home_delivery_prepared_reads_in_process() {
    for sticky in [false, true] {
        for warm in [false, true] {
            for conflict in [false, true] {
                let report = case(
                    Arc::new(InMemoryStore::with_shard_count(8)),
                    sticky,
                    warm,
                    conflict,
                    false,
                    false,
                )
                .await;
                assert_start_reads(&report, sticky, warm, conflict);
                let queue = report
                    .counts
                    .get(&("queue-home/resolve", "logical"))
                    .copied()
                    .unwrap_or(0);
                let owner: usize = report
                    .counts
                    .iter()
                    .filter(|((phase, kind), _)| {
                        phase.starts_with("execution-owner/") && *kind == "logical"
                    })
                    .map(|(_, count)| count)
                    .sum();
                assert_eq!(
                    (queue, owner),
                    (0, 1 + usize::from(!warm) + usize::from(conflict)),
                    "{report:?}"
                );
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(100))]
    // Feature: queue-home-delivery, Property 6. Cache misses and conflicts retain their separate read costs.
    #[test]
    fn property_6_prepared_read_budget(sticky in any::<bool>(), warm in any::<bool>(), conflict in any::<bool>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let report = case(Arc::new(InMemoryStore::with_shard_count(8)), sticky, warm, conflict, false, false).await;
            assert_start_reads(&report, sticky, warm, conflict);
        });
    }
}
