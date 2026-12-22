//! `DescribeTaskQueue` with `report_task_reachability`, answered from real
//! visibility queries over seeded runs. `tokeira-engine` covers the same call
//! end to end, with versions that workers registered.

use std::{
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use super::*;
use crate::{
    grpc::runtime_adapter::RuntimeAdapter,
    translate::{
        CountActivityExecutionsRequest, CountActivityExecutionsResponse,
        CountWorkflowExecutionsRequest, CountWorkflowExecutionsResponse,
        ListActivityExecutionsRequest, ListActivityExecutionsResponse,
        ListWorkflowExecutionsRequest, ListWorkflowExecutionsResponse,
    },
    workflow_service::WorkerDeploymentRuntimeApi,
};
use tokeira_projection::{
    InMemoryVisibilityStore, SearchAttrType, VisibilityApi, VisibilityQueryService,
    VisibilitySnapshot, VisibilityStore,
};
use tokeira_proto::enums::{BuildIdTaskReachability as Reachability, DescribeTaskQueueMode};
use tokeira_runtime::{
    CreateDeployment, CreateVersion, InMemoryNexusEndpointStore, NexusEndpointRegistry,
    WorkerComputeReconciler,
};
use tokeira_storage::{
    ConflictToken, DeploymentCasResult, DeploymentKey, DeploymentName, DrainageInfo,
    InMemoryWorkerComputeRepository, PersistenceCapacityExhausted, StoredWorkerDeployment,
    VersionDrainageStatus, WorkerDeploymentRepository, WorkerDeploymentVersionStatus,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, TaskKey, in_task,
        repository::HookedRepository,
    },
};
use tokeira_types::{
    ArchetypeId, IncarnationId, SearchAttrValue, TransitionSeq, VisibilityLifecycleState,
};
use tonic::Code;
use workflowservice::DescribeTaskQueueRequest;

const QUEUE: &str = r#"it's a "queue" \ q"#;
/// The token of a caller that no role lets read either namespace.
const STRANGER: &str = "stranger";

struct Visibility {
    store: InMemoryVisibilityStore,
    service: VisibilityQueryService<InMemoryVisibilityStore>,
    /// The namespace ID and the query of each count since the last look.
    reads: Mutex<Vec<(String, String)>>,
    offline: AtomicBool,
}

impl Visibility {
    fn new() -> Self {
        let store = InMemoryVisibilityStore::default();
        Self {
            service: VisibilityQueryService::new(store.clone()),
            store,
            reads: Mutex::default(),
            offline: AtomicBool::new(false),
        }
    }

    /// Record or replace the one run with this number.
    async fn set_run(
        &self,
        namespace_id: NamespaceId,
        number: u128,
        queue: &str,
        status: &str,
        build_ids: &[&str],
    ) {
        let run_id = RunId(Uuid::from_u128(number));
        let open = status == "Running";
        self.store
            .upsert_snapshot(&VisibilitySnapshot {
                namespace_id,
                archetype_id: ArchetypeId::WORKFLOW,
                run_key: RunKey(run_id.0),
                business_id: format!("order-{number}"),
                run_id,
                authority_epoch: 0,
                source_transition_seq: TransitionSeq(1),
                status_keyword: status.into(),
                lifecycle_state: if open {
                    VisibilityLifecycleState::Open
                } else {
                    VisibilityLifecycleState::Closed
                },
                start_time: OffsetDateTime::UNIX_EPOCH,
                update_time: OffsetDateTime::UNIX_EPOCH,
                close_time: (!open).then_some(OffsetDateTime::UNIX_EPOCH),
                execution_type: Some("order".into()),
                task_queue: Some(TaskQueueName(queue.into())),
                transition_count: 1,
                history_size_bytes: 0,
                memo: Memo::default(),
                search_attributes: SearchAttributes::default(),
                search_attr_generation: 0,
            })
            .await
            .unwrap();
        let attribute = self
            .store
            .resolve_attr(namespace_id, "BuildIds")
            .await
            .unwrap()
            .expect("seeded with the namespace");
        if !build_ids.is_empty() {
            let values = build_ids.iter().map(ToString::to_string).collect();
            self.store
                .upsert_search_attr_index(
                    RunKey(run_id.0),
                    namespace_id,
                    attribute.attr_id,
                    SearchAttrType::KeywordList,
                    &SearchAttrValue::KeywordList(values),
                )
                .await
                .unwrap();
        }
    }

    fn take_reads(&self) -> Vec<String> {
        let reads = std::mem::take(&mut *self.reads.lock().unwrap());
        reads.into_iter().map(|(_, query)| query).collect()
    }
}

#[async_trait]
impl VisibilityApi for Visibility {
    async fn count_workflows(
        &self,
        req: CountWorkflowExecutionsRequest,
    ) -> Result<CountWorkflowExecutionsResponse> {
        self.reads
            .lock()
            .unwrap()
            .push((req.namespace.clone(), req.query.clone().unwrap_or_default()));
        anyhow::ensure!(!self.offline.load(Ordering::SeqCst), "database offline");
        self.service.count_workflows(req).await
    }

    async fn list_workflows(
        &self,
        _: ListWorkflowExecutionsRequest,
    ) -> Result<ListWorkflowExecutionsResponse> {
        unreachable!()
    }

    async fn list_activities(
        &self,
        _: ArchetypeId,
        _: ListActivityExecutionsRequest,
    ) -> Result<ListActivityExecutionsResponse> {
        unreachable!()
    }

    async fn count_activities(
        &self,
        _: ArchetypeId,
        _: CountActivityExecutionsRequest,
    ) -> Result<CountActivityExecutionsResponse> {
        unreachable!()
    }

    async fn apply_deletion(&self, _: tokeira_storage::ProjectionRecord) -> Result<()> {
        unreachable!()
    }
}

/// The calls to the deployment and compute controller stores since the last
/// look, by method name.
#[derive(Debug, Default)]
struct RegistryCalls {
    methods: Mutex<Vec<String>>,
    /// The method that times out.
    failing: Mutex<Option<&'static str>>,
}

impl RegistryCalls {
    fn take(&self) -> Vec<String> {
        std::mem::take(&mut *self.methods.lock().unwrap())
    }
}

#[async_trait]
impl StoreHook for RegistryCalls {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        self.methods.lock().unwrap().push(call.method.clone());
        if *self.failing.lock().unwrap() == Some(call.method.as_str()) {
            StoreDecision::Fault(StoreFault::TimeoutBeforeApply)
        } else {
            StoreDecision::Apply
        }
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

/// A deployment store whose admission limit refuses the read of a deployment.
struct AtCapacity;

#[async_trait]
impl WorkerDeploymentRepository for AtCapacity {
    async fn load_deployment(&self, _: &DeploymentKey) -> Result<Option<StoredWorkerDeployment>> {
        Err(anyhow::anyhow!("no connection").context(PersistenceCapacityExhausted))
    }
    async fn list_all_for_namespace(&self, _: NamespaceId) -> Result<Vec<StoredWorkerDeployment>> {
        Ok(Vec::new())
    }
    async fn put_deployment(
        &self,
        _: StoredWorkerDeployment,
        _: Option<ConflictToken>,
    ) -> Result<DeploymentCasResult> {
        unreachable!()
    }
    async fn delete_deployment(
        &self,
        _: &DeploymentKey,
        _: ConflictToken,
    ) -> Result<DeploymentCasResult> {
        unreachable!()
    }
    async fn count_deployments(&self, _: NamespaceId, _: usize) -> Result<usize> {
        unreachable!()
    }
    async fn list_deployments(
        &self,
        _: NamespaceId,
        _: Option<&DeploymentName>,
        _: usize,
    ) -> Result<Vec<StoredWorkerDeployment>> {
        unreachable!()
    }
}

struct TokenClaims;

#[async_trait]
impl ClaimMapper for TokenClaims {
    async fn get_claims(&self, token: &str, _extra: &str) -> Result<Claims, AuthError> {
        Ok(Claims {
            subject: "caller".into(),
            system: if token == STRANGER {
                Role::UNDEFINED
            } else {
                Role::READER
            },
            ..Claims::default()
        })
    }
}

fn runtime_with(
    store: Arc<tokeira_storage::InMemoryStore>,
    deployments: Arc<dyn WorkerDeploymentRepository>,
) -> tokeira_runtime::TokeiraRuntime<tokeira_storage::InMemoryStore> {
    tokeira_runtime::TokeiraRuntime::new(
        store,
        1,
        tokeira_runtime::LaneConfig::default(),
        tokeira_runtime::TimerScannerConfig::default(),
        tokeira_runtime::WorkflowTimeoutScannerConfig::default(),
    )
    .with_worker_deployment_repository(deployments)
}

struct Fixture {
    grpc: WorkflowServiceGrpc,
    visibility: Arc<Visibility>,
    default_id: NamespaceId,
    other_id: NamespaceId,
}

impl Fixture {
    async fn new() -> Self {
        Self::build(None).await
    }

    /// The default namespace also has the deployment `orders`. Its version
    /// `blue` is due for a drainage check, which would write the record, and
    /// has a compute controller store to read provider checks from.
    async fn with_draining_deployment() -> (Self, Arc<RegistryCalls>) {
        let store = Arc::new(tokeira_storage::InMemoryStore::default());
        let calls = Arc::new(RegistryCalls::default());
        let deployments = Arc::new(HookedRepository::new(store.clone(), calls.clone()));
        let runtime = runtime_with(store.clone(), deployments.clone());
        let registry = runtime.deployment_registry().unwrap();
        registry.set_worker_compute_reconciler(WorkerComputeReconciler::new(
            deployments,
            Arc::new(HookedRepository::new(
                Arc::new(InMemoryWorkerComputeRepository::default()),
                calls.clone(),
            )),
            NexusEndpointRegistry::new(Arc::new(InMemoryNexusEndpointStore::new())),
            IncarnationId::new(),
        ));
        let namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        let deployment_name = DeploymentName("orders".into());
        let build_id = tokeira_storage::BuildId("blue".into());
        in_task(TaskKey::root("create"), async {
            registry
                .create_deployment(CreateDeployment {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    request_id: "create".into(),
                    identity: "operator".into(),
                })
                .await
                .unwrap();
            registry
                .create_version(CreateVersion {
                    namespace_id,
                    deployment_name: deployment_name.clone(),
                    build_id: build_id.clone(),
                    compute_config: Default::default(),
                    request_id: "create-version".into(),
                    identity: "operator".into(),
                })
                .await
                .unwrap();
        })
        .await;
        let key = DeploymentKey {
            namespace_id,
            deployment_name,
        };
        let mut record = store.load_deployment(&key).await.unwrap().unwrap();
        let token = record.conflict_token;
        let version = record.versions.get_mut(&build_id).unwrap();
        version.status = WorkerDeploymentVersionStatus::Draining;
        version.drainage_info = Some(DrainageInfo {
            status: VersionDrainageStatus::Draining,
            last_changed_time: OffsetDateTime::UNIX_EPOCH,
            last_checked_time: OffsetDateTime::UNIX_EPOCH,
        });
        store.put_deployment(record, Some(token)).await.unwrap();
        calls.take();
        let api = Arc::new(RuntimeAdapter::new(Arc::new(runtime)));
        (Self::build(Some(api)).await, calls)
    }

    async fn build(deployments: Option<Arc<dyn WorkerDeploymentRuntimeApi>>) -> Self {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        let visibility = Arc::new(Visibility::new());
        let default = ResolvedNamespace::default();
        let other = ResolvedNamespace::active("other");
        let (default_id, other_id) = (default.namespace_id, other.namespace_id);
        for namespace in [default, other] {
            visibility
                .store
                .register_attr(
                    namespace.namespace_id,
                    "BuildIds".into(),
                    SearchAttrType::KeywordList,
                )
                .await
                .unwrap();
            cache.insert(namespace).await.unwrap();
        }
        let interceptors = EdgeInterceptors::configured(
            cache.clone(),
            Arc::new(PolicyAuthenticator::new(
                Arc::new(TokenClaims),
                Arc::new(DefaultAuthorizer),
                false,
            )),
            true,
        );
        let mut service = WorkflowService::new_with_buffered_queries_and_history_wait_registry(
            Arc::new(PollNoneRuntime),
            Arc::new(NoopResolver),
            visibility.clone(),
            Arc::new(tokeira_storage::InMemoryStore::default()),
            Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
            cache,
            Arc::new(interceptors),
            PollerRegistry::default(),
            crate::PendingQueryStore::default(),
            tokeira_runtime::BufferedQueryRegistry::default(),
            tokeira_runtime::InMemoryBroker::default(),
            LongPollGate::new(None),
            Arc::new(LocalOnlyRouter),
            HistoryWaitRegistry::default(),
        );
        if let Some(deployments) = deployments {
            service = service.with_worker_deployment_runtime(deployments);
        }
        Self {
            grpc: WorkflowServiceGrpc::new(service),
            visibility,
            default_id,
            other_id,
        }
    }

    async fn describe(
        &self,
        token: &str,
        request: DescribeTaskQueueRequest,
    ) -> Result<BTreeMap<String, Reachability>, Status> {
        let mut request = Request::new(request);
        request
            .metadata_mut()
            .insert("authorization", token.parse().unwrap());
        let response = self.grpc.describe_task_queue(request).await?.into_inner();
        Ok(response
            .versions_info
            .into_iter()
            .map(|(id, version)| (id, version.task_reachability()))
            .collect())
    }

    /// The answer for one build ID of `QUEUE` in the default namespace.
    async fn reachability_of(&self, build_id: &str) -> Reachability {
        let answers = self
            .describe("reader", asking("default", &[build_id]))
            .await
            .unwrap();
        assert_eq!(answers.len(), 1);
        answers[build_id]
    }
}

fn asking(namespace: &str, build_ids: &[&str]) -> DescribeTaskQueueRequest {
    DescribeTaskQueueRequest {
        namespace: namespace.into(),
        task_queue: named_task_queue(Some(QUEUE)),
        api_mode: DescribeTaskQueueMode::Enhanced as i32,
        versions: Some(
            tokeira_proto::public::temporal::api::taskqueue::v1::TaskQueueVersionSelection {
                build_ids: build_ids.iter().map(ToString::to_string).collect(),
                ..Default::default()
            },
        ),
        report_task_reachability: true,
        ..Default::default()
    }
}

// The queries are those of `makeBuildIdQuery`
// (service/matching/reachability.go:233-277 @ v1.32.0).
#[tokio::test]
async fn each_build_id_says_whether_tasks_can_still_reach_it() {
    let fixture = Fixture::new().await;
    let (visibility, id) = (&fixture.visibility, fixture.default_id);
    let runs: [(u128, &str, &str, &[&str]); 5] = [
        (1, QUEUE, "Running", &["assigned:open", "versioned:open"]),
        (2, QUEUE, "Completed", &["versioned:closed"]),
        (
            3,
            QUEUE,
            "Completed",
            &["assigned:closed.2", "versioned:closed.2"],
        ),
        // Neither run counts for "none": the first has moved on and is open,
        // and the second is on another queue.
        (4, QUEUE, "Running", &["assigned:open", "versioned:none"]),
        (
            5,
            "another",
            "Running",
            &["assigned:none", "versioned:none"],
        ),
    ];
    for (number, queue, status, build_ids) in runs {
        visibility
            .set_run(id, number, queue, status, build_ids)
            .await;
    }
    let mut request = asking(
        "default",
        &["open", "closed", "closed.2", "none", "orders:blue"],
    );
    request.versions.as_mut().unwrap().unversioned = true;
    let answers = fixture.describe("reader", request).await.unwrap();
    assert_eq!(
        answers,
        BTreeMap::from([
            (String::new(), Reachability::Reachable),
            ("open".into(), Reachability::Reachable),
            ("closed".into(), Reachability::ClosedWorkflowsOnly),
            ("closed.2".into(), Reachability::ClosedWorkflowsOnly),
            ("none".into(), Reachability::Unreachable),
            // Written as a deployment version, so it is not looked up.
            ("orders:blue".into(), Reachability::Unspecified),
        ])
    );
    let query = |value: &str, status: &str| {
        format!(
            r#"TaskQueue = 'it\'s a \"queue\" \\ q' AND BuildIds IN ('{value}') AND ExecutionStatus {status} "Running""#
        )
    };
    assert_eq!(
        visibility.take_reads(),
        [
            query("assigned:closed", "="),
            query("versioned:closed", "!="),
            query("assigned:closed.2", "="),
            query("versioned:closed.2", "!="),
            query("assigned:none", "="),
            query("versioned:none", "!="),
            query("assigned:open", "="),
        ]
    );
}

// New runs start there while no assignment rule says otherwise
// (service/matching/reachability.go:197-214 @ v1.32.0).
#[tokio::test]
async fn the_unversioned_queue_is_reachable_whatever_runs_it_has() {
    let runs: [Option<(&str, &[&str])>; 5] = [
        None,
        Some(("Running", &["unversioned"])),
        Some(("Running", &[])),
        Some(("Completed", &["unversioned"])),
        Some(("Completed", &[])),
    ];
    for run in runs {
        let fixture = Fixture::new().await;
        if let Some((status, build_ids)) = run {
            fixture
                .visibility
                .set_run(fixture.default_id, 1, QUEUE, status, build_ids)
                .await;
        }
        // Without a selection the request is about the unversioned queue.
        let mut unselected = asking("default", &[]);
        unselected.versions = None;
        for request in [asking("default", &[""]), unselected] {
            assert_eq!(
                fixture.describe("reader", request).await.unwrap(),
                BTreeMap::from([(String::new(), Reachability::Reachable)]),
                "{run:?}"
            );
        }
        assert!(fixture.visibility.take_reads().is_empty());
    }
}

#[tokio::test]
async fn runs_are_only_read_for_an_enhanced_request_that_asks() {
    let fixture = Fixture::new().await;
    let asks = asking("default", &["b"]);
    let silent = DescribeTaskQueueRequest {
        report_task_reachability: false,
        report_stats: true,
        report_pollers: true,
        ..asks.clone()
    };
    assert_eq!(
        fixture.describe("reader", silent).await.unwrap(),
        BTreeMap::from([("b".to_owned(), Reachability::Unspecified)])
    );
    let default_mode = DescribeTaskQueueRequest {
        api_mode: DescribeTaskQueueMode::Unspecified as i32,
        ..asks.clone()
    };
    for request in [default_mode, asking("default", &[])] {
        assert!(
            fixture
                .describe("reader", request)
                .await
                .unwrap()
                .is_empty()
        );
    }
    assert!(fixture.visibility.take_reads().is_empty());
}

// Without a type there is nothing to describe. An entry would have to say
// whether tasks reach the ID, and "not reported" is only for a deployment version.
#[tokio::test]
async fn a_request_without_a_known_task_type_lists_no_version() {
    let fixture = Fixture::new().await;
    let unspecified = TaskQueueType::Unspecified as i32;
    for types in [vec![unspecified], vec![unspecified, 99]] {
        for id in ["", "b"] {
            let request = DescribeTaskQueueRequest {
                task_queue_types: types.clone(),
                ..asking("default", &[id])
            };
            let answers = fixture.describe("reader", request).await.unwrap();
            assert_eq!(answers, BTreeMap::new(), "{types:?} {id:?}");
        }
    }
    assert!(fixture.visibility.take_reads().is_empty());
}

// One minute for open runs and ten for closed ones
// (common/dynamicconfig/constants.go:587-596 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_answer_is_reused_until_its_lifetime_ends() {
    const TICK: Duration = Duration::from_millis(1);
    let fixture = Fixture::new().await;
    let (visibility, id) = (&fixture.visibility, fixture.default_id);
    visibility
        .set_run(id, 1, QUEUE, "Running", &["assigned:b", "versioned:b"])
        .await;
    assert_eq!(fixture.reachability_of("b").await, Reachability::Reachable);
    assert_eq!(visibility.take_reads().len(), 1);

    visibility
        .set_run(id, 1, QUEUE, "Completed", &["assigned:b", "versioned:b"])
        .await;
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(fixture.reachability_of("b").await, Reachability::Reachable);
    assert!(visibility.take_reads().is_empty());
    tokio::time::advance(TICK).await;
    assert_eq!(
        fixture.reachability_of("b").await,
        Reachability::ClosedWorkflowsOnly
    );
    assert_eq!(visibility.take_reads().len(), 2);

    // Retention takes the closed run. The open answer is read again each
    // minute while the closed one still holds.
    visibility.set_run(id, 1, "another", "Completed", &[]).await;
    tokio::time::advance(Duration::from_secs(10 * 60)).await;
    assert_eq!(
        fixture.reachability_of("b").await,
        Reachability::ClosedWorkflowsOnly
    );
    let reads = visibility.take_reads();
    assert_eq!(reads.len(), 1);
    assert!(reads[0].contains("assigned:b"));
    tokio::time::advance(TICK).await;
    assert_eq!(
        fixture.reachability_of("b").await,
        Reachability::Unreachable
    );
    let reads = visibility.take_reads();
    assert_eq!(reads.len(), 1);
    assert!(reads[0].contains("versioned:b"));

    // "No runs" is kept just as long.
    visibility
        .set_run(id, 1, QUEUE, "Running", &["assigned:b"])
        .await;
    assert_eq!(
        fixture.reachability_of("b").await,
        Reachability::Unreachable
    );
    assert!(visibility.take_reads().is_empty());
    tokio::time::advance(Duration::from_secs(60)).await;
    assert_eq!(fixture.reachability_of("b").await, Reachability::Reachable);
}

#[tokio::test]
async fn a_kept_answer_stays_in_its_namespace_and_behind_authorization() {
    let fixture = Fixture::new().await;
    fixture
        .visibility
        .set_run(fixture.default_id, 1, QUEUE, "Running", &["assigned:b"])
        .await;
    assert_eq!(fixture.reachability_of("b").await, Reachability::Reachable);
    assert_eq!(
        fixture
            .describe("reader", asking("other", &["b"]))
            .await
            .unwrap()["b"],
        Reachability::Unreachable
    );
    let namespaces: Vec<_> = std::mem::take(&mut *fixture.visibility.reads.lock().unwrap())
        .into_iter()
        .map(|(namespace, _)| namespace)
        .collect();
    let (default, other) = (
        fixture.default_id.0.to_string(),
        fixture.other_id.0.to_string(),
    );
    assert_eq!(namespaces, [default, other.clone(), other]);

    let refused = fixture
        .describe(STRANGER, asking("default", &["b"]))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::PermissionDenied);
    assert!(fixture.visibility.take_reads().is_empty());
}

#[tokio::test]
async fn a_visibility_failure_fails_the_describe_and_is_not_kept() {
    let fixture = Fixture::new().await;
    let visibility = &fixture.visibility;
    visibility
        .set_run(fixture.default_id, 1, QUEUE, "Completed", &["versioned:b"])
        .await;
    visibility.offline.store(true, Ordering::SeqCst);
    let failure = fixture
        .describe("reader", asking("default", &["b"]))
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::Unavailable);
    assert_eq!(
        failure.message(),
        "CountWorkflowExecutions operation failed.: database offline"
    );
    visibility.offline.store(false, Ordering::SeqCst);
    assert_eq!(
        fixture.reachability_of("b").await,
        Reachability::ClosedWorkflowsOnly
    );
}

/// Both IDs have a dot, so each needs to know whether a deployment has the name
/// before it: `orders` exists and `1` doesn't.
async fn describe_dotted_build_ids(
    fixture: &Fixture,
) -> Result<BTreeMap<String, Reachability>, Status> {
    let request = asking("default", &["1.0.3", "orders.blue"]);
    in_task(
        TaskKey::root("describe"),
        fixture.describe("reader", request),
    )
    .await
}

fn dotted_answers() -> BTreeMap<String, Reachability> {
    BTreeMap::from([
        ("1.0.3".into(), Reachability::Unreachable),
        ("orders.blue".into(), Reachability::Unspecified),
    ])
}

#[tokio::test]
async fn a_dotted_build_id_costs_one_deployment_read_and_no_write() {
    let (fixture, calls) = Fixture::with_draining_deployment().await;
    let answers = describe_dotted_build_ids(&fixture).await.unwrap();
    assert_eq!(answers, dotted_answers());
    // The listing is the queue's routing, which every describe reads.
    assert_eq!(
        calls.take(),
        [
            "list_all_for_namespace",
            "load_deployment",
            "load_deployment"
        ]
    );
}

#[tokio::test]
async fn a_failing_provider_check_store_does_not_fail_the_describe() {
    let (fixture, calls) = Fixture::with_draining_deployment().await;
    *calls.failing.lock().unwrap() = Some("load_provider_checks");
    let answers = describe_dotted_build_ids(&fixture).await.unwrap();
    assert_eq!(answers, dotted_answers());
}

// An unknown answer must not pass for "no such deployment", which would report
// a version that is in use as unreachable.
#[tokio::test]
async fn a_failed_deployment_read_fails_the_describe_and_can_be_retried() {
    let (fixture, calls) = Fixture::with_draining_deployment().await;
    *calls.failing.lock().unwrap() = Some("load_deployment");
    for build_id in ["orders.blue", "1.0.3"] {
        let failure = in_task(
            TaskKey::root("describe"),
            fixture.describe("reader", asking("default", &[build_id])),
        )
        .await
        .unwrap_err();
        assert_eq!(failure.code(), Code::Unavailable, "{build_id}");
        assert!(
            failure.message().contains("worker deployment read failed"),
            "{failure:?}"
        );
    }
    assert!(fixture.visibility.take_reads().is_empty());

    *calls.failing.lock().unwrap() = None;
    let answers = describe_dotted_build_ids(&fixture).await.unwrap();
    assert_eq!(answers, dotted_answers());
}

#[tokio::test]
async fn a_refused_deployment_read_fails_the_describe_as_resource_exhausted() {
    let runtime = runtime_with(Arc::default(), Arc::new(AtCapacity));
    let fixture = Fixture::build(Some(Arc::new(RuntimeAdapter::new(Arc::new(runtime))))).await;
    let failure = fixture
        .describe("reader", asking("default", &["orders.blue"]))
        .await
        .unwrap_err();
    assert_eq!(failure.code(), Code::ResourceExhausted);
    assert_eq!(failure.message(), "System Persistence Max QPS Reached.");
}
