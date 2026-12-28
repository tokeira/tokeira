//! Check authorization before namespace lookup and handler validation
//! (`service/frontend/fx.go:285-305`, `common/authorization/interceptor.go:160-184`,
//! `common/api/metadata.go:92-106,126,133-140,148-149,167-179,189-191 @ v1.32.0`).

use std::sync::{
    Mutex,
    atomic::{AtomicU8, Ordering},
};

use super::*;
use bytes::Bytes;
use http_body_util::Full;
use tokeira_auth::{
    AuthPrincipal, Authorizer, AuthzDecision, AuthzError, CallTarget, ClaimMapper, Claims,
    DefaultAuthorizer, GrantRules, JwksKeyProvider, JwtAuthenticator, JwtIssuerProfile,
};
use tokeira_edge::{
    Authenticator, HttpApiCatalog, HttpApiTranscoder, JsonRepresentation,
    MAX_NAMESPACE_NAME_LENGTH, PolicyAuthenticator, render_error,
};
use tokeira_proto::{
    common::WorkflowType,
    public::temporal::api::{schedule::v1 as schedule, workflow::v1 as workflow},
    taskqueue::TaskQueue,
};
use tokeira_runtime::{ScheduleEntry, TaskQueueConfigEntry};
use tokeira_storage::StoredWorkerDeployment;
use tokeira_types::DEFAULT_NAMESPACE_ID;
use tower::ServiceExt as _;

#[path = "authorization_order.rs"]
mod authorization_order;

const NAMESPACE: &str = "default";
const IDENTITY: &str = "operator";
const DEPLOYMENT: &str = "deployment-a";
pub(super) const DENIED: &str = "Request unauthorized.";
const NEXUS_DISABLED: &str = "Standalone Nexus operation is disabled";

/// What the policy under test decides; `Configured` is the stock role
/// authorizer behind a configured JWT issuer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum Mode {
    Allow = 0,
    Deny = 1,
    Configured = 2,
}

/// Records every decision the edge asks for, then decides by [`Mode`].
#[derive(Debug, Default)]
pub(super) struct RecordingAuthorizer {
    mode: AtomicU8,
    calls: Mutex<Vec<(String, Option<String>)>>,
}

impl RecordingAuthorizer {
    pub(super) fn set(&self, mode: Mode) {
        self.mode.store(mode as u8, Ordering::SeqCst);
    }

    fn take(&self) -> Vec<(String, Option<String>)> {
        std::mem::take(&mut *self.calls.lock().unwrap())
    }
}

impl Authorizer for RecordingAuthorizer {
    fn worker_preflight_is_final(&self) -> bool {
        DefaultAuthorizer.worker_preflight_is_final()
    }

    fn authorize(
        &self,
        claims: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<AuthzDecision, AuthzError> {
        self.calls.lock().unwrap().push((
            target.api_name.to_owned(),
            target.namespace.map(str::to_owned),
        ));
        match self.mode.load(Ordering::SeqCst) {
            0 => Ok(AuthzDecision::Allow {
                principal: Some(AuthPrincipal {
                    principal_type: "jwt".to_owned(),
                    name: IDENTITY.to_owned(),
                }),
            }),
            1 => Ok(AuthzDecision::Deny { reason: None }),
            _ => DefaultAuthorizer.authorize(claims, target),
        }
    }
}

/// The JWT mapper `tokeirad` builds for a configured issuer. Its key set is
/// empty: no caller in this test presents a verifiable token.
pub(super) fn configured_jwt_issuer() -> Arc<dyn ClaimMapper> {
    let keys = JwksKeyProvider::from_jwks("https://issuer.test/keys".to_owned(), br#"{"keys":[]}"#)
        .unwrap();
    Arc::new(JwtAuthenticator::new(vec![JwtIssuerProfile::new(
        "test".to_owned(),
        "https://issuer.test".to_owned(),
        String::new(),
        String::new(),
        GrantRules::default(),
        keys,
    )]))
}

/// The every-RPC fixture of `build_grpc_with_deployments`, admitting through
/// `authenticator` and returning the domain service, whose stores the
/// handlers write.
async fn authorized_grpc(
    store: Arc<InMemoryStore>,
    authenticator: Arc<dyn Authenticator>,
) -> (WorkflowServiceGrpc, WorkflowService) {
    let namespaces = Arc::new(InMemoryNamespaceCache::new());
    namespaces
        .insert(ResolvedNamespace::default())
        .await
        .unwrap();
    authorized_grpc_with_cache(store, authenticator, namespaces)
}

fn authorized_grpc_with_cache(
    store: Arc<InMemoryStore>,
    authenticator: Arc<dyn Authenticator>,
    namespaces: Arc<dyn NamespaceCache>,
) -> (WorkflowServiceGrpc, WorkflowService) {
    let worker_deployments: Arc<dyn WorkerDeploymentRepository> = store.clone();
    let runtime = Arc::new(
        TokeiraRuntime::new(
            store.clone(),
            4,
            LaneConfig::default(),
            TimerScannerConfig::default(),
            WorkflowTimeoutScannerConfig::default(),
        )
        .with_worker_deployment_repository(worker_deployments),
    );
    let workflow_broker = runtime.broker();
    let runtime_adapter = Arc::new(RuntimeAdapter::new(runtime));
    let service = WorkflowService::new(
        runtime_adapter.clone(),
        Arc::new(StoreExecutionResolver::new(
            store.clone(),
            DEFAULT_NAMESPACE_ID,
        )),
        Arc::new(EmptyVisibilityApi),
        store,
        Arc::new(InMemoryOperatorApi::new("tokeira-local", "0.1.0+test0001")),
        namespaces.clone(),
        Arc::new(EdgeInterceptors::configured(
            namespaces,
            authenticator,
            false,
        )),
        PollerRegistry::default(),
        PendingQueryStore::default(),
        workflow_broker,
        LongPollGate::new(None),
        Arc::new(LocalOnlyRouter),
    )
    .with_worker_deployment_runtime(runtime_adapter);
    (WorkflowServiceGrpc::new(service.clone()), service)
}

#[derive(Debug, Default)]
pub(super) struct AdmissionProbe {
    policy: Arc<RecordingAuthorizer>,
    reads: Mutex<Vec<String>>,
}

impl AdmissionProbe {
    pub(super) fn service(self: &Arc<Self>, allow: bool) -> WorkflowServiceGrpc {
        self.policy
            .set(if allow { Mode::Allow } else { Mode::Deny });
        authorized_grpc_with_cache(
            Arc::new(InMemoryStore::default()),
            Arc::new(PolicyAuthenticator::new(
                configured_jwt_issuer(),
                self.policy.clone(),
                false,
            )),
            self.clone(),
        )
        .0
    }

    pub(super) fn assert_call(&self, method: &str, namespace: &str, allowed: bool) {
        if namespace.len() > MAX_NAMESPACE_NAME_LENGTH {
            assert!(self.policy.take().is_empty(), "{method}");
            assert!(self.reads.lock().unwrap().is_empty(), "{method}");
            return;
        }
        let api = format!("/temporal.api.workflowservice.v1.WorkflowService/{method}");
        assert_eq!(self.policy.take(), [(api, Some(namespace.to_owned()))]);
        let reads = std::mem::take(&mut *self.reads.lock().unwrap());
        assert_eq!(
            reads,
            Vec::from_iter((allowed && !namespace.is_empty()).then_some(namespace)),
            "{method}"
        );
    }
}

#[async_trait]
impl NamespaceCache for AdmissionProbe {
    async fn get(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        assert_eq!(
            self.policy.calls.lock().unwrap().len(),
            1,
            "lookup before authorization"
        );
        self.reads.lock().unwrap().push(name.to_owned());
        Ok(match name {
            NAMESPACE => Some(ResolvedNamespace::default()),
            "deleted" => Some(ResolvedNamespace {
                state: tokeira_storage::NamespaceState::Deleted,
                ..ResolvedNamespace::active(name)
            }),
            _ => None,
        })
    }

    async fn get_by_id(&self, id: &str) -> Result<Option<ResolvedNamespace>> {
        self.load_by_id(id).await
    }

    async fn load_by_id(&self, id: &str) -> Result<Option<ResolvedNamespace>> {
        self.reads.lock().unwrap().push(id.to_owned());
        Ok((id == DEFAULT_NAMESPACE_ID.0.to_string()).then(ResolvedNamespace::default))
    }

    async fn list_all(&self) -> Result<Vec<ResolvedNamespace>> {
        panic!("admission must look up the requested name")
    }

    async fn insert(&self, _: ResolvedNamespace) -> Result<()> {
        panic!("admission must leave the namespace unchanged")
    }
}

#[tokio::test]
async fn worker_config_requires_namespace_admission_before_the_disabled_command() {
    let too_long = "n".repeat(MAX_NAMESPACE_NAME_LENGTH + 1);
    for allow in [false, true] {
        let probe = Arc::new(AdmissionProbe::default());
        let grpc = probe.service(allow);
        for namespace in [NAMESPACE, "missing", "", "deleted", &too_long] {
            let check = |method, status: tonic::Status, disabled| {
                probe.assert_call(method, namespace, allow);
                let expected = match namespace {
                    _ if namespace == too_long => {
                        (Code::InvalidArgument, "Namespace length exceeds limit.")
                    }
                    _ if !allow => (Code::PermissionDenied, DENIED),
                    "" => (Code::InvalidArgument, "Namespace is empty."),
                    "missing" => (Code::NotFound, "Namespace missing is not found."),
                    "deleted" => (
                        Code::FailedPrecondition,
                        "Namespace has invalid state: Deleted. Must be Registered or Deprecated.",
                    ),
                    _ => (Code::Unimplemented, disabled),
                };
                assert_eq!(
                    (status.code(), status.message()),
                    expected,
                    "{method} in {namespace}"
                );
            };
            let fetch = grpc
                .fetch_worker_config(Request::new(workflowservice::FetchWorkerConfigRequest {
                    namespace: namespace.into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            check(
                "FetchWorkerConfig",
                fetch,
                "FetchWorkerConfig command is not enabled.",
            );
            let update = grpc
                .update_worker_config(Request::new(workflowservice::UpdateWorkerConfigRequest {
                    namespace: namespace.into(),
                    ..Default::default()
                }))
                .await
                .unwrap_err();
            check(
                "UpdateWorkerConfig",
                update,
                "UpdateWorkerConfig command is not enabled.",
            );
        }
    }
}

#[tokio::test]
async fn standalone_nexus_requires_namespace_admission_before_refusal() {
    let too_long = "n".repeat(MAX_NAMESPACE_NAME_LENGTH + 1);
    for (allow, authorization) in [
        (false, None),
        (true, None),
        (true, Some("Bearer not-a-token")),
    ] {
        let probe = Arc::new(AdmissionProbe::default());
        let grpc = probe.service(allow);
        for namespace in [NAMESPACE, "missing", "", "deleted", &too_long] {
            let check = |method, status: tonic::Status| {
                // An unverifiable credential fails before the policy can allow it
                // (common/authorization/interceptor.go:145-153 @ v1.32.0).
                if authorization.is_some() {
                    assert!(probe.policy.take().is_empty(), "{method}");
                    assert!(probe.reads.lock().unwrap().is_empty(), "{method}");
                } else {
                    probe.assert_call(method, namespace, allow);
                }
                let expected = match namespace {
                    _ if namespace == too_long => {
                        (Code::InvalidArgument, "Namespace length exceeds limit.")
                    }
                    _ if !allow || authorization.is_some() => (Code::PermissionDenied, DENIED),
                    "" => (Code::InvalidArgument, "Namespace is empty."),
                    "missing" => (Code::NotFound, "Namespace missing is not found."),
                    "deleted" => (
                        Code::FailedPrecondition,
                        "Namespace has invalid state: Deleted. Must be Registered or Deprecated.",
                    ),
                    _ => (Code::Unimplemented, NEXUS_DISABLED),
                };
                assert_eq!(
                    (status.code(), status.message()),
                    expected,
                    "{method} in {namespace}"
                );
            };
            macro_rules! invoke {
                ($rpc:ident, $request:ident) => {{
                    let mut request = Request::new(workflowservice::$request {
                        namespace: namespace.into(),
                        ..Default::default()
                    });
                    if let Some(header) = authorization {
                        request
                            .metadata_mut()
                            .insert("authorization", header.parse().unwrap());
                    }
                    let method = stringify!($request).strip_suffix("Request").unwrap();
                    check(method, grpc.$rpc(request).await.unwrap_err());
                }};
            }
            invoke!(
                start_nexus_operation_execution,
                StartNexusOperationExecutionRequest
            );
            invoke!(
                describe_nexus_operation_execution,
                DescribeNexusOperationExecutionRequest
            );
            invoke!(
                poll_nexus_operation_execution,
                PollNexusOperationExecutionRequest
            );
            invoke!(
                list_nexus_operation_executions,
                ListNexusOperationExecutionsRequest
            );
            invoke!(
                count_nexus_operation_executions,
                CountNexusOperationExecutionsRequest
            );
            invoke!(
                request_cancel_nexus_operation_execution,
                RequestCancelNexusOperationExecutionRequest
            );
            invoke!(
                terminate_nexus_operation_execution,
                TerminateNexusOperationExecutionRequest
            );
            invoke!(
                delete_nexus_operation_execution,
                DeleteNexusOperationExecutionRequest
            );
        }
    }
}

#[tokio::test]
async fn worker_config_http_bindings_preserve_admission_and_refusal() {
    assert_disabled_http_bindings(&[
        (
            "POST",
            "workers/fetch-config",
            "FetchWorkerConfig",
            "FetchWorkerConfig command is not enabled.",
        ),
        (
            "POST",
            "workers/update-config",
            "UpdateWorkerConfig",
            "UpdateWorkerConfig command is not enabled.",
        ),
    ])
    .await;
}

#[tokio::test]
async fn standalone_nexus_http_bindings_preserve_admission_and_refusal() {
    // Delete has no HTTP binding (temporal/api/workflowservice/v1/service.proto:2041).
    assert_disabled_http_bindings(&[
        (
            "POST",
            "nexus-operations/op",
            "StartNexusOperationExecution",
            NEXUS_DISABLED,
        ),
        (
            "GET",
            "nexus-operations/op",
            "DescribeNexusOperationExecution",
            NEXUS_DISABLED,
        ),
        (
            "GET",
            "nexus-operations/op/poll",
            "PollNexusOperationExecution",
            NEXUS_DISABLED,
        ),
        (
            "GET",
            "nexus-operations",
            "ListNexusOperationExecutions",
            NEXUS_DISABLED,
        ),
        (
            "GET",
            "nexus-operation-count",
            "CountNexusOperationExecutions",
            NEXUS_DISABLED,
        ),
        (
            "POST",
            "nexus-operations/op/cancel",
            "RequestCancelNexusOperationExecution",
            NEXUS_DISABLED,
        ),
        (
            "POST",
            "nexus-operations/op/terminate",
            "TerminateNexusOperationExecution",
            NEXUS_DISABLED,
        ),
    ])
    .await;
}

async fn assert_disabled_http_bindings(bindings: &[(&str, &str, &str, &str)]) {
    let catalog = HttpApiCatalog::pinned().unwrap();
    let too_long = "n".repeat(MAX_NAMESPACE_NAME_LENGTH + 1);
    for &(verb, route, method, disabled) in bindings {
        for (namespace, allow, http_code, code, message) in [
            (
                too_long.as_str(),
                false,
                400,
                Code::InvalidArgument,
                "Namespace length exceeds limit.",
            ),
            (NAMESPACE, false, 403, Code::PermissionDenied, DENIED),
            ("missing", false, 403, Code::PermissionDenied, DENIED),
            (
                "missing",
                true,
                404,
                Code::NotFound,
                "Namespace missing is not found.",
            ),
            (NAMESPACE, true, 501, Code::Unimplemented, disabled),
        ] {
            let probe = Arc::new(AdmissionProbe::default());
            let grpc = probe.service(allow).into_service();
            for prefix in ["", "/api/v1"] {
                let path = format!("{prefix}/namespaces/{namespace}/{route}");
                let matched = catalog.recognize(verb, &path).unwrap().unwrap();
                let dispatch = HttpApiTranscoder::transcode(
                    &matched,
                    if verb == "POST" { b"{}" } else { b"" },
                    None,
                    JsonRepresentation::inbound(None),
                    JsonRepresentation::outbound(None, None),
                )
                .unwrap();
                let mut frame = vec![0];
                frame.extend_from_slice(
                    &u32::try_from(dispatch.protobuf.len())
                        .unwrap()
                        .to_be_bytes(),
                );
                frame.extend_from_slice(&dispatch.protobuf);
                let request = http::Request::post(&dispatch.grpc_path)
                    .header("content-type", "application/grpc")
                    .body(tonic::body::Body::new(Full::new(Bytes::from(frame))))
                    .unwrap();
                let response = grpc.clone().oneshot(request).await.unwrap();
                let status = tonic::Status::from_header_map(response.headers()).unwrap();
                probe.assert_call(method, namespace, allow);
                let rendered = render_error(
                    &dispatch.output,
                    dispatch.representation,
                    status.code() as i32,
                    status.message(),
                    Some(status.details()),
                )
                .unwrap();
                let body: serde_json::Value = serde_json::from_slice(&rendered.body).unwrap();
                assert_eq!(rendered.status, http_code, "{path}");
                assert_eq!(body["code"], code as i32, "{path}");
                assert_eq!(body["message"], message, "{path}");
            }
        }
    }
}

/// Everything the 22 calls can write, read back past the gRPC surface.
#[derive(Debug, PartialEq)]
struct NamespaceState {
    schedules: Vec<ScheduleEntry>,
    deployments: Vec<StoredWorkerDeployment>,
    task_queue_configs: Vec<TaskQueueConfigEntry>,
}

async fn namespace_state(service: &WorkflowService, store: &InMemoryStore) -> NamespaceState {
    let schedule_store = service.schedule_store();
    // A pass that a call has caused may still be under way.
    schedule_store.settle().await;
    let (page, _) = schedule_store
        .list_page(DEFAULT_NAMESPACE_ID, 1_000, &[], None)
        .await
        .unwrap();
    let mut schedules = Vec::new();
    for listed in page {
        let schedule = schedule_store.describe(DEFAULT_NAMESPACE_ID, &listed.schedule_id);
        schedules.push(schedule.await.unwrap());
    }
    let mut task_queue_configs = service
        .task_queue_config_store()
        .list(&DEFAULT_NAMESPACE_ID)
        .await
        .unwrap();
    task_queue_configs.sort_by(|left, right| format!("{left:?}").cmp(&format!("{right:?}")));
    NamespaceState {
        schedules,
        deployments: store
            .list_all_for_namespace(DEFAULT_NAMESPACE_ID)
            .await
            .unwrap(),
        task_queue_configs,
    }
}

/// Nothing it starts can change the namespace during a test.
fn every_fifty_years() -> schedule::Schedule {
    schedule::Schedule {
        spec: Some(schedule::ScheduleSpec {
            interval: vec![schedule::IntervalSpec {
                interval: Some(prost_types::Duration {
                    seconds: 50 * 365 * 86_400,
                    nanos: 0,
                }),
                phase: None,
            }],
            ..Default::default()
        }),
        action: Some(schedule::ScheduleAction {
            action: Some(schedule::schedule_action::Action::StartWorkflow(
                workflow::NewWorkflowExecutionInfo {
                    workflow_id: "scheduled".into(),
                    workflow_type: Some(WorkflowType {
                        name: "workflow".into(),
                    }),
                    task_queue: Some(TaskQueue {
                        name: "queue".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
        }),
        ..Default::default()
    }
}

/// The calls that act on a namespace's schedules, Worker Deployments or
/// task-queue configuration, in an order in which each, allowed, succeeds
/// against the state the previous ones leave.
#[derive(Clone, Copy, Debug)]
enum Call {
    CreateSchedule,
    DescribeSchedule,
    UpdateSchedule,
    PatchSchedule,
    ListScheduleMatchingTimes,
    ListSchedules,
    CountSchedules,
    DeleteSchedule,
    CreateWorkerDeployment,
    CreateWorkerDeploymentVersion,
    DescribeWorkerDeployment,
    DescribeWorkerDeploymentVersion,
    ListWorkerDeployments,
    ValidateWorkerDeploymentVersionComputeConfig,
    UpdateWorkerDeploymentVersionComputeConfig,
    UpdateWorkerDeploymentVersionMetadata,
    SetWorkerDeploymentRampingVersion,
    SetWorkerDeploymentCurrentVersion,
    SetWorkerDeploymentManager,
    DeleteWorkerDeploymentVersion,
    DeleteWorkerDeployment,
    UpdateTaskQueueConfig,
}

impl Call {
    const ALL: [Self; 22] = [
        Self::CreateSchedule,
        Self::DescribeSchedule,
        Self::UpdateSchedule,
        Self::PatchSchedule,
        Self::ListScheduleMatchingTimes,
        Self::ListSchedules,
        Self::CountSchedules,
        Self::DeleteSchedule,
        Self::CreateWorkerDeployment,
        Self::CreateWorkerDeploymentVersion,
        Self::DescribeWorkerDeployment,
        Self::DescribeWorkerDeploymentVersion,
        Self::ListWorkerDeployments,
        Self::ValidateWorkerDeploymentVersionComputeConfig,
        Self::UpdateWorkerDeploymentVersionComputeConfig,
        Self::UpdateWorkerDeploymentVersionMetadata,
        Self::SetWorkerDeploymentRampingVersion,
        Self::SetWorkerDeploymentCurrentVersion,
        Self::SetWorkerDeploymentManager,
        Self::DeleteWorkerDeploymentVersion,
        Self::DeleteWorkerDeployment,
        Self::UpdateTaskQueueConfig,
    ];

    fn api_name(self) -> String {
        format!("/temporal.api.workflowservice.v1.WorkflowService/{self:?}")
    }

    async fn invoke(
        self,
        grpc: &WorkflowServiceGrpc,
        authorization: Option<&str>,
    ) -> Result<(), tonic::Status> {
        fn request<T>(message: T, authorization: Option<&str>) -> Request<T> {
            let mut request = Request::new(message);
            if let Some(value) = authorization {
                request
                    .metadata_mut()
                    .insert("authorization", value.parse().unwrap());
            }
            request
        }
        let namespace = || NAMESPACE.to_owned();
        let identity = || IDENTITY.to_owned();
        let version = |build_id: &str| Some(deployment_version(DEPLOYMENT, build_id));
        match self {
            Self::CreateSchedule => grpc
                .create_schedule(request(
                    workflowservice::CreateScheduleRequest {
                        namespace: namespace(),
                        schedule_id: "created".into(),
                        schedule: Some(every_fifty_years()),
                        identity: identity(),
                        request_id: "create-schedule".into(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::DescribeSchedule => grpc
                .describe_schedule(request(
                    workflowservice::DescribeScheduleRequest {
                        namespace: namespace(),
                        schedule_id: "seeded".into(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::UpdateSchedule => grpc
                .update_schedule(request(
                    workflowservice::UpdateScheduleRequest {
                        namespace: namespace(),
                        schedule_id: "seeded".into(),
                        schedule: Some(every_fifty_years()),
                        identity: identity(),
                        request_id: "update-schedule".into(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::PatchSchedule => grpc
                .patch_schedule(request(
                    workflowservice::PatchScheduleRequest {
                        namespace: namespace(),
                        schedule_id: "seeded".into(),
                        patch: Some(schedule::SchedulePatch {
                            pause: "paused by the test".into(),
                            ..Default::default()
                        }),
                        identity: identity(),
                        request_id: "patch-schedule".into(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::ListScheduleMatchingTimes => grpc
                .list_schedule_matching_times(request(
                    workflowservice::ListScheduleMatchingTimesRequest {
                        namespace: namespace(),
                        schedule_id: "seeded".into(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::ListSchedules => grpc
                .list_schedules(request(
                    workflowservice::ListSchedulesRequest {
                        namespace: namespace(),
                        maximum_page_size: 10,
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::CountSchedules => grpc
                .count_schedules(request(
                    workflowservice::CountSchedulesRequest {
                        namespace: namespace(),
                        query: String::new(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::DeleteSchedule => grpc
                .delete_schedule(request(
                    workflowservice::DeleteScheduleRequest {
                        namespace: namespace(),
                        schedule_id: "seeded".into(),
                        identity: identity(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::CreateWorkerDeployment => grpc
                .create_worker_deployment(request(
                    workflowservice::CreateWorkerDeploymentRequest {
                        namespace: namespace(),
                        deployment_name: "created".into(),
                        identity: identity(),
                        request_id: "create-deployment".into(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::CreateWorkerDeploymentVersion => grpc
                .create_worker_deployment_version(request(
                    workflowservice::CreateWorkerDeploymentVersionRequest {
                        namespace: namespace(),
                        deployment_version: version("build-c"),
                        identity: identity(),
                        request_id: "create-version".into(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::DescribeWorkerDeployment => grpc
                .describe_worker_deployment(request(
                    workflowservice::DescribeWorkerDeploymentRequest {
                        namespace: namespace(),
                        deployment_name: DEPLOYMENT.into(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::DescribeWorkerDeploymentVersion => grpc
                .describe_worker_deployment_version(request(
                    workflowservice::DescribeWorkerDeploymentVersionRequest {
                        namespace: namespace(),
                        deployment_version: version("build-a"),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::ListWorkerDeployments => grpc
                .list_worker_deployments(request(
                    workflowservice::ListWorkerDeploymentsRequest {
                        namespace: namespace(),
                        page_size: 10,
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::ValidateWorkerDeploymentVersionComputeConfig => grpc
                .validate_worker_deployment_version_compute_config(request(
                    workflowservice::ValidateWorkerDeploymentVersionComputeConfigRequest {
                        namespace: namespace(),
                        deployment_version: version("build-a"),
                        identity: identity(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::UpdateWorkerDeploymentVersionComputeConfig => grpc
                .update_worker_deployment_version_compute_config(request(
                    workflowservice::UpdateWorkerDeploymentVersionComputeConfigRequest {
                        namespace: namespace(),
                        deployment_version: version("build-a"),
                        identity: identity(),
                        request_id: "compute-config".into(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::UpdateWorkerDeploymentVersionMetadata => grpc
                .update_worker_deployment_version_metadata(request(
                    workflowservice::UpdateWorkerDeploymentVersionMetadataRequest {
                        namespace: namespace(),
                        deployment_version: version("build-a"),
                        remove_entries: vec!["absent".into()],
                        identity: identity(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::SetWorkerDeploymentRampingVersion => grpc
                .set_worker_deployment_ramping_version(request(
                    workflowservice::SetWorkerDeploymentRampingVersionRequest {
                        namespace: namespace(),
                        deployment_name: DEPLOYMENT.into(),
                        build_id: "build-b".into(),
                        percentage: 25.0,
                        identity: identity(),
                        allow_no_pollers: true,
                        ignore_missing_task_queues: true,
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::SetWorkerDeploymentCurrentVersion => grpc
                .set_worker_deployment_current_version(request(
                    workflowservice::SetWorkerDeploymentCurrentVersionRequest {
                        namespace: namespace(),
                        deployment_name: DEPLOYMENT.into(),
                        build_id: "build-b".into(),
                        identity: identity(),
                        allow_no_pollers: true,
                        ignore_missing_task_queues: true,
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::SetWorkerDeploymentManager => grpc
                .set_worker_deployment_manager(request(
                    workflowservice::SetWorkerDeploymentManagerRequest {
                        namespace: namespace(),
                        deployment_name: DEPLOYMENT.into(),
                        identity: identity(),
                        new_manager_identity: Some(
                            workflowservice::set_worker_deployment_manager_request::NewManagerIdentity::Self_(
                                true,
                            ),
                        ),
                        conflict_token: Vec::new(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::DeleteWorkerDeploymentVersion => grpc
                .delete_worker_deployment_version(request(
                    workflowservice::DeleteWorkerDeploymentVersionRequest {
                        namespace: namespace(),
                        deployment_version: version("build-a"),
                        skip_drainage: true,
                        identity: identity(),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::DeleteWorkerDeployment => grpc
                .delete_worker_deployment(request(
                    workflowservice::DeleteWorkerDeploymentRequest {
                        namespace: namespace(),
                        deployment_name: "created".into(),
                        identity: identity(),
                    },
                    authorization,
                ))
                .await
                .map(drop),
            Self::UpdateTaskQueueConfig => grpc
                .update_task_queue_config(request(
                    workflowservice::UpdateTaskQueueConfigRequest {
                        namespace: namespace(),
                        identity: identity(),
                        task_queue: "configured".into(),
                        task_queue_type: enums::TaskQueueType::Activity as i32,
                        update_queue_rate_limit: Some(
                            workflowservice::update_task_queue_config_request::RateLimitUpdate {
                                rate_limit: Some(
                                    tokeira_proto::public::temporal::api::taskqueue::v1::RateLimit {
                                        requests_per_second: 5.0,
                                    },
                                ),
                                reason: "test".into(),
                            },
                        ),
                        ..Default::default()
                    },
                    authorization,
                ))
                .await
                .map(drop),
        }
    }
}

/// Every one of the calls asks the authorizer once, for its own API and the
/// request's namespace; a refusal is `PERMISSION_DENIED` before anything is
/// read or written; an allowed call is served.
#[tokio::test]
async fn namespace_store_calls_are_authorized_before_they_act() {
    let store = Arc::new(InMemoryStore::default());
    let authorizer = Arc::new(RecordingAuthorizer::default());
    let (grpc, service) = authorized_grpc(
        store.clone(),
        Arc::new(PolicyAuthenticator::new(
            configured_jwt_issuer(),
            authorizer.clone(),
            false,
        )),
    )
    .await;

    // Something for every write to change: a schedule, a deployment with two
    // versions, and a task queue's configuration.
    authorizer.set(Mode::Allow);
    grpc.create_schedule(Request::new(workflowservice::CreateScheduleRequest {
        namespace: NAMESPACE.into(),
        schedule_id: "seeded".into(),
        schedule: Some(every_fifty_years()),
        request_id: "seed-schedule".into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    grpc.create_worker_deployment(Request::new(
        workflowservice::CreateWorkerDeploymentRequest {
            namespace: NAMESPACE.into(),
            deployment_name: DEPLOYMENT.into(),
            identity: IDENTITY.into(),
            request_id: "seed-deployment".into(),
        },
    ))
    .await
    .unwrap();
    for build_id in ["build-a", "build-b"] {
        grpc.create_worker_deployment_version(Request::new(
            workflowservice::CreateWorkerDeploymentVersionRequest {
                namespace: NAMESPACE.into(),
                deployment_version: Some(deployment_version(DEPLOYMENT, build_id)),
                identity: IDENTITY.into(),
                request_id: format!("seed-{build_id}"),
                ..Default::default()
            },
        ))
        .await
        .unwrap();
    }
    Call::UpdateTaskQueueConfig
        .invoke(&grpc, None)
        .await
        .unwrap();
    authorizer.take();
    let seeded = namespace_state(&service, &store).await;

    // A denying policy, a caller with no credential and one with an
    // unverifiable credential under a configured issuer: each call is refused
    // after exactly one decision, and the namespace is as it was.
    for (mode, authorization) in [
        (Mode::Deny, None),
        (Mode::Configured, None),
        (Mode::Configured, Some("Bearer not-a-token")),
    ] {
        authorizer.set(mode);
        for call in Call::ALL {
            let status = call
                .invoke(&grpc, authorization)
                .await
                .expect_err("the caller may not use the namespace");
            assert_eq!(
                (status.code(), status.message()),
                (Code::PermissionDenied, DENIED),
                "{call:?} under {mode:?}"
            );
            let decisions = authorizer.take();
            // The claim mapper rejects unverifiable credentials before the
            // authorizer can make a decision
            // (`common/authorization/interceptor.go:145-153 @ v1.32.0`).
            let expected = if authorization.is_some() {
                Vec::new()
            } else {
                vec![(call.api_name(), Some(NAMESPACE.to_owned()))]
            };
            assert_eq!(decisions, expected, "{call:?} under {mode:?}");
        }
        assert_eq!(
            namespace_state(&service, &store).await,
            seeded,
            "a refused call changed the namespace under {mode:?}"
        );
    }

    // Allowed, each call is served, still after exactly one decision.
    authorizer.set(Mode::Allow);
    for call in Call::ALL {
        call.invoke(&grpc, None)
            .await
            .unwrap_or_else(|status| panic!("{call:?} allowed: {status:?}"));
        assert_eq!(
            authorizer.take(),
            vec![(call.api_name(), Some(NAMESPACE.to_owned()))],
            "{call:?}"
        );
    }
    let served = namespace_state(&service, &store).await;
    assert_eq!(
        served
            .schedules
            .iter()
            .map(|entry| entry.schedule_id.0.as_str())
            .collect::<Vec<_>>(),
        ["created"]
    );
    assert_eq!(
        served
            .deployments
            .iter()
            .map(|deployment| deployment.name.0.as_str())
            .collect::<Vec<_>>(),
        [DEPLOYMENT]
    );
}

/// Neither an empty nor an unknown namespace should expose handler errors.
/// The state check runs between authorization and handler validation
/// (`service/frontend/fx.go:285-305`,
/// `common/rpc/interceptor/namespace_validator.go:315-320 @ v1.32.0`).
#[tokio::test]
async fn namespace_store_calls_check_the_namespace_after_authorization() {
    let store = Arc::new(InMemoryStore::default());
    let authorizer = Arc::new(RecordingAuthorizer::default());
    let (grpc, _) = authorized_grpc(
        store,
        Arc::new(PolicyAuthenticator::new(
            configured_jwt_issuer(),
            authorizer.clone(),
            false,
        )),
    )
    .await;

    let update_with_memo = |namespace: &str, schedule| {
        Request::new(workflowservice::UpdateScheduleRequest {
            namespace: namespace.into(),
            schedule_id: "missing".into(),
            schedule,
            memo: Some(Default::default()),
            ..Default::default()
        })
    };
    for (mode, namespace, code, message) in [
        (Mode::Deny, "", Code::PermissionDenied, DENIED),
        (
            Mode::Allow,
            "",
            Code::InvalidArgument,
            "Namespace is empty.",
        ),
        (Mode::Deny, "missing", Code::PermissionDenied, DENIED),
        (
            Mode::Allow,
            "missing",
            Code::NotFound,
            "Namespace missing is not found.",
        ),
    ] {
        authorizer.set(mode);
        let create = grpc
            .create_schedule(Request::new(workflowservice::CreateScheduleRequest {
                namespace: namespace.into(),
                ..Default::default()
            }))
            .await
            .expect_err("admission precedes the request ID check");
        let update = grpc
            .update_schedule(update_with_memo(namespace, None))
            .await
            .expect_err("admission precedes the action and memo checks");
        let patch = grpc
            .patch_schedule(Request::new(workflowservice::PatchScheduleRequest {
                namespace: namespace.into(),
                ..Default::default()
            }))
            .await
            .expect_err("admission precedes the missing patch check");
        let count = grpc
            .count_schedules(Request::new(workflowservice::CountSchedulesRequest {
                namespace: namespace.into(),
                query: String::new(),
            }))
            .await
            .expect_err("no namespace to count in");
        let deployment = grpc
            .create_worker_deployment(Request::new(
                workflowservice::CreateWorkerDeploymentRequest {
                    namespace: namespace.into(),
                    deployment_name: String::new(),
                    identity: IDENTITY.into(),
                    request_id: "create".into(),
                },
            ))
            .await
            .expect_err("no namespace to create in");
        for status in [create, update, patch, count, deployment] {
            assert_eq!(
                (status.code(), status.message()),
                (code, message),
                "{namespace:?} under {mode:?}"
            );
        }
        assert_eq!(
            authorizer.take(),
            [
                Call::CreateSchedule,
                Call::UpdateSchedule,
                Call::PatchSchedule,
                Call::CountSchedules,
                Call::CreateWorkerDeployment,
            ]
            .map(|call| (call.api_name(), Some(namespace.to_owned())))
        );
    }

    authorizer.set(Mode::Allow);
    for (schedule, code, message) in [
        (
            None,
            Code::InvalidArgument,
            "Only StartWorkflow action is supported for schedules",
        ),
        (
            Some(every_fifty_years()),
            Code::FailedPrecondition,
            "memo updates are not supported on workflow-backed schedules",
        ),
    ] {
        let status = grpc
            .update_schedule(update_with_memo(NAMESPACE, schedule))
            .await
            .expect_err("action and memo checks precede schedule lookup");
        assert_eq!((status.code(), status.message()), (code, message));
        assert_eq!(
            authorizer.take(),
            [(Call::UpdateSchedule.api_name(), Some(NAMESPACE.to_owned()))]
        );
    }
}
