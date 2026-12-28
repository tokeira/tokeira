//! Exercise admission at the public RPC boundary, where routing and payload
//! limits can otherwise change which API the authorizer sees.

use super::*;
use crate::{errors::EdgeResult, grpc::admin_service::AdminServiceGrpc, routing::EdgeRouter};
use std::sync::atomic::AtomicUsize;
use tokeira_auth::{Authorizer, AuthzDecision, AuthzError, CallTarget, WorkerTarget};
use tokeira_proto::adminservice::{
    DescribeMutableStateRequest, admin_service_server::AdminService as _,
};
use tokeira_types::{ActivityTaskToken, DEFAULT_NAMESPACE_ID, ShardEpoch, WorkflowTaskToken};
use tonic::Code;

const ACTIONS: [Action; 9] = [
    Action::RecordActivityTaskHeartbeat,
    Action::RespondActivityTaskCompleted,
    Action::RespondActivityTaskFailed,
    Action::RespondActivityTaskCanceled,
    Action::RespondWorkflowTaskCompleted,
    Action::RespondWorkflowTaskFailed,
    Action::RespondQueryTaskCompleted,
    Action::RespondNexusTaskCompleted,
    Action::RespondNexusTaskFailed,
];

#[derive(Default)]
struct Policy {
    deny: bool,
    authentications: AtomicUsize,
    calls: Mutex<Vec<(String, Option<String>)>>,
}

#[async_trait]
impl ClaimMapper for Policy {
    async fn get_claims(&self, _: &str, _: &str) -> Result<Claims, AuthError> {
        self.authentications.fetch_add(1, Ordering::Relaxed);
        Ok(Claims::default())
    }
}

impl Authorizer for Policy {
    fn authorize(
        &self,
        _: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<AuthzDecision, AuthzError> {
        let reply = ACTIONS
            .iter()
            .any(|action| action.api_name() == target.api_name);
        assert_eq!(
            target.worker.map(|worker| worker.target),
            reply.then_some(WorkerTarget::Preflight)
        );
        self.calls.lock().unwrap().push((
            target.api_name.to_owned(),
            target.namespace.map(str::to_owned),
        ));
        Ok(if self.deny {
            AuthzDecision::Deny { reason: None }
        } else {
            AuthzDecision::Allow { principal: None }
        })
    }
}

impl Policy {
    fn check(&self, action: Action, expected: Option<&str>) {
        assert_eq!(
            self.authentications.swap(0, Ordering::Relaxed),
            usize::from(expected.is_some()),
            "{action:?}"
        );
        let calls = std::mem::take(&mut *self.calls.lock().unwrap());
        let expected: Vec<_> = expected
            .into_iter()
            .map(|name| {
                let namespace = (action != Action::DescribeMutableState).then(|| name.to_owned());
                (action.api_name().to_owned(), namespace)
            })
            .collect();
        assert_eq!(calls, expected, "{action:?}");
    }
}

fn service(
    policy: Arc<Policy>,
    router: Arc<dyn EdgeRouter>,
    runtime: Arc<dyn WorkflowRuntimeApi>,
    repo: Arc<dyn RunRepository>,
) -> WorkflowServiceGrpc {
    let cache = Arc::new(StaticNamespaceCache);
    let auth = Arc::new(PolicyAuthenticator::new(policy.clone(), policy, false));
    WorkflowServiceGrpc::new(WorkflowService::new(
        runtime,
        Arc::new(NoopResolver),
        Arc::new(EmptyVisibilityApi),
        repo,
        Arc::new(InMemoryOperatorApi::new("test", "test")),
        cache.clone(),
        Arc::new(EdgeInterceptors::configured(cache, auth, false)),
        PollerRegistry::default(),
        crate::PendingQueryStore::default(),
        tokeira_runtime::InMemoryBroker::default(),
        LongPollGate::new(None),
        router,
    ))
}

fn workflow_token(run_key: RunKey, namespace_id: NamespaceId) -> Vec<u8> {
    crate::task_token::encode(
        WorkflowTaskToken {
            run_key,
            logical_seq: LogicalTaskSeq(0),
            started_event_id: 0,
            attempt: 1,
            shard_epoch: ShardEpoch::ZERO,
        },
        namespace_id,
    )
    .unwrap()
}

async fn send(
    grpc: &WorkflowServiceGrpc,
    action: Action,
    namespace: &str,
    task_token: Vec<u8>,
    oversized: bool,
) -> Result<(), Status> {
    let identity = if oversized {
        "worker".into()
    } else {
        "x".repeat(translate::MAX_ID_LENGTH_LIMIT + 1)
    };
    macro_rules! reply {
        ($method:ident, $request:ident $(, $name:ident: $value:expr)*) => {
            grpc.$method(Request::new(workflowservice::$request {
                namespace: namespace.into(), task_token, $($name: $value,)*
                ..Default::default()
            })).await.map(|_| ())
        };
    }
    match action {
        Action::RecordActivityTaskHeartbeat => {
            reply!(record_activity_task_heartbeat, RecordActivityTaskHeartbeatRequest, details: oversized.then(oversized_payloads))
        }
        Action::RespondActivityTaskCompleted => {
            reply!(respond_activity_task_completed, RespondActivityTaskCompletedRequest, identity: identity, result: oversized.then(oversized_payloads))
        }
        Action::RespondActivityTaskFailed => {
            reply!(respond_activity_task_failed, RespondActivityTaskFailedRequest, identity: identity)
        }
        Action::RespondActivityTaskCanceled => {
            reply!(respond_activity_task_canceled, RespondActivityTaskCanceledRequest, identity: identity, details: oversized.then(oversized_payloads))
        }
        Action::RespondWorkflowTaskCompleted => reply!(
            respond_workflow_task_completed,
            RespondWorkflowTaskCompletedRequest
        ),
        Action::RespondWorkflowTaskFailed => {
            reply!(respond_workflow_task_failed, RespondWorkflowTaskFailedRequest, identity: identity)
        }
        Action::RespondQueryTaskCompleted => reply!(
            respond_query_task_completed,
            RespondQueryTaskCompletedRequest
        ),
        Action::RespondNexusTaskCompleted => reply!(
            respond_nexus_task_completed,
            RespondNexusTaskCompletedRequest
        ),
        Action::RespondNexusTaskFailed => {
            reply!(respond_nexus_task_failed, RespondNexusTaskFailedRequest)
        }
        _ => unreachable!(),
    }
}

async fn standalone_task(h: &Harness, id: &str) -> Vec<u8> {
    let mut trace = Trace::default();
    h.start(id, &Uuid::new_v4().to_string(), &mut trace).await;
    h.poll(&mut trace, id).await
}

#[tokio::test]
async fn named_workflow_and_activity_replies_reject_unknown_token_namespaces() {
    let h = Harness::new();
    let missing = NamespaceId::new();
    let run_key = RunKey::new();
    let activity = ActivityTaskToken {
        run_key,
        activity_id: "payment".into(),
        schedule_event_id: 1,
        attempt: 1,
        shard_epoch: ShardEpoch::ZERO,
    };
    // The token ID must resolve before it can be compared with the name
    // (common/rpc/interceptor/namespace_validator.go:233-249,349-364 @ v1.32.0).
    for (action, token) in [
        (
            Action::RespondWorkflowTaskCompleted,
            workflow_token(run_key, missing),
        ),
        (
            Action::RespondActivityTaskCompleted,
            crate::task_token::encode(activity, missing).unwrap(),
        ),
    ] {
        let status = send(&h.grpc, action, "default", token, false)
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::NotFound, "{action:?}: {status}");
        assert_eq!(
            status.message(),
            format!("Namespace {} is not found.", missing.0)
        );
    }
}

#[tokio::test]
async fn named_standalone_reply_resolves_the_outer_token_namespace() {
    let h = Harness::new();
    let issued = standalone_task(&h, "payment").await;
    for missing in [
        Uuid::new_v4().to_string(),
        "unregistered".into(),
        String::new(),
    ] {
        let mut token = issued.clone();
        // Override only the outer field, keeping the valid component reference
        // (proto/internal/temporal/server/api/token/v1/message.proto:39-55 @ v1.32.0).
        prost::encoding::string::encode(1, &missing, &mut token);
        for action in [
            Action::RecordActivityTaskHeartbeat,
            Action::RespondActivityTaskCompleted,
            Action::RespondActivityTaskFailed,
            Action::RespondActivityTaskCanceled,
        ] {
            let status = send(&h.grpc, action, "default", token.clone(), false)
                .await
                .unwrap_err();
            if missing.is_empty() {
                assert_eq!(status.code(), Code::InvalidArgument);
                assert_eq!(status.message(), "Namespace not set on request.");
            } else {
                assert_eq!(status.code(), Code::NotFound, "{action:?}: {status}");
                assert_eq!(
                    status.message(),
                    format!("Namespace {missing} is not found.")
                );
            }
        }
    }
}

#[tokio::test]
async fn namespace_length_precedes_authentication_and_authorization() {
    let policy = Arc::new(Policy {
        deny: true,
        ..Default::default()
    });
    let grpc = service(
        policy.clone(),
        Arc::new(LocalOnlyRouter),
        Arc::new(PollNoneRuntime),
        Arc::new(tokeira_storage::InMemoryStore::default()),
    );
    let admin = AdminServiceGrpc::new(grpc.inner.clone());
    let at_limit = "é".repeat(500);
    for name in [&at_limit, &format!("{at_limit}x")] {
        let check = |action, status: Status| {
            if name == &at_limit {
                assert_eq!(status.code(), Code::PermissionDenied, "{action:?}");
                policy.check(action, Some(name));
            } else {
                assert_eq!(status.code(), Code::InvalidArgument, "{action:?}");
                assert_eq!(status.message(), "Namespace length exceeds limit.");
                policy.check(action, None);
            }
        };
        let heartbeat = send(
            &grpc,
            Action::RecordActivityTaskHeartbeat,
            name,
            vec![],
            false,
        )
        .await;
        check(Action::RecordActivityTaskHeartbeat, heartbeat.unwrap_err());

        let start = grpc
            .start_workflow_execution(Request::new(
                workflowservice::StartWorkflowExecutionRequest {
                    namespace: name.clone(),
                    workflow_id: "workflow".into(),
                    workflow_type: Some(tokeira_proto::common::WorkflowType {
                        name: "test".into(),
                    }),
                    task_queue: Some(TaskQueue {
                        name: "queue".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ))
            .await;
        check(Action::StartWorkflowExecution, start.unwrap_err());

        let registration = grpc
            .register_namespace(Request::new(workflowservice::RegisterNamespaceRequest {
                namespace: name.clone(),
                ..Default::default()
            }))
            .await;
        check(Action::RegisterNamespace, registration.unwrap_err());

        let describe = admin
            .describe_mutable_state(Request::new(DescribeMutableStateRequest {
                namespace: name.clone(),
                ..Default::default()
            }))
            .await;
        check(Action::DescribeMutableState, describe.unwrap_err());
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    // Feature: v132-lifecycle-fidelity, Property 27
    // Overlong names skip authorization. Only omission needs a readable token to authorize.
    #[test]
    fn worker_reply_admission_order(
        suffix in prop::collection::vec(any::<u8>(), 0..64),
        excess in 1usize..64,
        task_id in "[a-z]{1,32}",
        lookup in any::<bool>(),
    ) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            check_matrix(suffix, excess, task_id, lookup).await;
        });
    }
}

async fn check_matrix(suffix: Vec<u8>, excess: usize, task_id: String, lookup: bool) {
    let h = Harness::new();
    let activity = standalone_task(&h, &task_id).await;
    let workflow = workflow_token(RunKey::new(), DEFAULT_NAMESPACE_ID);
    let query = format!(
        "query-task:{}:queue:{}",
        DEFAULT_NAMESPACE_ID.0,
        uuid::Uuid::nil()
    )
    .into_bytes();
    let nexus = NexusTaskToken {
        namespace_id: DEFAULT_NAMESPACE_ID.0.to_string(),
        task_queue: "queue".into(),
        task_id,
    }
    .encode()
    .unwrap();
    let long = "n".repeat(crate::namespace_cache::MAX_NAMESPACE_NAME_LENGTH + excess);
    let mut malformed = vec![0];
    malformed.extend(suffix);
    for deny in [true, false] {
        let policy = Arc::new(Policy {
            deny,
            ..Default::default()
        });
        let router: Arc<dyn EdgeRouter> = if lookup {
            Arc::new(LocalOwner::default())
        } else {
            Arc::new(LocalOnlyRouter)
        };
        let grpc = service(
            policy.clone(),
            router,
            Arc::new(PollNoneRuntime),
            Arc::new(tokeira_storage::InMemoryStore::default()),
        )
        .with_chasm_activity(h.bridge.clone());
        for action in ACTIONS {
            let valid = match action {
                Action::RespondWorkflowTaskCompleted | Action::RespondWorkflowTaskFailed => {
                    &workflow
                }
                Action::RespondQueryTaskCompleted => &query,
                Action::RespondNexusTaskCompleted | Action::RespondNexusTaskFailed => &nexus,
                _ => &activity,
            };
            for name in ["default", "", "missing", &long] {
                for (bytes, token_error) in [
                    (Vec::new(), Some("Task token not set on request.")),
                    (malformed.clone(), Some("Error deserializing task token.")),
                    (valid.clone(), None),
                ] {
                    let result = send(&grpc, action, name, bytes, false).await;
                    let target = match name {
                        name if name == long => None,
                        "" if token_error.is_some() => None,
                        "" => Some("default"),
                        name => Some(name),
                    };
                    policy.check(action, target);
                    let expected = if name == long {
                        Some((Code::InvalidArgument, "Namespace length exceeds limit."))
                    } else if deny && target.is_some() {
                        Some((Code::PermissionDenied, "Request unauthorized."))
                    } else if name == "missing" {
                        Some((Code::NotFound, "Namespace missing is not found."))
                    } else if let Some(message) = token_error {
                        Some((Code::InvalidArgument, message))
                    } else {
                        match action {
                            Action::RecordActivityTaskHeartbeat
                            | Action::RespondWorkflowTaskCompleted => None,
                            Action::RespondQueryTaskCompleted => {
                                Some((Code::NotFound, "query task not found, or already expired"))
                            }
                            Action::RespondNexusTaskCompleted => {
                                Some((Code::NotFound, "Nexus task not found or already expired"))
                            }
                            Action::RespondNexusTaskFailed => Some((
                                Code::InvalidArgument,
                                "request must contain error or failure",
                            )),
                            _ => Some((Code::InvalidArgument, "Identity length exceeds limit.")),
                        }
                    };
                    let actual = result.as_ref().err().map(|s| (s.code(), s.message()));
                    assert_eq!(
                        actual, expected,
                        "{action:?} {name:?} deny={deny} {token_error:?}"
                    );
                }
            }
        }
    }
}

#[derive(Default)]
struct LocalOwner(AtomicUsize);

#[async_trait]
impl EdgeRouter for LocalOwner {
    async fn route_workflow(&self, namespace: NamespaceId, _: &str) -> EdgeResult<RouteTarget> {
        assert_eq!(namespace, DEFAULT_NAMESPACE_ID);
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(RouteTarget::Local)
    }

    async fn route_task_queue(
        &self,
        _: NamespaceId,
        _: &str,
        _: TaskKind,
    ) -> EdgeResult<RouteTarget> {
        unreachable!()
    }

    async fn route_nexus_reply(&self, _: NamespaceId, queue: &str) -> EdgeResult<RouteTarget> {
        assert_eq!(queue, "queue");
        Ok(RouteTarget::Local)
    }
}

#[tokio::test]
async fn workflow_reply_local_fallback_reuses_admission() {
    let (_, runtime, _, _, activity) = crate::workflow_service::started_heartbeat_activity()
        .await
        .unwrap();
    let policy = Arc::new(Policy::default());
    let router = Arc::new(LocalOwner::default());
    let grpc = service(
        policy.clone(),
        router.clone(),
        Arc::new(crate::grpc::runtime_adapter::RuntimeAdapter::new(
            runtime.clone(),
        )),
        runtime.repo(),
    );
    for key in [activity.run_key, RunKey::new()] {
        for action in [
            Action::RespondWorkflowTaskCompleted,
            Action::RespondWorkflowTaskFailed,
        ] {
            let result = send(
                &grpc,
                action,
                "",
                workflow_token(key, DEFAULT_NAMESPACE_ID),
                false,
            )
            .await;
            if action == Action::RespondWorkflowTaskCompleted {
                result.unwrap();
            } else {
                assert_eq!(
                    result.unwrap_err().message(),
                    "Identity length exceeds limit."
                );
            }
            policy.check(action, Some("default"));
        }
    }
    assert_eq!(router.0.load(Ordering::SeqCst), 2);

    grpc.respond_activity_task_completed(Request::new(
        workflowservice::RespondActivityTaskCompletedRequest {
            task_token: crate::task_token::encode(activity, DEFAULT_NAMESPACE_ID).unwrap(),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    policy.check(Action::RespondActivityTaskCompleted, Some("default"));
    // One question decides both where the reply goes and whether this node takes it.
    assert_eq!(router.0.load(Ordering::SeqCst), 3);
    let next = runtime
        .poll_workflow_task(
            QueueKey {
                namespace_id: DEFAULT_NAMESPACE_ID,
                task_queue: TaskQueueName("queue-a".into()),
                task_kind: TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            WorkerIdentity("worker".into()),
            std::time::Duration::from_secs(1),
        )
        .await
        .unwrap()
        .expect("workflow task after activity completion");
    let token = crate::task_token::encode(next.token, DEFAULT_NAMESPACE_ID).unwrap();
    send(
        &grpc,
        Action::RespondWorkflowTaskCompleted,
        "default",
        token,
        false,
    )
    .await
    .unwrap();
    policy.check(Action::RespondWorkflowTaskCompleted, Some("default"));
    assert_eq!(router.0.load(Ordering::SeqCst), 4);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(8))]
    // Feature: v132-lifecycle-fidelity, Property 27
    // Conversion preserves the original API for either token codec and namespace source.
    #[test]
    fn oversized_activity_replies_keep_the_original_api(omit_standalone in any::<bool>(), omit_workflow in any::<bool>()) {
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap()
            .block_on(check_oversized(omit_standalone, omit_workflow));
    }
}

async fn check_oversized(omit_standalone: bool, omit_workflow: bool) {
    for action in [
        Action::RecordActivityTaskHeartbeat,
        Action::RespondActivityTaskCompleted,
        Action::RespondActivityTaskCanceled,
    ] {
        let h = Harness::new();
        let standalone = standalone_task(&h, "oversized").await;
        let (_, runtime, _, _, task) = crate::workflow_service::started_heartbeat_activity()
            .await
            .unwrap();
        let workflow = crate::task_token::encode(task, DEFAULT_NAMESPACE_ID).unwrap();
        let policy = Arc::new(Policy::default());
        let grpc = service(
            policy.clone(),
            Arc::new(LocalOnlyRouter),
            Arc::new(crate::grpc::runtime_adapter::RuntimeAdapter::new(
                runtime.clone(),
            )),
            runtime.repo(),
        )
        .with_chasm_activity(h.bridge);
        for (omit, token) in [(omit_standalone, standalone), (omit_workflow, workflow)] {
            let name = if omit { "" } else { "default" };
            send(&grpc, action, name, token, true).await.unwrap();
            policy.check(action, Some("default"));
        }
    }
}

#[tokio::test]
async fn direct_and_forwarded_replies_require_their_own_admission() {
    let policy = Arc::new(Policy {
        deny: true,
        ..Default::default()
    });
    let grpc = service(
        policy.clone(),
        Arc::new(LocalOnlyRouter),
        Arc::new(PollNoneRuntime),
        Arc::new(tokeira_storage::InMemoryStore::default()),
    );
    let headers = http::HeaderMap::new();
    let denied = grpc
        .inner
        .record_activity_task_heartbeat(
            &headers,
            crate::translate::RecordActivityTaskHeartbeatRequest {
                namespace: "default".to_owned(),
                task_token: Vec::new(),
                details: None,
                identity: String::new(),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(denied, crate::EdgeError::PermissionDenied { .. }));
    policy.check(Action::RecordActivityTaskHeartbeat, Some("default"));
    let denied = grpc
        .inner
        .respond_query_task_completed(
            &headers,
            "default".into(),
            Vec::new(),
            tokeira_runtime::QueryResult::Completed {
                result: Payloads::default(),
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(denied, crate::EdgeError::PermissionDenied { .. }));
    policy.check(Action::RespondQueryTaskCompleted, Some("default"));
    let denied = grpc
        .inner
        .respond_workflow_task_failed(
            &headers,
            "default".into(),
            Vec::new(),
            tokeira_kernel::WorkflowTaskFailedCause::NonDeterminismError,
            None,
            String::new(),
        )
        .await
        .unwrap_err();
    assert!(matches!(denied, crate::EdgeError::PermissionDenied { .. }));
    policy.check(Action::RespondWorkflowTaskFailed, Some("default"));
    let request = WorkflowServiceGrpc::forwarded_workflow_reply(Request::new(
        workflowservice::RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: workflow_token(RunKey::new(), DEFAULT_NAMESPACE_ID),
            ..Default::default()
        },
    ));
    let denied = grpc
        .respond_workflow_task_completed(request)
        .await
        .unwrap_err();
    assert_eq!(denied.code(), Code::PermissionDenied);
    policy.check(Action::RespondWorkflowTaskCompleted, Some("default"));
}

#[tokio::test]
async fn by_id_replies_keep_one_decision_when_converted_to_failure() {
    let h = Harness::new();
    let policy = Arc::new(Policy::default());
    let grpc = service(
        policy.clone(),
        Arc::new(LocalOnlyRouter),
        Arc::new(PollNoneRuntime),
        Arc::new(tokeira_storage::InMemoryStore::default()),
    )
    .with_chasm_activity(h.bridge.clone());
    for (action, expected) in [
        (
            Action::RecordActivityTaskHeartbeatById,
            "Heartbeat details exceed size limit.",
        ),
        (
            Action::RespondActivityTaskCompletedById,
            "Complete result exceeds size limit.",
        ),
        (
            Action::RespondActivityTaskCanceledById,
            "Cancel details exceed size limit.",
        ),
    ] {
        let id = action.as_str();
        let run_id = Uuid::new_v4().to_string();
        let mut trace = Trace::default();
        h.start(id, &run_id, &mut trace).await;
        h.poll(&mut trace, id).await;
        let heartbeat = |details| {
            Request::new(workflowservice::RecordActivityTaskHeartbeatByIdRequest {
                namespace: "default".into(),
                activity_id: id.into(),
                run_id: run_id.clone(),
                details,
                ..Default::default()
            })
        };
        grpc.record_activity_task_heartbeat_by_id(heartbeat(None))
            .await
            .unwrap();
        policy.check(Action::RecordActivityTaskHeartbeatById, Some("default"));
        match action {
            Action::RecordActivityTaskHeartbeatById => {
                let response = grpc
                    .record_activity_task_heartbeat_by_id(heartbeat(Some(oversized_payloads())))
                    .await
                    .unwrap();
                assert!(response.into_inner().cancel_requested);
            }
            Action::RespondActivityTaskCompletedById => {
                grpc.respond_activity_task_completed_by_id(Request::new(
                    workflowservice::RespondActivityTaskCompletedByIdRequest {
                        namespace: "default".into(),
                        activity_id: id.into(),
                        run_id: run_id.clone(),
                        result: Some(oversized_payloads()),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
            }
            Action::RespondActivityTaskCanceledById => {
                grpc.respond_activity_task_canceled_by_id(Request::new(
                    workflowservice::RespondActivityTaskCanceledByIdRequest {
                        namespace: "default".into(),
                        activity_id: id.into(),
                        run_id: run_id.clone(),
                        details: Some(oversized_payloads()),
                        ..Default::default()
                    },
                ))
                .await
                .unwrap();
            }
            _ => unreachable!(),
        }
        policy.check(action, Some("default"));
        let failure = standalone_failure(&h, id, &run_id).await;
        assert!(is_server_failure(&failure, expected));
    }
}
