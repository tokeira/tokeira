//! Every new method inherits the common admission checks automatically. Only
//! exceptions to namespace handling and fixed handler replies are listed here.
//! The wire path and body come from the public descriptors, independently of
//! the edge action table (service/frontend/fx.go:294-305 @ v1.32.0).

use super::*;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use prost::Message;
use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MapKey, MessageDescriptor, MethodDescriptor, Value,
};
use tokeira_edge::{
    Action, NamespaceDeletionApi, OperatorApi, OperatorService,
    grpc::operator_service::OperatorServiceGrpc,
    metrics::{GRPC_ERROR_TOTAL, GRPC_REQUEST_TOTAL},
};
use tokeira_kernel::limits::BLOB_SIZE_LIMIT_ERROR;
use tokeira_proto::{
    common::{Payload, Payloads},
    operatorservice::{AddSearchAttributesRequest, operator_service_server::OperatorService as _},
};
use tokio_util::sync::CancellationToken;
use tonic::Status;

const WORKFLOW: &str = "temporal.api.workflowservice.v1.WorkflowService";
const OPERATOR: &str = "temporal.api.operatorservice.v1.OperatorService";
const NO_NAMESPACE: &[&str] = &[
    "ListNamespaces",
    "GetSearchAttributes",
    "GetClusterInfo",
    "GetSystemInfo",
    "AddOrUpdateRemoteCluster",
    "RemoveRemoteCluster",
    "ListClusters",
    "GetNexusEndpoint",
    "CreateNexusEndpoint",
    "UpdateNexusEndpoint",
    "DeleteNexusEndpoint",
    "ListNexusEndpoints",
];
const OPTIONAL: &[&str] = &[
    "AddSearchAttributes",
    "RemoveSearchAttributes",
    "ListSearchAttributes",
];
const LOCAL: &[&str] = &[
    "DescribeNamespace",
    "RegisterNamespace",
    "UpdateNamespace",
    "DeprecateNamespace",
    "DeleteNamespace",
];

fn methods() -> Vec<MethodDescriptor> {
    let pool = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET).unwrap();
    [WORKFLOW, OPERATOR]
        .into_iter()
        .flat_map(|service| {
            pool.get_service_by_name(service)
                .unwrap()
                .methods()
                .collect::<Vec<_>>()
        })
        .collect()
}

fn path(method: &MethodDescriptor) -> String {
    format!("/{}/{}", method.parent_service().full_name(), method.name())
}

#[test]
fn public_actions_match_the_wire_methods_exactly() {
    let mut paths: Vec<_> = methods().iter().map(path).collect();
    let mut actions: Vec<_> = Action::ALL
        .iter()
        .filter(|action| !matches!(action, Action::HealthRead | Action::DescribeMutableState))
        .map(|action| action.api_name())
        .collect();
    paths.sort();
    actions.sort();
    assert_eq!(paths, actions);
}

fn hostile_value(kind: Kind, depth: usize) -> Value {
    match kind {
        Kind::Double => Value::F64(-1.0),
        Kind::Float => Value::F32(-1.0),
        Kind::Int32 | Kind::Sint32 | Kind::Sfixed32 => Value::I32(-1),
        Kind::Int64 | Kind::Sint64 | Kind::Sfixed64 => Value::I64(-1),
        Kind::Uint32 | Kind::Fixed32 => Value::U32(u32::MAX),
        Kind::Uint64 | Kind::Fixed64 => Value::U64(u64::MAX),
        Kind::Bool => Value::Bool(true),
        Kind::String => Value::String("bad\0text".into()),
        Kind::Bytes => Value::Bytes(Bytes::from_static(&[0xff])),
        Kind::Enum(_) => Value::EnumNumber(9999),
        Kind::Message(desc) => Value::Message(hostile_message(desc, depth)),
    }
}

fn hostile_message(desc: MessageDescriptor, depth: usize) -> DynamicMessage {
    let mut message = DynamicMessage::new(desc.clone());
    if depth == 0 {
        return message;
    }
    for field in desc.fields() {
        if matches!(field.name(), "id" | "namespace_id") {
            continue;
        }
        let value = if field.is_map() {
            let Kind::Message(entry) = field.kind() else {
                unreachable!()
            };
            let key = match entry.map_entry_key_field().kind() {
                Kind::String => MapKey::String("bad\0key".into()),
                other => MapKey::default_value(&other),
            };
            let value = hostile_value(entry.map_entry_value_field().kind(), depth - 1);
            Value::Map([(key, value)].into())
        } else {
            let value = hostile_value(field.kind(), depth - 1);
            if field.is_list() {
                Value::List(vec![value])
            } else {
                value
            }
        };
        message.set_field(&field, value);
    }
    message
}

fn wire_request(path: &str, body: &DynamicMessage) -> http::Request<tonic::body::Body> {
    let mut frame = vec![0];
    frame.extend_from_slice(&u32::try_from(body.encoded_len()).unwrap().to_be_bytes());
    body.encode(&mut frame).unwrap();
    http::Request::post(path)
        .header("content-type", "application/grpc")
        .body(tonic::body::Body::new(Full::new(Bytes::from(frame))))
        .unwrap()
}

struct NoDeletion;

#[async_trait]
impl NamespaceDeletionApi for NoDeletion {
    async fn reclaim_namespace_runs(&self, _: NamespaceId, _: &CancellationToken) -> Result<()> {
        panic!("invalid calls must never delete a namespace")
    }
}

fn operator(probe: &Arc<AdmissionProbe>, api: Arc<InMemoryOperatorApi>) -> OperatorServiceGrpc {
    let auth = Arc::new(PolicyAuthenticator::new(
        configured_jwt_issuer(),
        probe.policy.clone(),
        false,
    ));
    let interceptors = EdgeInterceptors::configured(probe.clone(), auth, false);
    OperatorServiceGrpc::new(
        OperatorService::new(api, Arc::new(interceptors))
            .with_namespace_deletion(probe.clone(), Arc::new(NoDeletion)),
    )
}

fn refusal(method: &str) -> Option<(Code, String)> {
    let message = match method {
        "UpdateWorkerBuildIdCompatibility" | "GetWorkerBuildIdCompatibility" => {
            return Some((Code::PermissionDenied, "Worker versioning v0.1 (Version Set-based, deprecated) is disabled on this namespace.".into()));
        }
        "UpdateWorkerVersioningRules"
        | "GetWorkerVersioningRules"
        | "GetWorkerTaskReachability" => {
            return Some((
                Code::PermissionDenied,
                "Worker versioning v0.2 (Rules-based, deprecated) is disabled on this namespace."
                    .into(),
            ));
        }
        "ListArchivedWorkflowExecutions" => {
            return Some((
                Code::InvalidArgument,
                "Cluster is not configured for visibility archival.".into(),
            ));
        }
        "DescribeDeployment"
        | "ListDeployments"
        | "GetDeploymentReachability"
        | "GetCurrentDeployment"
        | "SetCurrentDeployment" => {
            "Deployments are deprecated and no longer supported, use Worker Deployments instead"
        }
        "CreateWorkflowRule"
        | "DescribeWorkflowRule"
        | "DeleteWorkflowRule"
        | "ListWorkflowRules"
        | "TriggerWorkflowRule" => {
            return Some((
                Code::Unimplemented,
                format!("method {method} not supported"),
            ));
        }
        "AddOrUpdateRemoteCluster" => "add_or_update_remote_cluster",
        "RemoveRemoteCluster" => "remove_remote_cluster",
        _ => return None,
    };
    Some((Code::Unimplemented, message.into()))
}

#[tokio::test]
async fn every_public_method_authorizes_before_validation() {
    let probe = Arc::new(AdmissionProbe::default());
    let workflow = probe.service(false).into_service();
    let operator =
        operator(&probe, Arc::new(InMemoryOperatorApi::new("local", "test"))).into_service();
    for method in methods() {
        let name = method.name();
        let path = path(&method);
        let namespace = method.input().get_field_by_name("namespace");
        assert_eq!(namespace.is_none(), NO_NAMESPACE.contains(&name), "{path}");
        let token = method.input().get_field_by_name("task_token").is_some();
        for hostile in [false, true] {
            let mut body = if hostile {
                hostile_message(method.input(), 3)
            } else {
                DynamicMessage::new(method.input())
            };
            for (deny, target) in [
                (true, NAMESPACE),
                (true, "missing"),
                (true, ""),
                (false, "missing"),
                (false, ""),
                (false, NAMESPACE),
            ] {
                let backfill = token && target.is_empty();
                let expected = if backfill {
                    (
                        Code::InvalidArgument,
                        if hostile {
                            "Error deserializing task token."
                        } else {
                            "Task token not set on request."
                        }
                        .to_owned(),
                    )
                } else if deny {
                    (Code::PermissionDenied, DENIED.to_owned())
                } else if target == NAMESPACE {
                    match refusal(name) {
                        Some(status) => status,
                        None if name == "PollWorkflowExecutionUpdate" && !hostile => (
                            Code::InvalidArgument,
                            "UpdateRef is not set on request.".into(),
                        ),
                        None => continue,
                    }
                } else if namespace.is_none() {
                    continue;
                } else if target == "missing" {
                    if name == "RegisterNamespace" {
                        continue;
                    }
                    (Code::NotFound, "Namespace missing is not found.".to_owned())
                } else if OPTIONAL.contains(&name) {
                    continue;
                } else {
                    (
                        Code::InvalidArgument,
                        if LOCAL.contains(&name) {
                            "Namespace not set on request."
                        } else {
                            "Namespace is empty."
                        }
                        .to_owned(),
                    )
                };
                probe
                    .policy
                    .set(if deny { Mode::Deny } else { Mode::Allow });
                if let Some(field) = &namespace {
                    body.set_field(field, Value::String(target.into()));
                }
                let request = wire_request(&path, &body);
                let response = if method.parent_service().full_name() == WORKFLOW {
                    workflow.clone().oneshot(request).await.unwrap()
                } else {
                    operator.clone().oneshot(request).await.unwrap()
                };
                let case = format!("{path} hostile={hostile} deny={deny} namespace={target:?}");
                let status = Status::from_header_map(response.headers())
                    .unwrap_or_else(|| panic!("unexpected success for {case}"));
                assert_eq!(
                    (status.code(), status.message()),
                    (expected.0, expected.1.as_str()),
                    "{case}"
                );
                let calls = probe.policy.take();
                let reads = std::mem::take(&mut *probe.reads.lock().unwrap());
                if deny || backfill {
                    assert!(reads.is_empty(), "{case} {reads:?}");
                }
                if backfill {
                    assert!(calls.is_empty(), "{case}");
                } else {
                    assert_eq!(calls.len(), 1, "{case}");
                    assert_eq!(calls[0].0, path, "{case}");
                    assert_eq!(
                        calls[0].1.as_deref().unwrap_or_default(),
                        namespace.as_ref().map_or("", |_| target),
                        "{case}"
                    );
                }
            }
        }
    }
}

/// An unsupported client hears of it after a denial, a missing namespace or an
/// unreadable token, and before anything else that is wrong with its request
/// (service/frontend/fx.go:294-314 @ v1.32.0).
#[tokio::test]
async fn every_public_method_checks_the_client_before_validation() {
    let probe = Arc::new(AdmissionProbe::default());
    let workflow = probe.service(false).into_service();
    let operator =
        operator(&probe, Arc::new(InMemoryOperatorApi::new("local", "test"))).into_service();
    let unsupported = (
        Code::FailedPrecondition,
        "Client version 2.0.0 is not supported. Server supports temporal-go versions: <2.0.0",
    );
    for method in methods() {
        let name = method.name();
        let path = path(&method);
        let namespace = method.input().get_field_by_name("namespace");
        // Describe and Delete look the name up in their handlers.
        let resolved = namespace.is_some()
            && !["RegisterNamespace", "DescribeNamespace", "DeleteNamespace"].contains(&name);
        let token = method.input().get_field_by_name("task_token").is_some();
        let mut body = hostile_message(method.input(), 3);
        for (deny, target) in [(true, NAMESPACE), (false, "missing"), (false, NAMESPACE)] {
            let expected = if deny {
                (Code::PermissionDenied, DENIED)
            } else if target == "missing" && resolved {
                (Code::NotFound, "Namespace missing is not found.")
            } else if token {
                (Code::InvalidArgument, "Error deserializing task token.")
            } else {
                unsupported
            };
            probe
                .policy
                .set(if deny { Mode::Deny } else { Mode::Allow });
            if let Some(field) = &namespace {
                body.set_field(field, Value::String(target.into()));
            }
            let mut request = wire_request(&path, &body);
            let headers = request.headers_mut();
            headers.insert("client-name", "temporal-go".parse().unwrap());
            headers.insert("client-version", "2.0.0".parse().unwrap());
            let response = if method.parent_service().full_name() == WORKFLOW {
                workflow.clone().oneshot(request).await.unwrap()
            } else {
                operator.clone().oneshot(request).await.unwrap()
            };
            let case = format!("{path} deny={deny} namespace={target:?}");
            let status = Status::from_header_map(response.headers())
                .unwrap_or_else(|| panic!("unexpected success for {case}"));
            assert_eq!((status.code(), status.message()), expected, "{case}");
            // The probe checks the order of each call by itself.
            probe.policy.take();
            probe.reads.lock().unwrap().clear();
        }
    }
}

#[tokio::test]
async fn describe_by_id_authorizes_the_empty_name_before_loading() {
    let probe = Arc::new(AdmissionProbe::default());
    for allow in [false, true] {
        let grpc = probe.service(allow);
        for id in [DEFAULT_NAMESPACE_ID.0.to_string(), "missing".into()] {
            let result = grpc
                .describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
                    id: id.clone(),
                    ..Default::default()
                }))
                .await;
            if !allow {
                assert_eq!(result.unwrap_err().code(), Code::PermissionDenied);
            } else if id == "missing" {
                assert_eq!(result.unwrap_err().code(), Code::NotFound);
            } else {
                result.unwrap();
            }
            assert_eq!(
                probe.policy.take(),
                [(Action::DescribeNamespace.api_name().to_owned(), None)]
            );
            assert_eq!(
                std::mem::take(&mut *probe.reads.lock().unwrap()),
                Vec::from_iter(allow.then_some(id))
            );
        }
    }
}

fn attributes(namespace: &str, fields: &[(&str, i32)]) -> Request<AddSearchAttributesRequest> {
    Request::new(AddSearchAttributesRequest {
        namespace: namespace.into(),
        search_attributes: fields.iter().map(|(k, v)| (k.to_string(), *v)).collect(),
    })
}

#[tokio::test]
async fn add_search_attributes_validates_the_whole_map_before_writing() {
    let probe = Arc::new(AdmissionProbe::default());
    let api = Arc::new(InMemoryOperatorApi::new("local", "test"));
    let grpc = operator(&probe, api.clone());
    for (namespace, fields, expected) in [
        ("", vec![], "SearchAttributes are not set on request."),
        ("", vec![("Good", 2)], "Namespace is not set on request."),
        (
            "",
            vec![("Bad", 9999)],
            "Unknown search attribute type: 9999.",
        ),
        (
            NAMESPACE,
            vec![("Good", 2), ("Bad", 9999), ("Last", 2)],
            "Unknown search attribute type: 9999.",
        ),
        (
            NAMESPACE,
            vec![("Good", 2), ("WorkflowId", 2)],
            "Search attribute WorkflowId is reserved by system.",
        ),
        (
            NAMESPACE,
            vec![("Good", 2), ("BuildIds", 2)],
            "Search attribute BuildIds is reserved by system.",
        ),
        (
            NAMESPACE,
            vec![("Good", 2), ("Memo", 2)],
            "Search attribute Memo is reserved by system.",
        ),
        (
            NAMESPACE,
            vec![("Good", 2), ("TemporalUser", 2)],
            "Search attribute TemporalUser is reserved by system.",
        ),
    ] {
        let mut request = attributes(namespace, &fields);
        if fields.len() == 3 {
            // Iteration order varies. Put the unknown type last so a
            // write-as-you-go implementation always leaks a prior entry.
            let map = &mut request.get_mut().search_attributes;
            *map.get_mut("Bad").unwrap() = 2;
            *map.values_mut().last().unwrap() = 9999;
        }
        let status = grpc.add_search_attributes(request).await.unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(status.message(), expected);
        assert!(
            api.list_search_attributes(Some(NAMESPACE))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(probe.policy.take().len(), 1);
    }
}

#[tokio::test]
async fn accepted_request_shapes_make_one_decision_each() {
    let probe = Arc::new(AdmissionProbe::default());
    let grpc = probe.service(true);
    let check = |action: Action| {
        assert_eq!(
            probe.policy.take(),
            [(action.api_name().to_owned(), Some(NAMESPACE.to_owned()))]
        )
    };
    grpc.list_workflow_executions(Request::new(
        workflowservice::ListWorkflowExecutionsRequest {
            namespace: NAMESPACE.into(),
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    check(Action::ListWorkflowExecutions);
    grpc.describe_namespace(Request::new(workflowservice::DescribeNamespaceRequest {
        namespace: NAMESPACE.into(),
        ..Default::default()
    }))
    .await
    .unwrap();
    check(Action::DescribeNamespace);
    for oversized in [false, true] {
        let recorder = DebuggingRecorder::new();
        let _guard = ::metrics::set_default_local_recorder(&recorder);
        let details = oversized.then(|| Payloads {
            payloads: vec![Payload {
                data: vec![0; BLOB_SIZE_LIMIT_ERROR + 1],
                ..Default::default()
            }],
        });
        let status = grpc
            .record_activity_task_heartbeat_by_id(Request::new(
                workflowservice::RecordActivityTaskHeartbeatByIdRequest {
                    namespace: NAMESPACE.into(),
                    workflow_id: "no-run".into(),
                    activity_id: "a".into(),
                    details,
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::NotFound);
        check(Action::RecordActivityTaskHeartbeatById);
        assert_error_metrics(
            &recorder,
            Action::RecordActivityTaskHeartbeatById,
            NAMESPACE,
            "not_found",
        );
    }
    operator(&probe, Arc::new(InMemoryOperatorApi::new("local", "test")))
        .add_search_attributes(attributes(NAMESPACE, &[("One", 2), ("Two", 2)]))
        .await
        .unwrap();
    check(Action::AddSearchAttributes);
}

#[tokio::test]
async fn previously_registered_reserved_names_stay_readable_and_removable() {
    let probe = Arc::new(AdmissionProbe::default());
    let api = Arc::new(InMemoryOperatorApi::new("local", "test"));
    let grpc = operator(&probe, api.clone());
    api.upsert_search_attribute(
        NAMESPACE,
        tokeira_edge::SearchAttributeDefinition {
            name: "TemporalLegacyAlias".into(),
            attr_type: "keyword".into(),
        },
    )
    .await
    .unwrap();
    let listed = grpc
        .list_search_attributes(Request::new(
            tokeira_proto::operatorservice::ListSearchAttributesRequest {
                namespace: NAMESPACE.into(),
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert!(listed.custom_attributes.contains_key("TemporalLegacyAlias"));
    probe.policy.take();
    grpc.remove_search_attributes(Request::new(
        tokeira_proto::operatorservice::RemoveSearchAttributesRequest {
            namespace: NAMESPACE.into(),
            search_attributes: vec!["TemporalLegacyAlias".into()],
        },
    ))
    .await
    .unwrap();
    assert!(
        api.list_search_attributes(Some(NAMESPACE))
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn standard_names_are_protected_even_in_a_custom_catalog() {
    let probe = Arc::new(AdmissionProbe::default());
    let api = Arc::new(InMemoryOperatorApi::new("local", "test"));
    let grpc = operator(&probe, api.clone());
    api.upsert_search_attribute(
        NAMESPACE,
        tokeira_edge::SearchAttributeDefinition {
            name: "WorkflowId".into(),
            attr_type: "keyword".into(),
        },
    )
    .await
    .unwrap();
    let status = grpc
        .remove_search_attributes(Request::new(
            tokeira_proto::operatorservice::RemoveSearchAttributesRequest {
                namespace: NAMESPACE.into(),
                search_attributes: vec!["WorkflowId".into()],
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    assert_eq!(
        status.message(),
        "Unable to remove non-custom search attributes: WorkflowId."
    );
    assert_eq!(
        api.list_search_attributes(Some(NAMESPACE))
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn add_search_attributes_keeps_the_existing_type_and_adds_new_aliases() {
    let probe = Arc::new(AdmissionProbe::default());
    let api = Arc::new(InMemoryOperatorApi::new("local", "test"));
    let grpc = operator(&probe, api.clone());
    let keyword = enums::IndexedValueType::Keyword as i32;
    let int = enums::IndexedValueType::Int as i32;
    grpc.add_search_attributes(attributes(NAMESPACE, &[("Exists", keyword)]))
        .await
        .unwrap();
    assert_eq!(probe.policy.take().len(), 1);
    grpc.add_search_attributes(attributes(NAMESPACE, &[("Exists", int), ("New", int)]))
        .await
        .unwrap();
    assert_eq!(probe.policy.take().len(), 1);
    let attrs = api.list_search_attributes(Some(NAMESPACE)).await.unwrap();
    assert_eq!(attrs.len(), 2);
    assert!(
        attrs
            .iter()
            .any(|a| a.name == "Exists" && a.attr_type == "keyword")
    );
    assert!(
        attrs
            .iter()
            .any(|a| a.name == "New" && a.attr_type == "int")
    );
}

#[tokio::test]
async fn unspecified_type_reaches_sql_allocation_without_partial_registration() {
    let probe = Arc::new(AdmissionProbe::default());
    let api = Arc::new(InMemoryOperatorApi::new("local", "test"));
    let grpc = operator(&probe, api.clone());
    for (namespace, expected) in [
        (
            NAMESPACE,
            "Unable to create search attributes: cannot have more than 0 search attribute of type Unspecified.",
        ),
        ("", "Namespace is not set on request."),
    ] {
        let status = grpc
            .add_search_attributes(attributes(namespace, &[("Good", 2), ("Zero", 0)]))
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::InvalidArgument);
        assert_eq!(status.message(), expected);
        assert!(
            api.list_search_attributes(Some(NAMESPACE))
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(probe.policy.take().len(), 1);
    }
    grpc.add_search_attributes(attributes(NAMESPACE, &[("Exists", 2)]))
        .await
        .unwrap();
    probe.policy.take();
    grpc.add_search_attributes(attributes(NAMESPACE, &[("Exists", 0)]))
        .await
        .unwrap();
    assert_eq!(
        api.list_search_attributes(Some(NAMESPACE)).await.unwrap()[0].attr_type,
        "keyword"
    );
}

#[tokio::test]
async fn named_reply_checks_the_token_before_namespace_state() {
    let probe = Arc::new(AdmissionProbe::default());
    let grpc = probe.service(true);
    let other = tokeira_runtime::NexusTaskToken {
        namespace_id: DEFAULT_NAMESPACE_ID.0.to_string(),
        task_queue: "queue".into(),
        task_id: "task".into(),
    }
    .encode()
    .unwrap();
    for (bytes, expected) in [
        (vec![0xff], "Error deserializing task token."),
        (
            other,
            "Operation requested with a token from a different namespace.",
        ),
    ] {
        let status = grpc
            .respond_nexus_task_failed(Request::new(
                workflowservice::RespondNexusTaskFailedRequest {
                    namespace: "deleted".into(),
                    task_token: bytes,
                    ..Default::default()
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(
            (status.code(), status.message()),
            (Code::InvalidArgument, expected)
        );
        assert_eq!(probe.policy.take().len(), 1);
    }
}

#[tokio::test]
async fn named_reply_with_an_unknown_token_namespace_returns_not_found() {
    let probe = Arc::new(AdmissionProbe::default());
    let grpc = probe.service(true);
    let missing = NamespaceId::new().0.to_string();
    let token = tokeira_runtime::NexusTaskToken {
        namespace_id: missing.clone(),
        task_queue: "queue".into(),
        task_id: "task".into(),
    }
    .encode()
    .unwrap();
    let status = grpc
        .respond_nexus_task_failed(Request::new(
            workflowservice::RespondNexusTaskFailedRequest {
                namespace: "deleted".into(),
                task_token: token,
                ..Default::default()
            },
        ))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::NotFound);
    assert_eq!(
        status.message(),
        format!("Namespace {missing} is not found.")
    );
    assert_eq!(*probe.reads.lock().unwrap(), ["deleted", &missing]);
    assert_eq!(probe.policy.take().len(), 1);
}

#[tokio::test]
async fn admission_failures_are_counted_once_under_the_incoming_method() {
    let probe = Arc::new(AdmissionProbe::default());
    let workflow = probe.service(false).into_service();
    let methods = methods();
    for action in [
        Action::CreateWorkflowRule,
        Action::DescribeWorkflowRule,
        Action::DeleteWorkflowRule,
        Action::ListWorkflowRules,
        Action::TriggerWorkflowRule,
        Action::RecordActivityTaskHeartbeatById,
        Action::RespondActivityTaskCompletedById,
        Action::RespondActivityTaskFailedById,
        Action::RespondActivityTaskCanceledById,
        Action::ListActivityExecutions,
        Action::CountActivityExecutions,
        Action::PollWorkflowExecutionUpdate,
    ] {
        let method = methods
            .iter()
            .find(|m| path(m) == action.api_name())
            .unwrap();
        for (mode, namespace, code, label) in [
            (
                Mode::Deny,
                NAMESPACE,
                Code::PermissionDenied,
                "permission_denied",
            ),
            (Mode::Allow, "missing", Code::NotFound, "not_found"),
        ] {
            let recorder = DebuggingRecorder::new();
            let _guard = ::metrics::set_default_local_recorder(&recorder);
            probe.policy.set(mode);
            let mut body = DynamicMessage::new(method.input());
            body.set_field_by_name("namespace", Value::String(namespace.into()));
            let response = workflow
                .clone()
                .oneshot(wire_request(action.api_name(), &body))
                .await
                .unwrap();
            assert_eq!(
                Status::from_header_map(response.headers()).unwrap().code(),
                code
            );
            assert_eq!(probe.policy.take().len(), 1);
            assert_error_metrics(&recorder, action, namespace, label);
        }
    }
}

fn assert_error_metrics(
    recorder: &DebuggingRecorder,
    action: Action,
    namespace: &str,
    label: &str,
) {
    let snapshot = recorder.snapshotter().snapshot().into_vec();
    for (metric, key, expected) in [
        (GRPC_REQUEST_TOTAL, "status", "error"),
        (GRPC_ERROR_TOTAL, "error_code", label),
    ] {
        let mut counters = snapshot.iter().filter(|(k, ..)| k.key().name() == metric);
        let (k, _, _, value) = counters
            .next()
            .unwrap_or_else(|| panic!("{action:?} missing {metric}"));
        assert!(counters.next().is_none());
        assert_eq!(value, &DebugValue::Counter(1));
        for (name, expected) in [
            ("method", action.as_str()),
            ("namespace", namespace),
            (key, expected),
        ] {
            assert!(
                k.key()
                    .labels()
                    .any(|l| l.key() == name && l.value() == expected),
                "{k:?}"
            );
        }
    }
}

struct QueuePolicy;

impl Authorizer for QueuePolicy {
    fn authorize(
        &self,
        claims: Option<&Claims>,
        target: &CallTarget<'_>,
    ) -> Result<AuthzDecision, AuthzError> {
        assert!(claims.is_some_and(|claims| claims.worker_scope.is_none()));
        if matches!(
            target.worker.map(|worker| worker.target),
            Some(tokeira_auth::WorkerTarget::VersionedTask {
                normal_task_queue: "restricted",
                ..
            })
        ) {
            return Ok(AuthzDecision::Deny { reason: None });
        }
        Ok(AuthzDecision::Allow { principal: None })
    }
}

#[tokio::test]
async fn custom_authorizer_can_deny_a_poll_queue_for_ordinary_claims() {
    let auth = PolicyAuthenticator::new(configured_jwt_issuer(), Arc::new(QueuePolicy), false);
    let (grpc, _) = authorized_grpc(Arc::new(InMemoryStore::default()), Arc::new(auth)).await;
    for (queue, expected) in [
        ("public", Code::InvalidArgument),
        ("restricted", Code::PermissionDenied),
    ] {
        let status = grpc
            .poll_nexus_task_queue(Request::new(workflowservice::PollNexusTaskQueueRequest {
                namespace: NAMESPACE.into(),
                task_queue: Some(TaskQueue {
                    name: queue.into(),
                    ..Default::default()
                }),
                ..Default::default()
            }))
            .await
            .unwrap_err();
        assert_eq!(status.code(), expected, "{queue}: {status}");
        if queue == "public" {
            assert_eq!(status.message(), "Context timeout is not set.");
        }
    }
}
