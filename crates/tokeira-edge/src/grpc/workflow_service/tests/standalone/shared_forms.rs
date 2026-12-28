//! Calls that wait for the end of an upgrade, because a node of 0.9.1 couldn't
//! read what they store.

use super::*;
use crate::{
    RepositoryBackedNamespaceCache,
    operator_service::{OperatorApi, SearchAttributeDefinition},
};
use tokeira_proto::{
    enums::{IndexedValueType, NamespaceState},
    public::temporal::api::namespace::v1::NamespaceConfig,
};
use tokeira_storage::{InMemoryStore, SharedForms, SharedFormsHandle, previous_release as then};

const WAITS: &str = "the upgrade isn't finished, please retry later";
const NAMESPACE: &str = "metadata";
const ATTRIBUTE: &str = "Paid";

/// The public services of one node over one store.
struct Node {
    grpc: WorkflowServiceGrpc,
    operator: OperatorServiceGrpc,
    attributes: Arc<InMemoryOperatorApi>,
    store: InMemoryStore,
    forms: SharedFormsHandle,
    _activities: Harness,
}

/// Every call that has no older form.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Call {
    Deprecate,
    MarkDeprecated,
    MarkDeleted,
    DelayedStart,
    RemoveAttribute,
}

const CALLS: [Call; 5] = [
    Call::Deprecate,
    Call::MarkDeprecated,
    Call::MarkDeleted,
    Call::DelayedStart,
    Call::RemoveAttribute,
];

impl Node {
    async fn new(forms: SharedForms) -> Self {
        Self::called_by(forms, None).await
    }

    /// `claims` are those of every caller. Without them all calls are allowed.
    async fn called_by(forms: SharedForms, claims: Option<Claims>) -> Self {
        let forms = SharedFormsHandle::new(forms);
        let store = InMemoryStore::default().with_shared_forms(forms.clone());
        let namespaces = Arc::new(RepositoryBackedNamespaceCache::new(Arc::new(store.clone())));
        namespaces
            .create(ResolvedNamespace::active(NAMESPACE))
            .await
            .unwrap();
        let interceptors = match &claims {
            Some(claims) => EdgeInterceptors::configured(
                namespaces.clone(),
                Arc::new(PolicyAuthenticator::new(
                    Arc::new(FixedClaimsMapper(claims.clone())),
                    Arc::new(DefaultAuthorizer),
                    false,
                )),
                false,
            ),
            None => EdgeInterceptors::permissive(namespaces.clone()),
        };
        let attributes = Arc::new(InMemoryOperatorApi::new("local", "test"));
        attributes
            .upsert_search_attribute(
                NAMESPACE,
                SearchAttributeDefinition {
                    name: ATTRIBUTE.into(),
                    attr_type: "bool".into(),
                },
            )
            .await
            .unwrap();
        let activities = Harness::new();
        let bridge =
            ActivityBridge::new(activities.engine.clone(), ActivityConfig::default(), 1000)
                .with_namespace_resolver(activities.metric_namespaces.clone())
                .with_shared_forms(forms.clone());
        Self {
            grpc: describe_service_for_cache(namespaces, claims)
                .with_chasm_activity(Arc::new(bridge)),
            operator: OperatorServiceGrpc::new(
                OperatorService::new(attributes.clone(), Arc::new(interceptors))
                    .with_shared_forms(forms.clone()),
            ),
            attributes,
            store,
            forms,
            _activities: activities,
        }
    }

    async fn call(&self, call: Call) -> Result<(), Status> {
        match call {
            Call::Deprecate => self
                .grpc
                .deprecate_namespace(Request::new(workflowservice::DeprecateNamespaceRequest {
                    namespace: NAMESPACE.into(),
                    ..Default::default()
                }))
                .await
                .map(|_| ()),
            Call::MarkDeprecated => self.update(marked(NamespaceState::Deprecated)).await,
            Call::MarkDeleted => self.update(marked(NamespaceState::Deleted)).await,
            Call::DelayedStart => self.start("delayed", Some(seconds(1))).await.map(|_| ()),
            Call::RemoveAttribute => self.remove(&[ATTRIBUTE]).await,
        }
    }

    async fn update(&self, request: workflowservice::UpdateNamespaceRequest) -> Result<(), Status> {
        self.grpc
            .update_namespace(Request::new(request))
            .await
            .map(|_| ())
    }

    async fn start(
        &self,
        activity_id: &str,
        start_delay: Option<prost_types::Duration>,
    ) -> Result<workflowservice::StartActivityExecutionResponse, Status> {
        self.grpc
            .start_activity_execution(Request::new(
                workflowservice::StartActivityExecutionRequest {
                    namespace: NAMESPACE.into(),
                    activity_id: activity_id.into(),
                    request_id: format!("start-{activity_id}"),
                    start_delay,
                    ..wire_start(Vec::new(), b"input".to_vec())
                },
            ))
            .await
            .map(tonic::Response::into_inner)
    }

    async fn remove(&self, names: &[&str]) -> Result<(), Status> {
        self.operator
            .remove_search_attributes(Request::new(
                operatorservice::RemoveSearchAttributesRequest {
                    namespace: NAMESPACE.into(),
                    search_attributes: names.iter().map(|&name| name.into()).collect(),
                },
            ))
            .await
            .map(|_| ())
    }

    async fn add(&self, name: &str) {
        self.operator
            .add_search_attributes(Request::new(operatorservice::AddSearchAttributesRequest {
                namespace: NAMESPACE.into(),
                search_attributes: [(name.to_owned(), IndexedValueType::Bool as i32)].into(),
            }))
            .await
            .unwrap();
    }

    async fn attribute_names(&self) -> Vec<String> {
        let mut names: Vec<_> = self
            .attributes
            .list_search_attributes(Some(NAMESPACE))
            .await
            .unwrap()
            .into_iter()
            .map(|attribute| attribute.name)
            .collect();
        names.sort();
        names
    }

    async fn info(&self, namespace: &str) -> NamespaceInfo {
        self.grpc
            .describe_namespace(describe_by_name(namespace))
            .await
            .unwrap()
            .into_inner()
            .namespace_info
            .unwrap()
    }

    async fn started(&self, activity_id: &str) -> bool {
        match self
            .grpc
            .describe_activity_execution(Request::new(
                workflowservice::DescribeActivityExecutionRequest {
                    namespace: NAMESPACE.into(),
                    activity_id: activity_id.into(),
                    ..Default::default()
                },
            ))
            .await
        {
            Ok(_) => true,
            Err(error) => {
                assert_eq!(error.code(), tonic::Code::NotFound);
                false
            }
        }
    }
}

fn seconds(seconds: i64) -> prost_types::Duration {
    prost_types::Duration { seconds, nanos: 0 }
}

fn marked(state: NamespaceState) -> workflowservice::UpdateNamespaceRequest {
    workflowservice::UpdateNamespaceRequest {
        namespace: NAMESPACE.into(),
        update_info: state_update(state),
        ..Default::default()
    }
}

#[track_caller]
fn assert_waits(result: Result<(), Status>, label: &str) {
    let error = result.expect_err(label);
    assert_eq!(error.code(), tonic::Code::Unavailable, "{label}");
    assert_eq!(error.message(), WAITS, "{label}");
}

#[tokio::test]
async fn deprecating_waits_for_the_end_of_the_upgrade() {
    let node = Node::new(SharedForms::Previous).await;
    let stored = node.store.namespace_documents().await;
    for call in [Call::Deprecate, Call::MarkDeprecated] {
        assert_waits(node.call(call).await, &format!("{call:?}"));
    }
    // The state isn't dropped from an update that changes more than it.
    let mut update = marked(NamespaceState::Deprecated);
    update.update_info.as_mut().unwrap().description = "new".into();
    assert_waits(node.update(update).await, "with a description");
    assert_eq!(node.store.namespace_documents().await, stored);

    // The other changes go on, also when the request names the state.
    let mut update = marked(NamespaceState::Registered);
    update.update_info.as_mut().unwrap().description = "new".into();
    node.update(update).await.unwrap();
    assert_eq!(node.info(NAMESPACE).await.description, "new");
}

/// A document of 0.9.1 with the deleted flag would do more than the caller
/// asked: that release deletes the runs of every namespace that has it.
#[tokio::test]
async fn marking_deleted_waits_too() {
    let node = Node::new(SharedForms::Previous).await;
    let stored = node.store.namespace_documents().await;
    assert_waits(node.call(Call::MarkDeleted).await, "deleted");
    assert_eq!(node.store.namespace_documents().await, stored);
    for document in stored {
        let namespace = then::decode_namespace(&document).unwrap();
        assert!(!namespace.deleted, "0.9.1 would delete its runs");
    }
}

#[tokio::test]
async fn an_invalid_change_keeps_its_own_error() {
    let node = Node::new(SharedForms::Previous).await;
    let mut short = marked(NamespaceState::Deprecated);
    short.config = Some(NamespaceConfig {
        workflow_execution_retention_ttl: Some(seconds(1)),
        ..Default::default()
    });
    let mut promoted = marked(NamespaceState::Deprecated);
    promoted.promote_namespace = true;
    for (label, result) in [
        ("retention", node.update(short).await),
        ("promotion", node.update(promoted).await),
        (
            "delay",
            node.start("invalid", Some(seconds(-1))).await.map(|_| ()),
        ),
        ("id", node.start("", Some(seconds(1))).await.map(|_| ())),
        ("no attributes", node.remove(&[]).await),
    ] {
        let error = result.expect_err(label);
        assert_eq!(error.code(), tonic::Code::InvalidArgument, "{label}");
        assert_ne!(error.message(), WAITS, "{label}");
    }
}

#[tokio::test]
async fn a_denied_caller_learns_nothing() {
    for forms in [SharedForms::Previous, SharedForms::Current] {
        let node = Node::called_by(
            forms,
            Some(Claims {
                subject: "nobody".into(),
                auth_type: "jwt".into(),
                ..Default::default()
            }),
        )
        .await;
        for call in CALLS {
            let error = node.call(call).await.unwrap_err();
            assert_eq!(
                error.code(),
                tonic::Code::PermissionDenied,
                "{call:?} {forms:?}"
            );
            assert!(!error.message().contains("upgrade"), "{call:?} {forms:?}");
        }
    }
}

#[tokio::test]
async fn a_delayed_activity_waits() {
    let node = Node::new(SharedForms::Previous).await;
    let nanosecond = prost_types::Duration {
        seconds: 0,
        nanos: 1,
    };
    for (id, delay) in [("second", seconds(1)), ("nanosecond", nanosecond)] {
        assert_waits(node.start(id, Some(delay)).await.map(|_| ()), id);
        assert!(!node.started(id).await, "{id}");
    }
    for (id, delay) in [("zero", Some(seconds(0))), ("none", None)] {
        assert!(node.start(id, delay).await.unwrap().started, "{id}");
        assert!(node.started(id).await, "{id}");
    }
}

#[tokio::test]
async fn removing_an_attribute_waits() {
    let node = Node::new(SharedForms::Previous).await;
    assert_waits(node.call(Call::RemoveAttribute).await, "custom");
    assert_waits(node.remove(&["Unknown", ATTRIBUTE]).await, "one of two");
    node.remove(&["Unknown", "AlsoUnknown"]).await.unwrap();
    let error = node.remove(&[ATTRIBUTE, "WorkflowId"]).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "Unable to remove non-custom search attributes: WorkflowId."
    );
    assert_eq!(node.attribute_names().await, [ATTRIBUTE]);
}

#[tokio::test]
async fn the_finished_store_uses_the_new_forms() {
    for finished_later in [false, true] {
        for call in CALLS {
            let node = Node::new(if finished_later {
                SharedForms::Previous
            } else {
                SharedForms::Current
            })
            .await;
            // One handle serves the whole process, so the end reaches every
            // service at once.
            node.forms.finish();
            node.call(call)
                .await
                .unwrap_or_else(|error| panic!("{call:?}: {error}"));
            let state = node.info(NAMESPACE).await.state;
            let documents = node.store.namespace_documents().await;
            let newer = documents
                .iter()
                .all(|document| then::decode_namespace(document).is_err());
            match call {
                Call::Deprecate | Call::MarkDeprecated => {
                    assert_eq!(state, NamespaceState::Deprecated as i32);
                    assert!(newer);
                }
                Call::MarkDeleted => {
                    assert_eq!(state, NamespaceState::Deleted as i32);
                    assert!(newer);
                }
                Call::DelayedStart => assert!(node.started("delayed").await),
                Call::RemoveAttribute => assert!(node.attribute_names().await.is_empty()),
            }
        }
    }
}

#[derive(Clone, Debug)]
enum Step {
    Waiting(Call),
    Describe(String),
    Start,
    AddAttribute,
    /// A node of 0.9.1 reads every namespace and writes it back.
    OlderWrite,
}

fn any_step() -> impl Strategy<Value = Step> {
    prop_oneof![
        4 => prop::sample::select(CALLS.to_vec()).prop_map(Step::Waiting),
        2 => "[a-z]{1,8}".prop_map(Step::Describe),
        1 => Just(Step::Start),
        1 => Just(Step::AddAttribute),
        2 => Just(Step::OlderWrite),
    ]
}

/// The steps in turn, with the end of the upgrade before the step `finish_at`.
async fn check_calls(steps: Vec<Step>, finish_at: usize) {
    let node = Node::new(SharedForms::Previous).await;
    let mut expected = node.info(NAMESPACE).await;
    let mut attributes = vec![ATTRIBUTE.to_owned()];
    for (index, step) in steps.into_iter().enumerate() {
        if index == finish_at {
            node.forms.finish();
            assert_eq!(node.info(NAMESPACE).await, expected);
        }
        let finished = index >= finish_at;
        let deleted = expected.state == NamespaceState::Deleted as i32;
        let label = format!("{index} {step:?}");
        match step {
            Step::Waiting(call) if !finished => assert_waits(node.call(call).await, &label),
            // Admission lets a deleted namespace do nothing more.
            Step::Waiting(call) if deleted => {
                let error = node.call(call).await.unwrap_err();
                assert_eq!(error.code(), tonic::Code::FailedPrecondition, "{label}");
            }
            Step::Waiting(call) => {
                let accepted = node.call(call).await;
                assert!(accepted.is_ok(), "{label}: {accepted:?}");
                match call {
                    Call::Deprecate | Call::MarkDeprecated => {
                        expected.state = NamespaceState::Deprecated as i32;
                    }
                    Call::MarkDeleted => expected.state = NamespaceState::Deleted as i32,
                    Call::DelayedStart => assert!(node.started("delayed").await, "{label}"),
                    Call::RemoveAttribute => attributes.clear(),
                }
            }
            Step::Describe(description) if !deleted => {
                node.update(workflowservice::UpdateNamespaceRequest {
                    namespace: NAMESPACE.into(),
                    update_info: Some(UpdateNamespaceInfo {
                        description: description.clone(),
                        ..Default::default()
                    }),
                    ..Default::default()
                })
                .await
                .unwrap();
                expected.description = description;
            }
            Step::Start if !deleted => {
                let id = format!("plain-{index}");
                assert!(node.start(&id, None).await.unwrap().started, "{label}");
            }
            Step::AddAttribute if !deleted => {
                node.add(ATTRIBUTE).await;
                attributes = vec![ATTRIBUTE.to_owned()];
            }
            Step::OlderWrite if !finished => {
                for document in node.store.namespace_documents().await {
                    let document = then::decode_namespace(&document).unwrap();
                    node.store
                        .put_namespace_document(then::encode_namespace(&document).unwrap())
                        .await
                        .unwrap();
                }
            }
            _ => {}
        }
        assert_eq!(node.info(NAMESPACE).await, expected, "{label}");
        assert_eq!(node.attribute_names().await, attributes, "{label}");
        if !finished {
            assert!(!node.started("delayed").await, "{label}");
            for document in node.store.namespace_documents().await {
                then::decode_namespace(&document).unwrap();
            }
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: online-upgrades, Property 6
    // Until the end none of the listed calls is accepted, whatever comes before
    // it, and 0.9.1 reads every namespace. After it each of them is accepted,
    // and what was stored before is still read.
    #[test]
    fn listed_calls_wait_until_the_upgrade_is_finished(
        steps in prop::collection::vec(any_step(), 1..16),
        finish_at in 0_usize..16,
    ) {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(check_calls(steps, finish_at));
    }
}
