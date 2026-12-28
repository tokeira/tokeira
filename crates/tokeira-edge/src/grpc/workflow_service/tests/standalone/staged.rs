//! Component-staged starts through the public activity query and describe handlers.

use super::*;
use crate::chasm_executors::StartActivityExecutor;
use tokeira_chasm::{
    ChasmError, Context, MutableContext, SideEffectTaskHandler, StartActivityTask, Task,
    TaskOutcome, TaskValidity, task_type_id_for_fqn,
};
use tokeira_projection::{
    InMemoryVisibilityStore, VisibilityQueryService, VisibilitySink, store::VisibilityStore,
    types::SearchAttrType,
};
use tokeira_proto::{
    common::{Payload, SearchAttributes},
    public::temporal::api::sdk::v1::UserMetadata,
};
use tokeira_runtime::chasm::ProjectionVisibilitySink;

pub(super) struct StagedActivityHandler;

impl SideEffectTaskHandler for StagedActivityHandler {
    type Component = ActivityExecution;
    type Task = StartActivityTask;

    fn validate(
        &self,
        _: &ActivityExecution,
        _: &StartActivityTask,
        _: &dyn Context,
    ) -> TaskValidity {
        TaskValidity::Valid
    }

    fn on_outcome(
        &self,
        _: &mut ActivityExecution,
        _: &StartActivityTask,
        _: &TaskOutcome,
        _: &mut dyn MutableContext,
    ) -> Result<(), ChasmError> {
        Ok(())
    }
}

#[tokio::test]
async fn component_started_activity_is_listed_by_attribute_and_describes_metadata() {
    let store = InMemoryVisibilityStore::default();
    let namespace = tokeira_types::DEFAULT_NAMESPACE_ID;
    store
        .register_attr(namespace, "ComponentId".into(), SearchAttrType::Keyword)
        .await
        .unwrap();
    let visibility = Arc::new(VisibilityQueryService::new(store.clone()));
    let config = ActivityConfig {
        enable_standalone: true,
        ..Default::default()
    };
    let h = Harness::with_runtime_store_sink(
        config.clone(),
        visibility.clone(),
        Arc::new(PollNoneRuntime),
        Arc::new(InMemoryChasmNodeStore::new()),
        Arc::new(ProjectionVisibilitySink::new(
            Arc::new(VisibilitySink::new(store)),
            1,
        )),
    );
    h.mux
        .register(Arc::new(
            StartActivityExecutor::new(Arc::downgrade(&h.engine), config, 1000)
                .with_visibility(visibility),
        ))
        .unwrap();
    let attributes = SearchAttributes {
        indexed_fields: [(
            "ComponentId".into(),
            Payload {
                metadata: [
                    ("encoding".into(), b"json/plain".to_vec()),
                    ("type".into(), b"Keyword".to_vec()),
                ]
                .into(),
                data: b"\"parent\"".to_vec(),
                ..Default::default()
            },
        )]
        .into(),
    };
    // Both at their limits, 400 and 20,000 encoded bytes
    // (chasm/lib/activity/validator.go:416-432 @ v1.32.0).
    let metadata = UserMetadata {
        summary: Some(Payload {
            data: vec![b'x'; 397],
            ..Default::default()
        }),
        details: Some(Payload {
            data: vec![b'x'; 19_996],
            ..Default::default()
        }),
    };
    assert_eq!(metadata.summary.as_ref().unwrap().encoded_len(), 400);
    assert_eq!(metadata.details.as_ref().unwrap().encoded_len(), 20_000);
    let request = StartActivityTask {
        activity_id: "child".into(),
        activity_type: "ChildActivity".into(),
        task_queue: QUEUE.into(),
        start_to_close_nanos: 10 * SEC,
        search_attributes: attributes.encode_to_vec(),
        user_metadata: metadata.encode_to_vec(),
        ..Default::default()
    };
    TypedEngine::<ActivityExecution>::new(h.engine.clone())
        .start_with(
            ExecutionKey::new(h.namespace.clone(), "parent", Uuid::new_v4().to_string()),
            ActivityState {
                activity_id: "parent".into(),
                activity_type: "ParentActivity".into(),
                task_queue: QUEUE.into(),
                start_to_close_nanos: 10 * SEC,
                ..Default::default()
            },
            None,
            BusinessIdPolicy::default(),
            |_, ctx| {
                ctx.add_task(
                    StartActivityTask::KIND,
                    task_type_id_for_fqn(StartActivityTask::FQN),
                    Task::encode(&request)?,
                    None,
                )
            },
        )
        .await
        .unwrap();
    let listed = h
        .grpc
        .list_activity_executions(Request::new(
            workflowservice::ListActivityExecutionsRequest {
                namespace: "default".into(),
                query: "ComponentId = 'parent'".into(),
                page_size: 10,
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listed.executions.len(), 1);
    assert_eq!(listed.executions[0].activity_id, "child");
    let mut projected = attributes.clone();
    projected.indexed_fields.insert(
        "TemporalNamespaceDivision".into(),
        Payload {
            metadata: [
                ("encoding".into(), b"json/plain".to_vec()),
                ("type".into(), b"Keyword".to_vec()),
            ]
            .into(),
            data: br#""3332429922""#.to_vec(),
            ..Default::default()
        },
    );
    assert_eq!(
        listed.executions[0].search_attributes.as_ref(),
        Some(&projected)
    );
    let described = h
        .grpc
        .describe_activity_execution(Request::new(
            workflowservice::DescribeActivityExecutionRequest {
                namespace: "default".into(),
                activity_id: "child".into(),
                run_id: listed.executions[0].run_id.clone(),
                ..Default::default()
            },
        ))
        .await
        .unwrap()
        .into_inner();
    let info = described.info.unwrap();
    assert_eq!(info.user_metadata, Some(metadata));
    assert_eq!(info.search_attributes, Some(attributes));
}
