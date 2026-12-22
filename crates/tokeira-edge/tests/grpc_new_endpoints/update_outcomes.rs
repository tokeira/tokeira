//! A worker's update outcome, from its response to every place a client reads it.

use super::*;
use prost_types::Any;
use tokeira_proto::{
    common::link::Variant,
    public::temporal::api::{protocol::v1::Message, update::v1 as update},
};

fn protocol_message(id: &str, type_name: &str, body: impl prost::Message) -> Message {
    Message {
        id: id.into(),
        protocol_instance_id: "update".into(),
        body: Some(Any {
            type_url: format!("type.googleapis.com/temporal.api.update.v1.{type_name}"),
            value: body.encode_to_vec(),
        }),
        ..Default::default()
    }
}

/// v1.32.0 refuses a response only when its `outcome` is not set. One that is
/// set and holds neither a success nor a failure completes the update, and
/// the history event, the caller, a repeat of the update and a poll all read
/// it as it was sent (`service/history/workflow/update/validation.go:80-88`,
/// `service/history/workflow/mutable_state_impl.go:1535-1580`,
/// `service/history/api/updateworkflow/api.go:276-311 @ v1.32.0`).
// Feature: v132-lifecycle-fidelity, Property 36: every reader gets the outcome that the worker sent
#[tokio::test]
async fn an_empty_outcome_completes_the_update_for_every_reader() {
    let completed = enums::UpdateWorkflowExecutionLifecycleStage::Completed;
    let store = Arc::new(InMemoryStore::default());
    let grpc = build_grpc(store.clone()).await;
    grpc.start_workflow_execution(Request::new(start_request(WORKFLOW)))
        .await
        .unwrap();
    let first = legacy_poll(&grpc, false).await;
    grpc.respond_workflow_task_completed(Request::new(legacy_reply(
        first.task_token,
        false,
        vec![],
    )))
    .await
    .unwrap();

    let mut caller =
        Box::pin(grpc.update_workflow_execution(Request::new(update_request(WORKFLOW, completed))));
    let task = tokio::select! {
        result = &mut caller => panic!("answered before the worker: {result:?}"),
        task = legacy_poll(&grpc, false) => task,
    };
    let delivered = &task.messages[0];
    let request = update::Request::decode(delivered.body.as_ref().unwrap().value.as_slice());
    let mut reply = legacy_reply(task.task_token, false, vec![]);
    reply.messages = vec![
        protocol_message(
            "accept",
            "Acceptance",
            update::Acceptance {
                accepted_request_message_id: delivered.id.clone(),
                accepted_request_sequencing_event_id: 1,
                accepted_request: Some(request.unwrap()),
            },
        ),
        protocol_message(
            "respond",
            "Response",
            update::Response {
                meta: Some(update::Meta {
                    update_id: "update".into(),
                    identity: "worker".into(),
                }),
                outcome: Some(update::Outcome { value: None }),
            },
        ),
    ];
    grpc.respond_workflow_task_completed(Request::new(reply))
        .await
        .unwrap();

    let empty = Some(update::Outcome { value: None });
    let waited = caller.await.unwrap().into_inner();
    let repeated = grpc
        .update_workflow_execution(Request::new(update_request(WORKFLOW, completed)))
        .await
        .unwrap()
        .into_inner();
    for response in [&waited, &repeated] {
        assert_eq!(response.stage, completed as i32);
        assert_eq!(response.outcome, empty);
        // Not a failure, so the link names the accepted event.
        assert!(matches!(
            response.link.as_ref().unwrap().variant,
            Some(Variant::WorkflowEvent(_))
        ));
    }

    let snapshot = store.snapshot().await.unwrap();
    let restored = Arc::new(InMemoryStore::from_snapshot(&snapshot).unwrap());
    tokeira_storage::prepare_execution_placement(restored.as_ref())
        .await
        .unwrap();
    let restarted = build_grpc(restored).await;
    for grpc in [&grpc, &restarted] {
        let polled = grpc
            .poll_workflow_execution_update(Request::new(
                workflowservice::PollWorkflowExecutionUpdateRequest {
                    namespace: "default".into(),
                    update_ref: waited.update_ref.clone(),
                    wait_policy: Some(update::WaitPolicy {
                        lifecycle_stage: completed as i32,
                    }),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(polled.stage, completed as i32);
        assert_eq!(polled.outcome, empty);

        let events = child_test_history(grpc, WORKFLOW).await;
        let recorded: Vec<_> = events
            .iter()
            .filter_map(|event| match &event.attributes {
                Some(Attributes::WorkflowExecutionUpdateCompletedEventAttributes(completed)) => {
                    Some(&completed.outcome)
                }
                _ => None,
            })
            .collect();
        assert_eq!(recorded, [&empty]);
    }
}
