//! A KeywordList read from a run must survive being sent back on another start.

use super::*;
use tokeira_proto::public::temporal::api::{
    command::v1::UpsertWorkflowSearchAttributesCommandAttributes,
    schedule::v1::{Schedule, ScheduleAction, schedule_action::Action},
    workflow::v1::NewWorkflowExecutionInfo,
};

fn lists() -> Option<SearchAttributes> {
    attributes(&[
        ("CustomList", typed("[[]]", "KeywordList")),
        ("SpacedList", typed("[ ]", "KeywordList")),
        ("ClearedList", json("[]")),
    ])
}

fn assert_lists(map: Option<SearchAttributes>) {
    let fields = map.expect("present lists keep the map").indexed_fields;
    assert!(!fields.contains_key("ClearedList"));
    for key in ["CustomList", "SpacedList"] {
        let value = &fields[key];
        assert_eq!(value.metadata["type"], b"KeywordList");
        assert_eq!(value.data, b"[ ]", "{key}");
    }
}

async fn describe(grpc: &WorkflowServiceGrpc, id: &str) -> Option<SearchAttributes> {
    grpc.describe_workflow_execution(Request::new(
        workflowservice::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(WorkflowExecution {
                workflow_id: id.into(),
                ..Default::default()
            }),
        },
    ))
    .await
    .unwrap()
    .into_inner()
    .workflow_execution_info
    .unwrap()
    .search_attributes
}

async fn start(grpc: &WorkflowServiceGrpc, search_attributes: Option<SearchAttributes>) -> String {
    let mut request = start_request(WORKFLOW);
    request.search_attributes = search_attributes;
    grpc.start_workflow_execution(Request::new(request))
        .await
        .unwrap()
        .into_inner()
        .run_id
}

async fn complete(grpc: &WorkflowServiceGrpc, command: Command) {
    let task = legacy_poll(grpc, false).await;
    grpc.respond_workflow_task_completed(Request::new(legacy_reply(
        task.task_token,
        false,
        vec![command],
    )))
    .await
    .unwrap();
}

async fn started(grpc: &WorkflowServiceGrpc, id: &str, run: &str) -> Option<SearchAttributes> {
    let event = run_history(grpc, id, run).await.into_iter().next().unwrap();
    let Some(Attributes::WorkflowExecutionStartedEventAttributes(start)) = event.attributes else {
        panic!("missing start event");
    };
    start.search_attributes
}

#[tokio::test]
async fn describe_preserves_empty_lists() {
    let grpc = grpc_with_registered_attributes().await;
    start(&grpc, lists()).await;
    assert_lists(describe(&grpc, WORKFLOW).await);
}

#[tokio::test]
async fn start_event_preserves_empty_lists() {
    let grpc = grpc_with_registered_attributes().await;
    let run = start(&grpc, lists()).await;
    assert_lists(started(&grpc, WORKFLOW, &run).await);
}

#[tokio::test]
async fn upsert_distinguishes_sets_from_clears_in_history_and_describe() {
    let grpc = grpc_with_registered_attributes().await;
    let run = start(
        &grpc,
        attributes(&[("ClearedList", typed(r#"["old"]"#, "KeywordList"))]),
    )
    .await;
    complete(
        &grpc,
        Command {
            command_type: enums::CommandType::UpsertWorkflowSearchAttributes as i32,
            attributes: Some(
                command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                    UpsertWorkflowSearchAttributesCommandAttributes {
                        search_attributes: lists(),
                    },
                ),
            ),
            ..Default::default()
        },
    )
    .await;
    let mut patch = run_history(&grpc, WORKFLOW, &run)
        .await
        .into_iter()
        .find_map(|event| match event.attributes {
            Some(Attributes::UpsertWorkflowSearchAttributesEventAttributes(upsert)) => {
                upsert.search_attributes
            }
            _ => None,
        })
        .expect("upsert event");
    let clear = patch
        .indexed_fields
        .remove("ClearedList")
        .expect("explicit clear");
    assert!(tokeira_proto::conversions::common::is_temporal_nil_payload(
        &clear
    ));
    assert_lists(Some(patch));
    assert_lists(describe(&grpc, WORKFLOW).await);
}

#[tokio::test]
async fn child_initiation_and_child_start_preserve_empty_lists() {
    let grpc = grpc_with_registered_attributes().await;
    let run = start(&grpc, None).await;
    complete(
        &grpc,
        child_command(StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "child".into(),
            workflow_type: start_request("child").workflow_type,
            task_queue: queue(),
            search_attributes: lists(),
            ..Default::default()
        }),
    )
    .await;
    let initiated = run_history(&grpc, WORKFLOW, &run)
        .await
        .into_iter()
        .find_map(|event| match event.attributes {
            Some(Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(child)) => {
                child.search_attributes
            }
            _ => None,
        });
    assert_lists(initiated);
    assert_lists(started(&grpc, "child", "").await);
    assert_lists(describe(&grpc, "child").await);
}

#[tokio::test]
async fn continue_as_new_and_successor_preserve_the_command_lists() {
    let grpc = grpc_with_registered_attributes().await;
    let run = start(&grpc, attributes(&[("CustomInt", typed("1", "Int"))])).await;
    complete(
        &grpc,
        Command {
            command_type: enums::CommandType::ContinueAsNewWorkflowExecution as i32,
            attributes: Some(
                command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    ContinueAsNewWorkflowExecutionCommandAttributes {
                        search_attributes: lists(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        },
    )
    .await;
    let continued = run_history(&grpc, WORKFLOW, &run)
        .await
        .into_iter()
        .find_map(|event| match event.attributes {
            Some(Attributes::WorkflowExecutionContinuedAsNewEventAttributes(continued)) => {
                Some(continued)
            }
            _ => None,
        })
        .expect("continued as new");
    assert_lists(continued.search_attributes);
    let next = started(&grpc, WORKFLOW, &continued.new_execution_run_id).await;
    assert!(
        !next
            .as_ref()
            .unwrap()
            .indexed_fields
            .contains_key("CustomInt")
    );
    assert_lists(next);
    assert_lists(describe(&grpc, WORKFLOW).await);
}

#[tokio::test]
async fn describe_schedule_distinguishes_its_attributes_from_the_start_action() {
    let grpc = grpc_with_registered_attributes().await;
    let action_attributes = attributes(&[
        ("CustomList", typed("[[]]", "KeywordList")),
        ("SpacedList", typed("[ ]", "KeywordList")),
        ("ClearedList", json("[]")),
        ("CustomKeyword", typed("null", "INDEXED_VALUE_TYPE_KEYWORD")),
        ("CustomInt", json(" 7")),
    ]);
    // The action's come back as they were sent, and one without a type gets it.
    let described = attributes(&[
        ("CustomList", typed("[[]]", "KeywordList")),
        ("SpacedList", typed("[ ]", "KeywordList")),
        ("ClearedList", typed("[]", "KeywordList")),
        ("CustomKeyword", typed("null", "INDEXED_VALUE_TYPE_KEYWORD")),
        ("CustomInt", typed(" 7", "Int")),
    ]);
    let schedule = Schedule {
        spec: Some(Default::default()),
        action: Some(ScheduleAction {
            action: Some(Action::StartWorkflow(NewWorkflowExecutionInfo {
                workflow_id: "scheduled".into(),
                workflow_type: start_request("scheduled").workflow_type,
                task_queue: queue(),
                search_attributes: action_attributes,
                ..Default::default()
            })),
        }),
        ..Default::default()
    };
    grpc.create_schedule(Request::new(workflowservice::CreateScheduleRequest {
        namespace: "default".into(),
        schedule_id: "daily".into(),
        request_id: "create".into(),
        schedule: Some(schedule),
        search_attributes: lists(),
        ..Default::default()
    }))
    .await
    .unwrap();
    let response = grpc
        .describe_schedule(Request::new(workflowservice::DescribeScheduleRequest {
            namespace: "default".into(),
            schedule_id: "daily".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    assert_lists(response.search_attributes);
    let Action::StartWorkflow(action) = response.schedule.unwrap().action.unwrap().action.unwrap();
    assert_eq!(action.search_attributes, described);
}
