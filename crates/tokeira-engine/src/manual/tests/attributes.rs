//! Exercise untyped producers through the same service handlers with either
//! visibility backend. The workflow history stays independent of projection.

use super::*;
use tokeira_proto::public::temporal::api::{schedule::v1 as schedule, workflow::v1 as workflow};

const NAME: &str = "Report";
const QUERY: &str = "Report = 'nightly'";

fn untyped_attributes() -> common::SearchAttributes {
    common::SearchAttributes {
        indexed_fields: [(
            NAME.into(),
            common::Payload {
                metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
                data: br#""nightly report""#.to_vec(),
                ..Default::default()
            },
        )]
        .into(),
    }
}

async fn register(stack: &ManualStack, name: &str, kind: IndexedValueType) {
    stack
        .operator
        .add_search_attributes(Request::new(operator::AddSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: [(name.into(), kind as i32)].into(),
        }))
        .await
        .unwrap();
}

async fn remove_report(stack: &ManualStack) {
    stack
        .operator
        .remove_search_attributes(Request::new(operator::RemoveSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: vec![NAME.into()],
        }))
        .await
        .unwrap();
}

fn assert_text(attrs: common::SearchAttributes) {
    let value = &attrs.indexed_fields[NAME];
    assert_eq!(value.data, br#""nightly report""#);
    assert_eq!(value.metadata["type"], b"Text");
}

async fn list(stack: &ManualStack, query: &str) -> Vec<workflow::WorkflowExecutionInfo> {
    stack
        .workflow
        .list_workflow_executions(Request::new(api::ListWorkflowExecutionsRequest {
            namespace: "default".into(),
            query: query.into(),
            page_size: 10,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .executions
}

async fn describe(stack: &ManualStack, id: &str) -> common::SearchAttributes {
    stack
        .workflow
        .describe_workflow_execution(Request::new(api::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: id.into(),
                run_id: String::new(),
            }),
        }))
        .await
        .unwrap()
        .into_inner()
        .workflow_execution_info
        .unwrap()
        .search_attributes
        .unwrap()
}

async fn check_workflow(stack: &ManualStack, id: &str) {
    let mut rows = list(stack, QUERY).await;
    assert_eq!(rows.len(), 1);
    let row = rows.remove(0);
    assert_eq!(row.execution.unwrap().workflow_id, id);
    assert_text(row.search_attributes.unwrap());
    assert_text(describe(stack, id).await);
}

#[tokio::test(start_paused = true)]
async fn untyped_schedule_action_is_queryable_and_returned() {
    check_schedule(&mut stack(13).await).await;
}

pub(super) async fn check_schedule(stack: &mut ManualStack) {
    register(stack, NAME, IndexedValueType::Text).await;
    let action = workflow::NewWorkflowExecutionInfo {
        workflow_id: "scheduled".into(),
        workflow_type: Some(common::WorkflowType {
            name: "report".into(),
        }),
        task_queue: Some(taskqueue::TaskQueue {
            name: "reports".into(),
            ..Default::default()
        }),
        search_attributes: Some(untyped_attributes()),
        ..Default::default()
    };
    stack
        .workflow
        .create_schedule(Request::new(api::CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "nightly".into(),
            request_id: "create".into(),
            schedule: Some(schedule::Schedule {
                spec: Some(schedule::ScheduleSpec {
                    interval: vec![schedule::IntervalSpec {
                        interval: Some(prost_types::Duration {
                            seconds: 86400,
                            nanos: 0,
                        }),
                        phase: None,
                    }],
                    ..Default::default()
                }),
                action: Some(schedule::ScheduleAction {
                    action: Some(schedule::schedule_action::Action::StartWorkflow(action)),
                }),
                policies: Some(schedule::SchedulePolicies {
                    keep_original_workflow_id: true,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            initial_patch: Some(schedule::SchedulePatch {
                trigger_immediately: Some(schedule::TriggerImmediatelyRequest::default()),
                ..Default::default()
            }),
            ..Default::default()
        }))
        .await
        .unwrap();
    stack.passes.projection.run_once().await;
    check_workflow(stack, "scheduled").await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn untyped_activity_is_queryable_and_returned() {
    let mut stack = build_manual_stack_with_options(
        Arc::new(TestClock::new()),
        Arc::new(SeededIdentities::new(14)),
        ManualOptions {
            standalone_activities: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    check_activity(&mut stack).await;
}

pub(super) async fn check_activity(stack: &mut ManualStack) {
    register(stack, NAME, IndexedValueType::Keyword).await;
    remove_report(stack).await;
    register(stack, NAME, IndexedValueType::Text).await;
    stack
        .workflow
        .start_activity_execution(Request::new(api::StartActivityExecutionRequest {
            namespace: "default".into(),
            activity_id: "publish".into(),
            request_id: "start".into(),
            activity_type: Some(common::ActivityType {
                name: "report".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "reports".into(),
                ..Default::default()
            }),
            start_to_close_timeout: Some(prost_types::Duration {
                seconds: 300,
                nanos: 0,
            }),
            search_attributes: Some(untyped_attributes()),
            ..Default::default()
        }))
        .await
        .unwrap();
    let mut rows = stack
        .workflow
        .list_activity_executions(Request::new(api::ListActivityExecutionsRequest {
            namespace: "default".into(),
            query: QUERY.into(),
            page_size: 10,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .executions;
    assert_eq!(rows.len(), 1);
    let row = rows.remove(0);
    assert_eq!(row.activity_id, "publish");
    assert_text(row.search_attributes.unwrap());
    let described = stack
        .workflow
        .describe_activity_execution(Request::new(api::DescribeActivityExecutionRequest {
            namespace: "default".into(),
            activity_id: "publish".into(),
            run_id: row.run_id,
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner()
        .info
        .unwrap();
    // Activity Describe echoes the component payload (chasm/lib/activity/activity.go:1837-1839,1874
    // and chasm/visibility.go:236-242 @ v1.32.0).
    assert_eq!(described.search_attributes, Some(untyped_attributes()));
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn stored_keyword_is_visible_as_text_after_another_write() {
    check_stored_keyword(&mut stack(15).await).await;
}

pub(super) async fn check_stored_keyword(stack: &mut ManualStack) {
    register(stack, NAME, IndexedValueType::Keyword).await;
    stack
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "existing".into(),
            request_id: "start".into(),
            workflow_type: Some(common::WorkflowType {
                name: "report".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "reports".into(),
                ..Default::default()
            }),
            search_attributes: Some(untyped_attributes()),
            ..Default::default()
        }))
        .await
        .unwrap();
    stack.passes.projection.run_once().await;
    assert_eq!(list(stack, "Report = 'nightly report'").await.len(), 1);
    remove_report(stack).await;
    register(stack, "Another", IndexedValueType::Keyword).await;
    assert!(list(stack, "Another = 'nightly report'").await.is_empty());
    assert!(describe(stack, "existing").await.indexed_fields.is_empty());
    register(stack, NAME, IndexedValueType::Text).await;
    assert!(list(stack, QUERY).await.is_empty());
    assert!(list(stack, "Report IS NOT NULL").await.is_empty());
    assert!(
        list(stack, "").await[0]
            .search_attributes
            .as_ref()
            .is_none_or(|a| a.indexed_fields.is_empty())
    );
    assert_text(describe(stack, "existing").await);
    stack
        .workflow
        .terminate_workflow_execution(Request::new(api::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(common::WorkflowExecution {
                workflow_id: "existing".into(),
                run_id: String::new(),
            }),
            ..Default::default()
        }))
        .await
        .unwrap();
    stack.passes.projection.run_once().await;
    check_workflow(stack, "existing").await;
    assert!(list(stack, "Another IS NOT NULL").await.is_empty());
    let events = history(stack, "existing").await;
    let Some(EventAttributes::WorkflowExecutionStartedEventAttributes(started)) =
        &events[0].attributes
    else {
        panic!("missing workflow start");
    };
    assert_eq!(
        started.search_attributes.as_ref().unwrap().indexed_fields[NAME].metadata["type"],
        b"Keyword"
    );
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn unknown_successor_key_does_not_replace_continue_as_new() {
    let stack = stack(16).await;
    let run_id = start(&stack, "successor", 1000).await;
    complete(
        &stack,
        poll(&stack, "successor").await,
        vec![command::Command {
            command_type: CommandType::ContinueAsNewWorkflowExecution as i32,
            attributes: Some(
                command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                    command::ContinueAsNewWorkflowExecutionCommandAttributes {
                        search_attributes: Some(untyped_attributes()),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        }],
    )
    .await;
    let next = stack
        .workflow
        .describe_workflow_execution(Request::new(api::DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(common::WorkflowExecution {
                workflow_id: "successor".into(),
                run_id: String::new(),
            }),
        }))
        .await
        .unwrap()
        .into_inner()
        .workflow_execution_info
        .unwrap()
        .execution
        .unwrap();
    assert_ne!(next.run_id, run_id);
    stack.tasks.cancel_and_join().await;
}
