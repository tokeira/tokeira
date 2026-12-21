//! Exercise untyped producers through the same service handlers with either
//! visibility backend. The workflow history stays independent of projection.

use super::*;
use std::time::Instant;
use tokeira_proto::{
    enums::{WorkflowExecutionStatus, WorkflowTaskFailedCause},
    public::temporal::api::{schedule::v1 as schedule, workflow::v1 as workflow},
};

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
        .unwrap_or_default()
}

#[tokio::test(start_paused = true)]
async fn reported_problems_match_describe_list_and_count_until_success() {
    check_reported_problems(&mut stack(26).await).await;
}

pub(super) async fn check_reported_problems(stack: &mut ManualStack) {
    let id = "reported";
    start(stack, id, 1000).await;
    for attempt in 1..=5 {
        let task = poll(stack, id).await;
        let cause = if attempt == 1 {
            WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure
        } else {
            WorkflowTaskFailedCause::NonDeterministicError
        };
        stack
            .workflow
            .respond_workflow_task_failed(Request::new(api::RespondWorkflowTaskFailedRequest {
                namespace: "default".into(),
                identity: "worker".into(),
                task_token: task.task_token,
                cause: cause as i32,
                ..Default::default()
            }))
            .await
            .unwrap();
        if attempt >= 4 {
            assert_reported_problems(stack, id, attempt == 5).await;
        }
    }
    let task = poll(stack, id).await;
    complete(stack, task, Vec::new()).await;
    assert_reported_problems(stack, id, false).await;
    let error = stack
        .workflow
        .count_workflow_executions(Request::new(api::CountWorkflowExecutionsRequest {
            namespace: "default".into(),
            query: "GROUP BY TemporalReportedProblems".into(),
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    stack.tasks.cancel_and_join().await;
}

async fn assert_reported_problems(stack: &mut ManualStack, id: &str, present: bool) {
    let name = "TemporalReportedProblems";
    stack.passes.projection.run_once().await;
    let attrs = describe(stack, id).await;
    let problem = attrs.indexed_fields.get(name);
    assert_eq!(problem.is_some(), present);
    if let Some(payload) = problem {
        assert_eq!(payload.metadata["type"], b"KeywordList");
        assert_eq!(payload.data, br#"["category=WorkflowTaskFailed","cause=WorkflowTaskFailedCauseWorkflowWorkerUnhandledFailure"]"#);
    }
    for (predicate, expected) in [
        ("= 'category=WorkflowTaskFailed'", present),
        (
            "IN ('other', 'cause=WorkflowTaskFailedCauseWorkflowWorkerUnhandledFailure', 'category=WorkflowTaskFailed')",
            present,
        ),
        (
            "= 'cause=WorkflowTaskFailedCauseNonDeterministicError'",
            false,
        ),
        ("IS NOT NULL", present),
        ("IS NULL", !present),
    ] {
        let query = format!("{name} {predicate}");
        let rows = list(stack, &query).await;
        assert_eq!(rows.len(), usize::from(expected), "{query}");
        if let Some(row) = rows.first() {
            assert_eq!(row.execution.as_ref().unwrap().workflow_id, id);
            assert_eq!(
                row.search_attributes
                    .as_ref()
                    .and_then(|attrs| attrs.indexed_fields.get(name)),
                problem
            );
        }
        let count = stack
            .workflow
            .count_workflow_executions(Request::new(api::CountWorkflowExecutionsRequest {
                namespace: "default".into(),
                query: query.clone(),
            }))
            .await
            .unwrap()
            .into_inner()
            .count;
        assert_eq!(count, i64::from(expected), "{query}");
    }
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
    let create = schedule_request();
    let describe = api::DescribeScheduleRequest {
        namespace: create.namespace.clone(),
        schedule_id: create.schedule_id.clone(),
    };
    stack
        .workflow
        .create_schedule(Request::new(create))
        .await
        .unwrap();
    // Create hands the scheduler an initial patch. A single projection pass
    // can miss the workflow until the scheduler records its successful start
    // (service/frontend/workflow_handler.go:3667-3670,3698-3707 and
    // service/worker/scheduler/workflow.go:285-286,1419-1433,1462-1464 @ v1.32.0).
    wait_for_schedule(stack, &describe, |result| {
        result
            .info
            .as_ref()
            .is_some_and(|info| info.action_count > 0)
    })
    .await;
    stack.passes.projection.run_once().await;
    // The default scheduler appends the trigger's UTC second even with
    // keep_original_workflow_id set
    // (service/worker/scheduler/workflow.go:205,218,468-477,1475-1480 @ v1.32.0).
    check_workflow(stack, "scheduled-1970-01-01T00:00:01Z").await;
    stack.tasks.cancel_and_join().await;
}

async fn wait_for_schedule(
    stack: &ManualStack,
    request: &api::DescribeScheduleRequest,
    ready: impl Fn(&api::DescribeScheduleResponse) -> bool,
) {
    // Yielding keeps the paused Tokio clock from advancing. Use wall time
    // to report a missed wake at the first slow-test interval in .config/nextest.toml.
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let result = stack
            .workflow
            .describe_schedule(Request::new(request.clone()))
            .await
            .unwrap()
            .into_inner();
        if ready(&result) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "schedule {} did not advance, last response {result:?}",
            request.schedule_id
        );
        tokio::task::yield_now().await;
    }
}

fn schedule_request() -> api::CreateScheduleRequest {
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
    api::CreateScheduleRequest {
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
            trigger_immediately: Some(schedule::TriggerImmediatelyRequest {
                // Fix the nominal time independently of the in-memory and DSQL clocks.
                scheduled_time: Some(prost_types::Timestamp {
                    seconds: 1,
                    nanos: 999_999_999,
                }),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test(start_paused = true)]
async fn schedule_spec_precedes_action_attributes_only_on_create() {
    let stack = stack(21).await;
    register(&stack, NAME, IndexedValueType::Int).await;
    let mut request = schedule_request();
    request
        .schedule
        .as_mut()
        .unwrap()
        .spec
        .as_mut()
        .unwrap()
        .cron_string = vec!["bogus".into()];
    let mut update = api::UpdateScheduleRequest {
        namespace: request.namespace.clone(),
        schedule_id: request.schedule_id.clone(),
        schedule: request.schedule.clone(),
        memo: Some(Default::default()),
        ..Default::default()
    };
    let spec_error = "Invalid schedule spec: CronString does not have 5-7 fields";
    let error = stack
        .workflow
        .create_schedule(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), spec_error);

    let error = stack
        .workflow
        .update_schedule(Request::new(update.clone()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), BAD_VALUE);

    update.schedule.as_mut().unwrap().action = None;
    let error = stack
        .workflow
        .update_schedule(Request::new(update))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), spec_error);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn schedule_actions_validate_before_writing_or_checking_update_sizes() {
    let stack = stack(18).await;
    register(&stack, NAME, IndexedValueType::Int).await;
    let request = schedule_request();
    let update = api::UpdateScheduleRequest {
        namespace: request.namespace.clone(),
        schedule_id: request.schedule_id.clone(),
        schedule: request.schedule.clone(),
        memo: Some(Default::default()),
        ..Default::default()
    };
    for error in [
        stack
            .workflow
            .create_schedule(Request::new(request))
            .await
            .unwrap_err(),
        stack
            .workflow
            .update_schedule(Request::new(update))
            .await
            .unwrap_err(),
    ] {
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), BAD_VALUE);
    }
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

const BAD_VALUE: &str = "invalid value for search attribute Report of type Int: nightly report";
const UNKNOWN: &str =
    "BadSearchAttributes: Namespace default has no mapping defined for search attribute Report";

fn successor(attributes: common::SearchAttributes) -> command::Command {
    command::Command {
        command_type: CommandType::ContinueAsNewWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                command::ContinueAsNewWorkflowExecutionCommandAttributes {
                    search_attributes: Some(attributes),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    }
}

async fn assert_refused(
    stack: &ManualStack,
    task: api::PollWorkflowTaskQueueResponse,
    command: command::Command,
    message: &str,
) {
    let error = stack
        .workflow
        .respond_workflow_task_completed(Request::new(api::RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            identity: "worker".into(),
            commands: vec![command],
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(error.message(), message);
}

async fn assert_failed(
    stack: &ManualStack,
    id: &str,
    cause: WorkflowTaskFailedCause,
    message: &str,
) {
    let events = history(stack, id).await;
    let failure = events
        .iter()
        .find_map(|event| match &event.attributes {
            Some(EventAttributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed),
            _ => None,
        })
        .expect("workflow task failure");
    assert_eq!(failure.cause, cause as i32);
    assert_eq!(failure.failure.as_ref().unwrap().message, message);
    assert_eq!(count(&events, EventType::WorkflowTaskCompleted), 0);
    assert_eq!(
        count(&events, EventType::WorkflowExecutionContinuedAsNew),
        0
    );
}

#[tokio::test(start_paused = true)]
async fn invalid_worker_values_fail_the_task_with_command_context() {
    let stack = stack(19).await;
    register(&stack, NAME, IndexedValueType::Int).await;
    let mut misleading = untyped_attributes();
    misleading
        .indexed_fields
        .get_mut(NAME)
        .unwrap()
        .metadata
        .insert("type".into(), b"Int".to_vec());
    let upsert = command::Command {
        command_type: CommandType::UpsertWorkflowSearchAttributes as i32,
        attributes: Some(
            command::command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                command::UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: Some(misleading),
                },
            ),
        ),
        ..Default::default()
    };
    let child = command::Command {
        command_type: CommandType::StartChildWorkflowExecution as i32,
        attributes: Some(
            command::command::Attributes::StartChildWorkflowExecutionCommandAttributes(
                command::StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: "child".into(),
                    task_queue: Some(taskqueue::TaskQueue {
                        name: "temporal-sys-per-ns-child".into(),
                        ..Default::default()
                    }),
                    workflow_type: Some(common::WorkflowType {
                        name: "report".into(),
                    }),
                    search_attributes: Some(untyped_attributes()),
                    ..Default::default()
                },
            ),
        ),
        ..Default::default()
    };
    for (id, command, message) in [
        (
            "upsert",
            upsert,
            format!("BadSearchAttributes: {BAD_VALUE}"),
        ),
        (
            "parent",
            child,
            format!(
                "BadSearchAttributes: invalid SearchAttributes on StartChildWorkflowCommand: {BAD_VALUE}. WorkflowId=child WorkflowType=report Namespace=default"
            ),
        ),
        (
            "successor",
            successor(untyped_attributes()),
            format!(
                "BadSearchAttributes: invalid SearchAttributes on ContinueAsNewWorkflowExecutionCommand: {BAD_VALUE}. WorkflowType=manual TaskQueue=name:\"successor\" kind:TASK_QUEUE_KIND_NORMAL"
            ),
        ),
    ] {
        start(&stack, id, 1000).await;
        assert_refused(&stack, poll(&stack, id).await, command, &message).await;
        assert_failed(
            &stack,
            id,
            WorkflowTaskFailedCause::BadSearchAttributes,
            &message,
        )
        .await;
    }
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn unknown_successor_key_fails_even_with_a_nil_value() {
    let stack = stack(16).await;
    for (id, nil) in [("unknown", false), ("nil", true)] {
        start(&stack, id, 1000).await;
        let mut attrs = untyped_attributes();
        if nil {
            attrs.indexed_fields.get_mut(NAME).unwrap().data = b"null".to_vec();
        }
        assert_refused(&stack, poll(&stack, id).await, successor(attrs), UNKNOWN).await;
        assert_failed(
            &stack,
            id,
            WorkflowTaskFailedCause::BadSearchAttributes,
            UNKNOWN,
        )
        .await;
    }
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn successor_queue_check_follows_mapping_and_precedes_decoding() {
    let stack = stack(21).await;
    let mut command = successor(untyped_attributes());
    let Some(command::command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
        &mut command.attributes
    else {
        unreachable!()
    };
    attrs.task_queue = Some(taskqueue::TaskQueue {
        name: "temporal-sys-per-ns-private".into(),
        ..Default::default()
    });
    for (id, expected) in [
        ("unmapped", UNKNOWN),
        (
            "mapped",
            "BadContinueAsNewAttributes: error validating ContinueAsNewWorkflowExecutionCommand TaskQueue: cannot use internal per-namespace task queue:temporal-sys-per-ns-private (in parent component task queue: mapped). WorkflowType=manual TaskQueue=name:\"temporal-sys-per-ns-private\" kind:TASK_QUEUE_KIND_NORMAL",
        ),
    ] {
        if id == "mapped" {
            register(&stack, NAME, IndexedValueType::Int).await;
        }
        start(&stack, id, 1000).await;
        assert_refused(&stack, poll(&stack, id).await, command.clone(), expected).await;
    }
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn buffered_signal_precedes_unknown_successor_key_until_retry() {
    let stack = stack(17).await;
    let id = "buffered";
    let run_id = start(&stack, id, 1000).await;
    let task = poll(&stack, id).await;
    stack
        .workflow
        .signal_workflow_execution(Request::new(api::SignalWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(common::WorkflowExecution {
                workflow_id: id.into(),
                run_id,
            }),
            signal_name: "observe".into(),
            request_id: "signal".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let command = successor(untyped_attributes());
    assert_refused(&stack, task, command.clone(), "UnhandledCommand").await;
    assert_failed(
        &stack,
        id,
        WorkflowTaskFailedCause::UnhandledCommand,
        "UnhandledCommand",
    )
    .await;
    let retry = poll(&stack, id).await;
    assert_eq!(
        count(
            &retry.history.as_ref().unwrap().events,
            EventType::WorkflowExecutionSignaled
        ),
        1
    );
    assert_refused(&stack, retry, command, UNKNOWN).await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn nested_empty_keyword_list_is_present_but_has_no_elements() {
    check_empty_keyword_list(&mut stack(22).await).await;
}

pub(super) async fn check_empty_keyword_list(stack: &mut ManualStack) {
    let mut attributes = common::SearchAttributes::default();
    for (name, json) in [("Nested", "[[]]"), ("Cleared", "[]"), ("Spaced", "[ ]")] {
        register(stack, name, IndexedValueType::KeywordList).await;
        attributes.indexed_fields.insert(
            name.into(),
            common::Payload {
                metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
                data: json.as_bytes().to_vec(),
                ..Default::default()
            },
        );
    }
    stack
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "empty-lists".into(),
            request_id: "start".into(),
            workflow_type: Some(common::WorkflowType {
                name: "report".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "reports".into(),
                ..Default::default()
            }),
            search_attributes: Some(attributes),
            ..Default::default()
        }))
        .await
        .unwrap();
    stack.passes.projection.run_once().await;
    let rows = list(stack, "Nested IS NOT NULL AND Cleared IS NULL").await;
    assert_eq!(rows.len(), 1);
    let fields = &rows[0].search_attributes.as_ref().unwrap().indexed_fields;
    assert!(!fields.contains_key("Cleared"));
    for name in ["Nested", "Spaced"] {
        assert_eq!(fields[name].data, b"[]");
        assert_eq!(fields[name].metadata["type"], b"KeywordList");
    }
    assert!(list(stack, "Nested = ''").await.is_empty());
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn retyped_scores_do_not_hide_a_close() {
    check_retyped_scores(&mut stack(20).await).await;
}

pub(super) async fn check_retyped_scores(stack: &mut ManualStack) {
    register(stack, "Score", IndexedValueType::Double).await;
    register(stack, "Other", IndexedValueType::Double).await;
    register(stack, NAME, IndexedValueType::Keyword).await;
    let mut attributes = untyped_attributes();
    for (name, data) in [("Score", "3"), ("Other", "3.5")] {
        let mut payload = attributes.indexed_fields[NAME].clone();
        payload.data = data.as_bytes().to_vec();
        attributes.indexed_fields.insert(name.into(), payload);
    }
    stack
        .workflow
        .start_workflow_execution(Request::new(api::StartWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_id: "scores".into(),
            request_id: "start".into(),
            workflow_type: Some(common::WorkflowType {
                name: "report".into(),
            }),
            task_queue: Some(taskqueue::TaskQueue {
                name: "reports".into(),
                ..Default::default()
            }),
            search_attributes: Some(attributes),
            ..Default::default()
        }))
        .await
        .unwrap();
    stack.passes.projection.run_once().await;
    assert_eq!(list(stack, "Other IS NOT NULL").await.len(), 1);
    stack
        .operator
        .remove_search_attributes(Request::new(operator::RemoveSearchAttributesRequest {
            namespace: "default".into(),
            search_attributes: vec!["Score".into(), "Other".into()],
        }))
        .await
        .unwrap();
    for name in ["Score", "Other"] {
        register(stack, name, IndexedValueType::Int).await;
    }
    stack
        .workflow
        .terminate_workflow_execution(Request::new(api::TerminateWorkflowExecutionRequest {
            namespace: "default".into(),
            workflow_execution: Some(common::WorkflowExecution {
                workflow_id: "scores".into(),
                run_id: String::new(),
            }),
            ..Default::default()
        }))
        .await
        .unwrap();
    stack.passes.projection.run_once().await;
    let row = list(stack, "Score = 3").await.remove(0);
    assert_eq!(row.status, WorkflowExecutionStatus::Terminated as i32);
    assert!(row.close_time.is_some());
    let attrs = row.search_attributes.unwrap().indexed_fields;
    assert_eq!(attrs["Score"].metadata["type"], b"Int");
    assert_eq!(attrs[NAME].data, br#""nightly report""#);
    assert!(!attrs.contains_key("Other"));
    assert!(list(stack, "Other IS NOT NULL").await.is_empty());
    stack.tasks.cancel_and_join().await;
}

mod validation;
