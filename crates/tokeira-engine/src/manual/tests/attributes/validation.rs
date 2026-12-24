//! WorkflowService refusal order and the failure recorded in history.

use super::*;
use command::command::Attributes;

fn schedule_with_attributes() -> api::CreateScheduleRequest {
    let mut request = schedule_request();
    let schedule::schedule_action::Action::StartWorkflow(action) = request
        .schedule
        .as_mut()
        .unwrap()
        .action
        .as_mut()
        .unwrap()
        .action
        .as_mut()
        .unwrap();
    request.search_attributes = action.search_attributes.take();
    request.initial_patch = None;
    request
}

#[tokio::test(start_paused = true)]
async fn schedule_attributes_follow_the_spec_and_precede_update_memo() {
    let stack = stack(23).await;
    let mut create = schedule_with_attributes();
    let mut update = api::UpdateScheduleRequest {
        namespace: create.namespace.clone(),
        schedule_id: create.schedule_id.clone(),
        schedule: create.schedule.clone(),
        search_attributes: create.search_attributes.clone(),
        memo: Some(Default::default()),
        ..Default::default()
    };
    update
        .schedule
        .as_mut()
        .unwrap()
        .spec
        .as_mut()
        .unwrap()
        .cron_string = vec!["bad".into()];
    let error = stack
        .workflow
        .update_schedule(Request::new(update.clone()))
        .await
        .unwrap_err();
    assert_eq!(
        error.message(),
        "Invalid schedule spec: CronString does not have 5-7 fields"
    );
    update.schedule = create.schedule.clone();
    let check = async |create: &api::CreateScheduleRequest,
                       update: &api::UpdateScheduleRequest,
                       expected: &str| {
        for status in [
            stack
                .workflow
                .create_schedule(Request::new(create.clone()))
                .await
                .unwrap_err(),
            stack
                .workflow
                .update_schedule(Request::new(update.clone()))
                .await
                .unwrap_err(),
        ] {
            assert_eq!(status.code(), tonic::Code::InvalidArgument);
            assert_eq!(status.message(), expected);
        }
    };
    check(
        &create,
        &update,
        "Namespace default has no mapping defined for search attribute Report",
    )
    .await;
    register(&stack, NAME, IndexedValueType::Int).await;
    check(&create, &update, BAD_VALUE).await;
    let payload = create
        .search_attributes
        .as_mut()
        .unwrap()
        .indexed_fields
        .get_mut(NAME)
        .unwrap();
    payload.data = format!("{}1", " ".repeat(2048)).into_bytes();
    update.search_attributes = create.search_attributes.clone();
    check(
        &create,
        &update,
        "search attribute Report value size 2049 exceeds size limit 2048",
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn only_create_counts_the_scheduler_division_toward_total_size() {
    let stack = stack(29).await;
    register(&stack, NAME, IndexedValueType::Text).await;
    let mut request = schedule_with_attributes();
    let fields = request.search_attributes.as_mut().unwrap();
    fields
        .indexed_fields
        .get_mut(NAME)
        .unwrap()
        .metadata
        .insert("padding".into(), vec![0; 40850]);
    let mut expected = fields.clone();
    expected.indexed_fields.insert(
        "TemporalNamespaceDivision".into(),
        common::Payload {
            metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
            data: br#""TemporalScheduler""#.to_vec(),
            ..Default::default()
        },
    );
    assert!(fields.encoded_len() <= 40960 && expected.encoded_len() > 40960);
    let update = api::UpdateScheduleRequest {
        namespace: request.namespace.clone(),
        schedule_id: request.schedule_id.clone(),
        schedule: request.schedule.clone(),
        search_attributes: request.search_attributes.clone(),
        memo: Some(Default::default()),
        ..Default::default()
    };
    let error = stack
        .workflow
        .create_schedule(Request::new(request))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
    assert_eq!(
        error.message(),
        format!(
            "total size of search attributes {} exceeds size limit 40960",
            expected.encoded_len()
        )
    );
    let error = stack
        .workflow
        .update_schedule(Request::new(update))
        .await
        .unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn schedule_attributes_use_the_registered_type_and_preserve_update_presence() {
    let stack = stack(24).await;
    register(&stack, NAME, IndexedValueType::Text).await;
    let create = schedule_with_attributes();
    let mut update = api::UpdateScheduleRequest {
        namespace: create.namespace.clone(),
        schedule_id: create.schedule_id.clone(),
        schedule: create.schedule.clone(),
        ..Default::default()
    };
    let describe = api::DescribeScheduleRequest {
        namespace: create.namespace.clone(),
        schedule_id: create.schedule_id.clone(),
    };
    stack
        .workflow
        .create_schedule(Request::new(create))
        .await
        .unwrap();
    for attributes in [None, Some(Default::default()), Some(untyped_attributes())] {
        let result = stack
            .workflow
            .describe_schedule(Request::new(describe.clone()))
            .await
            .unwrap()
            .into_inner();
        if update
            .search_attributes
            .as_ref()
            .is_some_and(|attrs| attrs.indexed_fields.is_empty())
        {
            assert!(result.search_attributes.is_none());
        } else {
            let fields = result.search_attributes.unwrap();
            assert_eq!(fields.indexed_fields.len(), 1);
            assert_text(fields);
        }
        update.search_attributes = attributes;
        update.conflict_token = result.conflict_token;
        stack
            .workflow
            .update_schedule(Request::new(update.clone()))
            .await
            .unwrap();
        // Describe shows an accepted update and its token before a pass has applied it, so
        // the next one follows it at once. v1.32.0's scheduler shows it once it has handled
        // the signal (service/worker/scheduler/workflow.go:779-782,841-844,1012-1028 @ v1.32.0).
    }
    assert_text(
        stack
            .workflow
            .describe_schedule(Request::new(describe))
            .await
            .unwrap()
            .into_inner()
            .search_attributes
            .unwrap(),
    );
    stack.tasks.cancel_and_join().await;
}

async fn create_schedule_examples(stack: &ManualStack) {
    register(stack, NAME, IndexedValueType::Text).await;
    stack
        .visibility
        .0
        .register_attr(
            tokeira_types::DEFAULT_NAMESPACE_ID,
            "TemporalScheduleInfoJSON".into(),
            tokeira_projection::SearchAttrType::Text,
        )
        .await
        .unwrap();
    let payload = |data: &str| common::Payload {
        metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
        data: data.as_bytes().to_vec(),
        ..Default::default()
    };
    for id in ["empty", "internal", "mixed"] {
        let mut request = schedule_with_attributes();
        request.schedule_id = id.into();
        request.request_id = id.into();
        request.search_attributes = None;
        if id != "empty" {
            let mut fields = common::SearchAttributes {
                indexed_fields: [
                    ("TemporalSchedulePaused".into(), payload("true")),
                    ("TemporalScheduleInfoJSON".into(), payload(r#""info""#)),
                    ("BinaryChecksums".into(), payload(r#"["checksum"]"#)),
                    ("BuildIds".into(), payload(r#"["build"]"#)),
                ]
                .into(),
            };
            let mut memo = common::Memo {
                fields: [("ScheduleInfo".into(), payload(r#""internal""#))].into(),
            };
            if id == "mixed" {
                fields
                    .indexed_fields
                    .extend(untyped_attributes().indexed_fields);
                memo.fields.insert("owner".into(), payload(r#""orders""#));
            }
            request.search_attributes = Some(fields);
            request.memo = Some(memo);
        }
        stack
            .workflow
            .create_schedule(Request::new(request))
            .await
            .unwrap();
    }
}

fn assert_mixed_schedule_fields(
    attrs: Option<common::SearchAttributes>,
    memo: Option<common::Memo>,
) {
    let attrs = attrs.unwrap();
    assert_eq!(attrs.indexed_fields.len(), 1);
    assert_text(attrs);
    let fields = memo.unwrap().fields;
    assert_eq!(fields.len(), 1);
    assert_eq!(fields["owner"].data, br#""orders""#);
}

#[tokio::test(start_paused = true)]
async fn describe_schedule_omits_empty_public_fields() {
    let stack = stack(30).await;
    create_schedule_examples(&stack).await;
    for id in ["empty", "internal", "mixed"] {
        let response = stack
            .workflow
            .describe_schedule(Request::new(api::DescribeScheduleRequest {
                namespace: "default".into(),
                schedule_id: id.into(),
            }))
            .await
            .unwrap()
            .into_inner();
        if id == "mixed" {
            assert_mixed_schedule_fields(response.search_attributes, response.memo);
        } else {
            assert_eq!(
                (response.search_attributes, response.memo),
                (None, None),
                "{id}"
            );
        }
    }
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn list_schedules_keeps_empty_memos_and_omits_empty_search_attributes() {
    let stack = stack(31).await;
    create_schedule_examples(&stack).await;
    let response = stack
        .workflow
        .list_schedules(Request::new(api::ListSchedulesRequest {
            namespace: "default".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    let mut ids = Vec::new();
    for entry in response.schedules {
        if entry.schedule_id == "mixed" {
            assert_mixed_schedule_fields(entry.search_attributes, entry.memo);
        } else {
            assert_eq!(
                (entry.search_attributes, entry.memo),
                (None, Some(common::Memo::default())),
                "{}",
                entry.schedule_id
            );
        }
        ids.push(entry.schedule_id);
    }
    ids.sort();
    assert_eq!(ids, ["empty", "internal", "mixed"]);
    stack.tasks.cancel_and_join().await;
}

fn child() -> command::StartChildWorkflowExecutionCommandAttributes {
    command::StartChildWorkflowExecutionCommandAttributes {
        workflow_id: "child".into(),
        workflow_type: Some(common::WorkflowType {
            name: "report".into(),
        }),
        ..Default::default()
    }
}

fn start_child(attrs: command::StartChildWorkflowExecutionCommandAttributes) -> command::Command {
    command::Command {
        command_type: CommandType::StartChildWorkflowExecution as i32,
        attributes: Some(Attributes::StartChildWorkflowExecutionCommandAttributes(
            attrs,
        )),
        ..Default::default()
    }
}

async fn rejected(
    stack: &ManualStack,
    id: &str,
    command: command::Command,
    cause: WorkflowTaskFailedCause,
    message: &str,
) {
    start(stack, id, 1000).await;
    assert_refused(stack, poll(stack, id).await, command, message).await;
    assert_failed(stack, id, cause, message).await;
}

#[tokio::test(start_paused = true)]
async fn upsert_distinguishes_missing_attributes_and_empty_indexed_fields() {
    let stack = stack(25).await;
    for (field, attributes) in [
        ("SearchAttributes", None),
        ("IndexedFields", Some(common::SearchAttributes::default())),
    ] {
        let command = command::Command {
            command_type: CommandType::UpsertWorkflowSearchAttributes as i32,
            attributes: Some(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                command::UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: attributes,
                },
            )),
            ..Default::default()
        };
        rejected(
            &stack,
            field,
            command,
            WorkflowTaskFailedCause::BadSearchAttributes,
            &format!(
                "BadSearchAttributes: {field} is not set on UpsertWorkflowSearchAttributesCommand."
            ),
        )
        .await;
    }
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn upsert_without_command_attributes_fails_the_task() {
    let stack = stack(30).await;
    rejected(
        &stack,
        "missing-upsert",
        command::Command {
            command_type: CommandType::UpsertWorkflowSearchAttributes as i32,
            ..Default::default()
        },
        WorkflowTaskFailedCause::BadSearchAttributes,
        "BadSearchAttributes: UpsertWorkflowSearchAttributesCommandAttributes is not set on UpsertWorkflowSearchAttributesCommand.",
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

fn child_with_bad_priority() -> command::StartChildWorkflowExecutionCommandAttributes {
    command::StartChildWorkflowExecutionCommandAttributes {
        priority: Some(common::Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..child()
    }
}

#[tokio::test(start_paused = true)]
async fn negative_child_priority_fails_the_workflow_task() {
    let stack = stack(31).await;
    rejected(
        &stack,
        "bad-priority",
        start_child(child_with_bad_priority()),
        WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
        "BadStartChildExecutionAttributes: priority key can't be negative",
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn child_search_attribute_value_precedes_priority() {
    let stack = stack(32).await;
    register(&stack, NAME, IndexedValueType::Int).await;
    let mut attrs = child_with_bad_priority();
    attrs.search_attributes = Some(untyped_attributes());
    rejected(
        &stack,
        "bad-value",
        start_child(attrs),
        WorkflowTaskFailedCause::BadSearchAttributes,
        &format!(
            "BadSearchAttributes: invalid SearchAttributes on StartChildWorkflowCommand: {BAD_VALUE}. WorkflowId=child WorkflowType=report Namespace=default"
        ),
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

const NEGATIVE: prost_types::Duration = prost_types::Duration {
    seconds: -1,
    nanos: 0,
};

#[tokio::test(start_paused = true)]
async fn successor_queue_precedes_negative_run_timeout() {
    let stack = stack(33).await;
    register(&stack, NAME, IndexedValueType::Text).await;
    let mut next = successor(untyped_attributes());
    let Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
        &mut next.attributes
    else {
        unreachable!()
    };
    attrs.task_queue = Some(taskqueue::TaskQueue {
        name: "temporal-sys-per-ns-private".into(),
        ..Default::default()
    });
    attrs.workflow_run_timeout = Some(NEGATIVE);
    rejected(
        &stack,
        "parent",
        next,
        WorkflowTaskFailedCause::BadContinueAsNewAttributes,
        "BadContinueAsNewAttributes: error validating ContinueAsNewWorkflowExecutionCommand TaskQueue: cannot use internal per-namespace task queue:temporal-sys-per-ns-private (in parent component task queue: parent). WorkflowType=manual TaskQueue=name:\"temporal-sys-per-ns-private\" kind:TASK_QUEUE_KIND_NORMAL",
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn successor_mapping_and_timeout_precede_storage_text_checks() {
    let stack = stack(36).await;
    let mut next = successor(untyped_attributes());
    let Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
        &mut next.attributes
    else {
        unreachable!()
    };
    attrs.workflow_type = Some(common::WorkflowType { name: "t\0".into() });
    attrs.task_queue = Some(taskqueue::TaskQueue {
        name: "q\0\"".into(),
        ..Default::default()
    });
    attrs.workflow_run_timeout = Some(NEGATIVE);
    rejected(
        &stack,
        "unmapped",
        next.clone(),
        WorkflowTaskFailedCause::BadSearchAttributes,
        UNKNOWN,
    )
    .await;
    register(&stack, NAME, IndexedValueType::Text).await;
    rejected(
        &stack,
        "mapped",
        next,
        WorkflowTaskFailedCause::BadContinueAsNewAttributes,
        "BadContinueAsNewAttributes: Invalid WorkflowRunTimeout on ContinueAsNewWorkflowExecutionCommand: negative duration. WorkflowType=t\0 TaskQueue=name:\"q\\x00\\\"\" kind:TASK_QUEUE_KIND_NORMAL",
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn child_rejects_negative_retry_backoff_coefficient() {
    let stack = stack(34).await;
    let mut attrs = child();
    attrs.retry_policy = Some(common::RetryPolicy {
        backoff_coefficient: -1.0,
        ..Default::default()
    });
    rejected(
        &stack,
        "bad-backoff",
        start_child(attrs),
        WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
        "BadStartChildExecutionAttributes: invalid WorkflowRetryPolicy on StartChildWorkflowExecutionCommand: BackoffCoefficient cannot be less than 1 on retry policy.. WorkflowId=child WorkflowType=report Namespace=default",
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn successor_rejects_negative_maximum_attempts() {
    let stack = stack(35).await;
    let mut next = successor(Default::default());
    let Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
        &mut next.attributes
    else {
        unreachable!()
    };
    attrs.retry_policy = Some(common::RetryPolicy {
        maximum_attempts: -1,
        ..Default::default()
    });
    rejected(
        &stack,
        "bad-attempts",
        next,
        WorkflowTaskFailedCause::BadContinueAsNewAttributes,
        "BadContinueAsNewAttributes: invalid WorkflowRetryPolicy on ContinueAsNewWorkflowExecutionCommand: MaximumAttempts cannot be negative on retry policy.. WorkflowType=manual TaskQueue=name:\"bad-attempts\" kind:TASK_QUEUE_KIND_NORMAL",
    )
    .await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn command_mapping_precedes_timeouts_and_retries_then_values() {
    let stack = stack(26).await;
    for registered in [false, true] {
        if registered {
            register(&stack, NAME, IndexedValueType::Int).await;
        }
        for retry in [false, true] {
            let timeout = (!retry).then_some(NEGATIVE);
            let policy = retry.then_some(common::RetryPolicy {
                initial_interval: Some(NEGATIVE),
                ..Default::default()
            });
            let mut next = successor(untyped_attributes());
            let Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
                &mut next.attributes
            else {
                unreachable!()
            };
            attrs.workflow_run_timeout = timeout;
            attrs.retry_policy = policy.clone();
            let mut start = child();
            start.search_attributes = Some(untyped_attributes());
            start.workflow_run_timeout = timeout;
            start.retry_policy = policy;
            start.cron_schedule = "bad".into();
            let (prefix, reason) = if retry {
                (
                    "invalid WorkflowRetryPolicy",
                    "invalid InitialInterval set on retry policy: negative duration",
                )
            } else {
                ("Invalid WorkflowRunTimeout", "negative duration")
            };
            let queue = format!("next-{registered}-{retry}");
            for (id, command, cause, expected) in [
                (
                    format!("child-{registered}-{retry}"),
                    start_child(start),
                    WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
                    format!(
                        "BadStartChildExecutionAttributes: {prefix} on StartChildWorkflowExecutionCommand: {reason}. WorkflowId=child WorkflowType=report Namespace=default"
                    ),
                ),
                (
                    queue.clone(),
                    next,
                    WorkflowTaskFailedCause::BadContinueAsNewAttributes,
                    format!(
                        "BadContinueAsNewAttributes: {prefix} on ContinueAsNewWorkflowExecutionCommand: {reason}. WorkflowType=manual TaskQueue=name:\"{queue}\" kind:TASK_QUEUE_KIND_NORMAL"
                    ),
                ),
            ] {
                let (cause, message) = if registered {
                    (cause, expected.as_str())
                } else {
                    (WorkflowTaskFailedCause::BadSearchAttributes, UNKNOWN)
                };
                rejected(&stack, &id, command, cause, message).await;
            }
        }
    }
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn buffered_event_precedes_invalid_successor_backoff() {
    let stack = stack(27).await;
    let id = "buffered-backoff";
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
    let mut command = successor(Default::default());
    let Some(Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
        &mut command.attributes
    else {
        unreachable!()
    };
    attrs.backoff_start_interval = Some(NEGATIVE);
    assert_refused(&stack, task, command.clone(), "UnhandledCommand").await;
    assert_failed(
        &stack,
        id,
        WorkflowTaskFailedCause::UnhandledCommand,
        "UnhandledCommand",
    )
    .await;
    assert_refused(&stack, poll(&stack, id).await, command, "BadContinueAsNewAttributes: Invalid BackoffStartInterval on ContinueAsNewWorkflowExecutionCommand: negative duration. WorkflowType=manual TaskQueue=name:\"buffered-backoff\" kind:TASK_QUEUE_KIND_NORMAL").await;
    stack.tasks.cancel_and_join().await;
}

#[tokio::test(start_paused = true)]
async fn child_required_names_lengths_and_cron_fail_in_order() {
    let stack = stack(28).await;
    register(&stack, NAME, IndexedValueType::Int).await;
    let long = "é".repeat(501);
    for (index, (id, kind, cron, reason)) in [
        ("", None, "bad", "Required field WorkflowId is not set on StartChildWorkflowExecutionCommand. WorkflowType= Namespace=default".to_owned()),
        ("child", Some(""), "bad", "Required field WorkflowType is not set on StartChildWorkflowExecutionCommand. WorkflowId=child Namespace=default".to_owned()),
        (&long, Some(long.as_str()), "bad", format!("WorkflowId on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId={long} Length=1002 Limit=1000 WorkflowType={long} Namespace=default")),
        ("child", Some(long.as_str()), "bad", format!("WorkflowType on StartChildWorkflowExecutionCommand exceeds length limit. WorkflowId=child WorkflowType={long} Length=1002 Limit=1000 Namespace=default")),
        ("child", Some("report"), "bad", "invalid CronSchedule on StartChildWorkflowExecutionCommand: invalid CronSchedule.. WorkflowId=child WorkflowType=report Namespace=default".to_owned()),
        ("child", Some("report"), "0 0 31 2 *", "invalid CronSchedule on StartChildWorkflowExecutionCommand: invalid CronSchedule, no time can be found to satisfy the schedule. WorkflowId=child WorkflowType=report Namespace=default".to_owned()),
    ].into_iter().enumerate() {
        let mut attrs = child();
        attrs.workflow_id = id.into();
        attrs.workflow_type = kind.map(|name| common::WorkflowType { name: name.into() });
        attrs.cron_schedule = cron.into();
        attrs.search_attributes = Some(untyped_attributes());
        rejected(&stack, &format!("parent-{index}"), start_child(attrs), WorkflowTaskFailedCause::BadStartChildExecutionAttributes,
            &format!("BadStartChildExecutionAttributes: {reason}")).await;
    }
    stack.tasks.cancel_and_join().await;
}
