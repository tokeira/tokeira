//! Workflow task completion must agree with history about both the first
//! rejected command and the fields of a successful scheduling command.

use super::*;
use enums::WorkflowTaskFailedCause as Cause;
use tokeira_proto::{
    common::Memo,
    public::temporal::api::{
        command::v1::{
            CancelTimerCommandAttributes, CompleteWorkflowExecutionCommandAttributes,
            ModifyWorkflowPropertiesCommandAttributes, ProtocolMessageCommandAttributes,
            RequestCancelExternalWorkflowExecutionCommandAttributes as Cancel,
            SignalExternalWorkflowExecutionCommandAttributes as Signal,
            UpsertWorkflowSearchAttributesCommandAttributes,
        },
        protocol::v1::Message as ProtocolMessage,
        update::v1 as update,
    },
};

async fn service() -> WorkflowServiceGrpc {
    let grpc = grpc_with_registered_attributes().await;
    grpc.register_namespace(Request::new(register("shipping", period(86400, 0))))
        .await
        .unwrap();
    grpc
}

async fn complete(grpc: &WorkflowServiceGrpc, commands: Vec<Command>) -> Vec<HistoryEvent> {
    let run = grpc
        .start_workflow_execution(Request::new(start_request("parent")))
        .await
        .unwrap()
        .into_inner();
    let task = legacy_poll(grpc, false).await;
    grpc.respond_workflow_task_completed(Request::new(legacy_reply(
        task.task_token,
        false,
        commands,
    )))
    .await
    .unwrap();
    run_history(grpc, "parent", &run.run_id).await
}

fn targets(namespace: &str) -> [Command; 3] {
    [
        child_command(StartChildWorkflowExecutionCommandAttributes {
            namespace: namespace.into(),
            workflow_id: "child".into(),
            workflow_type: start_request("child").workflow_type,
            ..Default::default()
        }),
        Command {
            command_type: enums::CommandType::SignalExternalWorkflowExecution as i32,
            attributes: Some(
                command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(Signal {
                    namespace: namespace.into(),
                    execution: Some(WorkflowExecution {
                        workflow_id: "signal".into(),
                        run_id: String::new(),
                    }),
                    signal_name: "poke".into(),
                    ..Default::default()
                }),
            ),
            ..Default::default()
        },
        Command {
            command_type: enums::CommandType::RequestCancelExternalWorkflowExecution as i32,
            attributes: Some(
                command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                    Cancel {
                        namespace: namespace.into(),
                        workflow_id: "cancel".into(),
                        ..Default::default()
                    },
                ),
            ),
            ..Default::default()
        },
    ]
}

async fn accepted(grpc: &WorkflowServiceGrpc, name: &str, id: NamespaceId) {
    let history = complete(grpc, targets(name).into()).await;
    let mut initiated = Vec::new();
    for event in history {
        match event.attributes.unwrap() {
            Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(a) => {
                initiated.push(a.namespace_id)
            }
            Attributes::SignalExternalWorkflowExecutionInitiatedEventAttributes(a) => {
                initiated.push(a.namespace_id)
            }
            Attributes::RequestCancelExternalWorkflowExecutionInitiatedEventAttributes(a) => {
                initiated.push(a.namespace_id)
            }
            _ => {}
        }
    }
    assert_eq!(initiated, vec![id.0.to_string(); 3]);
}

async fn refused_targets(commands: [Command; 3]) {
    for (cmd, cause) in commands.into_iter().zip([
        Cause::BadStartChildExecutionAttributes,
        Cause::BadSignalWorkflowExecutionAttributes,
        Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
    ]) {
        assert_command_failure_on(
            service().await,
            vec![cmd],
            cause,
            &format!("{cause:?}: cross namespace commands are not allowed"),
        )
        .await;
    }
}

#[tokio::test]
async fn cross_namespace_commands_compare_resolved_ids() {
    for name in ["", "default", "alias"] {
        let grpc = build_grpc_with_namespaces(
            Arc::new(InMemoryStore::default()),
            vec![
                ResolvedNamespace::default(),
                ResolvedNamespace {
                    name: "alias".into(),
                    ..Default::default()
                },
            ],
        )
        .await;
        accepted(&grpc, name, tokeira_types::DEFAULT_NAMESPACE_ID).await;
    }
    refused_targets(targets("shipping")).await;
}

#[tokio::test]
async fn cross_namespace_denial_precedes_target_fields() {
    let mut commands = targets("shipping");
    for cmd in &mut commands {
        match cmd.attributes.as_mut().unwrap() {
            command::Attributes::StartChildWorkflowExecutionCommandAttributes(a) => {
                a.workflow_id.clear()
            }
            command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a) => {
                a.execution.as_mut().unwrap().run_id = "bad".into()
            }
            command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(a) => {
                a.run_id = "bad".into()
            }
            _ => unreachable!(),
        }
    }
    refused_targets(commands.clone()).await;
    let [_, mut signal, mut cancel] = commands;
    let command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a) =
        signal.attributes.as_mut().unwrap()
    else {
        unreachable!()
    };
    a.namespace.clear();
    let command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(a) =
        cancel.attributes.as_mut().unwrap()
    else {
        unreachable!()
    };
    a.namespace.clear();
    assert_command_failure(
        vec![signal],
        Cause::BadSignalWorkflowExecutionAttributes,
        "BadSignalWorkflowExecutionAttributes: Invalid RunId set on SignalExternalWorkflowExecutionCommand. \
         WorkflowId=signal Namespace= RunId=bad SignalName=poke",
    ).await;
    assert_command_failure(
        vec![cancel],
        Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
        "BadRequestCancelExternalWorkflowExecutionAttributes: Invalid RunId set on RequestCancelExternalWorkflowExecutionCommand. \
         WorkflowId=cancel RunId=bad Namespace=",
    ).await;
}

#[tokio::test]
async fn signal_checks_workflow_id_before_run_id() {
    let [_, mut signal, _] = targets("");
    let command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(attrs) =
        signal.attributes.as_mut().unwrap()
    else {
        unreachable!()
    };
    let execution = attrs.execution.as_mut().unwrap();
    execution.workflow_id.clear();
    execution.run_id = "bad".into();
    assert_command_failure(
        vec![signal],
        Cause::BadSignalWorkflowExecutionAttributes,
        "BadSignalWorkflowExecutionAttributes: WorkflowId is not set on SignalExternalWorkflowExecutionCommand. \
         Namespace= RunId=bad SignalName=poke",
    ).await;
}

#[tokio::test]
async fn cancel_checks_workflow_id_before_run_id() {
    let [_, _, mut cancel] = targets("");
    let command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(attrs) =
        cancel.attributes.as_mut().unwrap()
    else {
        unreachable!()
    };
    attrs.workflow_id.clear();
    attrs.run_id = "bad".into();
    assert_command_failure(
        vec![cancel],
        Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
        "BadRequestCancelExternalWorkflowExecutionAttributes: WorkflowId is not set on RequestCancelExternalWorkflowExecutionCommand. \
         Namespace= RunId=bad",
    ).await;
}

#[tokio::test]
async fn external_target_lengths_use_bytes_and_preserve_the_wire_run_id() {
    let long = "é".repeat(500) + "x";
    for (namespace, id, run) in [
        (long.as_str(), long.as_str(), "bad"),
        ("", long.as_str(), "AABBCCDD-1234-5678-9012-123456789ABC"),
    ] {
        let [_, mut signal, mut cancel] = targets(namespace);
        let command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(attrs) =
            signal.attributes.as_mut().unwrap()
        else {
            unreachable!()
        };
        attrs.execution = Some(WorkflowExecution {
            workflow_id: id.into(),
            run_id: run.into(),
        });
        let command::Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(attrs) =
            cancel.attributes.as_mut().unwrap()
        else {
            unreachable!()
        };
        attrs.workflow_id = id.into();
        attrs.run_id = run.into();
        let (signal_error, cancel_error) = if namespace.is_empty() {
            (
                format!(
                    "WorkflowId on SignalExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} Length=1001 Limit=1000 Namespace= RunId={run} SignalName=poke"
                ),
                format!(
                    "WorkflowId on RequestCancelExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} Length=1001 Limit=1000 RunId={run} Namespace="
                ),
            )
        } else {
            (
                format!(
                    "Namespace on SignalExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} Namespace={namespace} Length=1001 Limit=1000 RunId={run} SignalName=poke"
                ),
                format!(
                    "Namespace on RequestCancelExternalWorkflowExecutionCommand exceeds length limit. WorkflowId={id} RunId={run} Namespace={namespace} Length=1001 Limit=1000"
                ),
            )
        };
        for (cmd, cause, error) in [
            (
                signal,
                Cause::BadSignalWorkflowExecutionAttributes,
                signal_error,
            ),
            (
                cancel,
                Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
                cancel_error,
            ),
        ] {
            let grpc = build_grpc_with_namespaces(
                Arc::new(InMemoryStore::default()),
                vec![
                    ResolvedNamespace::default(),
                    ResolvedNamespace {
                        name: long.clone(),
                        ..Default::default()
                    },
                ],
            )
            .await;
            assert_command_failure_on(grpc, vec![cmd], cause, &format!("{cause:?}: {error}")).await;
        }
    }
}

#[tokio::test]
async fn cross_namespace_denial_follows_mapping_and_execution_presence() {
    let [mut child, mut signal, _] = targets("shipping");
    let command::Attributes::StartChildWorkflowExecutionCommandAttributes(a) =
        child.attributes.as_mut().unwrap()
    else {
        unreachable!()
    };
    a.search_attributes = attributes(&[("CustomKeyword", nil())]);
    assert_command_failure_on(
        service().await,
        vec![child],
        Cause::BadSearchAttributes,
        "BadSearchAttributes: Namespace shipping has no mapping defined for search attribute CustomKeyword",
    ).await;
    let command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a) =
        signal.attributes.as_mut().unwrap()
    else {
        unreachable!()
    };
    a.execution = None;
    assert_command_failure_on(
        service().await,
        vec![signal],
        Cause::BadSignalWorkflowExecutionAttributes,
        "BadSignalWorkflowExecutionAttributes: Execution is not set on SignalExternalWorkflowExecutionCommand.",
    ).await;
}

#[tokio::test]
async fn cross_namespace_denial_stays_at_the_command_position() {
    let [child, _, _] = targets("shipping");
    let [_, signal, _] = targets("unknown");
    assert_command_failure_on(
        service().await,
        vec![schedule_on_deployment_queue(), child, signal],
        Cause::BadStartChildExecutionAttributes,
        "BadStartChildExecutionAttributes: cross namespace commands are not allowed",
    )
    .await;
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn cross_namespace_override_allows_commands_until_cleared() {
    const KEY: &str = "system.enableCrossNamespaceCommands";
    tokeira_edge::conformance::overrides::install(
        tokeira_edge::conformance::overrides::OverrideReads {
            read_bool: |key| tokeira_conformance::overrides().get_bool(key),
            read_i64: |_| None,
            read_duration: |_| None,
            read_json: |_| None,
        },
    );
    let registry = tokeira_conformance::overrides();
    registry
        .set(KEY, tokeira_conformance::OverrideValue::Bool(true))
        .unwrap();
    let shipping = ResolvedNamespace::active("shipping");
    let id = shipping.namespace_id;
    let grpc = build_grpc_with_namespaces(
        Arc::new(InMemoryStore::default()),
        vec![ResolvedNamespace::default(), shipping],
    )
    .await;
    accepted(&grpc, "shipping", id).await;
    registry.clear(KEY);
    refused_targets(targets("shipping")).await;
}

#[tokio::test]
async fn activity_names_before_timeouts_with_valid_priority() {
    let long = "é".repeat(500) + "x";
    for (id, kind, reason) in [
        ("", Some("work"), "activityId is not set"),
        ("a", None, "activityType is not set"),
        (
            long.as_str(),
            Some("work"),
            "activityId exceeds length limit. Length=1001 Limit=1000",
        ),
        (
            "a",
            Some(long.as_str()),
            "activityType exceeds length limit. Length=1001 Limit=1000",
        ),
    ] {
        let cmd = activity_command(|a| {
            a.priority = Some(Priority {
                priority_key: 1,
                ..Default::default()
            });
            a.activity_id = id.into();
            a.activity_type = kind.map(|name| ActivityType { name: name.into() });
            a.start_to_close_timeout = period(-1, 0);
        });
        assert_command_failure(
            vec![cmd],
            Cause::BadScheduleActivityAttributes,
            &format!("BadScheduleActivityAttributes: {reason}"),
        )
        .await;
    }
}

#[tokio::test]
async fn activity_queue_and_required_names_precede_retry_and_lengths() {
    for (queue, reason) in [
        (None, "taskQueue is not set"),
        (Some(TaskQueue::default()), "missing task queue name"),
        (
            Some(TaskQueue {
                name: "q".repeat(1001),
                ..Default::default()
            }),
            "taskQueue length exceeds limit",
        ),
        (
            Some(TaskQueue {
                name: "temporal-sys-per-ns-private".into(),
                kind: enums::TaskQueueKind::Sticky as i32,
                normal_name: "q".repeat(1001),
            }),
            "taskQueue length exceeds limit",
        ),
    ] {
        let cmd = activity_command(|a| {
            a.priority = Some(Priority {
                priority_key: 1,
                ..Default::default()
            });
            a.task_queue = queue;
            a.start_to_close_timeout = period(-1, 0);
        });
        assert_command_failure(
            vec![cmd],
            Cause::BadScheduleActivityAttributes,
            &format!("BadScheduleActivityAttributes: {reason}"),
        )
        .await;
    }
    for (queue, id, reason) in [
        (
            "temporal-sys-per-ns-".to_owned() + &"x".repeat(1000),
            "",
            "taskQueue length exceeds limit",
        ),
        ("q".repeat(1001), "a", "taskQueue length exceeds limit"),
        ("q".into(), "", "activityId is not set"),
        (
            "q".into(),
            &"x".repeat(1001),
            "MaximumAttempts cannot be negative on retry policy.",
        ),
    ] {
        let cmd = activity_command(|a| {
            a.task_queue.as_mut().unwrap().name = queue;
            a.activity_id = id.into();
            a.retry_policy = Some(RetryPolicy {
                maximum_attempts: -1,
                ..Default::default()
            });
            a.start_to_close_timeout = period(-1, 0);
        });
        assert_command_failure(
            vec![cmd],
            Cause::BadScheduleActivityAttributes,
            &format!("BadScheduleActivityAttributes: {reason}"),
        )
        .await;
    }
}

#[tokio::test]
async fn activity_id_fairness_precedes_priority_validation() {
    let cmd = activity_command(|a| {
        a.activity_id = "x-temporal-internal-fairness-key[client:-1]suffix".into();
        a.start_to_close_timeout = period(-1, 0);
    });
    assert_command_failure(
        vec![cmd],
        Cause::BadScheduleActivityAttributes,
        "BadScheduleActivityAttributes: invalid priorities: must be greater than zero",
    )
    .await;
    let priority = Priority {
        priority_key: 3,
        fairness_key: "original".into(),
        fairness_weight: 4.0,
    };
    let ids = [
        "x-temporal-internal-fairness-key[client:1.25]suffix",
        "x-temporal-internal-fairness-key[bad:1:2]",
        "ordinary",
    ];
    let commands = ids
        .iter()
        .enumerate()
        .map(|(i, id)| {
            activity_command(|a| {
                a.activity_id = id.to_string();
                a.priority = Some(Priority {
                    fairness_weight: if i == 0 { -1.0 } else { 4.0 },
                    ..priority.clone()
                });
            })
        })
        .collect();
    let history = complete(&service().await, commands).await;
    let scheduled: Vec<_> = history
        .into_iter()
        .filter_map(|event| match event.attributes? {
            Attributes::ActivityTaskScheduledEventAttributes(a) => {
                Some((a.activity_id, a.priority.unwrap()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        scheduled,
        vec![
            (
                ids[0].into(),
                Priority {
                    fairness_key: "client".into(),
                    fairness_weight: 1.25,
                    ..priority.clone()
                }
            ),
            (ids[1].into(), priority.clone()),
            (ids[2].into(), priority),
        ]
    );
}

fn translated_priority(id: &str, original: Option<Priority>) -> Option<tokeira_kernel::Priority> {
    let cmd = activity_command(|a| {
        a.priority = original;
        a.activity_id = id.into();
    });
    let tokeira_kernel::WorkflowCommand::ScheduleActivity {
        priority,
        activity_id,
        ..
    } = tokeira_edge::grpc::translate::proto_command_to_workflow_command(cmd, "default").unwrap()
    else {
        panic!("unexpected refusal for {id}")
    };
    assert_eq!(activity_id, id);
    priority
}

#[test]
fn activity_id_fairness_parses_the_whole_weight_as_float32() {
    for (text, weight) in [
        ("+1_2.5e-1", 1.25),
        ("0X_1.4p+0", 1.25),
        ("0x1.0000010000000001p0", 1.0f32.next_up()),
        ("0x1p-149", f32::from_bits(1)),
        ("1e-100", 0.0),
        ("+INFINITY", f32::INFINITY),
        ("NaN", f32::NAN),
    ] {
        let id = format!("x-temporal-internal-fairness-key[:{text}]tail");
        let actual = translated_priority(&id, None).unwrap();
        assert_eq!(actual.fairness_key, "");
        assert_eq!(actual.fairness_weight.to_bits(), weight.to_bits(), "{text}");
    }
    for text in [
        "", "abc", " 1", "1 ", "1__2", "1:2", "1e99", "+NaN", "0x1", "0x1p128", "0x.p0",
    ] {
        let id = format!("x-temporal-internal-fairness-key[key:{text}]");
        assert_eq!(translated_priority(&id, None), None, "{text}");
    }
    for id in [
        "x-temporal-internal-fairness-key[key]",
        "x-temporal-internal-fairness-key[key:2",
        "other-x-temporal-internal-fairness-key[key:2]",
        "x-temporal-internal-fairness-key[key]:2]",
    ] {
        assert_eq!(translated_priority(id, None), None);
    }
}

proptest! {
    // Feature: temporal-v1.32-compatibility, Property 17
    // An encoded weight replaces both fairness fields while preserving the priority key.
    #[test]
    fn activity_id_fairness_preserves_the_priority_key(
        key in "[a-zé]{0,32}", priority_key in 0..=i32::MAX, weight in 0u32..=0x7f7fffff,
    ) {
        let weight = f32::from_bits(weight);
        let id = format!("x-temporal-internal-fairness-key[{key}:{weight}]suffix");
        let original = Priority { priority_key, fairness_key: "original".into(), fairness_weight: -1.0 };
        let actual = translated_priority(&id, Some(original)).unwrap();
        prop_assert_eq!(actual.priority_key, priority_key);
        prop_assert_eq!(actual.fairness_key, key);
        prop_assert_eq!(actual.fairness_weight, weight);
    }
}

fn upsert_memo(upserted_memo: Option<Memo>) -> Command {
    Command {
        command_type: enums::CommandType::ModifyWorkflowProperties as i32,
        attributes: Some(
            command::Attributes::ModifyWorkflowPropertiesCommandAttributes(
                ModifyWorkflowPropertiesCommandAttributes { upserted_memo },
            ),
        ),
        ..Default::default()
    }
}

// service/history/api/command_attr_validator.go:372-389 @ v1.32.0.
#[tokio::test]
async fn an_empty_memo_upsert_fails_the_workflow_task() {
    for (memo, field) in [
        (None, "UpsertedMemo"),
        (Some(Memo::default()), "UpsertedMemo.Fields"),
    ] {
        assert_command_failure_on(
            service().await,
            vec![schedule_on_deployment_queue(), upsert_memo(memo)],
            Cause::BadModifyWorkflowPropertiesAttributes,
            &format!(
                "BadModifyWorkflowPropertiesAttributes: {field} is not set on ModifyWorkflowPropertiesCommand."
            ),
        )
        .await;
    }
}

// A field with a nil payload is a deletion, so the memo that holds it isn't empty
// (common/payload/payload.go:84-94 @ v1.32.0).
#[tokio::test]
async fn a_nil_memo_field_deletes_its_key() {
    let payload = |data: &[u8]| Payload {
        metadata: [("encoding".to_owned(), b"json/plain".to_vec())].into(),
        data: data.to_vec(),
        ..Default::default()
    };
    let grpc = service().await;
    let mut start = start_request("parent");
    start.memo = Some(Memo {
        fields: [
            ("dropped".to_owned(), payload(b"1")),
            ("kept".to_owned(), payload(b"2")),
        ]
        .into(),
    });
    grpc.start_workflow_execution(Request::new(start))
        .await
        .unwrap();
    let task = legacy_poll(&grpc, false).await;
    let deletion = Memo {
        fields: [("dropped".to_owned(), payload(b"null"))].into(),
    };
    grpc.respond_workflow_task_completed(Request::new(legacy_reply(
        task.task_token,
        false,
        vec![upsert_memo(Some(deletion))],
    )))
    .await
    .unwrap();
    let memo = grpc
        .describe_workflow_execution(Request::new(
            workflowservice::DescribeWorkflowExecutionRequest {
                namespace: "default".into(),
                execution: Some(WorkflowExecution {
                    workflow_id: "parent".into(),
                    run_id: String::new(),
                }),
            },
        ))
        .await
        .unwrap()
        .into_inner()
        .workflow_execution_info
        .unwrap()
        .memo
        .unwrap();
    assert_eq!(memo.fields.keys().collect::<Vec<_>>(), ["kept"]);
}

/// History never reaches what follows a refused command, so a message that can't
/// be decoded changes nothing, whether a later command names it or none does: the
/// answer is the one that the refused command gets alone
/// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:180-184,201-205 @ v1.32.0).
async fn refusal_decides(refused_command: Command, cause: Cause) {
    let undecodable = update_message(Some("temporal.api.update.v1.Acceptance"));
    let mut cases = vec![(vec![], vec![]), (vec![], vec![undecodable.clone()])];
    // A close is always the last command.
    if refused_command.command_type != enums::CommandType::ContinueAsNewWorkflowExecution as i32 {
        cases.push((vec![message_command("undecodable")], vec![undecodable]));
    }
    let mut alone = None;
    for (later, messages) in cases {
        let grpc = service().await;
        let run = grpc
            .start_workflow_execution(Request::new(start_request("parent")))
            .await
            .unwrap()
            .into_inner();
        let task = legacy_poll(&grpc, false).await;
        let mut commands = vec![refused_command.clone()];
        commands.extend(later);
        let mut reply = legacy_reply(task.task_token, false, commands);
        reply.messages = messages;
        let error = grpc
            .respond_workflow_task_completed(Request::new(reply))
            .await
            .unwrap_err();
        let answer = (error.code(), error.message().to_owned());
        assert_eq!(alone.get_or_insert_with(|| answer.clone()), &answer);
        assert_eq!(failed_causes(&grpc, &run.run_id).await, [cause as i32]);
    }
}

async fn failed_causes(grpc: &WorkflowServiceGrpc, run_id: &str) -> Vec<i32> {
    run_history(grpc, "parent", run_id)
        .await
        .iter()
        .filter_map(|event| match &event.attributes {
            Some(Attributes::WorkflowTaskFailedEventAttributes(failed)) => Some(failed.cause),
            _ => None,
        })
        .collect()
}

/// A message whose body has the given type and holds no valid protobuf.
fn update_message(type_name: Option<&str>) -> ProtocolMessage {
    ProtocolMessage {
        id: "undecodable".into(),
        protocol_instance_id: "update".into(),
        body: type_name.map(|name| prost_types::Any {
            type_url: format!("type.googleapis.com/{name}"),
            value: vec![0xff],
        }),
        ..Default::default()
    }
}

/// A body that names no protocol ends the call and leaves the task running. Any
/// other body that can't be read fails the task
/// (common/protocol/naming.go:44-63 and
/// service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:391-436
/// @ v1.32.0).
#[tokio::test]
async fn an_unreadable_message_fails_the_task_only_if_it_names_a_protocol() {
    let bad_update = Cause::BadUpdateWorkflowExecutionMessage as i32;
    for (type_name, text, causes) in [
        (
            Some("temporal.api.update.v1.Acceptance"),
            "unable to unmarshal request: proto: cannot parse invalid wire-format data",
            vec![bad_update],
        ),
        (
            Some("temporal.api.update.v1.Other"),
            "unable to unmarshal request: proto: not found",
            vec![bad_update],
        ),
        (
            Some("temporal.api.query.v1.WorkflowQuery"),
            "unsupported protocol type temporal.api.query.v1",
            vec![bad_update],
        ),
        (None, "nil message body", vec![]),
        (Some(""), "no message name specified", vec![]),
        (Some("two..dots"), "no message name specified", vec![]),
        (
            Some("Acceptance"),
            "failed to extract protocol type: no . found in \"Acceptance\"",
            vec![],
        ),
    ] {
        for commands in [
            vec![],
            vec![message_command("undecodable")],
            vec![close_command()],
        ] {
            let grpc = service().await;
            let run = grpc
                .start_workflow_execution(Request::new(start_request("parent")))
                .await
                .unwrap()
                .into_inner();
            let task = legacy_poll(&grpc, false).await;
            let mut reply = legacy_reply(task.task_token.clone(), false, commands);
            reply.messages = vec![update_message(type_name)];
            let error = grpc
                .respond_workflow_task_completed(Request::new(reply))
                .await
                .unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().ends_with(text), "{}", error.message());
            assert_eq!(failed_causes(&grpc, &run.run_id).await, causes);
            // The same task still takes a reply only if nothing was recorded, a
            // close included.
            let again = grpc
                .respond_workflow_task_completed(Request::new(legacy_reply(
                    task.task_token,
                    false,
                    vec![],
                )))
                .await;
            assert_eq!(again.is_ok(), causes.is_empty(), "{again:?}");
        }
    }
}

/// Go knows every message of the update package, and refuses each one that no
/// worker sends by its type. For an update that the run doesn't know, it says so
/// instead (service/history/workflow/update/registry.go:238-281 and
/// service/history/workflow/update/update.go:522-546 @ v1.32.0).
#[tokio::test]
async fn an_update_message_that_no_worker_sends_fails_the_task() {
    for kind in [
        "Input",
        "Meta",
        "Outcome",
        "Request",
        "UpdateRef",
        "WaitPolicy",
    ] {
        for (readable, code, text) in [
            (
                false,
                tonic::Code::InvalidArgument,
                "unable to unmarshal request: proto: cannot parse invalid wire-format data",
            ),
            (
                true,
                tonic::Code::NotFound,
                "update update wasn't found on the server. This is most likely a transient \
                 error which will be resolved automatically by retries",
            ),
        ] {
            let grpc = service().await;
            let run = grpc
                .start_workflow_execution(Request::new(start_request("parent")))
                .await
                .unwrap()
                .into_inner();
            let task = legacy_poll(&grpc, false).await;
            let mut reply = legacy_reply(task.task_token, false, vec![]);
            let mut message = update_message(Some(&format!("temporal.api.update.v1.{kind}")));
            if readable {
                message.body.as_mut().unwrap().value.clear();
            }
            reply.messages = vec![message];
            let error = grpc
                .respond_workflow_task_completed(Request::new(reply))
                .await
                .unwrap_err();
            assert_eq!(error.code(), code, "{kind}");
            assert!(error.message().ends_with(text), "{}", error.message());
            assert_eq!(
                failed_causes(&grpc, &run.run_id).await,
                [Cause::BadUpdateWorkflowExecutionMessage as i32]
            );
        }
    }
}

/// A rejection of an update that the run doesn't know answers nobody. It passes with
/// the update's request, whatever that holds, and otherwise the update isn't found,
/// which fails the task and any close with it
/// (service/history/workflow/update/registry.go:238-281 and
/// service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:408-423
/// @ v1.32.0).
#[tokio::test]
async fn a_rejection_of_an_unknown_update_needs_its_request() {
    for commands in [vec![], vec![close_command()]] {
        for rejected_request in [Some(update::Request::default()), None] {
            let grpc = service().await;
            let run = grpc
                .start_workflow_execution(Request::new(start_request("parent")))
                .await
                .unwrap()
                .into_inner();
            let task = legacy_poll(&grpc, false).await;
            let known = rejected_request.is_some();
            let rejection = update::Rejection {
                rejected_request,
                ..Default::default()
            };
            let mut message = update_message(Some("temporal.api.update.v1.Rejection"));
            message.body.as_mut().unwrap().value = rejection.encode_to_vec();
            let mut reply = legacy_reply(task.task_token, false, commands.clone());
            reply.messages = vec![message];
            let answer = grpc
                .respond_workflow_task_completed(Request::new(reply))
                .await;
            let causes = failed_causes(&grpc, &run.run_id).await;
            if known {
                answer.unwrap();
                assert!(causes.is_empty(), "{causes:?}");
                continue;
            }
            let error = answer.unwrap_err();
            assert_eq!(error.code(), tonic::Code::NotFound);
            assert_eq!(
                error.message(),
                "update update wasn't found on the server. This is most likely a transient \
                 error which will be resolved automatically by retries"
            );
            assert_eq!(causes, [Cause::BadUpdateWorkflowExecutionMessage as i32]);
        }
    }
}

/// These refusals are found only after the whole reply has been translated: one by
/// the namespace's registered attributes, the other by the run.
#[tokio::test]
async fn a_refusal_that_is_found_late_stops_the_completion() {
    let unregistered = Command {
        command_type: enums::CommandType::UpsertWorkflowSearchAttributes as i32,
        attributes: Some(
            command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: Some(SearchAttributes {
                        indexed_fields: [("Unregistered".to_owned(), Default::default())].into(),
                    }),
                },
            ),
        ),
        ..Default::default()
    };
    refusal_decides(unregistered, Cause::BadSearchAttributes).await;
    let unknown_timer = Command {
        command_type: enums::CommandType::CancelTimer as i32,
        attributes: Some(command::Attributes::CancelTimerCommandAttributes(
            CancelTimerCommandAttributes {
                timer_id: "unknown".into(),
            },
        )),
        ..Default::default()
    };
    refusal_decides(unknown_timer, Cause::BadCancelTimerAttributes).await;
}

fn close_command() -> Command {
    Command {
        command_type: enums::CommandType::CompleteWorkflowExecution as i32,
        attributes: Some(
            command::Attributes::CompleteWorkflowExecutionCommandAttributes(
                CompleteWorkflowExecutionCommandAttributes::default(),
            ),
        ),
        ..Default::default()
    }
}

fn message_command(id: &str) -> Command {
    Command {
        command_type: enums::CommandType::ProtocolMessage as i32,
        attributes: Some(command::Attributes::ProtocolMessageCommandAttributes(
            ProtocolMessageCommandAttributes {
                message_id: id.into(),
            },
        )),
        ..Default::default()
    }
}

fn negative() -> Option<prost_types::Duration> {
    Some(prost_types::Duration {
        seconds: -1,
        nanos: 0,
    })
}

#[tokio::test]
async fn a_refused_search_attribute_stops_the_completion() {
    refusal_decides(
        Command {
            command_type: enums::CommandType::UpsertWorkflowSearchAttributes as i32,
            attributes: Some(
                command::Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                    Default::default(),
                ),
            ),
            ..Default::default()
        },
        Cause::BadSearchAttributes,
    )
    .await;
}

#[tokio::test]
async fn a_refused_field_stops_the_completion() {
    refusal_decides(
        activity_command(|attrs| attrs.start_to_close_timeout = negative()),
        Cause::BadScheduleActivityAttributes,
    )
    .await;
}

#[tokio::test]
async fn a_refused_missing_field_stops_the_completion() {
    refusal_decides(
        upsert_memo(None),
        Cause::BadModifyWorkflowPropertiesAttributes,
    )
    .await;
}

#[tokio::test]
async fn a_command_for_an_absent_message_stops_the_completion() {
    refusal_decides(
        message_command("absent"),
        Cause::BadUpdateWorkflowExecutionMessage,
    )
    .await;
}

#[tokio::test]
async fn a_refused_external_target_stops_the_completion() {
    let [_, mut signal, _] = targets("default");
    let command::Attributes::SignalExternalWorkflowExecutionCommandAttributes(a) =
        signal.attributes.as_mut().unwrap()
    else {
        unreachable!()
    };
    a.execution = None;
    refusal_decides(signal, Cause::BadSignalWorkflowExecutionAttributes).await;
}

#[tokio::test]
async fn a_refused_child_stops_the_completion() {
    let below_zero = Priority {
        priority_key: -1,
        ..Default::default()
    };
    for (workflow_run_timeout, priority) in [(negative(), None), (None, Some(below_zero))] {
        let child = child_command(StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "child".into(),
            workflow_type: start_request("child").workflow_type,
            workflow_run_timeout,
            priority,
            ..Default::default()
        });
        refusal_decides(child, Cause::BadStartChildExecutionAttributes).await;
    }
}

#[tokio::test]
async fn a_refused_continue_as_new_stops_the_completion() {
    let mut command = continue_with_build(queue());
    let Some(command::Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs)) =
        &mut command.attributes
    else {
        unreachable!()
    };
    attrs.workflow_run_timeout = negative();
    refusal_decides(command, Cause::BadContinueAsNewAttributes).await;
}
