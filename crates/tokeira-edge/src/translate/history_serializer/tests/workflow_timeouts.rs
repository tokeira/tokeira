//! Presence matters on both public encodings of the same history batch.

use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage};
use time::Duration;
use tokeira_kernel::{BasicKernel, ReplayContext};
use tokeira_proto::history;
use tokeira_storage::codec::{decode_history_events, encode_history_events};
use tokeira_types::{NamespaceId, RunKey};

use super::{
    Attributes, ContinueAsNewInitiator, HistoryEvent, HistoryEventKind, LogicalTaskSeq, RunId,
    TaskQueueName, WorkflowId, child_initiated_event, continued_event, make_started_event,
    serialize_history, to_proto_duration,
};
use crate::http_api::{JsonRepresentation, encode_json_message};

fn wire(event: HistoryEvent) -> (Attributes, serde_json::Value) {
    let bytes = serialize_history(&[event]);
    let descriptor = DescriptorPool::decode(tokeira_proto::public::FILE_DESCRIPTOR_SET)
        .unwrap()
        .get_message_by_name("temporal.api.history.v1.History")
        .unwrap();
    let message = DynamicMessage::decode(descriptor, bytes.as_slice()).unwrap();
    let json = encode_json_message(&message, JsonRepresentation::default()).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&json).unwrap();
    let mut history = history::History::decode(bytes.as_slice()).unwrap();
    (
        history.events.pop().unwrap().attributes.unwrap(),
        json["events"][0].clone(),
    )
}

fn check_json(attrs: &serde_json::Value, run: Option<i64>, execution: Option<i64>) {
    for (name, expected) in [
        ("workflowRunTimeout", run),
        ("workflowExecutionTimeout", execution),
        ("workflowTaskTimeout", Some(10)),
    ] {
        assert_eq!(
            attrs.get(name).cloned(),
            expected.map(|s| serde_json::json!(format!("{s}s"))),
            "{name}"
        );
    }
}

#[test]
fn zero_timeout_history_bytes_replay_without_deadlines() {
    // The last line says which limits are zero: both of the first two events and
    // the run limit of the third.
    const FROZEN: &[u8] = &[
        178, 144, 173, 162, 5, 3, 2, 228, 30, 1, 0, 16, 40, 0, 0, 0, 0, 0, 1, 87, 1, 113, 0, 0, 0,
        0, 1, 114, 6, 99, 108, 105, 101, 110, 116, 0, 0, 0, 0, 1, 0, 0, 20, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 40, 228, 30, 1, 0, 50, 0, 0, 0, 0, 0, 23, 8, 7, 99, 104,
        105, 108, 100, 45, 49, 7, 67, 104, 105, 108, 100, 87, 102, 7, 99, 104, 105, 108, 100, 45,
        113, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 20, 0, 0, 0,
        0, 0, 2, 228, 30, 1, 0, 16, 40, 0, 0, 0, 0, 52, 8, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        0, 0, 0, 42, 1, 87, 1, 113, 0, 0, 0, 0, 0, 20, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, //
        216, 174, 173, 162, 5, 1, 26, 7, 3, 0, 3, 1, 3, 2, 2,
    ];
    let run_key = RunKey::new();
    let decoded = decode_history_events(run_key, FROZEN).unwrap();
    assert_eq!(encode_history_events(&decoded).unwrap(), FROZEN);
    let state = BasicKernel
        .replay_history_prefix(
            ReplayContext {
                run_key,
                namespace_id: NamespaceId::new(),
                workflow_id: WorkflowId("wf".into()),
                run_id: RunId::new(),
                deployment: None,
                build_id: None,
                parent_run_key: None,
                parent_workflow_id: None,
                first_run_started_at: None,
            },
            &decoded[..1],
        )
        .unwrap();
    assert!(
        tokeira_storage::recovery_entries(&state)
            .workflow_timeout
            .is_none()
    );
    for (index, field) in [
        "workflowExecutionStartedEventAttributes",
        "startChildWorkflowExecutionInitiatedEventAttributes",
        "workflowExecutionContinuedAsNewEventAttributes",
    ]
    .into_iter()
    .enumerate()
    {
        let (_, json) = wire(decoded[index].clone());
        check_json(&json[field], Some(0), (index < 2).then_some(0));
    }
    assert_eq!(
        (state.workflow_execution_timeout, state.workflow_run_timeout),
        (None, None)
    );
}

#[test]
fn started_workflow_timeouts_follow_start_origin() {
    for (origin, child, execution, run) in [
        (None, false, None, None),
        (None, false, Some(0), None),
        (Some(ContinueAsNewInitiator::Retry), false, None, None),
        (
            Some(ContinueAsNewInitiator::CronSchedule),
            false,
            None,
            None,
        ),
        (Some(ContinueAsNewInitiator::Workflow), false, None, Some(0)),
        (None, true, None, Some(0)),
        (None, false, Some(30), Some(30)),
    ] {
        let mut event = make_started_event(
            child.then(|| WorkflowId("parent".into())),
            child.then(RunId::new),
            None,
            i64::from(child),
            None,
            None,
            None,
        );
        let HistoryEventKind::WorkflowExecutionStarted {
            initiator,
            workflow_execution_timeout,
            ..
        } = &mut event.kind
        else {
            unreachable!()
        };
        *initiator = origin;
        *workflow_execution_timeout = execution.map(Duration::seconds);
        let (attrs, json) = wire(event);
        let Attributes::WorkflowExecutionStartedEventAttributes(start) = attrs else {
            unreachable!()
        };
        assert_eq!(
            start.workflow_execution_timeout,
            execution.map(|s| to_proto_duration(Duration::seconds(s)))
        );
        assert_eq!(
            start.workflow_task_timeout,
            Some(to_proto_duration(Duration::seconds(10)))
        );
        assert_eq!(
            start.workflow_run_timeout,
            run.map(|s| to_proto_duration(Duration::seconds(s)))
        );
        check_json(
            &json["workflowExecutionStartedEventAttributes"],
            run,
            execution,
        );
    }
}

#[test]
fn continued_workflow_timeouts_include_zero_run_and_a_scheduled_task_has_its_default() {
    let mut task = continued_event(None, None);
    task.kind = HistoryEventKind::WorkflowTaskScheduled {
        logical_seq: LogicalTaskSeq(1),
        task_queue: TaskQueueName("q".into()),
        workflow_task_timeout: Duration::seconds(10),
        attempt: 1,
    };
    let (attrs, json) = wire(task);
    let Attributes::WorkflowTaskScheduledEventAttributes(task) = attrs else {
        unreachable!()
    };
    assert_eq!(
        task.start_to_close_timeout,
        Some(to_proto_duration(Duration::seconds(10)))
    );
    assert_eq!(
        json["workflowTaskScheduledEventAttributes"]["startToCloseTimeout"],
        "10s"
    );

    let (attrs, json) = wire(continued_event(None, None));
    let Attributes::WorkflowExecutionContinuedAsNewEventAttributes(close) = attrs else {
        unreachable!()
    };
    assert_eq!(
        close.workflow_task_timeout,
        Some(to_proto_duration(Duration::seconds(10)))
    );
    assert_eq!(
        close.workflow_run_timeout,
        Some(prost_types::Duration::default())
    );
    check_json(
        &json["workflowExecutionContinuedAsNewEventAttributes"],
        Some(0),
        None,
    );
}

#[test]
fn child_workflow_timeouts_distinguish_unlimited_run_from_omitted_execution() {
    let (attrs, json) = wire(child_initiated_event());
    let Attributes::StartChildWorkflowExecutionInitiatedEventAttributes(child) = attrs else {
        unreachable!()
    };
    assert_eq!(child.workflow_execution_timeout, None);
    assert_eq!(
        child.workflow_task_timeout,
        Some(to_proto_duration(Duration::seconds(10)))
    );
    assert_eq!(
        child.workflow_run_timeout,
        Some(prost_types::Duration::default())
    );
    check_json(
        &json["startChildWorkflowExecutionInitiatedEventAttributes"],
        Some(0),
        None,
    );
}
