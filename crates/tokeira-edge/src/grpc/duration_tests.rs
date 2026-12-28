//! Duration admission, recorded values and proto-only failure preservation.

use super::*;
use command::command::Attributes;
use proptest::prelude::*;
use tokeira_kernel::{
    BasicKernel, Command, HistoryEventKind, Kernel, LoadedRun, Reject, StartWorkflowTaskRequest,
    WorkflowState, WorkflowTaskCompletedRequest, WorkflowTaskFailedCause as Cause,
};
use tokeira_proto::public::temporal::api::{
    history::v1::history_event::Attributes as HistoryAttributes, schedule::v1 as schedule,
    update::v1 as update,
};
use tokeira_types::{ShardEpoch, WorkerIdentity, WorkflowTaskToken};
use workflowservice::execute_multi_operation_request::{Operation, operation};

const CAP: time::Duration = time::Duration::seconds(3_153_600_000);

fn wire(seconds: i64, nanos: i32) -> prost_types::Duration {
    prost_types::Duration { seconds, nanos }
}

fn start() -> workflowservice::StartWorkflowExecutionRequest {
    workflowservice::StartWorkflowExecutionRequest {
        namespace: "default".into(),
        workflow_id: "workflow".into(),
        workflow_type: Some(proto_common::WorkflowType { name: "wf".into() }),
        task_queue: Some(taskqueue_proto::TaskQueue {
            name: "queue".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[test]
fn start_and_signal_with_start_validate_and_record_each_duration() {
    for field in 0..4 {
        for (value, error) in [
            (wire(-1, 0), Some("negative duration")),
            (
                wire(1, -1),
                Some("duration has seconds and nanos with different signs"),
            ),
            (wire(i64::MAX, i32::MAX), None),
        ] {
            let mut request = start();
            let (slot, name) = match field {
                0 => (
                    &mut request.workflow_execution_timeout,
                    "WorkflowExecutionTimeout",
                ),
                1 => (&mut request.workflow_run_timeout, "WorkflowRunTimeout"),
                2 => (&mut request.workflow_task_timeout, "WorkflowTaskTimeout"),
                _ => (&mut request.workflow_start_delay, "WorkflowStartDelay"),
            };
            *slot = Some(value);
            let signal = workflowservice::SignalWithStartWorkflowExecutionRequest {
                namespace: request.namespace.clone(),
                workflow_id: request.workflow_id.clone(),
                workflow_type: request.workflow_type.clone(),
                task_queue: request.task_queue.clone(),
                workflow_execution_timeout: request.workflow_execution_timeout,
                workflow_run_timeout: request.workflow_run_timeout,
                workflow_task_timeout: request.workflow_task_timeout,
                workflow_start_delay: request.workflow_start_delay,
                signal_name: "signal".into(),
                ..Default::default()
            };
            let started = start_request_to_edge(request);
            let signaled = signal_with_start_request_to_edge(signal);
            if let Some(error) = error {
                let expected =
                    format!("An invalid {name}Seconds is set on request. cause: {error}");
                assert_eq!(started.unwrap_err().to_string(), expected);
                assert_eq!(signaled.unwrap_err().to_string(), expected);
            } else {
                let started = started.unwrap();
                let signaled = signaled.unwrap();
                assert_eq!(
                    [
                        started.workflow_execution_timeout,
                        started.workflow_run_timeout,
                        started.workflow_task_timeout,
                        started.workflow_start_delay
                    ][field],
                    Some(CAP)
                );
                assert_eq!(
                    [
                        signaled.workflow_execution_timeout,
                        signaled.workflow_run_timeout,
                        signaled.workflow_task_timeout,
                        signaled.workflow_start_delay
                    ][field],
                    Some(CAP)
                );
            }
        }
    }
}

#[test]
fn zero_timeout_presence_on_start_and_signal_with_start() {
    let context = crate::interceptors::EdgeContext {
        request_id: crate::request_id::RequestId::new("request"),
        claims: None,
        auth_principal: None,
        namespace: Some(crate::namespace_cache::ResolvedNamespace::default()),
        received_at: OffsetDateTime::UNIX_EPOCH,
        is_long_poll: false,
    };
    for (execution, run, resolved) in [
        (None, None, None),
        (Some(0), Some(0), Some(0)),
        (None, Some(0), Some(0)),
        (Some(0), None, None),
        (Some(0), Some(30), Some(30)),
        (Some(30), Some(0), Some(30)),
    ] {
        let mut request = start();
        request.workflow_execution_timeout = execution.map(|s| wire(s, 0));
        request.workflow_run_timeout = run.map(|s| wire(s, 0));
        let signal = workflowservice::SignalWithStartWorkflowExecutionRequest {
            namespace: request.namespace.clone(),
            workflow_id: request.workflow_id.clone(),
            workflow_type: request.workflow_type.clone(),
            task_queue: request.task_queue.clone(),
            workflow_execution_timeout: request.workflow_execution_timeout,
            workflow_run_timeout: request.workflow_run_timeout,
            signal_name: "signal".into(),
            ..Default::default()
        };
        let mut dto = start_request_to_edge(request).unwrap();
        dto.run_id = Some(RunId(Uuid::nil()));
        let start =
            crate::translate::to_internal::start_request(dto, &context, context.received_at)
                .unwrap();
        let signal = crate::translate::to_internal::signal_with_start_request(
            signal_with_start_request_to_edge(signal).unwrap(),
            &context,
            context.received_at,
        )
        .unwrap();
        for command in [Command::Start(start), Command::SignalWithStart(signal)] {
            let plain = matches!(command, Command::Start(_));
            let transition = BasicKernel.apply(LoadedRun::Absent, command).unwrap();
            if plain && execution == Some(0) && run == Some(0) {
                // The last line says that both limits of the event are zero.
                const FROZEN_START: &[u8] = &[
                    178, 144, 173, 162, 5, 1, 2, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 55, 2, 119, 102,
                    5, 113, 117, 101, 117, 101, 0, 0, 0, 0, 7, 114, 101, 113, 117, 101, 115, 116,
                    0, 0, 1, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 20,
                    0, 0, 0, 0, 0, 0, 0, 0, 1, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
                    0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, //
                    216, 174, 173, 162, 5, 1, 26, 3, 1, 0, 3,
                ];
                let bytes =
                    tokeira_storage::codec::encode_history_events(&transition.history_events[..1])
                        .unwrap();
                assert_eq!(bytes, FROZEN_START);
            }
            if execution.unwrap_or_default() == 0 {
                assert!(matches!(
                    transition.history_events[0].kind,
                    HistoryEventKind::WorkflowExecutionStartedV2 { .. }
                ));
            }
            let event = crate::translate::history_serializer::history_event_to_proto(
                &transition.history_events[0],
            );
            let Some(HistoryAttributes::WorkflowExecutionStartedEventAttributes(attrs)) =
                event.attributes
            else {
                panic!("missing start event")
            };
            assert_eq!(
                attrs.workflow_execution_timeout,
                execution.map(|s| wire(s, 0))
            );
            assert_eq!(attrs.workflow_run_timeout, resolved.map(|s| wire(s, 0)));
            assert_eq!(
                attrs.workflow_execution_expiration_time,
                execution
                    .filter(|s| *s > 0)
                    .map(|seconds| prost_types::Timestamp { seconds, nanos: 0 })
            );
            let state = transition.next_state;
            assert_eq!(
                state.workflow_execution_timeout,
                execution.filter(|s| *s > 0).map(time::Duration::seconds)
            );
            assert_eq!(
                state.workflow_run_timeout,
                resolved.filter(|s| *s > 0).map(time::Duration::seconds)
            );
        }
    }
}

#[test]
fn fresh_run_is_bounded_by_execution_at_admission() {
    for (run, expected) in [(90, 30), (10, 10), (0, 30)] {
        let mut request = start();
        request.workflow_execution_timeout = Some(wire(30, 0));
        request.workflow_run_timeout = Some(wire(run, 0));
        let signal = workflowservice::SignalWithStartWorkflowExecutionRequest {
            namespace: request.namespace.clone(),
            workflow_id: request.workflow_id.clone(),
            workflow_type: request.workflow_type.clone(),
            task_queue: request.task_queue.clone(),
            workflow_execution_timeout: request.workflow_execution_timeout,
            workflow_run_timeout: request.workflow_run_timeout,
            signal_name: "signal".into(),
            ..Default::default()
        };
        let expected = Some(time::Duration::seconds(expected));
        assert_eq!(
            start_request_to_edge(request).unwrap().workflow_run_timeout,
            expected
        );
        assert_eq!(
            signal_with_start_request_to_edge(signal)
                .unwrap()
                .workflow_run_timeout,
            expected
        );
    }
}

#[test]
fn child_run_is_bounded_by_execution_at_admission() {
    for (execution, run, expected) in [
        (30, Some(90), 30),
        (30, Some(10), 10),
        (30, Some(0), 30),
        (0, None, 0),
        (0, Some(0), 0),
        (0, Some(10), 10),
    ] {
        let attrs = command::StartChildWorkflowExecutionCommandAttributes {
            namespace: "default".into(),
            workflow_id: "child".into(),
            workflow_type: Some(proto_common::WorkflowType { name: "wf".into() }),
            workflow_execution_timeout: Some(wire(execution, 0)),
            workflow_run_timeout: run.map(|s| wire(s, 0)),
            ..Default::default()
        };
        let command = proto_command_to_workflow_command(
            command::Command {
                attributes: Some(Attributes::StartChildWorkflowExecutionCommandAttributes(
                    attrs,
                )),
                ..Default::default()
            },
            "default",
        )
        .unwrap();
        let (state, request) = completion(command);
        let transition = BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        if execution == 0 && run.is_none() {
            let mut initiated = transition
                .history_events
                .iter()
                .find(|e| {
                    matches!(
                        e.kind,
                        tokeira_kernel::HistoryEventKind::StartChildWorkflowExecutionInitiatedV2 { .. }
                    )
                })
                .unwrap()
                .clone();
            initiated.happened_at = OffsetDateTime::UNIX_EPOCH;
            let bytes = tokeira_storage::codec::encode_history_events(&[initiated]).unwrap();
            const FROZEN_CHILD: &[u8] = &[
                178, 144, 173, 162, 5, 1, 10, 228, 30, 1, 0, 0, 0, 0, 0, 0, 0, 59, 8, 5, 99, 104,
                105, 108, 100, 2, 119, 102, 5, 113, 117, 101, 117, 101, 0, 16, 216, 169, 71, 54,
                237, 219, 117, 45, 101, 100, 103, 101, 45, 110, 115, 33, 1, 7, 100, 101, 102, 97,
                117, 108, 116, 0, 0, 0, 0, 0, 20, 0, 0, 0, 0, 0, 0, //
                216, 174, 173, 162, 5, 1, 26, 3, 1, 0, 3,
            ];
            assert_eq!(bytes, FROZEN_CHILD);
        }
        let child = transition
            .history_events
            .iter()
            .find_map(|event| {
                match crate::translate::history_serializer::history_event_to_proto(event)
                    .attributes?
                {
                    HistoryAttributes::StartChildWorkflowExecutionInitiatedEventAttributes(
                        child,
                    ) => Some(child),
                    _ => None,
                }
            })
            .unwrap();
        assert_eq!(child.workflow_execution_timeout, Some(wire(execution, 0)));
        assert_eq!(child.workflow_run_timeout, Some(wire(expected, 0)));
    }
}

#[test]
fn capped_start_durations_are_recorded_in_history() {
    let mut request = start();
    request.workflow_execution_timeout = Some(wire(i64::MAX, i32::MAX));
    request.workflow_run_timeout = request.workflow_execution_timeout;
    request.workflow_task_timeout = request.workflow_execution_timeout;
    request.workflow_start_delay = request.workflow_execution_timeout;
    let request = start_request_to_edge(request).unwrap();
    let context = crate::interceptors::EdgeContext {
        request_id: crate::request_id::RequestId::new("request"),
        claims: None,
        auth_principal: None,
        namespace: Some(crate::namespace_cache::ResolvedNamespace::default()),
        received_at: OffsetDateTime::UNIX_EPOCH,
        is_long_poll: false,
    };
    let internal = crate::translate::to_internal::start_request(
        request,
        &context,
        time::OffsetDateTime::now_utc(),
    )
    .unwrap();
    let transition = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(internal))
        .unwrap();
    let event =
        crate::translate::history_serializer::history_event_to_proto(&transition.history_events[0]);
    let Some(HistoryAttributes::WorkflowExecutionStartedEventAttributes(attrs)) = event.attributes
    else {
        panic!("missing start event")
    };
    for duration in [
        attrs.workflow_execution_timeout,
        attrs.workflow_run_timeout,
        attrs.workflow_task_timeout,
        attrs.first_workflow_task_backoff,
    ] {
        assert_eq!(duration, Some(wire(3_153_600_000, 0)));
    }
}

fn command_cases(value: prost_types::Duration) -> Vec<(Attributes, Cause, String)> {
    let mut cases = vec![(
        Attributes::StartTimerCommandAttributes(command::StartTimerCommandAttributes {
            timer_id: "timer".into(),
            start_to_fire_timeout: Some(value),
        }),
        Cause::BadStartTimerAttributes,
        "An invalid StartToFireTimeout is set on StartTimerCommand: ERROR. TimerId=timer".into(),
    )];
    for field in 0..4 {
        let mut attrs = command::ScheduleActivityTaskCommandAttributes {
            activity_id: "activity".into(),
            activity_type: Some(proto_common::ActivityType {
                name: "activity".into(),
            }),
            task_queue: Some(taskqueue_proto::TaskQueue {
                name: "queue".into(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let (slot, name) = match field {
            0 => (
                &mut attrs.schedule_to_close_timeout,
                "ScheduleToCloseTimeout",
            ),
            1 => (
                &mut attrs.schedule_to_start_timeout,
                "ScheduleToStartTimeout",
            ),
            2 => (&mut attrs.start_to_close_timeout, "StartToCloseTimeout"),
            _ => (&mut attrs.heartbeat_timeout, "HeartbeatTimeout"),
        };
        *slot = Some(value);
        cases.push((
            Attributes::ScheduleActivityTaskCommandAttributes(attrs),
            Cause::BadScheduleActivityAttributes,
            format!("invalid {name}: ERROR"),
        ));
    }
    for field in 0..3 {
        let mut attrs = command::StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "child".into(),
            workflow_type: Some(proto_common::WorkflowType { name: "wf".into() }),
            namespace: "default".into(),
            ..Default::default()
        };
        let (slot, name) = match field {
            0 => (
                &mut attrs.workflow_execution_timeout,
                "WorkflowExecutionTimeout",
            ),
            1 => (&mut attrs.workflow_run_timeout, "WorkflowRunTimeout"),
            _ => (&mut attrs.workflow_task_timeout, "WorkflowTaskTimeout"),
        };
        *slot = Some(value);
        cases.push((
            Attributes::StartChildWorkflowExecutionCommandAttributes(attrs),
            Cause::BadStartChildExecutionAttributes,
            format!(
                "Invalid {name} on StartChildWorkflowExecutionCommand: ERROR. \
                 WorkflowId=child WorkflowType=wf Namespace=default"
            ),
        ));
        let mut attrs = command::ContinueAsNewWorkflowExecutionCommandAttributes::default();
        let (slot, name) = match field {
            0 => (&mut attrs.workflow_run_timeout, "WorkflowRunTimeout"),
            1 => (&mut attrs.workflow_task_timeout, "WorkflowTaskTimeout"),
            _ => (&mut attrs.backoff_start_interval, "BackoffStartInterval"),
        };
        *slot = Some(value);
        cases.push((
            Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs),
            Cause::BadContinueAsNewAttributes,
            format!("Invalid {name} on ContinueAsNewWorkflowExecutionCommand: ERROR"),
        ));
        let mut attrs = command::ScheduleNexusOperationCommandAttributes::default();
        let (slot, name) = match field {
            0 => (
                &mut attrs.schedule_to_close_timeout,
                "ScheduleToCloseTimeout",
            ),
            1 => (
                &mut attrs.schedule_to_start_timeout,
                "ScheduleToStartTimeout",
            ),
            _ => (&mut attrs.start_to_close_timeout, "StartToCloseTimeout"),
        };
        *slot = Some(value);
        cases.push((
            Attributes::ScheduleNexusOperationCommandAttributes(attrs),
            Cause::BadScheduleNexusOperationAttributes,
            format!("ScheduleNexusOperationCommandAttributes.{name} is invalid: ERROR"),
        ));
    }
    cases
}

fn completion(command: WorkflowCommand) -> (WorkflowState, WorkflowTaskCompletedRequest) {
    let context = crate::interceptors::EdgeContext {
        request_id: crate::request_id::RequestId::new("request"),
        claims: None,
        auth_principal: None,
        namespace: Some(crate::namespace_cache::ResolvedNamespace::default()),
        received_at: OffsetDateTime::UNIX_EPOCH,
        is_long_poll: false,
    };
    let request = crate::translate::to_internal::start_request(
        start_request_to_edge(start()).unwrap(),
        &context,
        time::OffsetDateTime::now_utc(),
    )
    .unwrap();
    let started = BasicKernel
        .apply(LoadedRun::Absent, Command::Start(request.clone()))
        .unwrap();
    let pending = started.next_state.pending_workflow_task.as_ref().unwrap();
    let task = StartWorkflowTaskRequest {
        worker_version: None,
        logical_seq: pending.logical_seq,
        worker_identity: WorkerIdentity("worker".into()),
        request_id: "task".into(),
        history_size_bytes: 0,
        advice_policy: request.advice_policy,
        deployment_transition: None,
        deployment_transition_revision_number: None,
        polled_task_queue: request.task_queue.clone(),
        now: request.now,
        target_version_changed_enabled: false,
        target_revision_number: 0,
        target_deployment_version: None,
    };
    let state = BasicKernel
        .apply(
            LoadedRun::Existing(started.next_state),
            Command::WorkflowTaskStarted(task),
        )
        .unwrap()
        .next_state;
    let pending = state.pending_workflow_task.as_ref().unwrap();
    let completed = WorkflowTaskCompletedRequest {
        token: WorkflowTaskToken {
            run_key: request.run_key,
            logical_seq: pending.logical_seq,
            started_event_id: pending.started_event_id.unwrap(),
            attempt: pending.attempt,
            shard_epoch: ShardEpoch::ZERO,
        },
        client_discards_speculative_with_events: false,
        identity: WorkerIdentity("worker".into()),
        sdk_metadata: None,
        metering_metadata: None,
        worker_version: None,
        versioning_behavior: Default::default(),
        deployment_version: None,
        worker_deployment_name: None,
        sticky: None,
        commands: vec![command],
        command_annotations: Default::default(),
        command_sizes: vec![],
        eager_activities: Default::default(),
        inline_workflow_task: None,
        heartbeat: Default::default(),
        force_new_workflow_task: false,
        limits: Default::default(),
        delivered_update_ids: vec![],
        request: request.request,
        now: OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND,
    };
    (state, completed)
}

#[test]
fn command_durations_preserve_failure_cause_and_message() {
    for (value, error) in [
        (wire(-1, 0), "negative duration"),
        (
            wire(-1, 1),
            "duration has seconds and nanos with different signs",
        ),
    ] {
        for (attributes, expected_cause, expected_message) in command_cases(value) {
            let command = proto_command_to_workflow_command(
                command::Command {
                    attributes: Some(attributes),
                    ..Default::default()
                },
                "default",
            )
            .unwrap();
            let WorkflowCommand::InvalidDuration { cause, message, .. } = &command else {
                panic!("expected invalid duration command")
            };
            assert_eq!(cause, &expected_cause);
            assert_eq!(message, &expected_message.replace("ERROR", error));
            let mut expected = expected_message.replace("ERROR", error);
            if expected_cause == Cause::BadContinueAsNewAttributes {
                expected.push_str(
                    ". WorkflowType=wf TaskQueue=name:\"queue\" kind:TASK_QUEUE_KIND_NORMAL",
                );
            }
            let (state, request) = completion(command);
            assert_eq!(
                BasicKernel
                    .apply(
                        LoadedRun::Existing(state),
                        Command::WorkflowTaskCompleted(request)
                    )
                    .unwrap_err(),
                Reject::InvalidCommandAttributes {
                    cause: expected_cause,
                    message: Some(expected)
                }
            );
        }
    }
}

#[test]
fn command_durations_record_capped_values() {
    for (attributes, _, _) in command_cases(wire(i64::MAX, i32::MAX)) {
        let command = proto_command_to_workflow_command(
            command::Command {
                attributes: Some(attributes),
                ..Default::default()
            },
            "default",
        )
        .unwrap();
        let recorded = workflow_command_to_proto(&command)
            .unwrap()
            .attributes
            .unwrap();
        let durations = match recorded {
            Attributes::StartTimerCommandAttributes(attrs) => {
                let duration =
                    proto_duration_to_time(attrs.start_to_fire_timeout.as_ref()).unwrap();
                assert_eq!(duration, CAP);
                continue;
            }
            Attributes::ScheduleActivityTaskCommandAttributes(attrs) => vec![
                attrs.schedule_to_close_timeout,
                attrs.schedule_to_start_timeout,
                attrs.start_to_close_timeout,
                attrs.heartbeat_timeout,
            ],
            Attributes::StartChildWorkflowExecutionCommandAttributes(attrs) => vec![
                attrs.workflow_execution_timeout,
                attrs.workflow_run_timeout,
                attrs.workflow_task_timeout,
            ],
            Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(attrs) => vec![
                attrs.workflow_run_timeout,
                attrs.workflow_task_timeout,
                attrs.backoff_start_interval,
            ],
            Attributes::ScheduleNexusOperationCommandAttributes(attrs) => vec![
                attrs.schedule_to_close_timeout,
                attrs.schedule_to_start_timeout,
                attrs.start_to_close_timeout,
            ],
            _ => panic!("unexpected command"),
        };
        assert!(
            durations
                .into_iter()
                .flatten()
                .any(|value| value == wire(3_153_600_000, 0))
        );
    }
}

#[test]
fn capped_command_durations_are_recorded_in_history() {
    for (mut attributes, _, _) in command_cases(wire(i64::MAX, i32::MAX)) {
        if let Attributes::ScheduleActivityTaskCommandAttributes(attrs) = &mut attributes {
            attrs
                .start_to_close_timeout
                .get_or_insert(wire(3_153_600_000, 0));
        }
        let command = proto_command_to_workflow_command(
            command::Command {
                attributes: Some(attributes),
                ..Default::default()
            },
            "default",
        )
        .unwrap();
        let (state, request) = completion(command);
        let transition = BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap();
        let recorded: Vec<_> = transition
            .history_events
            .iter()
            .filter_map(|event| {
                crate::translate::history_serializer::history_event_to_proto(event).attributes
            })
            .flat_map(|attributes| match attributes {
                HistoryAttributes::TimerStartedEventAttributes(a) => vec![a.start_to_fire_timeout],
                HistoryAttributes::ActivityTaskScheduledEventAttributes(a) => vec![
                    a.schedule_to_close_timeout,
                    a.schedule_to_start_timeout,
                    a.start_to_close_timeout,
                    a.heartbeat_timeout,
                ],
                HistoryAttributes::StartChildWorkflowExecutionInitiatedEventAttributes(a) => vec![
                    a.workflow_execution_timeout,
                    a.workflow_run_timeout,
                    a.workflow_task_timeout,
                ],
                HistoryAttributes::WorkflowExecutionContinuedAsNewEventAttributes(a) => vec![
                    a.workflow_run_timeout,
                    a.workflow_task_timeout,
                    a.backoff_start_interval,
                ],
                HistoryAttributes::NexusOperationScheduledEventAttributes(a) => vec![
                    a.schedule_to_close_timeout,
                    a.schedule_to_start_timeout,
                    a.start_to_close_timeout,
                ],
                _ => Vec::new(),
            })
            .flatten()
            .collect();
        assert!(recorded.contains(&wire(3_153_600_000, 0)), "{recorded:?}");
    }
}

#[test]
fn retry_durations_validate_and_cap_each_interval() {
    for initial in [true, false] {
        for (value, error) in [
            (wire(-1, 0), Some("negative duration")),
            (
                wire(1, -1),
                Some("duration has seconds and nanos with different signs"),
            ),
            (wire(i64::MAX, i32::MAX), None),
        ] {
            let mut policy = proto_common::RetryPolicy::default();
            let name = if initial {
                policy.initial_interval = Some(value);
                "InitialInterval"
            } else {
                policy.maximum_interval = Some(value);
                "MaximumInterval"
            };
            if initial && error.is_none() {
                // Defaulting the largest initial interval alone would derive
                // a maximum that wraps negative, which is refused. Supply a
                // maximum to isolate the duration cap
                // (common/retrypolicy/retry_policy.go:93-94,114-124 @ v1.32.0).
                policy.maximum_interval = Some(value);
            }
            let mut request = start();
            request.retry_policy = Some(policy.clone());
            if let Some(error) = error {
                assert_eq!(
                    start_request_to_edge(request).unwrap_err().to_string(),
                    format!("invalid {name} set on retry policy: {error}")
                );
            } else {
                let policy = start_request_to_edge(request)
                    .unwrap()
                    .retry_policy
                    .unwrap();
                assert_eq!(
                    if initial {
                        policy.initial_interval
                    } else {
                        policy.maximum_interval.unwrap()
                    },
                    CAP
                );
            }
            policy.maximum_attempts = 1;
            assert!(validate_retry_durations(Some(&policy)).is_ok());
        }
    }
}

fn standalone_retry_policy(
    policy: proto_common::RetryPolicy,
) -> Result<proto_common::RetryPolicy, ProtoConversionError> {
    let request = workflowservice::StartActivityExecutionRequest {
        activity_id: "activity".into(),
        activity_type: Some(proto_common::ActivityType {
            name: "type".into(),
        }),
        start_to_close_timeout: Some(wire(1, 0)),
        retry_policy: Some(policy),
        ..Default::default()
    };
    standalone_activity_options(&request, 1000).map(|(_, policy)| policy)
}

// The default maximum is a product of signed nanoseconds, which can wrap
// (common/retrypolicy/retry_policy.go:80-122 @ v1.32.0).
#[test]
fn a_standalone_start_keeps_the_default_maximum_that_was_checked() {
    for (initial, attempts, maximum) in [
        (wire(3, 0), 0, Some(wire(300, 0))),
        (
            wire(190_000_000, 0),
            0,
            Some(wire(553_255_926, 290_448_384)),
        ),
        (wire(4_611_686_018, 427_387_904), 0, Some(wire(0, 0))),
        (wire(100_000_000, 0), 0, None),
        (wire(185_000_000, 0), 0, None),
        // One attempt never retries, so nothing about it is judged, cut or rewritten.
        (
            wire(100_000_000, 0),
            1,
            Some(wire(-8_446_744_073, -709_551_616)),
        ),
        (wire(1, -1), 1, Some(wire(99, 999_999_900))),
    ] {
        let sent = proto_common::RetryPolicy {
            initial_interval: Some(initial),
            backoff_coefficient: f64::INFINITY,
            maximum_attempts: attempts,
            ..Default::default()
        };
        let Some(maximum) = maximum else {
            let error = standalone_retry_policy(sent).unwrap_err().to_string();
            assert!(error.contains("MaximumInterval"), "{initial:?}: {error}");
            continue;
        };
        let cut = initial.seconds > 3_153_600_000;
        let expected = proto_common::RetryPolicy {
            initial_interval: Some(if cut { wire(3_153_600_000, 0) } else { initial }),
            maximum_interval: Some(maximum),
            ..sent.clone()
        };
        assert_eq!(standalone_retry_policy(sent).unwrap(), expected);
    }
}

#[test]
fn retry_command_and_standalone_durations_validate_and_cap() {
    for initial in [true, false] {
        for (value, error) in [
            (wire(-1, 0), Some("negative duration")),
            (
                wire(1, -1),
                Some("duration has seconds and nanos with different signs"),
            ),
            (wire(i64::MAX, i32::MAX), None),
        ] {
            let mut policy = proto_common::RetryPolicy::default();
            let name = if initial {
                policy.initial_interval = Some(value);
                "InitialInterval"
            } else {
                policy.maximum_interval = Some(value);
                "MaximumInterval"
            };
            // The start and all three commands default the maximum before
            // applying the duration cap. Supply it explicitly to isolate capping from a
            // signed overflow (common/retrypolicy/retry_policy.go:89-95,114-122 @ v1.32.0).
            if initial && error.is_none() {
                policy.maximum_interval = Some(value);
            }
            let standalone = standalone_retry_policy(policy.clone());
            if let Some(error) = error {
                assert_eq!(
                    standalone.unwrap_err().to_string(),
                    format!("invalid {name} set on retry policy: {error}")
                );
            } else {
                let recorded = standalone.unwrap();
                assert_eq!(
                    if initial {
                        recorded.initial_interval
                    } else {
                        recorded.maximum_interval
                    },
                    Some(wire(3_153_600_000, 0))
                );
            }
            for (mut attributes, cause, _) in command_cases(wire(1, 0)) {
                let prefix = match &mut attributes {
                    Attributes::ScheduleActivityTaskCommandAttributes(a) => {
                        a.retry_policy = Some(policy.clone());
                        ""
                    }
                    Attributes::StartChildWorkflowExecutionCommandAttributes(a) => {
                        a.retry_policy = Some(policy.clone());
                        "invalid WorkflowRetryPolicy on StartChildWorkflowExecutionCommand: "
                    }
                    Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(a) => {
                        a.retry_policy = Some(policy.clone());
                        "invalid WorkflowRetryPolicy on ContinueAsNewWorkflowExecutionCommand: "
                    }
                    _ => continue,
                };
                let command = proto_command_to_workflow_command(
                    command::Command {
                        attributes: Some(attributes),
                        ..Default::default()
                    },
                    "default",
                )
                .unwrap();
                if let Some(error) = error {
                    let (state, request) = completion(command);
                    let actual = BasicKernel
                        .apply(
                            LoadedRun::Existing(state),
                            Command::WorkflowTaskCompleted(request),
                        )
                        .unwrap_err();
                    let context = match cause {
                        Cause::BadStartChildExecutionAttributes => {
                            ". WorkflowId=child WorkflowType=wf Namespace=default"
                        }
                        Cause::BadContinueAsNewAttributes => {
                            ". WorkflowType=wf TaskQueue=name:\"queue\" kind:TASK_QUEUE_KIND_NORMAL"
                        }
                        _ => "",
                    };
                    assert_eq!(
                        actual,
                        Reject::InvalidCommandAttributes {
                            cause,
                            message: Some(format!(
                                "{prefix}invalid {name} set on retry policy: {error}{context}"
                            ))
                        }
                    );
                } else {
                    let policy = match command.semantic_command() {
                        WorkflowCommand::ScheduleActivity { retry_policy, .. }
                        | WorkflowCommand::StartChildWorkflow { retry_policy, .. }
                        | WorkflowCommand::ContinueAsNew { retry_policy, .. } => {
                            retry_policy.as_ref().unwrap()
                        }
                        _ => panic!("unexpected command"),
                    };
                    assert_eq!(
                        if initial {
                            policy.initial_interval
                        } else {
                            policy.maximum_interval.unwrap()
                        },
                        CAP
                    );
                }
            }
        }
    }
}

#[test]
fn namespace_retention_validates_and_caps() {
    for (value, invalid) in [
        (wire(-1, 0), true),
        (wire(-1, 1), true),
        (wire(i64::MAX, i32::MAX), false),
    ] {
        let result =
            register_namespace_request_to_edge(workflowservice::RegisterNamespaceRequest {
                workflow_execution_retention_period: Some(value),
                ..Default::default()
            });
        // Translation reads the period; the edge refuses a bad one after
        // authorization and the global flag.
        let expected = if invalid {
            RequestedRetention::Malformed
        } else {
            RequestedRetention::Period(CAP)
        };
        assert_eq!(result.unwrap().retention, expected);
    }
}

#[test]
fn standalone_and_activity_option_durations_validate_and_cap() {
    for field in 0..4 {
        for (value, error) in [
            (wire(-1, 0), Some("negative duration")),
            (
                wire(1, -1),
                Some("duration has seconds and nanos with different signs"),
            ),
            (wire(i64::MAX, i32::MAX), None),
        ] {
            let mut request = workflowservice::StartActivityExecutionRequest::default();
            let (slot, name) = match field {
                0 => (
                    &mut request.schedule_to_close_timeout,
                    "ScheduleToCloseTimeout",
                ),
                1 => (
                    &mut request.schedule_to_start_timeout,
                    "ScheduleToStartTimeout",
                ),
                2 => (&mut request.start_to_close_timeout, "StartToCloseTimeout"),
                _ => (&mut request.heartbeat_timeout, "HeartbeatTimeout"),
            };
            *slot = Some(value);
            let options = activity_options_to_edge(&activity_proto::ActivityOptions {
                schedule_to_close_timeout: request.schedule_to_close_timeout,
                schedule_to_start_timeout: request.schedule_to_start_timeout,
                start_to_close_timeout: request.start_to_close_timeout,
                heartbeat_timeout: request.heartbeat_timeout,
                ..Default::default()
            });
            let standalone = standalone_activity_durations(&request);
            if let Some(error) = error {
                let expected = format!("invalid {name}: {error}");
                assert_eq!(standalone.unwrap_err().to_string(), expected);
                assert_eq!(options.unwrap_err().to_string(), expected);
            } else {
                assert_eq!(standalone.unwrap()[field], 3_153_600_000_000_000_000);
                let options = options.unwrap();
                assert_eq!(
                    [
                        options.schedule_to_close_timeout,
                        options.schedule_to_start_timeout,
                        options.start_to_close_timeout,
                        options.heartbeat_timeout
                    ][field],
                    Some(CAP)
                );
            }
        }
    }
}

#[test]
fn schedule_and_multi_operation_starts_validate_and_cap() {
    for field in 0..3 {
        for (value, error) in [
            (wire(-1, 0), Some("negative duration")),
            (
                wire(-1, 1),
                Some("duration has seconds and nanos with different signs"),
            ),
            (wire(i64::MAX, i32::MAX), None),
        ] {
            let mut request = start();
            let (slot, name) = match field {
                0 => (
                    &mut request.workflow_execution_timeout,
                    "WorkflowExecutionTimeout",
                ),
                1 => (&mut request.workflow_run_timeout, "WorkflowRunTimeout"),
                _ => (&mut request.workflow_task_timeout, "WorkflowTaskTimeout"),
            };
            *slot = Some(value);
            let action =
                crate::translate::schedule::schedule_action_to_domain(schedule::ScheduleAction {
                    action: Some(schedule::schedule_action::Action::StartWorkflow(
                        workflow::NewWorkflowExecutionInfo {
                            workflow_id: request.workflow_id.clone(),
                            workflow_type: request.workflow_type.clone(),
                            task_queue: request.task_queue.clone(),
                            workflow_execution_timeout: request.workflow_execution_timeout,
                            workflow_run_timeout: request.workflow_run_timeout,
                            workflow_task_timeout: request.workflow_task_timeout,
                            ..Default::default()
                        },
                    )),
                });
            let multi =
                multi_operation_request_to_edge(workflowservice::ExecuteMultiOperationRequest {
                    namespace: "default".into(),
                    operations: vec![
                        Operation {
                            operation: Some(operation::Operation::StartWorkflow(request)),
                        },
                        Operation {
                            operation: Some(operation::Operation::UpdateWorkflow(
                                workflowservice::UpdateWorkflowExecutionRequest {
                                    namespace: "default".into(),
                                    workflow_execution: Some(proto_common::WorkflowExecution {
                                        workflow_id: "workflow".into(),
                                        run_id: String::new(),
                                    }),
                                    request: Some(update::Request {
                                        request_id: String::new(),
                                        completion_callbacks: Vec::new(),
                                        links: Vec::new(),
                                        meta: Some(update::Meta {
                                            update_id: "update".into(),
                                            identity: "worker".into(),
                                        }),
                                        input: Some(update::Input {
                                            name: "update".into(),
                                            ..Default::default()
                                        }),
                                    }),
                                    ..Default::default()
                                },
                            )),
                        },
                    ],
                    ..Default::default()
                });
            if let Some(error) = error {
                let expected =
                    format!("An invalid {name}Seconds is set on request. cause: {error}");
                assert_eq!(action.unwrap_err().message(), expected);
                assert_eq!(
                    multi.unwrap_err(),
                    MultiOperationRequestError::PerOperation {
                        start: Some(ProtoConversionError::InvalidArgument(expected)),
                        update: None
                    }
                );
            } else {
                let action = action.unwrap().start_workflow.unwrap();
                let multi = multi.unwrap().start;
                assert_eq!(
                    [
                        action.workflow_execution_timeout,
                        action.workflow_run_timeout,
                        action.workflow_task_timeout
                    ][field],
                    Some(CAP)
                );
                assert_eq!(
                    [
                        multi.workflow_execution_timeout,
                        multi.workflow_run_timeout,
                        multi.workflow_task_timeout
                    ][field],
                    Some(CAP)
                );
            }
        }
    }
}

proptest! {
    // Every wire pair is either rejected or bounded, without normalization overflow.
    #[test]
    fn duration_conversions_are_total(seconds in any::<i64>(), nanos in any::<i32>()) {
        let value = wire(seconds, nanos);
        let _ = valid_non_negative_duration(Some(&value), "duration");
        let _ = proto_duration_value(Some(&value));
        let _ = standalone_activity_durations(&workflowservice::StartActivityExecutionRequest {
            schedule_to_close_timeout: Some(value),
            schedule_to_start_timeout: Some(value),
            start_to_close_timeout: Some(value),
            heartbeat_timeout: Some(value),
            ..Default::default()
        });
        let converted = proto_duration_to_time(Some(&value));
        if let Some(duration) = converted {
            prop_assert!(duration >= time::Duration::ZERO && duration <= CAP);
        }
        for (attributes, _, _) in command_cases(value) {
            let _ = proto_command_to_workflow_command(
                command::Command {
                    attributes: Some(attributes),
                    ..Default::default()
                },
                "default",
            );
        }
    }
}

#[test]
fn activity_patch_duration_validation_respects_the_mask_and_restore() {
    let options = activity_proto::ActivityOptions {
        heartbeat_timeout: Some(wire(1, -1)),
        retry_policy: Some(proto_common::RetryPolicy {
            initial_interval: Some(wire(-1, 0)),
            ..Default::default()
        }),
        ..Default::default()
    };
    for mask in [vec![], vec!["taskQueue.name".to_owned()]] {
        assert!(activity_options_patch_to_edge(&options, &mask, false).is_ok());
    }
    assert!(activity_options_patch_to_edge(&options, &[], true).is_ok());
    assert_eq!(
        activity_options_patch_to_edge(&options, &["heartbeat_timeout".into()], false)
            .unwrap_err()
            .to_string(),
        "invalid HeartbeatTimeout: duration has seconds and nanos with different signs"
    );
    let paths = vec!["retry_policy.initial_interval".into()];
    // The legacy merge needs the target's attempt limit. The execution API
    // checks the selected value before forwarding it (chasm/lib/activity/validator.go:622-626,
    // common/retrypolicy/retry_policy.go:109-116 @ v1.32.0).
    let patch = activity_options_patch_to_edge(&options, &paths, false).unwrap();
    assert_eq!(
        patch.retry_policy.unwrap().initial_interval,
        time::Duration::seconds(-1)
    );
    let mut request = workflowservice::UpdateActivityExecutionOptionsRequest {
        activity_options: Some(options),
        update_mask: Some(prost_types::FieldMask { paths }),
        ..Default::default()
    };
    assert_eq!(
        validate_activity_execution_options(&mut request)
            .unwrap_err()
            .to_string(),
        "invalid InitialInterval set on retry policy: negative duration"
    );
}

#[test]
fn duration_value_retains_seconds_overflow_before_opposite_nanos() {
    // AsDuration keeps intermediate overflow at both signed limits, while the
    // validated path rejects these raw signs before conversion
    // (types/known/durationpb/duration.pb.go:171-187 @ google.golang.org/protobuf v1.36.11;
    // common/primitives/timestamp/duration.go:73-85 @ v1.32.0).
    for (seconds, nanos, expected) in [
        (9_223_372_037, -145_224_192, i64::MAX),
        (9_223_372_037, -145_224_193, i64::MAX),
        (9_223_372_037, -145_224_194, i64::MAX),
        (9_223_372_037, -999_999_999, i64::MAX),
        (-9_223_372_037, 145_224_191, i64::MIN),
        (-9_223_372_037, 145_224_192, i64::MIN),
        (-9_223_372_037, 145_224_193, i64::MIN),
        (-9_223_372_037, 999_999_999, i64::MIN),
    ] {
        let value = wire(seconds, nanos);
        assert_eq!(
            proto_duration_value(Some(&value)),
            Some(time::Duration::nanoseconds(expected))
        );
        assert_eq!(
            validate_and_cap_proto_duration(Some(&value)),
            Err("duration has seconds and nanos with different signs")
        );
        assert_eq!(proto_duration_to_time(Some(&value)), None);
    }
    assert_eq!(proto_duration_value(None), None);
}

proptest! {
    // Same-sign fields cannot cancel intermediate overflow, so exact-sum clamping
    // and AsDuration agree; the unchanged validator only adds rejection and its cap.
    #[test]
    fn same_sign_duration_conversion_preserves_validation(
        seconds in 0i64..=i64::MAX,
        nanos in 0i32..=i32::MAX,
        negative in any::<bool>(),
    ) {
        let value = wire(if negative { -seconds } else { seconds }, if negative { -nanos } else { nanos });
        let exact = i128::from(value.seconds) * 1_000_000_000 + i128::from(value.nanos);
        let expected = exact.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        prop_assert_eq!(proto_duration_value(Some(&value)), Some(time::Duration::nanoseconds(expected)));
        if exact < 0 {
            prop_assert_eq!(proto_duration_to_time(Some(&value)), None);
        } else {
            prop_assert_eq!(proto_duration_to_time(Some(&value)), Some(time::Duration::nanoseconds(expected).min(CAP)));
        }
    }
}

// From the wire command on, a target ID with NUL past a pending limit gets
// the limit's answer: v1.32.0 checks the limit after the attribute validator
// and before anything stores the ID
// (service/history/api/respondworkflowtaskcompleted/workflow_task_completed_handler.go:1006-1008,1294-1296
// @ v1.32.0).
#[test]
fn a_nul_target_past_a_pending_limit_answers_the_limit() {
    let signal = |workflow_id: &str| {
        Attributes::SignalExternalWorkflowExecutionCommandAttributes(
            command::SignalExternalWorkflowExecutionCommandAttributes {
                execution: Some(proto_common::WorkflowExecution {
                    workflow_id: workflow_id.into(),
                    ..Default::default()
                }),
                signal_name: "go".into(),
                ..Default::default()
            },
        )
    };
    let cancel = |workflow_id: &str| {
        Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
            command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                workflow_id: workflow_id.into(),
                ..Default::default()
            },
        )
    };
    for (attributes, limits, expected, message) in [
        (
            [signal("first"), signal("w\0")],
            tokeira_kernel::WorkflowTaskCompletionLimits {
                pending_signals: Some(1),
                ..Default::default()
            },
            Cause::PendingSignalsLimitExceeded,
            "the number of pending signals to external workflows, 1, has reached the \
             per-workflow limit of 1",
        ),
        (
            [cancel("first"), cancel("w\0")],
            tokeira_kernel::WorkflowTaskCompletionLimits {
                pending_cancel_requests: Some(1),
                ..Default::default()
            },
            Cause::PendingRequestCancelLimitExceeded,
            "the number of pending requests to cancel external workflows, 1, has reached \
             the per-workflow limit of 1",
        ),
    ] {
        let commands: Vec<_> = attributes
            .into_iter()
            .map(|attributes| {
                proto_command_to_workflow_command(
                    command::Command {
                        attributes: Some(attributes),
                        ..Default::default()
                    },
                    "default",
                )
                .unwrap()
            })
            .collect();
        let (state, mut request) = completion(commands[0].clone());
        request.commands = commands;
        request.limits = limits;
        assert_eq!(
            BasicKernel.apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            ),
            Err(Reject::InvalidCommandAttributes {
                cause: expected,
                message: Some(message.into()),
            })
        );
    }
}

#[test]
fn nul_commands_reach_task_failure_with_their_attribute_cause() {
    let sa = Some(proto_common::SearchAttributes {
        indexed_fields: [(
            "Tags".into(),
            proto_common::Payload {
                data: br#"["ok","a\u0000b"]"#.to_vec(),
                ..Default::default()
            },
        )]
        .into(),
    });
    for (attributes, expected) in [
        (
            Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
                command::UpsertWorkflowSearchAttributesCommandAttributes {
                    search_attributes: sa.clone(),
                },
            ),
            Cause::BadSearchAttributes,
        ),
        (
            Attributes::StartChildWorkflowExecutionCommandAttributes(
                command::StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: "child".into(),
                    workflow_type: Some(proto_common::WorkflowType {
                        name: "Child".into(),
                    }),
                    search_attributes: sa.clone(),
                    ..Default::default()
                },
            ),
            Cause::BadSearchAttributes,
        ),
        (
            Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                command::ContinueAsNewWorkflowExecutionCommandAttributes {
                    search_attributes: sa,
                    ..Default::default()
                },
            ),
            Cause::BadSearchAttributes,
        ),
        (
            Attributes::StartChildWorkflowExecutionCommandAttributes(
                command::StartChildWorkflowExecutionCommandAttributes {
                    workflow_type: Some(proto_common::WorkflowType {
                        name: "Child".into(),
                    }),
                    workflow_id: "w\0".into(),
                    ..Default::default()
                },
            ),
            Cause::BadStartChildExecutionAttributes,
        ),
        (
            Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
                command::ContinueAsNewWorkflowExecutionCommandAttributes {
                    workflow_type: Some(proto_common::WorkflowType { name: "t\0".into() }),
                    ..Default::default()
                },
            ),
            Cause::BadContinueAsNewAttributes,
        ),
        (
            Attributes::StartTimerCommandAttributes(command::StartTimerCommandAttributes {
                timer_id: "t\0".into(),
                ..Default::default()
            }),
            Cause::BadStartTimerAttributes,
        ),
        (
            Attributes::ScheduleActivityTaskCommandAttributes(
                command::ScheduleActivityTaskCommandAttributes {
                    activity_id: "a\0".into(),
                    activity_type: Some(proto_common::ActivityType {
                        name: "Activity".into(),
                    }),
                    task_queue: Some(taskqueue_proto::TaskQueue {
                        name: "queue".into(),
                        ..Default::default()
                    }),
                    start_to_close_timeout: Some(wire(1, 0)),
                    ..Default::default()
                },
            ),
            Cause::BadScheduleActivityAttributes,
        ),
        (
            Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
                command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                    workflow_id: "w\0".into(),
                    ..Default::default()
                },
            ),
            Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
        ),
        (
            Attributes::SignalExternalWorkflowExecutionCommandAttributes(
                command::SignalExternalWorkflowExecutionCommandAttributes {
                    execution: Some(proto_common::WorkflowExecution {
                        workflow_id: "w\0".into(),
                        ..Default::default()
                    }),
                    signal_name: "go".into(),
                    ..Default::default()
                },
            ),
            Cause::BadSignalWorkflowExecutionAttributes,
        ),
        (
            Attributes::StartChildWorkflowExecutionCommandAttributes(
                command::StartChildWorkflowExecutionCommandAttributes {
                    workflow_id: "w".into(),
                    workflow_type: Some(proto_common::WorkflowType { name: "t".into() }),
                    versioning_override: Some(workflow::VersioningOverride {
                        r#override: Some(workflow::versioning_override::Override::OneTime(
                            workflow::versioning_override::OneTimeOverride {
                                target_deployment_version: Some(
                                    deployment_proto::WorkerDeploymentVersion {
                                        deployment_name: "d\0".into(),
                                        build_id: "b".into(),
                                    },
                                ),
                            },
                        )),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ),
            Cause::BadStartChildExecutionAttributes,
        ),
    ] {
        let command = proto_command_to_workflow_command(
            command::Command {
                attributes: Some(attributes),
                ..Default::default()
            },
            "default",
        )
        .unwrap();
        let (state, request) = completion(command);
        let failure = BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap_err();
        let Reject::InvalidCommandAttributes {
            cause,
            message: Some(message),
        } = failure
        else {
            panic!("{failure:?}")
        };
        assert_eq!(cause, expected);
        assert!(
            message.contains("NUL character (U+0000)") && !message.contains('\0'),
            "{message}"
        );
    }

    // A cancel stores nothing, and no stored timer holds NUL, so v1.32.0's
    // missing-timer answer applies
    // (service/history/workflow/mutable_state_impl.go:5477-5501 @ v1.32.0).
    let command = proto_command_to_workflow_command(
        command::Command {
            attributes: Some(Attributes::CancelTimerCommandAttributes(
                command::CancelTimerCommandAttributes {
                    timer_id: "t\0".into(),
                },
            )),
            ..Default::default()
        },
        "default",
    )
    .unwrap();
    let (state, request) = completion(command);
    assert_eq!(
        BasicKernel.apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        ),
        Err(Reject::InvalidCommandAttributes {
            cause: Cause::BadCancelTimerAttributes,
            message: Some(
                "invalid history builder state for action: add-timer-canceled-event, TimerID: t\0"
                    .into()
            ),
        })
    );
}

fn command_failure(attributes: Attributes) -> Reject {
    let command = proto_command_to_workflow_command(
        command::Command {
            attributes: Some(attributes),
            ..Default::default()
        },
        "default",
    )
    .unwrap();
    let (state, request) = completion(command);
    BasicKernel
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap_err()
}

#[test]
fn external_run_id_validation_follows_required_workflow_id() {
    for id in ["", "child"] {
        let cancel = Attributes::RequestCancelExternalWorkflowExecutionCommandAttributes(
            command::RequestCancelExternalWorkflowExecutionCommandAttributes {
                workflow_id: id.into(),
                run_id: "run\0".into(),
                ..Default::default()
            },
        );
        let signal = Attributes::SignalExternalWorkflowExecutionCommandAttributes(
            command::SignalExternalWorkflowExecutionCommandAttributes {
                execution: Some(proto_common::WorkflowExecution {
                    workflow_id: id.into(),
                    run_id: "run\0".into(),
                }),
                ..Default::default()
            },
        );
        for (attrs, cause) in [
            (
                cancel,
                Cause::BadRequestCancelExternalWorkflowExecutionAttributes,
            ),
            (signal, Cause::BadSignalWorkflowExecutionAttributes),
        ] {
            let Reject::InvalidCommandAttributes {
                cause: actual,
                message: Some(message),
            } = command_failure(attrs)
            else {
                panic!("command failure")
            };
            assert_eq!(actual, cause);
            let prefix = if id.is_empty() {
                "WorkflowId is not set"
            } else {
                "Invalid RunId set"
            };
            assert!(message.starts_with(prefix), "{message}");
        }
    }
}

#[test]
fn activity_queue_precedes_priority_and_priority_precedes_timeouts() {
    let mut attrs = command::ScheduleActivityTaskCommandAttributes {
        activity_id: "id".into(),
        activity_type: Some(proto_common::ActivityType {
            name: "Activity".into(),
        }),
        priority: Some(proto_common::Priority {
            priority_key: -1,
            ..Default::default()
        }),
        start_to_close_timeout: Some(wire(-1, 0)),
        ..Default::default()
    };
    let schedule = Attributes::ScheduleActivityTaskCommandAttributes;
    let failure = |message: &str| Reject::InvalidCommandAttributes {
        cause: Cause::BadScheduleActivityAttributes,
        message: Some(message.into()),
    };
    assert_eq!(
        command_failure(schedule(attrs.clone())),
        failure("taskQueue is not set")
    );
    attrs.task_queue = Some(taskqueue_proto::TaskQueue::default());
    assert_eq!(
        command_failure(schedule(attrs.clone())),
        failure("missing task queue name")
    );
    attrs.task_queue = Some(taskqueue_proto::TaskQueue {
        name: "q\0".into(),
        ..Default::default()
    });
    assert_eq!(
        command_failure(schedule(attrs.clone())),
        failure("invalid priorities: priority key can't be negative")
    );
    attrs.priority = None;
    assert!(matches!(
        command_failure(schedule(attrs.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadScheduleActivityAttributes,
            message: Some(message),
        } if message.starts_with("invalid StartToCloseTimeout")
    ));
    attrs.start_to_close_timeout = Some(wire(1, 0));
    assert_eq!(
        command_failure(schedule(attrs)),
        failure("TaskQueue must not contain the NUL character (U+0000).")
    );
}

#[test]
fn reserved_activity_queue_precedes_a_missing_activity_id() {
    let attrs = command::ScheduleActivityTaskCommandAttributes {
        task_queue: Some(taskqueue_proto::TaskQueue {
            name: "temporal-sys-per-ns-tq".into(),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(
        command_failure(Attributes::ScheduleActivityTaskCommandAttributes(attrs)),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadScheduleActivityAttributes,
            message: Some(
                "cannot use internal per-namespace task queue:temporal-sys-per-ns-tq \
                 (in parent component task queue: queue)"
                    .into()
            ),
        }
    );
}

#[test]
fn child_nul_follows_priority_and_search_values() {
    let mut child = command::StartChildWorkflowExecutionCommandAttributes {
        workflow_id: "c\0".into(),
        workflow_type: Some(proto_common::WorkflowType { name: "T".into() }),
        priority: Some(proto_common::Priority {
            priority_key: -1,
            ..Default::default()
        }),
        ..Default::default()
    };
    let start = Attributes::StartChildWorkflowExecutionCommandAttributes;
    assert_eq!(
        command_failure(start(child.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadStartChildExecutionAttributes,
            message: Some("priority key can't be negative".into()),
        }
    );
    child.search_attributes = Some(proto_common::SearchAttributes {
        indexed_fields: [(
            "Owner".into(),
            proto_common::Payload {
                data: br#""a\u0000b""#.to_vec(),
                ..Default::default()
            },
        )]
        .into(),
    });
    // v1.32.0 accepts a NUL search value, so the priority check still answers.
    assert_eq!(
        command_failure(start(child.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadStartChildExecutionAttributes,
            message: Some("priority key can't be negative".into()),
        }
    );
    child.priority = None;
    assert!(matches!(
        command_failure(start(child.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadSearchAttributes,
            ..
        }
    ));
    child.search_attributes = None;
    assert_eq!(
        command_failure(start(child)),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadStartChildExecutionAttributes,
            message: Some("WorkflowId must not contain the NUL character (U+0000).".into()),
        }
    );
}

#[test]
fn continue_as_new_nul_follows_its_timeouts() {
    let mut successor = command::ContinueAsNewWorkflowExecutionCommandAttributes {
        workflow_type: Some(proto_common::WorkflowType { name: "t\0".into() }),
        task_queue: Some(taskqueue_proto::TaskQueue {
            name: "q\0".into(),
            ..Default::default()
        }),
        workflow_task_timeout: Some(wire(-1, 0)),
        ..Default::default()
    };
    let next = Attributes::ContinueAsNewWorkflowExecutionCommandAttributes;
    assert!(matches!(
        command_failure(next(successor.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadContinueAsNewAttributes,
            message: Some(message),
        } if message.starts_with("Invalid WorkflowTaskTimeout")
    ));
    successor.workflow_task_timeout = None;
    assert_eq!(
        command_failure(next(successor)),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadContinueAsNewAttributes,
            message: Some("WorkflowType must not contain the NUL character (U+0000).".into()),
        }
    );
}

fn nul_search_attributes() -> Option<proto_common::SearchAttributes> {
    Some(proto_common::SearchAttributes {
        indexed_fields: [(
            "Owner".into(),
            proto_common::Payload {
                data: br#""a\u0000b""#.to_vec(),
                ..Default::default()
            },
        )]
        .into(),
    })
}

fn limited_failure(
    attributes: Attributes,
    limit: impl FnOnce(&mut tokeira_kernel::WorkflowTaskCompletionLimits),
) -> Reject {
    let wire = command::Command {
        attributes: Some(attributes),
        ..Default::default()
    };
    let sizes = command_payload_sizes(&wire);
    let (state, mut request) =
        completion(proto_command_to_workflow_command(wire, "default").unwrap());
    request.command_sizes = vec![sizes];
    limit(&mut request.limits);
    BasicKernel
        .apply(
            LoadedRun::Existing(state),
            Command::WorkflowTaskCompleted(request),
        )
        .unwrap_err()
}

// A NUL search value or override version is Tokeira's refusal, so each size
// or limit check v1.32.0 makes on the command answers first.
#[test]
fn size_and_limit_checks_precede_a_nul_search_value() {
    let child = Attributes::StartChildWorkflowExecutionCommandAttributes(
        command::StartChildWorkflowExecutionCommandAttributes {
            workflow_id: "child".into(),
            workflow_type: Some(proto_common::WorkflowType {
                name: "Child".into(),
            }),
            search_attributes: nul_search_attributes(),
            ..Default::default()
        },
    );
    assert!(matches!(
        limited_failure(child.clone(), |_| {}),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadSearchAttributes,
            ..
        }
    ));
    assert_eq!(
        limited_failure(child, |limits| limits.pending_child_workflows = Some(0)),
        Reject::InvalidCommandAttributes {
            cause: Cause::PendingChildWorkflowsLimitExceeded,
            message: Some(
                "the number of pending child workflow executions, 0, has reached the \
                 per-workflow limit of 0"
                    .into()
            ),
        }
    );

    let nul_version = || deployment_proto::WorkerDeploymentVersion {
        deployment_name: "d\0".into(),
        build_id: "b".into(),
    };
    for override_ in [
        workflow::versioning_override::Override::OneTime(
            workflow::versioning_override::OneTimeOverride {
                target_deployment_version: Some(nul_version()),
            },
        ),
        workflow::versioning_override::Override::Pinned(
            workflow::versioning_override::PinnedOverride {
                behavior: 7,
                version: Some(nul_version()),
            },
        ),
    ] {
        let child = Attributes::StartChildWorkflowExecutionCommandAttributes(
            command::StartChildWorkflowExecutionCommandAttributes {
                workflow_id: "child".into(),
                workflow_type: Some(proto_common::WorkflowType {
                    name: "Child".into(),
                }),
                versioning_override: Some(workflow::VersioningOverride {
                    r#override: Some(override_),
                    ..Default::default()
                }),
                ..Default::default()
            },
        );
        assert_eq!(
            limited_failure(child.clone(), |_| {}),
            Reject::InvalidCommandAttributes {
                cause: Cause::BadStartChildExecutionAttributes,
                message: Some("DeploymentName must not contain the NUL character (U+0000).".into()),
            }
        );
        assert!(matches!(
            limited_failure(child, |limits| limits.pending_child_workflows = Some(0)),
            Reject::InvalidCommandAttributes {
                cause: Cause::PendingChildWorkflowsLimitExceeded,
                ..
            }
        ));
    }

    let successor = Attributes::ContinueAsNewWorkflowExecutionCommandAttributes(
        command::ContinueAsNewWorkflowExecutionCommandAttributes {
            workflow_type: Some(proto_common::WorkflowType {
                name: "Next".into(),
            }),
            input: Some(proto_common::Payloads {
                payloads: vec![proto_common::Payload {
                    data: b"input".to_vec(),
                    ..Default::default()
                }],
            }),
            search_attributes: nul_search_attributes(),
            ..Default::default()
        },
    );
    assert!(matches!(
        limited_failure(successor.clone(), |_| {}),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadSearchAttributes,
            ..
        }
    ));
    assert_eq!(
        limited_failure(successor, |limits| limits.blob_size_limit = 1),
        Reject::CommandExceedsLimit {
            cause: Cause::BadContinueAsNewAttributes,
            message: "ContinueAsNewWorkflowExecutionCommandAttributes. Input exceeds size limit."
                .into(),
        }
    );

    let upsert = Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
        command::UpsertWorkflowSearchAttributesCommandAttributes {
            search_attributes: nul_search_attributes(),
        },
    );
    assert!(matches!(
        limited_failure(upsert.clone(), |_| {}),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadSearchAttributes,
            ..
        }
    ));
    assert_eq!(
        limited_failure(upsert, |limits| limits.blob_size_limit = 1),
        Reject::CommandExceedsLimit {
            cause: Cause::BadSearchAttributes,
            message: "UpsertWorkflowSearchAttributesCommandAttributes exceeds size limit.".into(),
        }
    );
}

// v1.32.0 prints a type name with `%s` and a `TaskQueue` message as protobuf
// text, which escapes the queue name.
#[test]
fn queue_names_print_as_protobuf_text_and_type_names_print_raw() {
    let queue = |name: &str| {
        Some(taskqueue_proto::TaskQueue {
            name: name.into(),
            ..Default::default()
        })
    };
    let message = |failure: Reject| match failure {
        Reject::InvalidCommandAttributes {
            message: Some(message),
            ..
        } => message,
        other => panic!("{other:?}"),
    };
    let next = Attributes::ContinueAsNewWorkflowExecutionCommandAttributes;
    let timeout = message(command_failure(next(
        command::ContinueAsNewWorkflowExecutionCommandAttributes {
            workflow_type: Some(proto_common::WorkflowType { name: "t\0".into() }),
            task_queue: queue("q\0\"\\\u{85}é"),
            workflow_task_timeout: Some(wire(-1, 0)),
            ..Default::default()
        },
    )));
    assert!(
        timeout.ends_with(&format!(
            ". WorkflowType=t\0 {}",
            r#"TaskQueue=name:"q\x00\"\\\u0085é" kind:TASK_QUEUE_KIND_NORMAL"#
        )),
        "{timeout:?}"
    );

    let reserved = message(command_failure(next(
        command::ContinueAsNewWorkflowExecutionCommandAttributes {
            workflow_type: Some(proto_common::WorkflowType {
                name: "Next".into(),
            }),
            task_queue: queue("temporal-sys-per-ns-tq\0"),
            ..Default::default()
        },
    )));
    assert!(
        reserved.contains("temporal-sys-per-ns-tq\0 ")
            && reserved.ends_with(
                r#"WorkflowType=Next TaskQueue=name:"temporal-sys-per-ns-tq\x00" kind:TASK_QUEUE_KIND_NORMAL"#
            ),
        "{reserved:?}"
    );

    let search = message(command_failure(next(
        command::ContinueAsNewWorkflowExecutionCommandAttributes {
            workflow_type: Some(proto_common::WorkflowType {
                name: "Next".into(),
            }),
            task_queue: queue("q\0"),
            search_attributes: nul_search_attributes(),
            ..Default::default()
        },
    )));
    assert!(
        search.starts_with("invalid SearchAttributes on ContinueAsNewWorkflowExecutionCommand")
            && search.ends_with(
                r#"WorkflowType=Next TaskQueue=name:"q\x00" kind:TASK_QUEUE_KIND_NORMAL"#
            ),
        "{search:?}"
    );

    let child = message(command_failure(
        Attributes::StartChildWorkflowExecutionCommandAttributes(
            command::StartChildWorkflowExecutionCommandAttributes {
                workflow_id: "child".into(),
                workflow_type: Some(proto_common::WorkflowType {
                    name: "Child".into(),
                }),
                task_queue: queue("temporal-sys-per-ns-tq\0"),
                ..Default::default()
            },
        ),
    ));
    assert!(
        child.contains("temporal-sys-per-ns-tq\0 ")
            && child.ends_with(
                r#"Namespace=default TaskQueue=name:"temporal-sys-per-ns-tq\x00" kind:TASK_QUEUE_KIND_NORMAL"#
            ),
        "{child:?}"
    );
}

#[test]
fn nul_search_value_follows_child_fields_and_uses_the_command_context() {
    let sa = Some(proto_common::SearchAttributes {
        indexed_fields: [(
            "Owner".into(),
            proto_common::Payload {
                data: br#""a\u0000b""#.to_vec(),
                ..Default::default()
            },
        )]
        .into(),
    });
    let mut child = command::StartChildWorkflowExecutionCommandAttributes {
        workflow_id: "child".into(),
        search_attributes: sa.clone(),
        ..Default::default()
    };
    let start = Attributes::StartChildWorkflowExecutionCommandAttributes;
    assert_eq!(
        command_failure(start(child.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadStartChildExecutionAttributes,
            message: Some(
                "Required field WorkflowType is not set on StartChildWorkflowExecutionCommand. \
                       WorkflowId=child Namespace=default"
                    .into()
            ),
        }
    );
    child.workflow_type = Some(proto_common::WorkflowType {
        name: "Child".into(),
    });
    let error = "invalid value for search attribute Owner of type Keyword: value must not contain the NUL character (U+0000).";
    child.task_queue = Some(taskqueue_proto::TaskQueue {
        name: "q\0".into(),
        ..Default::default()
    });
    let search_failure = command_failure(start(child.clone()));
    assert_eq!(
        search_failure,
        Reject::InvalidCommandAttributes {
            cause: Cause::BadSearchAttributes,
            message: Some(format!(
                "invalid SearchAttributes on StartChildWorkflowCommand: {error} \
                               WorkflowId=child WorkflowType=Child Namespace=default"
            )),
        }
    );
    child.priority = Some(proto_common::Priority {
        priority_key: -1,
        ..Default::default()
    });
    assert_eq!(
        command_failure(start(child.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadStartChildExecutionAttributes,
            message: Some("priority key can't be negative".into()),
        }
    );
    child.priority = None;
    child.search_attributes = None;
    assert_eq!(
        command_failure(start(child)),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadStartChildExecutionAttributes,
            message: Some("TaskQueue must not contain the NUL character (U+0000).".into()),
        }
    );
    let mut successor = command::ContinueAsNewWorkflowExecutionCommandAttributes {
        workflow_type: Some(proto_common::WorkflowType {
            name: "Next".into(),
        }),
        search_attributes: sa.clone(),
        ..Default::default()
    };
    let next = Attributes::ContinueAsNewWorkflowExecutionCommandAttributes;
    assert_eq!(
        command_failure(next(successor.clone())),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadSearchAttributes,
            message: Some(format!(
                "invalid SearchAttributes on ContinueAsNewWorkflowExecutionCommand: \
                               {error} WorkflowType=Next TaskQueue=name:\"queue\" kind:TASK_QUEUE_KIND_NORMAL"
            )),
        }
    );
    successor.workflow_run_timeout = Some(wire(-1, 0));
    assert!(
        matches!(command_failure(next(successor.clone())), Reject::InvalidCommandAttributes {
        cause: Cause::BadContinueAsNewAttributes, message: Some(message),
    } if message.starts_with("Invalid WorkflowRunTimeout"))
    );
    successor.task_queue = Some(taskqueue_proto::TaskQueue {
        name: "q\0".into(),
        ..Default::default()
    });
    assert!(
        matches!(command_failure(next(successor.clone())), Reject::InvalidCommandAttributes {
        cause: Cause::BadContinueAsNewAttributes, message: Some(message),
    } if message.starts_with("Invalid WorkflowRunTimeout"))
    );
    successor.workflow_run_timeout = None;
    successor.search_attributes = None;
    assert_eq!(
        command_failure(next(successor)),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadContinueAsNewAttributes,
            message: Some("TaskQueue must not contain the NUL character (U+0000).".into()),
        }
    );
    assert_eq!(
        command_failure(Attributes::UpsertWorkflowSearchAttributesCommandAttributes(
            command::UpsertWorkflowSearchAttributesCommandAttributes {
                search_attributes: sa
            }
        )),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadSearchAttributes,
            message: Some(error.into()),
        }
    );
}

#[test]
fn a_missing_target_refuses_only_when_the_kernel_reaches_it() {
    let missing = WorkflowCommand::UnresolvedTargetNamespace {
        refusal: tokeira_kernel::TargetNamespaceRefusal::NotFound("missing".into()),
    };
    let timer = proto_command_to_workflow_command(
        command::Command {
            attributes: Some(Attributes::StartTimerCommandAttributes(
                command::StartTimerCommandAttributes {
                    timer_id: "t\0".into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        },
        "default",
    )
    .unwrap();
    let (state, mut request) = completion(missing.clone());
    request.commands = vec![missing.clone(), timer.clone()];
    assert_eq!(
        BasicKernel
            .apply(
                LoadedRun::Existing(state.clone()),
                Command::WorkflowTaskCompleted(request.clone()),
            )
            .unwrap_err(),
        Reject::TargetNamespaceRefused(tokeira_kernel::TargetNamespaceRefusal::NotFound(
            "missing".into()
        ))
    );
    request.commands = vec![timer, missing];
    assert!(matches!(
        BasicKernel
            .apply(
                LoadedRun::Existing(state),
                Command::WorkflowTaskCompleted(request),
            )
            .unwrap_err(),
        Reject::InvalidCommandAttributes {
            cause: Cause::BadStartTimerAttributes,
            ..
        }
    ));
}
