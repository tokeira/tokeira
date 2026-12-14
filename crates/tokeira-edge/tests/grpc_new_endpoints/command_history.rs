//! The history reader, reverse reader and worker poll share the recorded event.

use super::*;
use tokeira_proto::{
    common::{Payload, WorkflowExecution, WorkflowType},
    history::{History, history_event::Attributes},
    public::temporal::api::{
        command::v1::{Command, StartTimerCommandAttributes, command},
        sdk::v1::{
            EventGroupMarker, UserMetadata,
            event_group_marker::{self, Variant},
        },
    },
    taskqueue::TaskQueue,
};

#[tokio::test]
async fn command_history_reaches_every_reader() {
    for cause in [38, 7, -121, 36] {
        let grpc = build_grpc(Arc::new(InMemoryStore::default())).await;
        let queue = TaskQueue {
            name: "history".into(),
            ..Default::default()
        };
        let run = grpc
            .start_workflow_execution(Request::new(
                workflowservice::StartWorkflowExecutionRequest {
                    namespace: "default".into(),
                    workflow_id: "history".into(),
                    request_id: "start".into(),
                    workflow_type: Some(WorkflowType {
                        name: "workflow".into(),
                    }),
                    task_queue: Some(queue.clone()),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let execution = WorkflowExecution {
            workflow_id: "history".into(),
            run_id: run.run_id,
        };
        let poll = || {
            worker_poll(PollWorkflowTaskQueueRequest {
                namespace: "default".into(),
                task_queue: Some(queue.clone()),
                identity: "worker".into(),
                ..Default::default()
            })
        };
        let task = grpc
            .poll_workflow_task_queue(poll())
            .await
            .unwrap()
            .into_inner();
        let payload = Payload {
            data: vec![0xff; 450],
            metadata: [("key".into(), vec![0, 255])].into(),
            ..Default::default()
        };
        let markers = vec![
            EventGroupMarker::default(),
            EventGroupMarker {
                variant: Some(Variant::Label(event_group_marker::Label {
                    id: "g1".into(),
                    label: Some(payload.clone()),
                })),
            },
            EventGroupMarker {
                variant: Some(Variant::InboundEvent(event_group_marker::InboundEvent {
                    inbound_event_id: -7,
                })),
            },
            EventGroupMarker {
                variant: Some(Variant::InboundUpdate(event_group_marker::InboundUpdate {
                    inbound_update_id: "id".into(),
                })),
            },
            EventGroupMarker {
                variant: Some(Variant::Label(event_group_marker::Label {
                    id: "g1".into(),
                    label: None,
                })),
            },
        ];
        let metadata = UserMetadata {
            summary: Some(payload),
            details: Some(Payload::default()),
        };
        grpc.respond_workflow_task_completed(Request::new(RespondWorkflowTaskCompletedRequest {
            namespace: "default".into(),
            task_token: task.task_token,
            identity: "worker".into(),
            commands: vec![Command {
                command_type: enums::CommandType::StartTimer as i32,
                attributes: Some(command::Attributes::StartTimerCommandAttributes(
                    StartTimerCommandAttributes {
                        timer_id: "wait".into(),
                        start_to_fire_timeout: Some(prost_types::Duration {
                            seconds: 60,
                            nanos: 0,
                        }),
                    },
                )),
                user_metadata: Some(metadata.clone()),
                event_group_markers: markers.clone(),
                ..Default::default()
            }],
            force_create_new_workflow_task: true,
            ..Default::default()
        }))
        .await
        .unwrap();
        let check_timer = |history: &History| {
            let timer = history
                .events
                .iter()
                .find(|event| {
                    matches!(
                        &event.attributes,
                        Some(Attributes::TimerStartedEventAttributes(_))
                    )
                })
                .expect("timer recorded");
            assert_eq!(timer.event_group_markers, markers);
            assert_eq!(timer.user_metadata.as_ref(), Some(&metadata));
            assert!(
                history
                    .events
                    .iter()
                    .filter(|event| event.event_id != timer.event_id)
                    .all(|event| event.event_group_markers.is_empty()
                        && event.user_metadata.is_none())
            );
        };
        let next = grpc
            .poll_workflow_task_queue(poll())
            .await
            .unwrap()
            .into_inner();
        check_timer(&next.history.unwrap());
        grpc.respond_workflow_task_failed(Request::new(
            workflowservice::RespondWorkflowTaskFailedRequest {
                namespace: "default".into(),
                task_token: next.task_token,
                identity: "worker".into(),
                cause,
                ..Default::default()
            },
        ))
        .await
        .unwrap();
        let history = grpc
            .get_workflow_execution_history(Request::new(
                workflowservice::GetWorkflowExecutionHistoryRequest {
                    namespace: "default".into(),
                    execution: Some(execution.clone()),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap();
        let reverse = grpc
            .get_workflow_execution_history_reverse(Request::new(
                workflowservice::GetWorkflowExecutionHistoryReverseRequest {
                    namespace: "default".into(),
                    execution: Some(execution),
                    ..Default::default()
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .history
            .unwrap();
        for view in [history, reverse] {
            check_timer(&view);
            if cause == 36 {
                assert!(view.events.iter().any(|event| matches!(&event.attributes,
                    Some(Attributes::WorkflowExecutionTerminatedEventAttributes(attrs)) if attrs.reason == "GrpcMessageTooLarge"
                )));
            } else {
                assert!(view.events.iter().any(|event| matches!(&event.attributes,
                    Some(Attributes::WorkflowTaskFailedEventAttributes(attrs)) if attrs.cause == cause
                )));
            }
        }
    }
}
