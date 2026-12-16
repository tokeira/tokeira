//! Schedule search failures through the WorkflowService RPC handlers.

use prost_types::Timestamp;
use tokeira_conformance::{OverrideValue, overrides};
use tokeira_proto::{
    common::WorkflowType,
    public::temporal::api::schedule::v1::{
        CalendarSpec, Schedule, ScheduleAction, ScheduleSpec, schedule_action,
    },
    taskqueue::TaskQueue,
    workflow::NewWorkflowExecutionInfo,
    workflowservice::{
        CreateScheduleRequest, DescribeScheduleRequest, ListScheduleMatchingTimesRequest,
        UpdateScheduleRequest,
    },
};
use tokeira_runtime::conformance::{OverrideReads, install};
use tonic::{Code, Request};

use super::{WorkflowServiceGrpcApi, worker_heartbeat_test_service};

fn calendar_schedule(mirrored: bool) -> Schedule {
    let calendar = CalendarSpec {
        second: "*".into(),
        minute: "*".into(),
        hour: "*".into(),
        ..Default::default()
    };
    Schedule {
        spec: Some(ScheduleSpec {
            calendar: vec![calendar.clone()],
            exclude_calendar: if mirrored { vec![calendar] } else { vec![] },
            ..Default::default()
        }),
        action: Some(ScheduleAction {
            action: Some(schedule_action::Action::StartWorkflow(
                NewWorkflowExecutionInfo {
                    workflow_id: "scheduled".into(),
                    workflow_type: Some(WorkflowType {
                        name: "workflow".into(),
                    }),
                    task_queue: Some(TaskQueue {
                        name: "queue".into(),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn mirrored_calendars_fail_matching_times_after_create_and_update() {
    install(OverrideReads {
        read_i64: |key| overrides().get_i64(key),
        read_bool: |_| None,
        read_f64: |_| None,
        read_duration: |_| None,
        read_text: |key| overrides().get_str(key),
        read_scope_generation: || overrides().scope_generation(),
    });
    let key = "scheduler.specMaxIterations";
    overrides().set(key, OverrideValue::Int(1000)).unwrap();
    let (grpc, _) = worker_heartbeat_test_service().await;
    for (id, update) in [("created", false), ("updated", true)] {
        grpc.create_schedule(Request::new(CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: id.into(),
            request_id: "create".into(),
            schedule: Some(calendar_schedule(!update)),
            ..Default::default()
        }))
        .await
        .unwrap();
        let request = ListScheduleMatchingTimesRequest {
            namespace: "default".into(),
            schedule_id: id.into(),
            start_time: Some(Timestamp {
                seconds: 100,
                nanos: 123,
            }),
            end_time: Some(Timestamp {
                seconds: 3700,
                nanos: 123,
            }),
        };
        if update {
            let result = grpc
                .list_schedule_matching_times(Request::new(request.clone()))
                .await
                .unwrap()
                .into_inner();
            assert_eq!(result.start_time.len(), 1000);
            assert_eq!(result.start_time[0].seconds, 101);
            grpc.update_schedule(Request::new(UpdateScheduleRequest {
                namespace: "default".into(),
                schedule_id: id.into(),
                request_id: "update".into(),
                schedule: Some(calendar_schedule(true)),
                ..Default::default()
            }))
            .await
            .unwrap();
        }
        let error = grpc
            .list_schedule_matching_times(Request::new(request))
            .await
            .unwrap_err();
        assert_eq!(error.code(), Code::InvalidArgument);
        assert_eq!(
            error.message(),
            "the schedule calendar specification has too many exclusions. Please modify the specification."
        );
        let description = grpc
            .describe_schedule(Request::new(DescribeScheduleRequest {
                namespace: "default".into(),
                schedule_id: id.into(),
            }))
            .await
            .unwrap()
            .into_inner();
        let info = description.info.unwrap();
        assert!(info.future_action_times.is_empty());
        assert!(info.invalid_schedule_error.is_empty());
        assert!(!description.schedule.unwrap().state.unwrap().paused);
    }
    overrides().clear(key);
}
