//! Schedule search failures through the WorkflowService RPC handlers, and
//! the searches they run off the async worker.

use std::{future::Future, pin::pin, task::Poll};

use prost_types::Timestamp;
use tokeira_conformance::{OverrideValue, overrides};
use tokeira_proto::{
    common::{Payload, SearchAttributes, WorkflowType},
    public::temporal::api::schedule::v1::{
        BackfillRequest, CalendarSpec, Schedule, ScheduleAction, SchedulePatch, ScheduleSpec,
        ScheduleState, schedule_action,
    },
    taskqueue::TaskQueue,
    workflow::NewWorkflowExecutionInfo,
    workflowservice::{
        CreateScheduleRequest, DescribeScheduleRequest, ListScheduleMatchingTimesRequest,
        PatchScheduleRequest, UpdateScheduleRequest,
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

/// Whether `future` finishes on its first poll.
async fn ready_at_once<F: Future>(future: F) -> Poll<F::Output> {
    let mut future = pin!(future);
    std::future::poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await
}

#[tokio::test]
async fn only_a_replacement_with_jitter_waits_for_a_search_permit() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    let mut jittered = calendar_schedule(false);
    jittered.spec.as_mut().unwrap().jitter = Some(prost_types::Duration {
        seconds: 1,
        nanos: 0,
    });
    grpc.create_schedule(Request::new(CreateScheduleRequest {
        namespace: "default".into(),
        schedule_id: "inline".into(),
        request_id: "create".into(),
        schedule: Some(jittered.clone()),
        ..Default::default()
    }))
    .await
    .unwrap();
    let store = grpc.inner.schedule_store();
    let mut held = Vec::new();
    while let Poll::Ready(permit) = ready_at_once(store.search_permit()).await {
        held.push(permit);
    }
    assert_eq!(
        held.len(),
        std::thread::available_parallelism().map_or(4, usize::from)
    );
    let update = |schedule| {
        grpc.update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "inline".into(),
            schedule: Some(schedule),
            ..Default::default()
        }))
    };
    let mut waiting = pin!(update(jittered));
    assert!(ready_at_once(waiting.as_mut()).await.is_pending());
    // Zero remaining actions lets describe return the replacement
    // immediately even though a cold preview would wait for a permit.
    let mut replacement = calendar_schedule(false);
    replacement.state = Some(ScheduleState {
        limited_actions: true,
        ..Default::default()
    });
    let inline = ready_at_once(update(replacement)).await;
    assert!(matches!(inline, Poll::Ready(Ok(_))), "{inline:?}");
    let Poll::Ready(Ok(response)) = ready_at_once(grpc.describe_schedule(Request::new(
        DescribeScheduleRequest {
            namespace: "default".into(),
            schedule_id: "inline".into(),
        },
    )))
    .await
    else {
        panic!("describe must see the inline replacement without waiting for a search");
    };
    let spec = response.into_inner().schedule.unwrap().spec.unwrap();
    assert_eq!(spec.jitter, None);
    assert_eq!(spec.structured_calendar.len(), 1);
    drop(held);
    waiting.await.unwrap();
}

// ListScheduleMatchingTimes and a backfill search only while they hold one
// of the store's search permits, so with every permit taken each call waits,
// without holding the worker, and finishes once a permit is free.
#[tokio::test]
async fn matching_times_and_backfills_search_under_a_permit() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    grpc.create_schedule(Request::new(CreateScheduleRequest {
        namespace: "default".into(),
        schedule_id: "permits".into(),
        request_id: "create".into(),
        schedule: Some(calendar_schedule(false)),
        ..Default::default()
    }))
    .await
    .unwrap();
    let store = grpc.inner.schedule_store();
    let mut held = Vec::new();
    while let Poll::Ready(permit) = ready_at_once(store.search_permit()).await {
        held.push(permit);
    }
    assert_eq!(
        held.len(),
        std::thread::available_parallelism().map_or(4, usize::from)
    );

    let at = |seconds| Some(Timestamp { seconds, nanos: 0 });
    let mut matching = pin!(grpc.list_schedule_matching_times(Request::new(
        ListScheduleMatchingTimesRequest {
            namespace: "default".into(),
            schedule_id: "permits".into(),
            start_time: at(100),
            end_time: at(102),
        }
    )));
    let mut backfill = pin!(grpc.patch_schedule(Request::new(PatchScheduleRequest {
        namespace: "default".into(),
        schedule_id: "permits".into(),
        request_id: "backfill".into(),
        patch: Some(SchedulePatch {
            // A window between two whole seconds: the search runs, and
            // starts nothing the test service would have to run.
            backfill_request: vec![BackfillRequest {
                start_time: Some(Timestamp {
                    seconds: 100,
                    nanos: 500_000_000,
                }),
                end_time: Some(Timestamp {
                    seconds: 100,
                    nanos: 600_000_000,
                }),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    })));
    assert!(ready_at_once(matching.as_mut()).await.is_pending());
    assert!(ready_at_once(backfill.as_mut()).await.is_pending());

    drop(held);
    let times = matching.await.unwrap().into_inner().start_time;
    assert_eq!(
        times.iter().map(|time| time.seconds).collect::<Vec<_>>(),
        [101, 102]
    );
    backfill.await.unwrap();
}

#[tokio::test]
async fn create_counts_the_division_once_and_update_checks_only_the_supplied_keys() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    let mut attributes = SearchAttributes {
        indexed_fields: (0..100)
            .map(|i| {
                (
                    format!("Key{i}"),
                    Payload {
                        metadata: [("encoding".into(), b"json/plain".to_vec())].into(),
                        data: b"1".to_vec(),
                        ..Default::default()
                    },
                )
            })
            .collect(),
    };
    let create = |attrs| {
        Request::new(CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "keys".into(),
            schedule: Some(calendar_schedule(false)),
            request_id: "create".into(),
            search_attributes: Some(attrs),
            ..Default::default()
        })
    };
    let update = |attrs| {
        Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "keys".into(),
            schedule: Some(calendar_schedule(false)),
            request_id: "update".into(),
            search_attributes: Some(attrs),
            ..Default::default()
        })
    };
    let refusal = "number of search attributes 101 exceeds limit 100";
    let error = grpc
        .create_schedule(create(attributes.clone()))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(error.message(), refusal);

    let mut fewer = attributes.clone();
    fewer.indexed_fields.remove("Key99");
    fewer
        .indexed_fields
        .insert("TemporalNamespaceDivision".into(), Payload::default());
    grpc.create_schedule(create(fewer)).await.unwrap();
    let description = grpc
        .describe_schedule(Request::new(DescribeScheduleRequest {
            namespace: "default".into(),
            schedule_id: "keys".into(),
        }))
        .await
        .unwrap()
        .into_inner();
    let fields = description.search_attributes.unwrap().indexed_fields;
    assert_eq!(fields.len(), 99);
    assert!(!fields.contains_key("TemporalNamespaceDivision"));

    grpc.update_schedule(update(attributes.clone()))
        .await
        .unwrap();
    attributes
        .indexed_fields
        .insert("Key100".into(), Payload::default());
    let error = grpc.update_schedule(update(attributes)).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(error.message(), refusal);
}

#[tokio::test]
async fn a_negative_action_limit_prevents_create_but_an_update_can_be_corrected() {
    let (grpc, _) = worker_heartbeat_test_service().await;
    let schedule = |limited_actions, remaining_actions| Schedule {
        state: Some(ScheduleState {
            limited_actions,
            remaining_actions,
            ..Default::default()
        }),
        ..calendar_schedule(false)
    };
    let create = |limited| {
        Request::new(CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "limited".into(),
            schedule: Some(schedule(limited, -1)),
            request_id: "create".into(),
            ..Default::default()
        })
    };
    let error = grpc.create_schedule(create(true)).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "Remaining actions cannot be negative when actions are limited."
    );
    grpc.create_schedule(create(false)).await.unwrap();
    for (remaining, count) in [(-1, 0), (1, 1)] {
        grpc.update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "limited".into(),
            schedule: Some(schedule(true, remaining)),
            ..Default::default()
        }))
        .await
        .unwrap();
        let description = grpc
            .describe_schedule(Request::new(DescribeScheduleRequest {
                namespace: "default".into(),
                schedule_id: "limited".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            description
                .schedule
                .unwrap()
                .state
                .unwrap()
                .remaining_actions,
            remaining
        );
        assert_eq!(description.info.unwrap().future_action_times.len(), count);
    }
}
