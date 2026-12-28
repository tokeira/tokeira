//! Exercise timer and request ordering through the RPCs, with the same clock driving the
//! one-second looks for due schedules and the requests between them.

use std::sync::Arc;

use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_proto::{
    common::{Memo, Payload, Payloads, RetryPolicy, SearchAttributes},
    enums::{ScheduleOverlapPolicy, TaskQueueKind, VersioningBehavior, WorkflowIdReusePolicy},
    public::temporal::api::{
        deployment::v1 as deployment,
        schedule::v1::{
            BackfillRequest, Schedule, ScheduleAction, ScheduleInfo, ScheduleListInfo,
            SchedulePatch, ScheduleSpec, ScheduleState, TriggerImmediatelyRequest, schedule_action,
        },
        workflow::v1::{
            NewWorkflowExecutionInfo, VersioningOverride,
            versioning_override::{
                OneTimeOverride, Override, PinnedOverride, PinnedOverrideBehavior,
            },
        },
    },
    taskqueue::TaskQueue,
    workflowservice::{
        CreateScheduleRequest, DeleteScheduleRequest, DescribeScheduleRequest,
        ListSchedulesRequest, PatchScheduleRequest, UpdateScheduleRequest,
        workflow_service_server::WorkflowService as _,
    },
};
use tokeira_runtime::{
    RuntimeShutdownHandle, ScheduleEngineConfig, ScheduleEntry, ScheduleId, ScheduleStore,
    TokeiraRuntime, WorkflowExecutionStatus, run_schedule_engine, terminate_workflows,
};
use tokeira_storage::{
    InMemoryStore,
    schedule::{ScheduleLoad, ScheduleName, ScheduleRecord, ScheduleRepository},
};
use tokeira_types::{DEFAULT_NAMESPACE_ID, RequestContext, ShardId};
use tonic::{Code, Request, service::Routes};

use super::retry_defaults_tests::{TestClock, fixture, runtime_over, schedule};
use crate::{
    grpc::{
        schedule_delivery::{ScheduleDeliveryGrpc, tests as delivery},
        workflow_service::WorkflowServiceGrpc,
    },
    workflow_service::WorkflowService,
};

const ID: &str = "jittered";
const EPOCH: i64 = 1_700_000_000;

struct Scheduler {
    grpc: WorkflowServiceGrpc,
    service: WorkflowService,
    runtime: Arc<TokeiraRuntime<InMemoryStore>>,
    store: Arc<ScheduleStore>,
    clock: Arc<TestClock>,
    last_tick: OffsetDateTime,
}

fn definition(limited: bool) -> Schedule {
    let mut schedule = schedule(None);
    let spec = schedule.spec.as_mut().unwrap();
    spec.interval[0].interval.as_mut().unwrap().seconds = 30;
    spec.jitter = Some(prost_types::Duration {
        seconds: 10,
        nanos: 0,
    });
    schedule.state = Some(ScheduleState {
        limited_actions: limited,
        remaining_actions: i64::from(limited),
        ..Default::default()
    });
    schedule
}

fn overlapping(policy: ScheduleOverlapPolicy) -> Schedule {
    let mut schedule = definition(false);
    schedule.policies.get_or_insert_default().overlap_policy = policy as i32;
    schedule
}

fn short_catchup() -> Schedule {
    let mut schedule = definition(false);
    schedule.policies.get_or_insert_default().catchup_window = Some(prost_types::Duration {
        seconds: 10,
        nanos: 0,
    });
    schedule
}

impl Scheduler {
    async fn new(limited: bool) -> Self {
        Self::with(definition(limited)).await
    }

    async fn with(schedule: impl Into<Option<Schedule>>) -> Self {
        let (service, runtime, clock) = fixture().await;
        clock.advance(EPOCH * 1000);
        let last_tick = clock.now();
        let store = service.schedule_store();
        let grpc = WorkflowServiceGrpc::new(service.clone());
        grpc.create_schedule(Request::new(CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "create".into(),
            schedule: schedule.into(),
            ..Default::default()
        }))
        .await
        .unwrap();
        // The first pass stores when the schedule is due next.
        store.settle().await;
        Self {
            grpc,
            service,
            runtime,
            store,
            clock,
            last_tick,
        }
    }

    async fn through(&mut self, seconds: i64) {
        while self.last_tick.unix_timestamp() < EPOCH + seconds {
            let next = self.last_tick + Duration::SECOND;
            self.clock
                .advance((next - self.clock.now()).whole_milliseconds() as i64);
            self.settle_starts().await;
            self.last_tick = next;
        }
    }

    async fn patch(&self, patch: SchedulePatch) {
        self.grpc
            .patch_schedule(Request::new(PatchScheduleRequest {
                namespace: "default".into(),
                schedule_id: ID.into(),
                // The same ID would make every later patch a repeat.
                request_id: tokeira_types::RunId::new().0.to_string(),
                patch: Some(patch),
                ..Default::default()
            }))
            .await
            .unwrap();
    }

    async fn entry(&self) -> ScheduleEntry {
        self.store
            .describe(DEFAULT_NAMESPACE_ID, &ScheduleId(ID.into()))
            .await
            .unwrap()
    }

    /// What has been applied, without the requests that a describe shows already.
    async fn record(&self) -> ScheduleRecord {
        let name = ScheduleName {
            namespace_id: DEFAULT_NAMESPACE_ID,
            schedule_id: ID.into(),
        };
        let store = self.runtime.repo();
        let ScheduleLoad::Found(schedule) = store.load_schedule(&name).await.unwrap() else {
            panic!("the schedule is gone")
        };
        schedule.record
    }

    async fn describe(&self) -> tokeira_proto::workflowservice::DescribeScheduleResponse {
        self.grpc
            .describe_schedule(Request::new(DescribeScheduleRequest {
                namespace: "default".into(),
                schedule_id: ID.into(),
            }))
            .await
            .unwrap()
            .into_inner()
    }

    /// Look for what is due and for runs that have closed, and wait until every schedule only
    /// waits.
    async fn settle_starts(&self) {
        self.store.run_due(&self.runtime).await.unwrap();
    }

    async fn assert_scheduled_start(&self) {
        let entry = self.entry().await;
        assert_eq!(entry.info.action_count, 1);
        assert_eq!(
            entry.info.recent_actions[0].schedule_time,
            entry.info.create_time + Duration::milliseconds(19_389)
        );
        assert_eq!(
            entry.info.recent_actions[0].actual_time,
            entry.info.create_time + Duration::milliseconds(19_500)
        );
    }
}

async fn running_before_due_time(buffer: bool) -> Scheduler {
    let mut scheduler = Scheduler::new(false).await;
    let trigger = || SchedulePatch {
        trigger_immediately: Some(TriggerImmediatelyRequest {
            overlap_policy: ScheduleOverlapPolicy::BufferOne as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    scheduler.patch(trigger()).await;
    scheduler.settle_starts().await;
    if buffer {
        scheduler.through(1).await;
        scheduler.patch(trigger()).await;
        scheduler.settle_starts().await;
        assert_eq!(scheduler.entry().await.info.buffer_size, 1);
    }
    scheduler.through(19).await;
    scheduler.clock.advance(200);
    scheduler
}

async fn close_running(scheduler: &Scheduler) {
    let running = scheduler.entry().await.info.running_workflows;
    assert_eq!(running.len(), 1);
    terminate_workflows(
        &scheduler.runtime,
        &running,
        RequestContext::unattributed(scheduler.clock.now()),
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn skip_refreshes_a_run_that_finished_between_the_tick_and_the_patch() {
    let scheduler = running_before_due_time(false).await;
    close_running(&scheduler).await;
    scheduler.clock.advance(300);
    scheduler
        .patch(SchedulePatch {
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    let entry = scheduler.entry().await;
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.overlap_skipped, 0);
    assert_eq!(entry.info.running_workflows.len(), 1);
    assert_eq!(
        entry.info.recent_actions[1].schedule_time,
        entry.info.create_time + Duration::milliseconds(19_389)
    );
}

#[tokio::test(start_paused = true)]
async fn a_patch_passes_a_held_buffered_start_and_skip_sees_its_outcome() {
    let scheduler = running_before_due_time(true).await;
    let (started, release) = scheduler.store.hold_next_start();
    close_running(&scheduler).await;
    started.notified().await;
    assert!(scheduler.entry().await.info.running_workflows.is_empty());
    scheduler.clock.advance(300);
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = std::future::ready(()) => panic!("patch waited for the buffered start"),
    }
    // Describe shows the pause that the held pass hasn't seen.
    assert!(scheduler.entry().await.state.paused);
    assert_eq!(scheduler.record().await.counts.actions, 1);
    release.notify_one();
    scheduler.settle_starts().await;
    let entry = scheduler.entry().await;
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.running_workflows.len(), 1);
    assert_eq!(entry.info.overlap_skipped, 1);
    assert_eq!(
        entry.info.recent_actions[1].schedule_time,
        entry.info.create_time + Duration::SECOND
    );
}

// Waiting for the replacement calendar cannot reorder an accepted patch
// ahead of the automatic times or give it a superseded action.
// service/worker/scheduler/workflow.go:312-335,363-368,1390-1434 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_trigger_during_a_jitter_permit_wait_uses_the_new_action() {
    let scheduler = Scheduler::new(false).await;
    scheduler.clock.advance(19_500);
    let permits = scheduler.hold_search_permits().await;
    let mut replacement = definition(false);
    let Some(schedule_action::Action::StartWorkflow(action)) =
        replacement.action.as_mut().unwrap().action.as_mut()
    else {
        panic!("missing workflow")
    };
    action.workflow_id = "new".into();
    scheduler
        .grpc
        .update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "update".into(),
            schedule: Some(replacement),
            ..Default::default()
        }))
        .await
        .unwrap();
    scheduler.store.wait_for_search().await;
    scheduler.clock.advance(1_000);
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch {
            trigger_immediately:Some(TriggerImmediatelyRequest {
                overlap_policy: ScheduleOverlapPolicy::AllowAll as i32,
                ..Default::default()
            }),
            ..Default::default()
        }) => {}
        () = std::future::ready(()) => panic!("patch waited for a calendar permit"),
    }
    // To show the update, a describe would need the calendar too.
    let applied = scheduler.record().await;
    assert!(applied.update_time.is_none());
    assert_eq!(applied.counts.actions, 0);
    drop(permits);
    scheduler.settle_starts().await;
    let info = scheduler.entry().await.info;
    assert_eq!(
        info.update_time,
        Some(info.create_time + Duration::milliseconds(19_500))
    );
    assert_eq!(info.action_count, 2);
    assert_eq!(
        info.recent_actions[0].schedule_time,
        info.create_time + Duration::milliseconds(19_389)
    );
    assert_eq!(info.recent_actions[1].schedule_time, scheduler.clock.now());
    assert!(info.recent_actions.iter().all(|a| {
        a.start_workflow_result
            .as_ref()
            .unwrap()
            .workflow_id
            .0
            .starts_with("new")
    }));
}

// service/worker/scheduler/workflow.go:312-325,508-517,1413-1419 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_pause_suppresses_an_automatic_start_admitted_in_the_same_wake() {
    let mut scheduler = Scheduler::new(false).await;
    scheduler.through(19).await;
    scheduler.clock.advance(500);
    scheduler
        .patch(SchedulePatch {
            pause: "hold".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    assert!(scheduler.entry().await.state.paused);
    assert_eq!(scheduler.entry().await.info.action_count, 0);
    scheduler.through(20).await;
    assert_eq!(scheduler.entry().await.info.action_count, 0);
}

#[tokio::test(start_paused = true)]
async fn skip_gives_the_due_start_priority_over_a_later_trigger() {
    let mut scheduler = Scheduler::new(false).await;
    scheduler.through(19).await;
    scheduler.clock.advance(500);
    scheduler
        .patch(SchedulePatch {
            trigger_immediately: Some(Default::default()),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    scheduler.assert_scheduled_start().await;
    assert_eq!(scheduler.entry().await.info.overlap_skipped, 1);
    scheduler.through(20).await;
    assert_eq!(scheduler.entry().await.info.overlap_skipped, 1);
}

#[tokio::test(start_paused = true)]
async fn a_held_start_and_waiting_trigger_record_their_success_time() {
    let scheduler = Scheduler::with(short_catchup()).await;
    let (started, release) = scheduler.store.hold_next_start();
    scheduler.clock.advance(20_500);
    let triggered = scheduler.clock.now();
    scheduler
        .patch(SchedulePatch {
            trigger_immediately: Some(TriggerImmediatelyRequest {
                overlap_policy: ScheduleOverlapPolicy::AllowAll as i32,
                ..Default::default()
            }),
            ..Default::default()
        })
        .await;
    started.notified().await;
    scheduler.clock.advance(11_000);
    assert!(scheduler.entry().await.info.recent_actions.is_empty());
    release.notify_one();
    scheduler.settle_starts().await;
    let info = scheduler.entry().await.info;
    assert_eq!(info.missed_catchup_window, 0);
    assert_eq!(info.recent_actions.len(), 2);
    // The AllowAll trigger starts before the one non-overlapping
    // selection (service/worker/scheduler/workflow.go:1408-1419 @ v1.32.0).
    assert_eq!(info.recent_actions[0].schedule_time, triggered);
    assert_eq!(
        info.recent_actions[1].schedule_time,
        info.create_time + Duration::milliseconds(19_389)
    );
    assert_eq!(info.recent_actions[0].actual_time, scheduler.clock.now());
    assert_eq!(info.recent_actions[1].actual_time, scheduler.clock.now());
}

#[tokio::test(start_paused = true)]
async fn engine_shutdown_abandons_a_trigger_waiting_for_a_held_start() {
    let scheduler = Scheduler::new(false).await;
    let (started, _release) = scheduler.store.hold_next_start();
    scheduler.clock.advance(19_500);
    scheduler.patch(SchedulePatch::default()).await;
    started.notified().await;
    scheduler
        .patch(SchedulePatch {
            trigger_immediately: Some(Default::default()),
            ..Default::default()
        })
        .await;
    let cancel = tokio_util::sync::CancellationToken::new();
    let engine = run_schedule_engine(
        scheduler.store.clone(),
        scheduler.runtime.clone(),
        ScheduleEngineConfig::default(),
        cancel.clone(),
    );
    cancel.cancel();
    engine.await.unwrap();
    assert_eq!(scheduler.entry().await.info.action_count, 0);
}

/// The node that drives the schedule owns no home. Only the connection between it and the
/// owner isn't a real one.
#[tokio::test(start_paused = true)]
async fn a_schedule_starts_and_stops_workflows_whose_home_is_on_another_node() {
    let scheduler = Scheduler::with(overlapping(ScheduleOverlapPolicy::TerminateOther)).await;
    let peer = delivery::endpoint();
    let owner = ScheduleDeliveryGrpc::new(
        scheduler.store.clone(),
        scheduler.runtime.clone(),
        Some(peer.clone()),
    );
    let calls = delivery::calls_to(Routes::new(owner.into_service()), peer, ShardId(0));
    let repo = scheduler.runtime.repo();
    let driving = runtime_over(repo.clone(), scheduler.clock.clone(), false).await;
    let store = Arc::new(ScheduleStore::new(
        repo,
        "driving",
        true,
        RuntimeShutdownHandle::new(),
    ));
    store.set_forwarder(Arc::new(calls));
    for (seconds, count) in [(20, 1), (30, 2)] {
        scheduler.clock.advance(seconds * 1_000);
        // The second start waits until the first run is closed.
        for _ in 0..3 {
            store.run_due(&driving).await.unwrap();
        }
        let info = scheduler.entry().await.info;
        assert_eq!((info.action_count, info.buffer_size), (count, 0));
        assert_eq!(info.running_workflows.len(), 1);
    }
    let info = scheduler.entry().await.info;
    let statuses = info.recent_actions.iter().map(|a| a.start_workflow_status);
    assert_eq!(
        statuses.collect::<Vec<_>>(),
        [
            WorkflowExecutionStatus::Terminated,
            WorkflowExecutionStatus::Running
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_update_checks_the_token_before_spending_a_due_action() {
    let mut scheduler = Scheduler::new(true).await;
    scheduler.through(19).await;
    let token = scheduler.describe().await.conflict_token;
    scheduler.clock.advance(500);
    scheduler
        .grpc
        .update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "update".into(),
            conflict_token: token.clone(),
            schedule: Some(schedule(None)),
            ..Default::default()
        }))
        .await
        .unwrap();
    scheduler.settle_starts().await;
    scheduler.assert_scheduled_start().await;
    let entry = scheduler.entry().await;
    assert_ne!(entry.conflict_token, token);
    assert!(!entry.state.limited_actions);
    assert_eq!(entry.info.update_time, Some(scheduler.clock.now()));
    let error = scheduler
        .grpc
        .update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "conflict".into(),
            conflict_token: token,
            schedule: Some(schedule(None)),
            ..Default::default()
        }))
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
}

impl Scheduler {
    async fn preview(&self) -> Vec<prost_types::Timestamp> {
        let described = self.describe().await.info.unwrap().future_action_times;
        let page = self
            .grpc
            .list_schedules(Request::new(ListSchedulesRequest {
                namespace: "default".into(),
                ..Default::default()
            }))
            .await
            .unwrap()
            .into_inner();
        let listed = &page.schedules[0].info.as_ref().unwrap().future_action_times;
        assert_eq!(listed, &described[..5]);
        described
    }
}

fn at(ms: i64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: EPOCH + ms / 1000,
        nanos: ((ms % 1000) * 1_000_000) as i32,
    }
}

#[tokio::test(start_paused = true)]
async fn describe_and_list_keep_a_jittered_start_until_its_tick_processes_it() {
    let mut scheduler = Scheduler::new(false).await;
    scheduler.through(15).await;
    let times = scheduler.preview().await;
    assert_eq!(times[0], at(19_389));
    scheduler.through(19).await;
    scheduler.clock.advance(500);
    assert_eq!(scheduler.preview().await, times);
    scheduler.through(20).await;
    assert_eq!(scheduler.preview().await[0], at(42_530));
}

#[tokio::test(start_paused = true)]
async fn paused_previews_stay_put_until_unpause_skips_the_elapsed_range() {
    let mut scheduler = Scheduler::new(false).await;
    scheduler.through(5).await;
    scheduler
        .patch(SchedulePatch {
            pause: "hold".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    let paused = scheduler.preview().await;
    scheduler.through(45).await;
    assert_eq!(scheduler.preview().await, paused);
    scheduler
        .patch(SchedulePatch {
            unpause: "resume".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    assert_eq!(scheduler.preview().await[0], at(71_546));
    assert_eq!(scheduler.entry().await.info.action_count, 0);
}

#[tokio::test(start_paused = true)]
async fn an_update_rebuilds_the_preview_and_keeps_only_times_at_or_after_it() {
    let mut scheduler = Scheduler::new(false).await;
    scheduler.through(15).await;
    scheduler.clock.advance(500);
    let mut replacement = definition(false);
    replacement.spec.as_mut().unwrap().interval[0]
        .interval
        .as_mut()
        .unwrap()
        .seconds = 10;
    scheduler
        .grpc
        .update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "update".into(),
            schedule: Some(replacement),
            ..Default::default()
        }))
        .await
        .unwrap();
    scheduler.settle_starts().await;
    let times = scheduler.preview().await;
    assert_eq!(times[0], at(19_389));
    assert_eq!(times[1].seconds / 10, (EPOCH + 20) / 10);
}

#[tokio::test(start_paused = true)]
async fn a_pause_does_not_charge_a_suppressed_start() {
    let scheduler = Scheduler::new(true).await;
    scheduler.clock.advance(19_500);
    scheduler.patch(pause()).await;
    scheduler.settle_starts().await;
    let entry = scheduler.entry().await;
    assert!(entry.state.paused);
    assert_eq!(entry.state.remaining_actions, 1);
    assert!(entry.info.recent_actions.is_empty());
}

// service/worker/scheduler/workflow.go:312-335,1003-1007,1390-1434 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn an_update_returns_before_its_due_starts_and_supplies_their_definition() {
    let mut old = overlapping(ScheduleOverlapPolicy::AllowAll);
    old.state = Some(ScheduleState {
        limited_actions: true,
        remaining_actions: 2,
        ..Default::default()
    });
    let scheduler = Scheduler::with(old).await;
    scheduler.clock.advance(75_000);
    let mut replacement = definition(true);
    replacement.state.as_mut().unwrap().remaining_actions = 7;
    replacement.policies.get_or_insert_default().overlap_policy =
        ScheduleOverlapPolicy::AllowAll as i32;
    let Some(schedule_action::Action::StartWorkflow(action)) =
        replacement.action.as_mut().unwrap().action.as_mut()
    else {
        panic!("missing workflow")
    };
    action.workflow_id = "replacement".into();
    let (started, release) = scheduler.store.hold_next_start();
    tokio::select! {
        biased;
        result = scheduler.grpc.update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "update".into(),
            schedule: Some(replacement),
            ..Default::default()
        })) => { result.unwrap(); }
        () = started.notified() => panic!("update waited for its own starts"),
    }
    started.notified().await;
    let changed = scheduler.entry().await;
    assert_eq!(workflow_id(&changed), "replacement");
    assert_eq!(changed.state.remaining_actions, 4);
    assert_eq!(changed.info.action_count, 0);
    release.notify_one();
    scheduler
        .patch(SchedulePatch {
            pause: "hold".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    let entry = scheduler.entry().await;
    assert_eq!(entry.state.remaining_actions, 4);
    assert!(entry.state.paused);
    assert_replaced_actions(&entry, "replacement");
}

#[tokio::test(start_paused = true)]
async fn a_pause_claims_the_buffered_release_before_deciding_skip() {
    let scheduler = running_before_due_time(true).await;
    // Keep the current wake in an empty backfill so completion and
    // pause are both ready for the next decision.
    let permits = scheduler.hold_search_permits().await;
    scheduler
        .patch(SchedulePatch {
            backfill_request: vec![
                tokeira_proto::public::temporal::api::schedule::v1::BackfillRequest {
                    start_time: Some(at(1_000)),
                    end_time: Some(at(2_000)),
                    ..Default::default()
                },
            ],
            ..Default::default()
        })
        .await;
    scheduler.store.wait_for_search().await;
    close_running(&scheduler).await;
    scheduler.clock.advance(300);
    let (started, release) = scheduler.store.hold_next_start();
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = started.notified() => panic!("pause waited for the released start"),
    }
    drop(permits);
    started.notified().await;
    let claimed = scheduler.entry().await;
    assert!(claimed.state.paused);
    assert_eq!(claimed.info.buffer_size, 0);
    assert!(claimed.info.running_workflows.is_empty());
    release.notify_one();
    scheduler.settle_starts().await;
    let info = scheduler.entry().await.info;
    assert_eq!(info.overlap_skipped, 1);
    assert_eq!(info.action_count, 2);
    assert_eq!(info.running_workflows.len(), 1);
    assert_eq!(
        info.recent_actions[1].schedule_time,
        info.create_time + Duration::SECOND
    );
}

#[tokio::test(start_paused = true)]
async fn a_buffer_one_trigger_follows_the_due_times_in_the_same_buffer() {
    let scheduler = Scheduler::with(overlapping(ScheduleOverlapPolicy::BufferOne)).await;
    scheduler.clock.advance(43_000);
    // Automatic times precede the manual trigger. BufferOne retains the
    // first waiting time (service/worker/scheduler/workflow.go:312-325,468-477
    // and service/worker/scheduler/buffer.go:70-77 @ v1.32.0).
    scheduler
        .patch(SchedulePatch {
            trigger_immediately: Some(Default::default()),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    let info = scheduler.entry().await.info;
    assert_eq!(info.buffer_size, 1);
    assert_eq!(
        info.buffered_actions[0].schedule_time,
        info.create_time + Duration::milliseconds(42_530)
    );
    assert_eq!(
        info.buffered_actions[0].nominal_time,
        info.create_time + Duration::seconds(40)
    );
    assert!(!info.buffered_actions[0].manual);
    assert_eq!(info.overlap_skipped, 1);
}

// service/worker/scheduler/workflow.go:363-368,1408-1434 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_hundred_due_starts_let_a_pause_through() {
    let mut every_second = overlapping(ScheduleOverlapPolicy::AllowAll);
    let spec = every_second.spec.as_mut().unwrap();
    spec.interval[0].interval.as_mut().unwrap().seconds = 1;
    spec.jitter = None;
    let scheduler = Scheduler::with(every_second).await;
    let (started, release) = scheduler.store.hold_next_start();
    scheduler.clock.advance(100_000);
    tokio::select! {
        biased;
        () = started.notified() => {}
        () = scheduler.settle_starts() => panic!("a look returned before the starts"),
    }
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = std::future::ready(()) => panic!("pause waited for the starts"),
    }
    let waiting = scheduler.entry().await;
    assert!(waiting.state.paused);
    assert_eq!(waiting.info.action_count, 0);
    release.notify_one();
    scheduler.settle_starts().await;
    assert!(scheduler.entry().await.state.paused);
    let info = scheduler.entry().await.info;
    assert_eq!(info.action_count, 100);
    assert!(info.running_workflows.is_empty());
    assert_eq!(
        info.recent_actions
            .iter()
            .map(|a| (a.schedule_time - info.create_time).whole_seconds())
            .collect::<Vec<_>>(),
        (91..=100).collect::<Vec<_>>()
    );
}

#[tokio::test(start_paused = true)]
async fn overlap_targets_the_run_that_was_still_starting_at_receipt() {
    for (policy, starts) in [
        (ScheduleOverlapPolicy::CancelOther, 1),
        (ScheduleOverlapPolicy::TerminateOther, 2),
    ] {
        let mut twice = overlapping(policy);
        twice.state = Some(ScheduleState {
            limited_actions: true,
            remaining_actions: 2,
            ..Default::default()
        });
        let scheduler = Scheduler::with(twice).await;
        let (started, release) = scheduler.store.hold_next_start();
        scheduler.clock.advance(19_500);
        scheduler.patch(SchedulePatch::default()).await;
        started.notified().await;
        scheduler.clock.advance(24_000);
        tokio::select! {
            biased;
            () = scheduler.patch(SchedulePatch::default()) => {}
            () = std::future::ready(()) => panic!("patch waited for the overlap target"),
        }
        assert_eq!(scheduler.entry().await.state.remaining_actions, 1);
        release.notify_one();
        scheduler.settle_starts().await;
        let entry = scheduler.entry().await;
        assert_eq!(entry.state.remaining_actions, 2 - starts);
        assert_eq!(entry.info.action_count, starts);
        assert_eq!(entry.info.running_workflows.len(), 1);
        let first = entry.info.recent_actions[0]
            .start_workflow_result
            .as_ref()
            .unwrap();
        assert_eq!(entry.info.running_workflows.contains(first), starts == 1);
    }
}

async fn missed_while_running(buffer: bool) -> Scheduler {
    let mut scheduler = Scheduler::with(short_catchup()).await;
    let trigger = || SchedulePatch {
        trigger_immediately: Some(TriggerImmediatelyRequest {
            overlap_policy: ScheduleOverlapPolicy::BufferOne as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    scheduler.patch(trigger()).await;
    scheduler.settle_starts().await;
    if buffer {
        scheduler.through(1).await;
        scheduler.patch(trigger()).await;
        scheduler.settle_starts().await;
        assert_eq!(scheduler.entry().await.info.buffer_size, 1);
    }
    scheduler
        .clock
        .advance(if buffer { 30_000 } else { 31_000 });
    scheduler.settle_starts().await;
    scheduler.last_tick = scheduler.clock.now();
    let running = scheduler.entry().await.info;
    assert_eq!(running.running_workflows.len(), 1);
    assert_eq!(running.missed_catchup_window, 1);
    scheduler.through(32).await;
    assert_eq!(scheduler.entry().await.info.missed_catchup_window, 1);
    terminate_workflows(
        &scheduler.runtime,
        &scheduler.entry().await.info.running_workflows,
        RequestContext::unattributed(scheduler.clock.now()),
    )
    .await;
    scheduler
}

#[tokio::test(start_paused = true)]
async fn a_watched_completion_recounts_a_miss_once_without_a_due_timer() {
    let mut scheduler = missed_while_running(true).await;
    scheduler.through(33).await;
    scheduler.settle_starts().await;
    assert_eq!(scheduler.entry().await.info.action_count, 2);
    assert_eq!(scheduler.entry().await.info.missed_catchup_window, 2);
    scheduler.through(34).await;
    assert_eq!(scheduler.entry().await.info.missed_catchup_window, 2);
}

#[tokio::test(start_paused = true)]
async fn describe_refresh_recounts_a_miss_after_returning_the_snapshot() {
    let mut scheduler = missed_while_running(false).await;
    let filtered = scheduler.describe().await.info.unwrap();
    assert!(filtered.running_workflows.is_empty());
    assert_eq!(filtered.missed_catchup_window, 1);
    // Nothing but the describe wakes a schedule that no start is waiting for.
    scheduler.store.settle().await;
    assert!(scheduler.entry().await.info.running_workflows.is_empty());
    assert_eq!(
        scheduler
            .describe()
            .await
            .info
            .unwrap()
            .missed_catchup_window,
        2
    );
    scheduler.through(34).await;
    assert_eq!(scheduler.entry().await.info.missed_catchup_window, 2);
}

#[tokio::test(start_paused = true)]
async fn a_watcher_and_refresh_share_one_wake_even_at_the_last_tick() {
    let scheduler = missed_while_running(true).await;
    assert!(
        scheduler
            .describe()
            .await
            .info
            .unwrap()
            .running_workflows
            .is_empty()
    );
    scheduler.settle_starts().await;
    assert_eq!(scheduler.entry().await.info.missed_catchup_window, 2);
}

impl Scheduler {
    async fn hold_search_permits(&self) -> Vec<tokio::sync::OwnedSemaphorePermit> {
        let mut permits = Vec::new();
        loop {
            tokio::select! {
                biased;
                permit = self.store.search_permit() => permits.push(permit),
                () = std::future::ready(()) => break,
            }
        }
        permits
    }

    async fn held() -> (Self, Arc<tokio::sync::Notify>) {
        let scheduler = Self::with(overlapping(ScheduleOverlapPolicy::AllowAll)).await;
        let (started, release) = scheduler.store.hold_next_start();
        scheduler.clock.advance(19_500);
        scheduler.patch(SchedulePatch::default()).await;
        started.notified().await;
        scheduler.clock.advance(55_500);
        (scheduler, release)
    }

    async fn update(
        &self,
        id: &str,
        token: Vec<u8>,
        policy: ScheduleOverlapPolicy,
    ) -> Result<(), tonic::Status> {
        let mut replacement = definition(false);
        replacement.spec.as_mut().unwrap().jitter = None;
        replacement.policies.get_or_insert_default().overlap_policy = policy as i32;
        let Some(schedule_action::Action::StartWorkflow(action)) =
            replacement.action.as_mut().unwrap().action.as_mut()
        else {
            panic!("missing workflow")
        };
        action.workflow_id = id.into();
        self.grpc
            .update_schedule(Request::new(UpdateScheduleRequest {
                namespace: "default".into(),
                schedule_id: ID.into(),
                request_id: id.into(),
                conflict_token: token,
                schedule: Some(replacement),
                ..Default::default()
            }))
            .await
            .map(|_| ())
    }
}

fn pause() -> SchedulePatch {
    SchedulePatch {
        pause: "hold".into(),
        ..Default::default()
    }
}

fn later(token: &[u8], changes: u64) -> Vec<u8> {
    let number = u64::from_be_bytes(token.try_into().unwrap());
    (number + changes).to_be_bytes().to_vec()
}

fn workflow_id(entry: &ScheduleEntry) -> &str {
    &entry.action.start_workflow.as_ref().unwrap().workflow_id.0
}

fn assert_replaced(entry: &ScheduleEntry, id: &str) {
    assert_eq!(workflow_id(entry), id);
    assert!(!entry.state.paused);
    assert_replaced_actions(entry, id);
}

fn assert_replaced_actions(entry: &ScheduleEntry, id: &str) {
    assert_eq!(entry.info.action_count, 3);
    let recent = &entry.info.recent_actions;
    assert_eq!(
        recent
            .iter()
            .map(|a| (a.schedule_time - entry.info.create_time).whole_milliseconds())
            .collect::<Vec<_>>(),
        [19_389, 42_530, 71_546]
    );
    assert!(recent[1..].iter().all(|a| {
        a.start_workflow_result
            .as_ref()
            .unwrap()
            .workflow_id
            .0
            .starts_with(id)
    }));
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Token {
    None,
    /// The one from before the pause.
    Published,
    /// The one that a describe shows right before the update.
    Shown,
}

// Whichever of a pause and an update came last decides, and a describe says so at once.
// v1.32.0 drains both channels before it handles either, and handles the pause first
// (service/worker/scheduler/workflow.go:779-787,841-844,995-1006,1088-1099 @ v1.32.0). So it
// stays paused after an update and a pause too if the update has a token, by dropping the
// update. An update that carries the token from before an accepted pause is refused here,
// where v1.32.0 answers success and may drop it later.
#[tokio::test(start_paused = true)]
async fn the_last_of_a_pause_and_a_replacement_decides() {
    for token in [Token::None, Token::Published, Token::Shown] {
        for pause_first in [false, true] {
            let (s, release) = Scheduler::held().await;
            let published = s.entry().await.conflict_token;
            if pause_first {
                s.patch(pause()).await;
                assert!(s.entry().await.state.paused);
            }
            let sent = match token {
                Token::None => vec![0; 8],
                Token::Published => published.clone(),
                Token::Shown => s.entry().await.conflict_token,
            };
            let updated = s
                .update("updated", sent, ScheduleOverlapPolicy::AllowAll)
                .await;
            if token == Token::Published && pause_first {
                assert_eq!(updated.unwrap_err().code(), Code::FailedPrecondition);
                assert_eq!(s.entry().await.conflict_token, later(&published, 1));
                release.notify_one();
                s.settle_starts().await;
                let entry = s.entry().await;
                assert!(entry.state.paused);
                assert_eq!(entry.info.action_count, 1);
                continue;
            }
            updated.unwrap();
            if !pause_first {
                s.patch(pause()).await;
            }
            let shown = s.entry().await;
            assert_eq!(shown.conflict_token, later(&published, 2));
            assert_eq!(shown.state.paused, !pause_first);
            assert_eq!(workflow_id(&shown), "updated");
            release.notify_one();
            s.settle_starts().await;
            let entry = s.entry().await;
            if pause_first {
                assert_replaced(&entry, "updated");
            } else {
                // The times that elapsed don't run, as after a pause alone.
                assert_eq!(entry.state, shown.state);
                assert_eq!(entry.action, shown.action);
                assert_eq!(entry.info.action_count, 1);
            }
            assert_eq!(entry.conflict_token, later(&published, 2));
        }
    }
}

// The workflow has one slot for an update, so of two that a wake finds only the last is
// applied (service/worker/scheduler/workflow.go:779-782,841-844,995-1012 @ v1.32.0). Tokeira
// refuses a second update that carries the token of the first, because accepting it would
// undo a change that its sender never saw.
#[tokio::test(start_paused = true)]
async fn a_second_replacement_needs_the_token_of_the_first_and_only_it_applies() {
    let (s, release) = Scheduler::held().await;
    let token = s.entry().await.conflict_token;
    s.update("first", token.clone(), ScheduleOverlapPolicy::Skip)
        .await
        .unwrap();
    let shown = s.entry().await;
    assert_eq!(shown.conflict_token, later(&token, 1));
    assert_eq!(workflow_id(&shown), "first");
    let error = s
        .update("wrong", token.clone(), ScheduleOverlapPolicy::Skip)
        .await
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    s.update(
        "last",
        shown.conflict_token,
        ScheduleOverlapPolicy::AllowAll,
    )
    .await
    .unwrap();
    assert_eq!(s.entry().await.conflict_token, later(&token, 2));
    release.notify_one();
    s.settle_starts().await;
    assert_replaced(&s.entry().await, "last");
    assert_eq!(s.entry().await.conflict_token, later(&token, 2));
}

// Each pause and unpause moves the token. Neither can split the elapsed range.
// service/worker/scheduler/workflow.go:312-325,508-517,1088-1099 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_pause_then_unpause_share_one_elapsed_range() {
    let (s, release) = Scheduler::held().await;
    let token = s.entry().await.conflict_token;
    s.patch(pause()).await;
    s.patch(SchedulePatch {
        unpause: "go".into(),
        ..Default::default()
    })
    .await;
    assert_eq!(s.entry().await.conflict_token, later(&token, 2));
    release.notify_one();
    s.settle_starts().await;
    let entry = s.entry().await;
    assert!(!entry.state.paused);
    assert_eq!(entry.state.notes, "go");
    assert_eq!(entry.info.action_count, 3);
    assert_eq!(entry.conflict_token, later(&token, 2));
}

// Unspecified policies resolve at the buffer decision. AllowAll starts
// leave the non-overlapping slot free for the next wake.
// service/worker/scheduler/buffer.go:47-76 and service/worker/scheduler/workflow.go:1462-1468 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_held_start_leaves_elapsed_times_for_the_new_overlap_policy() {
    let (s, release) = Scheduler::held().await;
    s.update("one", vec![], ScheduleOverlapPolicy::BufferOne)
        .await
        .unwrap();
    release.notify_one();
    s.settle_starts().await;
    let entry = s.entry().await;
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.running_workflows.len(), 1);
    assert!(
        entry.info.running_workflows[0]
            .workflow_id
            .0
            .starts_with("one")
    );
    assert_eq!(entry.info.buffer_size, 1);
    assert_eq!(
        entry.info.buffered_actions[0].schedule_time,
        entry.info.create_time + Duration::milliseconds(71_546)
    );
    assert_eq!(
        entry.info.buffered_actions[0].nominal_time,
        entry.info.create_time + Duration::seconds(70)
    );
}

// Retaining every accepted patch preserves the manual trigger across a
// second patch in the same wake. The pause suppresses automatic starts.
// service/worker/scheduler/workflow.go:465-477,751-758,784-787,841-844,1413-1419 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn a_trigger_survives_a_later_pause_in_the_same_wake() {
    let (s, release) = Scheduler::held().await;
    let trigger = s.clock.now();
    s.patch(SchedulePatch {
        trigger_immediately: Some(Default::default()),
        ..Default::default()
    })
    .await;
    s.clock.advance(250);
    s.patch(pause()).await;
    release.notify_one();
    s.settle_starts().await;
    let entry = s.entry().await;
    assert!(entry.state.paused);
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.recent_actions[1].schedule_time, trigger);
}

// service/frontend/workflow_handler.go:3730 and
// service/history/api/signalworkflow/api.go:45,88 @ v1.32.0
#[tokio::test(start_paused = true)]
async fn repeated_schedule_requests_succeed_and_change_nothing() {
    let scheduler = Scheduler::new(false).await;
    let trigger = SchedulePatch {
        trigger_immediately: Some(TriggerImmediatelyRequest {
            overlap_policy: ScheduleOverlapPolicy::AllowAll as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    let create = |request_id: &str| {
        scheduler
            .grpc
            .create_schedule(Request::new(CreateScheduleRequest {
                namespace: "default".into(),
                schedule_id: "twice".into(),
                request_id: request_id.into(),
                schedule: Some(definition(false)),
                initial_patch: Some(trigger.clone()),
                ..Default::default()
            }))
    };
    let read = async || {
        scheduler
            .store
            .describe(DEFAULT_NAMESPACE_ID, &ScheduleId("twice".into()))
            .await
            .unwrap()
    };
    let first = create("create").await.unwrap().into_inner();
    scheduler.settle_starts().await;
    assert_eq!(read().await.info.action_count, 1);
    let again = create("create").await.unwrap().into_inner();
    assert_eq!(again, first);
    let error = create("another").await.unwrap_err();
    assert_eq!(error.code(), Code::AlreadyExists);

    let patch = |request_id: &str| {
        scheduler
            .grpc
            .patch_schedule(Request::new(PatchScheduleRequest {
                namespace: "default".into(),
                schedule_id: "twice".into(),
                request_id: request_id.into(),
                patch: Some(trigger.clone()),
                ..Default::default()
            }))
    };
    for (request_id, starts) in [("patch", 2), ("patch", 2), ("", 3), ("", 4)] {
        scheduler.clock.advance(1000);
        patch(request_id).await.unwrap();
        scheduler.settle_starts().await;
        assert_eq!(
            read().await.info.action_count,
            starts,
            "after {request_id:?}"
        );
    }

    let token = read().await.conflict_token;
    let update = |request_id: &str| {
        let mut replacement = definition(false);
        replacement.state.as_mut().unwrap().notes = request_id.into();
        scheduler
            .grpc
            .update_schedule(Request::new(UpdateScheduleRequest {
                namespace: "default".into(),
                schedule_id: "twice".into(),
                request_id: request_id.into(),
                conflict_token: token.clone(),
                schedule: Some(replacement),
                ..Default::default()
            }))
    };
    update("update").await.unwrap();
    scheduler.settle_starts().await;
    let updated = read().await;
    assert_ne!(updated.conflict_token, token);
    update("update").await.unwrap();
    scheduler.settle_starts().await;
    assert_eq!(read().await.conflict_token, updated.conflict_token);
    // The ID of a refused update was never accepted.
    for _ in 0..2 {
        let error = update("late").await.unwrap_err();
        assert_eq!(error.code(), Code::FailedPrecondition);
        assert_eq!(read().await.state.notes, "update");
    }

    scheduler
        .grpc
        .delete_schedule(Request::new(DeleteScheduleRequest {
            namespace: "default".into(),
            schedule_id: "twice".into(),
            ..Default::default()
        }))
        .await
        .unwrap();
    assert_eq!(create("create").await.unwrap().into_inner(), first);
    patch("patch").await.unwrap();
    update("update").await.unwrap();
    // The deleted schedule accepted none of these.
    let error = update("late").await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
    let error = patch("new").await.unwrap_err();
    assert_eq!(
        (error.code(), error.message()),
        (Code::NotFound, "schedule not found")
    );
    let error = update("new").await.unwrap_err();
    assert_eq!(error.code(), Code::NotFound);
}

// Neither create nor update judges the priority. Every start does
// (service/frontend/workflow_handler.go:678,3929-3979 and
// service/worker/scheduler/workflow.go:1532 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_schedules_priority_is_described_and_reaches_its_runs() {
    let scheduler = Scheduler::new(false).await;
    let priority = |key| tokeira_proto::common::Priority {
        priority_key: key,
        fairness_key: "tenant".into(),
        fairness_weight: 2.5,
    };
    let with_priority = |key| {
        let mut replacement = definition(false);
        let Some(schedule_action::Action::StartWorkflow(action)) =
            replacement.action.as_mut().unwrap().action.as_mut()
        else {
            panic!("missing workflow")
        };
        action.priority = Some(priority(key));
        replacement
    };
    scheduler
        .grpc
        .create_schedule(Request::new(CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: "urgent".into(),
            request_id: "create".into(),
            schedule: Some(with_priority(-1)),
            ..Default::default()
        }))
        .await
        .unwrap();
    for (key, count) in [(-1, 0), (1, 1)] {
        scheduler
            .grpc
            .update_schedule(Request::new(UpdateScheduleRequest {
                namespace: "default".into(),
                schedule_id: ID.into(),
                request_id: key.to_string(),
                schedule: Some(with_priority(key)),
                ..Default::default()
            }))
            .await
            .unwrap();
        scheduler.settle_starts().await;
        let described = scheduler.describe().await.schedule.unwrap();
        let Some(schedule_action::Action::StartWorkflow(action)) = described.action.unwrap().action
        else {
            panic!("missing workflow")
        };
        assert_eq!(action.priority, Some(priority(key)));
        scheduler
            .patch(SchedulePatch {
                trigger_immediately: Some(TriggerImmediatelyRequest::default()),
                ..Default::default()
            })
            .await;
        scheduler.settle_starts().await;
        assert_eq!(scheduler.entry().await.info.action_count, count);
    }
    let run = scheduler.entry().await.info.running_workflows[0].run_key;
    let history =
        tokeira_storage::RunRepository::read_history(scheduler.runtime.repo().as_ref(), run, 0, 1)
            .await
            .unwrap();
    let tokeira_kernel::HistoryEventKind::WorkflowExecutionStartedV2 { priority, .. } =
        &history[0].kind
    else {
        panic!("the first event starts the run")
    };
    assert_eq!(priority.as_ref().unwrap().priority_key, 1);
    assert_eq!(priority.as_ref().unwrap().fairness_key, "tenant");
}

/// A paused schedule, which starts a workflow only when it is told to.
fn acting(change: impl FnOnce(&mut NewWorkflowExecutionInfo)) -> Schedule {
    let mut schedule = definition(false);
    schedule.state.as_mut().unwrap().paused = true;
    change(action_of(&mut schedule));
    schedule
}

fn action_of(schedule: &mut Schedule) -> &mut NewWorkflowExecutionInfo {
    let Some(schedule_action::Action::StartWorkflow(action)) =
        schedule.action.as_mut().unwrap().action.as_mut()
    else {
        panic!("missing workflow")
    };
    action
}

fn overriding(versioning_override: Option<VersioningOverride>) -> Schedule {
    acting(|action| action.versioning_override = versioning_override)
}

impl Scheduler {
    async fn described_action(&self) -> NewWorkflowExecutionInfo {
        action_of(&mut self.describe().await.schedule.unwrap()).clone()
    }

    async fn described_override(&self) -> Option<VersioningOverride> {
        self.described_action().await.versioning_override
    }

    async fn replace(&self, request_id: &str, schedule: Schedule) {
        self.try_replace(request_id, Some(schedule)).await.unwrap();
    }

    async fn try_replace(
        &self,
        request_id: &str,
        schedule: Option<Schedule>,
    ) -> Result<(), tonic::Status> {
        let request = UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: request_id.into(),
            schedule,
            ..Default::default()
        };
        let updated = self.grpc.update_schedule(Request::new(request)).await;
        updated.map(|_| ())
    }

    /// What a list shows of the only schedule.
    async fn listed(&self) -> ScheduleListInfo {
        let request = ListSchedulesRequest {
            namespace: "default".into(),
            ..Default::default()
        };
        let page = self.grpc.list_schedules(Request::new(request)).await;
        let mut schedules = page.unwrap().into_inner().schedules;
        assert_eq!(schedules.len(), 1);
        schedules.remove(0).info.unwrap()
    }

    async fn override_with(&self, request_id: &str, sent: Option<VersioningOverride>) {
        self.replace(request_id, overriding(sent)).await;
    }

    /// The same node after a restart. It knows of a schedule only what is stored.
    fn restarted(&self) -> Self {
        let store = Arc::new(ScheduleStore::new(
            self.runtime.repo(),
            "restarted",
            true,
            RuntimeShutdownHandle::new(),
        ));
        let mut service = self.service.clone();
        service.schedule_store = store.clone();
        Self {
            grpc: WorkflowServiceGrpc::new(service.clone()),
            service,
            runtime: self.runtime.clone(),
            store,
            clock: self.clock.clone(),
            last_tick: self.last_tick,
        }
    }
}

// Create and update fill in one thing, the kind of a queue without one. Describe returns the
// rest as it came, and tells what was left out from what was sent empty
// (common/tqid/task_queue_validator.go:87-98, service/frontend/workflow_handler.go:3929-3984
// and service/worker/scheduler/workflow.go:1152-1163 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_action_is_described_as_it_was_sent() {
    let bare = acting(|_| {});
    let odd = acting(|action| {
        action.task_queue = Some(TaskQueue {
            name: "queue".into(),
            kind: TaskQueueKind::Sticky as i32,
            normal_name: "normal".into(),
        });
        action.workflow_run_timeout = Some(prost_types::Duration {
            seconds: 1,
            nanos: 1_500_000_000,
        });
        action.workflow_id_reuse_policy = WorkflowIdReusePolicy::AllowDuplicate as i32;
        action.input = Some(Payloads::default());
        action.memo = Some(Memo {
            fields: [("cleared".to_owned(), Payload::default())].into(),
        });
        action.search_attributes = Some(SearchAttributes::default());
        action.retry_policy = Some(RetryPolicy {
            initial_interval: Some(prost_types::Duration::default()),
            backoff_coefficient: -1.5,
            maximum_attempts: -2,
            ..Default::default()
        });
    });
    let kept = |schedule: &Schedule| {
        let mut action = action_of(&mut schedule.clone()).clone();
        let queue = action.task_queue.as_mut().unwrap();
        if queue.kind == 0 {
            queue.kind = TaskQueueKind::Normal as i32;
        }
        action
    };
    let scheduler = Scheduler::with(odd.clone()).await;
    assert_eq!(scheduler.described_action().await, kept(&odd));
    for (request_id, sent) in [("bare", &bare), ("odd", &odd)] {
        scheduler.replace(request_id, sent.clone()).await;
        // First from the update that waits, then from the record it went into.
        assert_eq!(scheduler.described_action().await, kept(sent));
        scheduler.settle_starts().await;
        assert_eq!(scheduler.described_action().await, kept(sent));
        let restarted = scheduler.restarted();
        assert_eq!(restarted.described_action().await, kept(sent));
        // An action with nothing unusual adds nothing to what is stored.
        let stored = scheduler.record().await.definition.described;
        assert_eq!(stored.is_some(), request_id == "odd");
    }
}

// Create fills in a missing schedule and a missing spec, and checks an action only if there is
// one. Describe shows an empty message for each, and a list leaves the workflow type out
// (service/frontend/workflow_handler.go:3851-3862,3933-3935,6925-6927 and
// service/worker/scheduler/workflow.go:397-425,1196-1221 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_schedule_is_created_without_a_spec_or_an_action() {
    let empty = Some(ScheduleAction::default());
    for sent in [
        None,
        Some(Schedule::default()),
        Some(Schedule {
            action: empty.clone(),
            ..Default::default()
        }),
        Some(Schedule {
            action: None,
            ..definition(false)
        }),
    ] {
        let spec = sent.as_ref().and_then(|schedule| schedule.spec.clone());
        let scheduler = Scheduler::with(sent).await;
        for scheduler in [scheduler.restarted(), scheduler] {
            let described = scheduler.describe().await;
            let schedule = described.schedule.unwrap();
            assert_eq!(schedule.action, empty);
            assert_eq!(schedule.spec, Some(spec.clone().unwrap_or_default()));
            let times = described.info.unwrap().future_action_times;
            assert_eq!(times.is_empty(), spec.is_none());
            let listed = scheduler.listed().await;
            assert_eq!(listed.workflow_type, None);
            assert_eq!(listed.future_action_times.is_empty(), spec.is_none());
        }
    }
}

fn triggering(policy: ScheduleOverlapPolicy) -> SchedulePatch {
    SchedulePatch {
        trigger_immediately: Some(TriggerImmediatelyRequest {
            overlap_policy: policy as i32,
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn assert_nothing_started(scheduler: &Scheduler, token: &[u8]) {
    let described = scheduler.describe().await;
    assert_eq!(described.conflict_token, token);
    let state = described.schedule.unwrap().state.unwrap();
    assert_eq!(state.remaining_actions, 5);
    let info = described.info.unwrap();
    assert_eq!(info.future_action_times.len(), 5);
    let expected = ScheduleInfo {
        create_time: info.create_time,
        future_action_times: info.future_action_times.clone(),
        ..Default::default()
    };
    assert_eq!(info, expected);
    let record = scheduler.record().await;
    assert!(record.buffered_actions.is_empty() && record.backfills.is_empty());
}

// Whatever is due, triggered or backfilled goes into the buffer. Without an action a wake then
// empties the buffer and counts nothing. Only a create may leave the action out, so an update
// always brings one, and the times after it start as usual
// (service/worker/scheduler/workflow.go:1390-1394 and
// service/frontend/workflow_handler.go:4676-4681,6878-6891 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn a_schedule_starts_nothing_until_an_update_brings_an_action() {
    let mut complete = definition(true);
    complete.spec.as_mut().unwrap().jitter = None;
    complete.state.as_mut().unwrap().remaining_actions = 5;
    let actionless = Schedule {
        action: None,
        ..complete.clone()
    };
    let mut scheduler = Scheduler::with(actionless.clone()).await;
    let token = scheduler.describe().await.conflict_token;
    let at = |seconds| {
        Some(prost_types::Timestamp {
            seconds: EPOCH + seconds,
            nanos: 0,
        })
    };
    // Twenty times, of which one wake takes ten.
    let backfill = BackfillRequest {
        start_time: at(-600),
        end_time: at(0),
        overlap_policy: ScheduleOverlapPolicy::AllowAll as i32,
    };
    scheduler
        .patch(SchedulePatch {
            backfill_request: vec![backfill],
            ..triggering(ScheduleOverlapPolicy::Unspecified)
        })
        .await;
    // The times 10 and 40 seconds after the create pass.
    scheduler.through(45).await;
    scheduler
        .patch(triggering(ScheduleOverlapPolicy::AllowAll))
        .await;
    scheduler.settle_starts().await;
    assert_nothing_started(&scheduler, &token).await;

    for (request_id, sent) in [("nothing", None), ("no action", Some(actionless))] {
        let error = scheduler.try_replace(request_id, sent).await.unwrap_err();
        assert_eq!(
            (error.code(), error.message()),
            (
                Code::InvalidArgument,
                "Only StartWorkflow action is supported for schedules"
            )
        );
    }
    let mut scheduler = scheduler.restarted();
    assert_nothing_started(&scheduler, &token).await;

    scheduler.replace("action", complete.clone()).await;
    scheduler.settle_starts().await;
    assert_eq!(scheduler.entry().await.info.action_count, 0);
    scheduler.through(71).await;
    let info = scheduler.entry().await.info;
    assert_eq!(info.action_count, 1);
    let first = info.recent_actions[0].schedule_time;
    assert_eq!(first.unix_timestamp(), EPOCH + 70);
    let workflow_type = action_of(&mut complete).workflow_type.clone();
    assert_eq!(scheduler.listed().await.workflow_type, workflow_type);

    // An update may leave the spec out. Then only a trigger starts anything.
    complete.spec = None;
    scheduler.replace("no spec", complete).await;
    scheduler.through(140).await;
    let described = scheduler.describe().await;
    assert_eq!(
        described.schedule.unwrap().spec,
        Some(ScheduleSpec::default())
    );
    assert_eq!(described.info.unwrap().action_count, 1);
    scheduler
        .patch(triggering(ScheduleOverlapPolicy::AllowAll))
        .await;
    scheduler.settle_starts().await;
    assert_eq!(scheduler.entry().await.info.action_count, 2);
}

// Neither create nor update judges the retry policy. Every start fills in what it leaves out
// and then checks it, unless it allows a single attempt
// (service/frontend/workflow_handler.go:3929-3984 and
// common/retrypolicy/retry_policy.go:63-140 @ v1.32.0).
#[tokio::test(start_paused = true)]
async fn an_invalid_retry_policy_is_described_and_starts_nothing() {
    let policy = |backoff_coefficient, maximum_attempts| RetryPolicy {
        backoff_coefficient,
        maximum_attempts,
        ..Default::default()
    };
    // Seconds and nanoseconds with different signs are wrong whatever they add up to, except to
    // nothing, which is filled in first.
    let apart = |seconds, nanos, maximum_attempts| {
        let interval = Some(prost_types::Duration { seconds, nanos });
        [
            RetryPolicy {
                initial_interval: interval,
                ..policy(1.0, maximum_attempts)
            },
            RetryPolicy {
                maximum_interval: interval,
                ..policy(1.0, maximum_attempts)
            },
        ]
    };
    let [first, longest] = apart(500, -1, 0);
    let [first_back, longest_back] = apart(-1, 2_000_000_000, 0);
    let [first_nothing, longest_nothing] = apart(1, -1_000_000_000, 0);
    let [first_once, longest_once] = apart(500, -1, 1);
    let scheduler = Scheduler::with(acting(|_| {})).await;
    let mut started = 0;
    for (number, (sent, starts)) in [
        (policy(-1.0, 0), false),
        (policy(0.5, 0), false),
        (policy(0.0, -1), false),
        (policy(-1.0, 1), true),
        (policy(0.0, 0), true),
        (first, false),
        (longest, false),
        (first_back, false),
        (longest_back, false),
        (first_nothing, true),
        (longest_nothing, true),
        (first_once, true),
        (longest_once, true),
    ]
    .into_iter()
    .enumerate()
    {
        let mut schedule = acting(|action| action.retry_policy = Some(sent.clone()));
        schedule.policies.get_or_insert_default().overlap_policy =
            ScheduleOverlapPolicy::AllowAll as i32;
        scheduler.replace(&number.to_string(), schedule).await;
        scheduler.settle_starts().await;
        assert_eq!(
            scheduler.described_action().await.retry_policy,
            Some(sent.clone())
        );
        // Each run has its nominal second in its ID.
        scheduler.clock.advance(1000);
        scheduler
            .patch(SchedulePatch {
                trigger_immediately: Some(TriggerImmediatelyRequest::default()),
                ..Default::default()
            })
            .await;
        scheduler.settle_starts().await;
        started += i64::from(starts);
        assert_eq!(
            scheduler.entry().await.info.action_count,
            started,
            "{sent:?}"
        );
    }
}

// Nothing judges the override, so describe returns each one as it came, also those that no
// start would accept. Neither a list nor the start request has it
// (service/frontend/workflow_handler.go:3929-3984,4562-4570 and
// service/worker/scheduler/workflow.go:995-1010,1152-1159,1196-1221,1514-1533 @ v1.32.0).
#[tokio::test(start_paused = true)]
#[allow(deprecated)] // Clients can still send the older fields.
async fn a_versioning_override_is_described_as_it_came_and_no_run_starts_with_it() {
    const BUILD: &str = "build-of-the-override";
    let version = || {
        Some(deployment::WorkerDeploymentVersion {
            deployment_name: "workers".into(),
            build_id: BUILD.into(),
        })
    };
    let modern = |sent| VersioningOverride {
        r#override: Some(sent),
        ..Default::default()
    };
    let one_time = modern(Override::OneTime(OneTimeOverride {
        target_deployment_version: version(),
    }));
    let updates = [
        modern(Override::AutoUpgrade(true)),
        VersioningOverride::default(),
        VersioningOverride {
            behavior: VersioningBehavior::Pinned as i32,
            deployment: Some(deployment::Deployment {
                series_name: "workers".into(),
                build_id: BUILD.into(),
            }),
            pinned_version: format!("workers.{BUILD}"),
            r#override: None,
        },
        one_time.clone(),
    ];
    let pinned = modern(Override::Pinned(PinnedOverride {
        behavior: PinnedOverrideBehavior::Pinned as i32,
        version: version(),
    }));
    let scheduler = Scheduler::with(overriding(Some(pinned.clone()))).await;
    assert_eq!(scheduler.described_override().await, Some(pinned));
    for (number, sent) in updates.into_iter().enumerate() {
        scheduler
            .override_with(&number.to_string(), Some(sent.clone()))
            .await;
        // First from the update that waits, then from the record it went into.
        assert_eq!(scheduler.described_override().await, Some(sent.clone()));
        scheduler.settle_starts().await;
        assert_eq!(scheduler.described_override().await, Some(sent));
    }

    let scheduler = scheduler.restarted();
    assert_eq!(scheduler.described_override().await, Some(one_time.clone()));
    let page = scheduler
        .grpc
        .list_schedules(Request::new(ListSchedulesRequest {
            namespace: "default".into(),
            ..Default::default()
        }))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(page.schedules.len(), 1);
    let listed = prost::Message::encode_to_vec(&page);
    assert!(!listed.windows(BUILD.len()).any(|at| at == BUILD.as_bytes()));

    scheduler
        .patch(SchedulePatch {
            trigger_immediately: Some(TriggerImmediatelyRequest::default()),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    let run = scheduler.entry().await.info.running_workflows[0].run_key;
    let history =
        tokeira_storage::RunRepository::read_history(scheduler.runtime.repo().as_ref(), run, 0, 1)
            .await
            .unwrap();
    let tokeira_kernel::HistoryEventKind::WorkflowExecutionStartedV2 {
        versioning_info, ..
    } = &history[0].kind
    else {
        panic!("the first event starts the run")
    };
    assert_eq!(*versioning_info, None);
    assert_eq!(scheduler.described_override().await, Some(one_time));

    // An update replaces the whole action, so one without an override removes it.
    scheduler.override_with("none", None).await;
    assert_eq!(scheduler.described_override().await, None);
    scheduler.settle_starts().await;
    assert_eq!(scheduler.described_override().await, None);
    assert_eq!(scheduler.record().await.definition.described, None);
}
