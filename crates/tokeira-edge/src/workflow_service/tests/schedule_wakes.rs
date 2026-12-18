//! Exercise timer and signal ordering through the RPCs with the same clock
//! driving the one-second schedule ticks and the requests between them.

use std::sync::Arc;

use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
#[cfg(feature = "test-support")]
use tokeira_proto::public::temporal::api::schedule::v1::schedule_action;
use tokeira_proto::{
    enums::ScheduleOverlapPolicy,
    public::temporal::api::schedule::v1::{
        Schedule, SchedulePatch, ScheduleState, TriggerImmediatelyRequest,
    },
    workflowservice::{
        CreateScheduleRequest, DescribeScheduleRequest, PatchScheduleRequest,
        UpdateScheduleRequest, workflow_service_server::WorkflowService as _,
    },
};
#[cfg(feature = "test-support")]
use tokeira_runtime::{ScheduleEngineConfig, run_schedule_engine};
use tokeira_runtime::{
    ScheduleEntry, ScheduleId, ScheduleStore, TokeiraRuntime, evaluate_all_schedules,
    reconcile_running_workflows, terminate_workflows,
};
use tokeira_storage::InMemoryStore;
use tokeira_types::{DEFAULT_NAMESPACE_ID, RequestContext};
use tonic::{Code, Request};

use super::retry_defaults_tests::{TestClock, fixture, schedule};
use crate::grpc::workflow_service::WorkflowServiceGrpc;

const ID: &str = "jittered";
const EPOCH: i64 = 1_700_000_000;

struct Scheduler {
    grpc: WorkflowServiceGrpc,
    patch_actions_finished: Arc<tokio::sync::Notify>,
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

impl Scheduler {
    async fn new(limited: bool) -> Self {
        let (service, runtime, clock) = fixture().await;
        clock.advance(EPOCH * 1000);
        let last_tick = clock.now();
        let store = service.schedule_store();
        let patch_actions_finished = Arc::clone(&service.patch_actions_finished);
        let grpc = WorkflowServiceGrpc::new(service);
        grpc.create_schedule(Request::new(CreateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "create".into(),
            schedule: Some(definition(limited)),
            ..Default::default()
        }))
        .await
        .unwrap();
        Self {
            grpc,
            patch_actions_finished,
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
            evaluate_all_schedules(&self.store, &self.runtime, self.last_tick, next).await;
            self.last_tick = next;
        }
    }

    async fn patch(&self, patch: SchedulePatch) {
        self.grpc
            .patch_schedule(Request::new(PatchScheduleRequest {
                namespace: "default".into(),
                schedule_id: ID.into(),
                request_id: "patch".into(),
                patch: Some(patch),
                ..Default::default()
            }))
            .await
            .unwrap();
    }

    fn entry(&self) -> ScheduleEntry {
        self.store
            .describe(DEFAULT_NAMESPACE_ID, &ScheduleId(ID.into()))
            .unwrap()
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

    async fn settle_starts(&self) {
        reconcile_running_workflows(&self.store, &self.runtime).await;
    }

    fn assert_scheduled_start(&self) {
        let entry = self.entry();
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

async fn finished_run(buffer: bool) -> Scheduler {
    let mut scheduler = Scheduler::new(false).await;
    let trigger = || SchedulePatch {
        trigger_immediately: Some(TriggerImmediatelyRequest {
            overlap_policy: ScheduleOverlapPolicy::BufferOne as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    scheduler.patch(trigger()).await;
    if buffer {
        scheduler.through(1).await;
        scheduler.patch(trigger()).await;
        assert_eq!(scheduler.entry().info.buffer_size, 1);
    }
    scheduler.through(19).await;
    scheduler.clock.advance(200);
    let running = scheduler.entry().info.running_workflows;
    assert_eq!(running.len(), 1);
    terminate_workflows(
        &scheduler.runtime,
        &running,
        RequestContext::unattributed(scheduler.clock.now()),
    )
    .await;
    scheduler
}

#[tokio::test(start_paused = true)]
async fn skip_refreshes_a_run_that_finished_between_the_tick_and_the_patch() {
    let scheduler = finished_run(false).await;
    scheduler.clock.advance(300);
    scheduler
        .patch(SchedulePatch {
            pause: "hold".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    let entry = scheduler.entry();
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.overlap_skipped, 0);
    assert_eq!(entry.info.running_workflows.len(), 1);
    assert_eq!(
        entry.info.recent_actions[1].schedule_time,
        entry.info.create_time + Duration::milliseconds(19_389)
    );
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_patch_passes_a_held_buffered_start_and_skip_sees_its_outcome() {
    let scheduler = finished_run(true).await;
    let (started, release) = scheduler.store.hold_next_start();
    tokio::select! {
        biased;
        () = evaluate_all_schedules(&scheduler.store, &scheduler.runtime,
            scheduler.last_tick, scheduler.clock.now()) => {}
        () = started.notified() => panic!("tick waited for a buffered start"),
    }
    started.notified().await;
    assert!(scheduler.entry().info.running_workflows.is_empty());
    scheduler.clock.advance(300);
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = std::future::ready(()) => panic!("patch waited for the buffered start"),
    }
    assert!(scheduler.entry().state.paused);
    release.notify_one();
    scheduler.settle_starts().await;
    let entry = scheduler.entry();
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.running_workflows.len(), 1);
    assert_eq!(entry.info.overlap_skipped, 1);
    assert_eq!(
        entry.info.recent_actions[1].schedule_time,
        entry.info.create_time + Duration::SECOND
    );
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn cancelling_an_update_after_charging_keeps_the_run_tracked() {
    let mut scheduler = Scheduler::new(true).await;
    scheduler.through(19).await;
    scheduler.clock.advance(500);
    let mut permits = Vec::new();
    loop {
        tokio::select! {
            biased;
            permit = scheduler.store.search_permit() => permits.push(permit),
            () = std::future::ready(()) => break,
        }
    }
    let (started, release) = scheduler.store.hold_next_start();
    {
        let mut update = std::pin::pin!(scheduler.grpc.update_schedule(Request::new(
            UpdateScheduleRequest {
                namespace: "default".into(),
                schedule_id: ID.into(),
                request_id: "update".into(),
                schedule: Some(definition(true)),
                ..Default::default()
            }
        )));
        tokio::select! {
            biased;
            _ = &mut update => panic!("jitter search passed the held permits"),
            () = std::future::ready(()) => {}
        }
        let charged = scheduler.entry();
        assert_eq!(charged.state.remaining_actions, 0);
        assert!(charged.info.recent_actions.is_empty());
        assert!(charged.info.update_time.is_none());
        tokio::select! {
            biased;
            () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
            () = std::future::ready(()) => panic!("pause waited for another change's search permit"),
        }
        assert!(scheduler.entry().state.paused);
    }
    started.notified().await;
    release.notify_one();
    drop(permits);
    scheduler
        .patch(SchedulePatch {
            pause: "hold".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    scheduler.assert_scheduled_start();
    let entry = scheduler.entry();
    assert!(entry.state.paused);
    let run = entry.info.recent_actions[0]
        .start_workflow_result
        .as_ref()
        .unwrap();
    assert_eq!(
        entry.info.running_workflows.as_slice(),
        std::slice::from_ref(run)
    );
}

#[tokio::test(start_paused = true)]
async fn a_pause_after_the_due_time_preserves_the_earlier_start() {
    let mut scheduler = Scheduler::new(false).await;
    scheduler.through(19).await;
    scheduler.clock.advance(500);
    scheduler
        .patch(SchedulePatch {
            pause: "hold".into(),
            ..Default::default()
        })
        .await;
    assert!(scheduler.entry().state.paused);
    scheduler.settle_starts().await;
    scheduler.assert_scheduled_start();
    scheduler.through(20).await;
    scheduler.assert_scheduled_start();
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
    scheduler.patch_actions_finished.notified().await;
    scheduler.assert_scheduled_start();
    assert_eq!(scheduler.entry().info.overlap_skipped, 1);
    scheduler.through(20).await;
    assert_eq!(scheduler.entry().info.overlap_skipped, 1);
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn engine_shutdown_abandons_a_trigger_waiting_for_a_held_start() {
    let scheduler = Scheduler::new(false).await;
    let (started, _release) = scheduler.store.hold_next_start();
    scheduler.clock.advance(19_500);
    scheduler
        .patch(SchedulePatch {
            trigger_immediately: Some(Default::default()),
            ..Default::default()
        })
        .await;
    started.notified().await;
    let cancel = tokio_util::sync::CancellationToken::new();
    let engine = run_schedule_engine(
        scheduler.store.clone(),
        scheduler.runtime.clone(),
        ScheduleEngineConfig::default(),
        cancel.clone(),
    );
    cancel.cancel();
    engine.await.unwrap();
    scheduler.patch_actions_finished.notified().await;
    assert_eq!(scheduler.entry().info.action_count, 0);
}

#[tokio::test(start_paused = true)]
async fn a_due_start_spends_the_last_action_before_an_update_checks_its_token() {
    let mut scheduler = Scheduler::new(true).await;
    scheduler.through(19).await;
    let token = scheduler.describe().await.conflict_token;
    scheduler.clock.advance(500);
    let error = scheduler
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
        .unwrap_err();
    assert_eq!(error.code(), Code::FailedPrecondition);
    scheduler.settle_starts().await;
    scheduler.assert_scheduled_start();
    let entry = scheduler.entry();
    assert_ne!(entry.conflict_token, token);
    assert_eq!(entry.state.remaining_actions, 0);
    assert!(entry.info.update_time.is_none());
}

impl Scheduler {
    async fn preview(&self) -> Vec<prost_types::Timestamp> {
        let described = self.describe().await.info.unwrap().future_action_times;
        let page = self
            .grpc
            .list_schedules(Request::new(
                tokeira_proto::workflowservice::ListSchedulesRequest {
                    namespace: "default".into(),
                    ..Default::default()
                },
            ))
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
    let paused = scheduler.preview().await;
    scheduler.through(45).await;
    assert_eq!(scheduler.preview().await, paused);
    scheduler
        .patch(SchedulePatch {
            unpause: "resume".into(),
            ..Default::default()
        })
        .await;
    assert_eq!(scheduler.preview().await[0], at(71_546));
    assert_eq!(scheduler.entry().info.action_count, 0);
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
    let times = scheduler.preview().await;
    assert_eq!(times[0], at(19_389));
    assert_eq!(times[1].seconds / 10, (EPOCH + 20) / 10);
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_pause_returns_with_its_due_start_claimed_before_the_permit() {
    let mut scheduler = Scheduler::new(true).await;
    scheduler.through(19).await;
    scheduler.clock.advance(500);
    let (started, release) = scheduler.store.hold_next_start();
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = started.notified() => panic!("pause waited for its own start"),
    }
    started.notified().await;
    let claimed = scheduler.entry();
    assert!(claimed.state.paused);
    assert_eq!(claimed.state.remaining_actions, 0);
    assert!(claimed.info.recent_actions.is_empty());
    release.notify_one();
    scheduler
        .patch(SchedulePatch {
            unpause: "resume".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    scheduler.assert_scheduled_start();
    assert_eq!(scheduler.entry().info.running_workflows.len(), 1);
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn an_update_returns_before_its_due_starts_and_preserves_their_definition() {
    let scheduler = Scheduler::new(false).await;
    let mut old = scheduler.entry();
    old.policies.overlap_policy = tokeira_runtime::OverlapPolicy::AllowAll;
    old.state.limited_actions = true;
    old.state.remaining_actions = 2;
    scheduler
        .store
        .replace(old, false, scheduler.clock.now())
        .unwrap();
    scheduler.clock.advance(75_000);
    let mut replacement = definition(true);
    replacement.state.as_mut().unwrap().remaining_actions = 7;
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
    let changed = scheduler.entry();
    assert_eq!(changed.action.start_workflow.workflow_id.0, "replacement");
    assert_eq!(changed.state.remaining_actions, 7);
    assert_eq!(changed.info.action_count, 0);
    release.notify_one();
    scheduler
        .patch(SchedulePatch {
            pause: "hold".into(),
            ..Default::default()
        })
        .await;
    scheduler.settle_starts().await;
    let entry = scheduler.entry();
    assert_eq!(entry.state.remaining_actions, 7);
    assert_eq!(entry.info.action_count, 2);
    assert_eq!(entry.info.running_workflows.len(), 2);
    assert!(
        entry
            .info
            .running_workflows
            .iter()
            .all(|run| run.workflow_id.0.starts_with("scheduled"))
    );
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_pause_claims_the_buffered_release_before_deciding_skip() {
    let scheduler = finished_run(true).await;
    scheduler.clock.advance(300);
    let (started, release) = scheduler.store.hold_next_start();
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = started.notified() => panic!("pause waited for the released start"),
    }
    started.notified().await;
    let claimed = scheduler.entry();
    assert!(claimed.state.paused);
    assert_eq!(claimed.info.buffer_size, 0);
    assert!(claimed.info.running_workflows.is_empty());
    release.notify_one();
    scheduler.settle_starts().await;
    let info = scheduler.entry().info;
    assert_eq!(info.overlap_skipped, 1);
    assert_eq!(info.action_count, 2);
    assert_eq!(info.running_workflows.len(), 1);
    assert_eq!(
        info.recent_actions[1].schedule_time,
        info.create_time + Duration::SECOND
    );
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_later_pause_returns_while_the_first_patch_start_is_held_and_starts_stay_in_order() {
    let scheduler = Scheduler::new(false).await;
    let mut old = scheduler.entry();
    old.policies.overlap_policy = tokeira_runtime::OverlapPolicy::AllowAll;
    scheduler
        .store
        .replace(old, false, scheduler.clock.now())
        .unwrap();
    let (started, release) = scheduler.store.hold_next_start();
    scheduler.clock.advance(19_500);
    scheduler.patch(SchedulePatch::default()).await;
    started.notified().await;
    scheduler.clock.advance(55_500);
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = std::future::ready(()) => panic!("pause waited for the earlier patch's start"),
    }
    assert!(scheduler.entry().state.paused);
    assert_eq!(scheduler.entry().info.action_count, 0);
    let mut replacement = definition(true);
    replacement.spec.as_mut().unwrap().jitter = None;
    tokio::select! {
        biased;
        result = scheduler.grpc.update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "update".into(),
            schedule: Some(replacement),
            ..Default::default()
        })) => { result.unwrap(); }
        () = std::future::ready(()) => panic!("update waited for the earlier patch's start"),
    }
    assert!(!scheduler.entry().state.paused);
    release.notify_one();
    scheduler.settle_starts().await;
    let info = scheduler.entry().info;
    assert_eq!(scheduler.entry().state.remaining_actions, 1);
    assert_eq!(info.action_count, 3);
    assert_eq!(info.running_workflows.len(), 3);
    assert_eq!(
        info.recent_actions
            .iter()
            .map(|a| (a.schedule_time - info.create_time).whole_milliseconds())
            .collect::<Vec<_>>(),
        [19_389, 42_530, 71_546]
    );
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_tick_with_a_hundred_due_starts_returns_and_lets_a_pause_through() {
    let scheduler = Scheduler::new(false).await;
    let mut old = scheduler.entry();
    old.policies.overlap_policy = tokeira_runtime::OverlapPolicy::AllowAll;
    old.spec.intervals[0].interval = Duration::SECOND;
    old.spec.jitter = None;
    scheduler
        .store
        .replace(old, false, scheduler.clock.now())
        .unwrap();
    let (started, release) = scheduler.store.hold_next_start();
    scheduler.clock.advance(100_000);
    tokio::select! {
        biased;
        () = evaluate_all_schedules(&scheduler.store, &scheduler.runtime, scheduler.last_tick, scheduler.clock.now()) => {}
        () = started.notified() => panic!("tick waited for a namespace permit"),
    }
    started.notified().await;
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = std::future::ready(()) => panic!("pause waited for the tick's starts"),
    }
    assert!(scheduler.entry().state.paused);
    assert_eq!(scheduler.entry().info.action_count, 0);
    release.notify_one();
    scheduler.settle_starts().await;
    let info = scheduler.entry().info;
    assert_eq!(info.action_count, 100);
    assert_eq!(info.running_workflows.len(), 100);
    assert_eq!(
        info.recent_actions
            .iter()
            .map(|a| (a.schedule_time - info.create_time).whole_seconds())
            .collect::<Vec<_>>(),
        (91..=100).collect::<Vec<_>>()
    );
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn overlap_targets_the_run_that_was_still_starting_at_receipt() {
    for (policy, starts) in [
        (tokeira_runtime::OverlapPolicy::CancelOther, 1),
        (tokeira_runtime::OverlapPolicy::TerminateOther, 2),
    ] {
        let scheduler = Scheduler::new(true).await;
        let mut old = scheduler.entry();
        old.policies.overlap_policy = policy;
        old.state.remaining_actions = 2;
        scheduler
            .store
            .replace(old, false, scheduler.clock.now())
            .unwrap();
        let (started, release) = scheduler.store.hold_next_start();
        scheduler.clock.advance(19_500);
        scheduler.patch(SchedulePatch::default()).await;
        started.notified().await;
        scheduler.clock.advance(24_000);
        tokio::select! {
            biased;
            () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
            () = std::future::ready(()) => panic!("pause waited for the overlap target"),
        }
        assert_eq!(scheduler.entry().state.remaining_actions, 2 - starts);
        release.notify_one();
        scheduler.settle_starts().await;
        let entry = scheduler.entry();
        assert_eq!(entry.state.remaining_actions, 2 - starts);
        assert_eq!(entry.info.action_count, starts);
        assert_eq!(entry.info.running_workflows.len(), (starts - 1) as usize);
        let first = entry.info.recent_actions[0]
            .start_workflow_result
            .as_ref()
            .unwrap();
        assert!(!entry.info.running_workflows.contains(first));
    }
}

async fn missed_while_running(buffer: bool) -> Scheduler {
    let mut scheduler = Scheduler::new(false).await;
    let mut entry = scheduler.entry();
    entry.policies.catchup_window = Duration::seconds(10);
    scheduler
        .store
        .replace(entry, false, scheduler.clock.now())
        .unwrap();
    let trigger = || SchedulePatch {
        trigger_immediately: Some(TriggerImmediatelyRequest {
            overlap_policy: ScheduleOverlapPolicy::BufferOne as i32,
            ..Default::default()
        }),
        ..Default::default()
    };
    scheduler.patch(trigger()).await;
    if buffer {
        scheduler.through(1).await;
        scheduler.patch(trigger()).await;
        assert_eq!(scheduler.entry().info.buffer_size, 1);
    }
    scheduler
        .clock
        .advance(if buffer { 30_000 } else { 31_000 });
    evaluate_all_schedules(
        &scheduler.store,
        &scheduler.runtime,
        scheduler.last_tick,
        scheduler.clock.now(),
    )
    .await;
    scheduler.last_tick = scheduler.clock.now();
    let running = scheduler.entry().info;
    assert_eq!(running.running_workflows.len(), 1);
    assert_eq!(running.missed_catchup_window, 1);
    scheduler.through(32).await;
    assert_eq!(scheduler.entry().info.missed_catchup_window, 1);
    terminate_workflows(
        &scheduler.runtime,
        &scheduler.entry().info.running_workflows,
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
    assert_eq!(scheduler.entry().info.action_count, 2);
    assert_eq!(scheduler.entry().info.missed_catchup_window, 2);
    scheduler.through(34).await;
    assert_eq!(scheduler.entry().info.missed_catchup_window, 2);
}

#[tokio::test(start_paused = true)]
async fn describe_refresh_recounts_a_miss_after_returning_the_snapshot() {
    let mut scheduler = missed_while_running(false).await;
    let filtered = scheduler.describe().await.info.unwrap();
    assert!(filtered.running_workflows.is_empty());
    assert_eq!(filtered.missed_catchup_window, 1);
    scheduler.through(33).await;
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
    assert_eq!(scheduler.entry().info.missed_catchup_window, 2);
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
    evaluate_all_schedules(
        &scheduler.store,
        &scheduler.runtime,
        scheduler.last_tick,
        scheduler.clock.now(),
    )
    .await;
    scheduler.settle_starts().await;
    assert_eq!(scheduler.entry().info.missed_catchup_window, 2);
}
