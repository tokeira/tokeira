//! Exercise timer and signal ordering through the RPCs with the same clock
//! driving the one-second schedule ticks and the requests between them.

use std::sync::Arc;

use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_proto::{
    enums::ScheduleOverlapPolicy,
    public::temporal::api::schedule::v1::{
        Schedule, SchedulePatch, ScheduleState, TriggerImmediatelyRequest, schedule_action,
    },
    workflowservice::{
        CreateScheduleRequest, DeleteScheduleRequest, DescribeScheduleRequest,
        PatchScheduleRequest, UpdateScheduleRequest, workflow_service_server::WorkflowService as _,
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
            evaluate_all_schedules(&self.store, &self.runtime, next).await;
            self.last_tick = next;
            self.settle_starts().await;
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
        assert_eq!(scheduler.entry().info.buffer_size, 1);
    }
    scheduler.through(19).await;
    scheduler.clock.advance(200);
    scheduler
}

async fn close_running(scheduler: &Scheduler) {
    let running = scheduler.entry().info.running_workflows;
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
    let scheduler = running_before_due_time(true).await;
    let (started, release) = scheduler.store.hold_next_start();
    close_running(&scheduler).await;
    started.notified().await;
    // A tick that finds the watcher busy yields once for its retry.
    // The paused clock advances to the timeout only if the tick blocks.
    tokio::time::timeout(
        std::time::Duration::from_secs(1),
        evaluate_all_schedules(&scheduler.store, &scheduler.runtime, scheduler.clock.now()),
    )
    .await
    .expect("tick waited for a buffered start");
    assert!(scheduler.entry().info.running_workflows.is_empty());
    scheduler.clock.advance(300);
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = std::future::ready(()) => panic!("patch waited for the buffered start"),
    }
    assert!(!scheduler.entry().state.paused);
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

// Waiting for the replacement calendar cannot reorder an accepted patch
// ahead of the automatic times or give it a superseded action.
// service/worker/scheduler/workflow.go:312-335,363-368,1390-1434 @ v1.32.0
#[cfg(feature = "test-support")]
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
    scheduler.store.wait_for_executor_search().await;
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
    assert!(scheduler.entry().info.update_time.is_none());
    assert_eq!(scheduler.entry().info.action_count, 0);
    drop(permits);
    scheduler.settle_starts().await;
    let info = scheduler.entry().info;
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
    assert!(scheduler.entry().state.paused);
    assert_eq!(scheduler.entry().info.action_count, 0);
    scheduler.through(20).await;
    assert_eq!(scheduler.entry().info.action_count, 0);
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
    scheduler.assert_scheduled_start();
    assert_eq!(scheduler.entry().info.overlap_skipped, 1);
    scheduler.through(20).await;
    assert_eq!(scheduler.entry().info.overlap_skipped, 1);
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_held_start_and_waiting_trigger_record_their_success_time() {
    let scheduler = Scheduler::new(false).await;
    let mut entry = scheduler.entry();
    entry.policies.catchup_window = Duration::seconds(10);
    scheduler
        .store
        .replace(entry, false, scheduler.clock.now())
        .unwrap();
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
    assert!(scheduler.entry().info.recent_actions.is_empty());
    release.notify_one();
    scheduler.settle_starts().await;
    let info = scheduler.entry().info;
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

#[cfg(feature = "test-support")]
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
    assert_eq!(scheduler.entry().info.action_count, 0);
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
    scheduler.assert_scheduled_start();
    let entry = scheduler.entry();
    assert_ne!(entry.conflict_token, token);
    assert!(!entry.state.limited_actions);
    assert_eq!(entry.info.update_time, Some(scheduler.clock.now()));
    // The old token drops this one. Only a describe shows that.
    scheduler
        .grpc
        .update_schedule(Request::new(UpdateScheduleRequest {
            namespace: "default".into(),
            schedule_id: ID.into(),
            request_id: "conflict".into(),
            conflict_token: token,
            schedule: Some(definition(true)),
            ..Default::default()
        }))
        .await
        .unwrap();
    scheduler.settle_starts().await;
    let after = scheduler.entry();
    assert_eq!(after.conflict_token, entry.conflict_token);
    assert_eq!((after.spec, after.state), (entry.spec, entry.state));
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
    scheduler.settle_starts().await;
    let times = scheduler.preview().await;
    assert_eq!(times[0], at(19_389));
    assert_eq!(times[1].seconds / 10, (EPOCH + 20) / 10);
}

#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_pause_does_not_charge_a_suppressed_start() {
    let scheduler = Scheduler::new(true).await;
    scheduler.clock.advance(19_500);
    scheduler.patch(pause()).await;
    scheduler.settle_starts().await;
    let entry = scheduler.entry();
    assert!(entry.state.paused);
    assert_eq!(entry.state.remaining_actions, 1);
    assert!(entry.info.recent_actions.is_empty());
}

// service/worker/scheduler/workflow.go:312-335,1003-1007,1390-1434 @ v1.32.0
#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn an_update_returns_before_its_due_starts_and_supplies_their_definition() {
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
    let changed = scheduler.entry();
    assert_eq!(changed.action.start_workflow.workflow_id.0, "replacement");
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
    let entry = scheduler.entry();
    assert_eq!(entry.state.remaining_actions, 4);
    assert!(entry.state.paused);
    assert_replaced_actions(&entry, "replacement");
}

#[cfg(feature = "test-support")]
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
    scheduler.store.wait_for_executor_search().await;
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
async fn a_buffer_one_trigger_follows_the_due_times_in_the_same_buffer() {
    let scheduler = Scheduler::new(false).await;
    let mut old = scheduler.entry();
    old.policies.overlap_policy = tokeira_runtime::OverlapPolicy::BufferOne;
    scheduler
        .store
        .replace(old, false, scheduler.clock.now())
        .unwrap();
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
    let info = scheduler.entry().info;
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
        () = evaluate_all_schedules(&scheduler.store, &scheduler.runtime, scheduler.clock.now()) => {}
        () = started.notified() => panic!("tick waited for a namespace permit"),
    }
    started.notified().await;
    tokio::select! {
        biased;
        () = scheduler.patch(SchedulePatch { pause: "hold".into(), ..Default::default() }) => {}
        () = std::future::ready(()) => panic!("pause waited for the tick's starts"),
    }
    assert!(!scheduler.entry().state.paused);
    assert_eq!(scheduler.entry().info.action_count, 0);
    release.notify_one();
    scheduler.settle_starts().await;
    assert!(scheduler.entry().state.paused);
    let info = scheduler.entry().info;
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
            () = scheduler.patch(SchedulePatch::default()) => {}
            () = std::future::ready(()) => panic!("patch waited for the overlap target"),
        }
        assert_eq!(scheduler.entry().state.remaining_actions, 1);
        release.notify_one();
        scheduler.settle_starts().await;
        let entry = scheduler.entry();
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
    scheduler.settle_starts().await;
    if buffer {
        scheduler.through(1).await;
        scheduler.patch(trigger()).await;
        scheduler.settle_starts().await;
        assert_eq!(scheduler.entry().info.buffer_size, 1);
    }
    scheduler
        .clock
        .advance(if buffer { 30_000 } else { 31_000 });
    evaluate_all_schedules(&scheduler.store, &scheduler.runtime, scheduler.clock.now()).await;
    scheduler.settle_starts().await;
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
    #[cfg(feature = "test-support")]
    {
        scheduler.entry().wait_for_executor().await;
        assert!(scheduler.entry().info.running_workflows.is_empty());
    }
    #[cfg(not(feature = "test-support"))]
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
    evaluate_all_schedules(&scheduler.store, &scheduler.runtime, scheduler.clock.now()).await;
    scheduler.settle_starts().await;
    assert_eq!(scheduler.entry().info.missed_catchup_window, 2);
}

#[cfg(feature = "test-support")]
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
        let scheduler = Self::new(false).await;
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

#[cfg(feature = "test-support")]
fn pause() -> SchedulePatch {
    SchedulePatch {
        pause: "hold".into(),
        ..Default::default()
    }
}

#[cfg(feature = "test-support")]
fn assert_replaced(entry: &ScheduleEntry, id: &str) {
    assert_eq!(entry.action.start_workflow.workflow_id.0, id);
    assert!(!entry.state.paused);
    assert_replaced_actions(entry, id);
}

#[cfg(feature = "test-support")]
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

// Both channels drain before processSignals. An accepted update survives
// the pause's token advance even when it arrived first.
// service/worker/scheduler/workflow.go:779-787,841-844,995-1006,1088-1099 @ v1.32.0
#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_ready_pause_precedes_the_replacement_in_either_receipt_order() {
    for checked in [false, true] {
        for pause_first in [false, true] {
            let (s, release) = Scheduler::held().await;
            let published = s.entry().conflict_token;
            let token = if checked {
                published.clone()
            } else {
                vec![0; 8]
            };
            if pause_first {
                s.patch(pause()).await;
            }
            s.update("updated", token, ScheduleOverlapPolicy::AllowAll)
                .await
                .unwrap();
            if !pause_first {
                s.patch(pause()).await;
            }
            assert_eq!(s.entry().conflict_token, published);
            assert!(!s.entry().state.paused);
            release.notify_one();
            s.settle_starts().await;
            assert_replaced(&s.entry(), "updated");
        }
    }
}

// The workflow has one full-update slot. Tokeira compares each token at
// receipt with the published one, so an update that is dropped never takes the
// slot from one that isn't.
// service/worker/scheduler/workflow.go:779-782,841-844,995-1012,1311-1316 @ v1.32.0
#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn two_replacements_share_the_published_token_and_only_the_last_applies() {
    let (s, release) = Scheduler::held().await;
    let token = s.entry().conflict_token;
    s.update("first", token.clone(), ScheduleOverlapPolicy::Skip)
        .await
        .unwrap();
    s.update("last", token.clone(), ScheduleOverlapPolicy::AllowAll)
        .await
        .unwrap();
    let number = u64::from_be_bytes(token.clone().try_into().unwrap());
    let next = (number + 1).to_be_bytes().to_vec();
    s.update("wrong", next.clone(), ScheduleOverlapPolicy::Skip)
        .await
        .unwrap();
    assert_eq!(s.entry().conflict_token, token);
    release.notify_one();
    s.settle_starts().await;
    assert_replaced(&s.entry(), "last");
    assert_eq!(s.entry().conflict_token, next);
}

// Each pause and unpause moves the token. Neither can split the elapsed range.
// service/worker/scheduler/workflow.go:312-325,508-517,1088-1099 @ v1.32.0
#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_pause_then_unpause_share_one_elapsed_range() {
    let (s, release) = Scheduler::held().await;
    let token = s.entry().conflict_token;
    s.patch(pause()).await;
    s.patch(SchedulePatch {
        unpause: "go".into(),
        ..Default::default()
    })
    .await;
    assert_eq!(s.entry().conflict_token, token);
    release.notify_one();
    s.settle_starts().await;
    let entry = s.entry();
    assert!(!entry.state.paused);
    assert_eq!(entry.state.notes, "go");
    assert_eq!(entry.info.action_count, 3);
    assert_eq!(
        u64::from_be_bytes(entry.conflict_token.try_into().unwrap()),
        u64::from_be_bytes(token.try_into().unwrap()) + 2
    );
}

// Unspecified policies resolve at the buffer decision. AllowAll starts
// leave the non-overlapping slot free for the next wake.
// service/worker/scheduler/buffer.go:47-76 and service/worker/scheduler/workflow.go:1462-1468 @ v1.32.0
#[cfg(feature = "test-support")]
#[tokio::test(start_paused = true)]
async fn a_held_start_leaves_elapsed_times_for_the_new_overlap_policy() {
    let (s, release) = Scheduler::held().await;
    s.update("one", vec![], ScheduleOverlapPolicy::BufferOne)
        .await
        .unwrap();
    release.notify_one();
    s.settle_starts().await;
    let entry = s.entry();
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
#[cfg(feature = "test-support")]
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
    let entry = s.entry();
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
    let read = || {
        scheduler
            .store
            .describe(DEFAULT_NAMESPACE_ID, &ScheduleId("twice".into()))
            .unwrap()
    };
    let first = create("create").await.unwrap().into_inner();
    scheduler.settle_starts().await;
    assert_eq!(read().info.action_count, 1);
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
        assert_eq!(read().info.action_count, starts, "after {request_id:?}");
    }

    let token = read().conflict_token;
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
    let updated = read();
    assert_ne!(updated.conflict_token, token);
    update("update").await.unwrap();
    scheduler.settle_starts().await;
    assert_eq!(read().conflict_token, updated.conflict_token);
    for _ in 0..2 {
        update("late").await.unwrap();
        scheduler.settle_starts().await;
        assert_eq!(read().state.notes, "update");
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
    update("late").await.unwrap();
    // The deleted schedule accepted neither of these.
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
        assert_eq!(scheduler.entry().info.action_count, count);
    }
    let run = scheduler.entry().info.running_workflows[0].run_key;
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
