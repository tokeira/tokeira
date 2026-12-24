//! The search that finds a schedule idle, the removal that follows, and the
//! record that a pass with nothing to do leaves alone.

use tokeira_clock::Clock;
use tokeira_storage::{
    RecordWrite,
    schedule::{ScheduleRecord, ScheduleRepository},
};

use super::*;
use crate::test_clock::TestClock;

/// A spec that matches no time before 2100, so only a search to the last
/// calendar year can say the schedule is idle.
fn never(id: &str) -> ScheduleEntry {
    let mut entry = sample_entry(id);
    entry.spec = ScheduleSpec {
        structured_calendars: vec![StructuredCalendarSpec {
            second: vec![Range {
                start: 0,
                end: 0,
                step: 1,
            }],
            minute: vec![Range {
                start: 0,
                end: 0,
                step: 1,
            }],
            hour: vec![Range {
                start: 12,
                end: 12,
                step: 1,
            }],
            day_of_month: vec![Range {
                start: 30,
                end: 30,
                step: 1,
            }],
            month: vec![Range {
                start: 2,
                end: 2,
                step: 1,
            }],
            year: Vec::new(),
            day_of_week: vec![Range {
                start: 0,
                end: 6,
                step: 1,
            }],
            comment: String::new(),
        }],
        ..Default::default()
    };
    entry
}

/// Hold the search for the next time of `slow` on the blocking pool while the time of
/// another schedule comes, and see that this one starts its run on time, although its own
/// next search waits as well. Returns what is left of `slow`.
pub(super) async fn hold_up_no_other_schedule(
    slow: ScheduleEntry,
) -> Result<ScheduleEntry, ScheduleError> {
    let gate = Arc::new(SearchGate::closed());
    let clock = Arc::new(TestClock::new());
    let store = ScheduleStore::with_clock_and_search_gate(clock.clone(), Arc::clone(&gate));
    let runtime = clocked_runtime(clock.clone());
    let (namespace_id, slow_id) = keys(&slow);
    store.create(slow).expect("create slow");
    let mut due = sample_entry("due");
    due.namespace_id = namespace_id;
    due.info = ScheduleInfo::new(clock.now());
    let due_id = due.schedule_id.clone();
    store.create(due).expect("create due");

    evaluate_all_schedules(&store, &runtime, clock.now()).await;
    let arrived = Arc::clone(&gate);
    tokio::task::spawn_blocking(move || arrived.wait_for_arrivals(2))
        .await
        .expect("both search for their next time");
    let (started, release) = store.hold_next_start();
    // The first whole minute comes after 40 s. A longer step would miss a renewal.
    for _ in 0..8 {
        tokio::time::advance(StdDuration::from_secs(5)).await;
    }
    started.notified().await;
    release.notify_one();
    assert!(store.describe(namespace_id, &slow_id).is_ok());
    assert_eq!(gate.counts().1, 0);

    gate.open();
    store.settle().await;
    let fired = store.describe(namespace_id, &due_id).expect("due stays");
    assert_eq!(fired.info.action_count, 1);
    let left = store.describe(namespace_id, &slow_id);
    finish(&store, runtime).await;
    left
}

#[tokio::test(start_paused = true)]
async fn a_slow_idle_check_holds_up_no_other_schedule() {
    let mut slow = never("slow");
    slow.info = ScheduleInfo::new(TestClock::new().now() - Duration::days(8));
    let left = hold_up_no_other_schedule(slow).await;
    assert_eq!(left, Err(ScheduleError::NotFound));
}

// A removal is judged on what was read. It is made only if nothing has changed since,
// and only once.
#[test]
fn a_removal_judged_before_a_change_leaves_the_schedule() {
    let store = ScheduleStore::new();
    let entry = never("judged");
    let (namespace_id, schedule_id) = keys(&entry);
    let key = (namespace_id, schedule_id.clone());
    let token = store.create(entry).expect("create");
    let removed = |judged: &tokeira_storage::schedule::StoredSchedule| {
        let version = judged.version();
        let removal = store
            .repository
            .delete_schedule(&judged.name, Some(&version));
        fixture::now(removal).expect("delete")
    };
    let judged = store.load(&key).expect("judge");

    store
        .record(namespace_id, &schedule_id, |current| {
            current.info.recent_actions.push(ScheduleActionResult {
                schedule_time: day(1),
                actual_time: day(1),
                start_workflow_result: None,
                start_workflow_status: WorkflowExecutionStatus::Running,
            });
        })
        .expect("act");
    assert_eq!(removed(&judged), RecordWrite::Conflict);

    let acted = store.load(&key).expect("acted");
    store
        .update(namespace_id, &schedule_id, &token, |_| {})
        .expect("update");
    assert_eq!(removed(&acted), RecordWrite::Conflict);

    let mut updated = store.load(&key).expect("updated");
    store.delete(namespace_id, &schedule_id).expect("delete");
    let mut recreated = never("judged");
    recreated.namespace_id = namespace_id;
    recreated.info = ScheduleInfo::new(day(1));
    store.create(recreated).expect("recreate");
    let current = store.load(&key).expect("current");
    updated.head.version = current.head.version;
    assert_eq!(removed(&updated), RecordWrite::Conflict);

    assert_eq!(removed(&current), RecordWrite::Applied(()));
    assert_eq!(removed(&current), RecordWrite::NotFound);
}

// While every scheduled workflow still runs, a refresh leaves the schedule as
// it was.
#[tokio::test]
async fn reconciling_running_workflows_changes_nothing_while_they_run() {
    let store = Arc::new(ScheduleStore::new());
    let entry = sample_entry("running");
    let (namespace_id, schedule_id) = keys(&entry);
    store.create(entry).expect("create");
    let runtime = make_runtime(Arc::new(InMemoryStore::default()));
    trigger_schedule_action(&store, &runtime, namespace_id, &schedule_id, day(0), true)
        .await
        .expect("trigger");
    let started = store.describe(namespace_id, &schedule_id).expect("started");
    assert_eq!(started.info.running_workflows.len(), 1);

    let key = (namespace_id, schedule_id.clone());
    let before = store.load(&key).expect("before");
    reconcile_running_workflows(&store, &runtime).await;
    let after = store.load(&key).expect("after");
    // The refresh itself is noted as done.
    let expected = ScheduleRecord {
        applied: after.record.applied,
        ..before.record
    };
    assert_eq!(after.record, expected);
    assert_eq!(after.listing, before.listing);
    let mut running = store
        .describe(namespace_id, &schedule_id)
        .expect("still running");
    running.info.applied = started.info.applied;
    assert_eq!(running, started);
    finish(&store, runtime).await;
}

// A scheduled start that fails uses one of the remaining actions and moves
// the token, and records nothing else; a manual one that fails changes
// nothing (`service/worker/scheduler/workflow.go:751-773, 1414-1430
// @ v1.32.0`).
#[tokio::test]
async fn a_failed_scheduled_start_uses_an_action_and_records_nothing() {
    let store = ScheduleStore::new();
    let mut entry = sample_entry("limited");
    entry.state.limited_actions = true;
    entry.state.remaining_actions = 3;
    let (namespace_id, schedule_id) = keys(&entry);
    let created = store.create(entry).expect("create");
    let runtime = make_runtime(Arc::new(InMemoryStore::default()));
    let start = |manual| {
        trigger_schedule_action(&store, &runtime, namespace_id, &schedule_id, day(1), manual)
    };

    start(false).await.expect("start");
    let started = store.describe(namespace_id, &schedule_id).expect("started");
    assert_eq!(started.state.remaining_actions, 2);
    assert_ne!(started.conflict_token, created);

    // The same nominal time gives the same workflow ID, which still runs.
    start(false).await.expect("refused start");
    let refused = store.describe(namespace_id, &schedule_id).expect("refused");
    assert_eq!(refused.state.remaining_actions, 1);
    assert_ne!(refused.conflict_token, started.conflict_token);
    assert_eq!(refused.info.action_count, 1);
    assert_eq!(refused.info.recent_actions, started.info.recent_actions);
    assert_eq!(
        refused.info.running_workflows,
        started.info.running_workflows
    );

    start(true).await.expect("refused manual start");
    assert_eq!(
        store.describe(namespace_id, &schedule_id).expect("manual"),
        refused
    );
    finish(&store, runtime).await;
}
