//! The idle check off the engine's tick, the removal it makes, and the
//! bookkeeping the tick leaves alone.

use super::*;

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

// One schedule whose idle check searches cannot hold up another schedule's
// action: its search waits on the blocking pool while the next tick fires
// the other schedule, and its removal follows when the search ends.
#[tokio::test]
async fn a_slow_idle_check_holds_up_no_other_schedule() {
    let probe = Arc::new(SearchGate::closed());
    let store = Arc::new(ScheduleStore::with_search_gate(Arc::clone(&probe)));
    let slow = never("slow");
    let (namespace_id, slow_id) = keys(&slow);
    store.create(slow).expect("create slow");
    let mut due = sample_entry("due");
    due.namespace_id = namespace_id;
    due.info = ScheduleInfo::new(day(8) - Duration::minutes(1));
    let due_id = due.schedule_id.clone();
    store.create(due).expect("create due");
    let mut runtime = Arc::new(clocked_runtime(Arc::new(FixedClock(
        day(8) + Duration::minutes(1),
    ))));

    let first = day(8) + Duration::seconds(1);
    tick_and_settle(&store, &runtime, first - Duration::seconds(1), first).await;
    let arrived = Arc::clone(&probe);
    tokio::task::spawn_blocking(move || arrived.wait_for_arrivals(1))
        .await
        .expect("wait for the slow check");

    let second = day(8) + Duration::minutes(1);
    tick_and_settle(&store, &runtime, second - Duration::seconds(1), second).await;
    let fired = store.describe(namespace_id, &due_id).expect("due stays");
    assert_eq!(fired.info.action_count, 1);
    assert!(store.describe(namespace_id, &slow_id).is_ok());
    assert_eq!(probe.counts(), (1, 0));

    probe.open();
    store.background_searches_settled().await;
    assert_eq!(
        store.describe(namespace_id, &slow_id),
        Err(ScheduleError::NotFound)
    );
    assert!(store.describe(namespace_id, &due_id).is_ok());
    assert_eq!(probe.counts(), (1, 1));
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

// A removal judged on a copy is made only if nothing that could keep the
// schedule changed after the copy, and only once.
#[test]
fn a_removal_judged_before_a_change_leaves_the_schedule() {
    let store = ScheduleStore::new();
    let entry = never("judged");
    let (namespace_id, schedule_id) = keys(&entry);
    let token = store.create(entry).expect("create");
    let now = day(8);
    let judged = store.describe(namespace_id, &schedule_id).expect("judge");
    assert!(retention_expired(&judged, now));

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
    assert!(!remove_unchanged(&store.schedules, &judged));

    let acted = store.describe(namespace_id, &schedule_id).expect("acted");
    store
        .update(namespace_id, &schedule_id, &token, |_| {})
        .expect("update");
    assert!(!remove_unchanged(&store.schedules, &acted));

    let updated = store.describe(namespace_id, &schedule_id).expect("updated");
    store.delete(namespace_id, &schedule_id).expect("delete");
    let mut recreated = never("judged");
    recreated.namespace_id = namespace_id;
    recreated.info = ScheduleInfo::new(day(1));
    store.create(recreated).expect("recreate");
    let mut stale = updated;
    stale.conflict_token = encode_token(1);
    assert!(!remove_unchanged(&store.schedules, &stale));

    let current = store.describe(namespace_id, &schedule_id).expect("current");
    assert!(remove_unchanged(&store.schedules, &current));
    assert!(!remove_unchanged(&store.schedules, &current));
}

// While every scheduled workflow still runs, the engine writes nothing to
// the schedule.
#[tokio::test]
async fn reconciling_running_workflows_writes_nothing_while_they_run() {
    let store = Arc::new(ScheduleStore::new());
    let entry = sample_entry("running");
    let (namespace_id, schedule_id) = keys(&entry);
    store.create(entry).expect("create");
    let mut runtime = Arc::new(make_runtime(Arc::new(InMemoryStore::default())));
    trigger_schedule_action(
        &store,
        &runtime,
        namespace_id,
        &schedule_id,
        day(0),
        day(0),
        true,
    )
    .await
    .expect("trigger");
    let started = store.describe(namespace_id, &schedule_id).expect("started");
    assert_eq!(started.info.running_workflows.len(), 1);

    let records = search::probe::RECORDS.get();
    reconcile_running_workflows(&store, &runtime).await;
    assert_eq!(search::probe::RECORDS.get(), records);
    assert_eq!(
        store
            .describe(namespace_id, &schedule_id)
            .expect("still running"),
        started
    );
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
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
    let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));
    let start = |manual| {
        trigger_schedule_action(
            &store,
            &runtime,
            namespace_id,
            &schedule_id,
            day(1),
            day(1),
            manual,
        )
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
    shutdown(&mut runtime).await;
}
