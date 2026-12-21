//! The tick's own window and the look-ahead that finds the rest of a run on
//! the blocking pool for specs with exclusions. Both paths must deliver a
//! jittered start on the tick that reaches it.

use super::*;
use crate::{
    schedule::search::{look_ahead, probe, search_window},
    test_clock::TestClock,
};
use tokeira_clock::Clock;

const START: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;

fn every(start: i32, end: i32) -> Vec<Range> {
    vec![Range {
        start,
        end,
        step: 1,
    }]
}

fn calendar(day_of_month: Vec<Range>, month: Vec<Range>) -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        second: every(0, 59),
        minute: every(0, 59),
        hour: every(0, 23),
        day_of_month,
        month,
        year: Vec::new(),
        day_of_week: every(0, 6),
        comment: String::new(),
    }
}

/// Fires every `seconds` seconds except on the days of January in
/// `excluded_days`.
fn excluding(id: &str, seconds: i64, excluded_days: (i32, i32)) -> ScheduleEntry {
    let mut entry = sample_entry(id);
    entry.spec.intervals[0].interval = Duration::seconds(seconds);
    entry.spec.exclude_calendars = vec![calendar(
        every(excluded_days.0, excluded_days.1),
        every(1, 1),
    )];
    entry
}

/// A spec with an exclusion and a calendar that matches no time before 2100,
/// so its next time is found only by a walk to the last calendar year.
fn never_with_exclusion(id: &str, created: OffsetDateTime) -> ScheduleEntry {
    let mut entry = sample_entry(id);
    entry.spec.intervals.clear();
    entry.spec.structured_calendars = vec![calendar(every(30, 30), every(2, 2))];
    entry.spec.exclude_calendars = vec![calendar(every(1, 1), every(1, 1))];
    entry.info = ScheduleInfo::new(created);
    entry
}

// Walking a run a window at a time, carrying the excluded count, and then
// looking ahead from the last window gives what one search gives: the same
// times, the same next time, the same warnings and the same hard stop.
#[test]
fn windows_and_the_look_ahead_answer_as_one_search() {
    let limits = Limits { warn: 3, max: 6 };
    let at = |second: i64| START + Duration::seconds(second);
    for (excluded, cuts) in [
        ((2, 4), vec![1, 2, 3, 4, 10]),
        ((2, 6), vec![3, 5]),
        ((2, 7), vec![2, 4, 6, 7]),
        ((2, 7), vec![9]),
        ((5, 5), vec![1, 5, 6]),
    ] {
        let mut entry = sample_entry("windows");
        entry.spec.intervals[0].interval = Duration::seconds(1);
        let mut seconds = calendar(every(1, 31), every(1, 12));
        seconds.second = every(excluded.0, excluded.1);
        entry.spec.exclude_calendars = vec![seconds];
        let end = at(*cuts.last().expect("a cut"));
        let whole = search(
            &entry.spec,
            START,
            end,
            &entry.jitter_seed(),
            usize::MAX,
            limits,
        );

        let mut times: Vec<Occurrence> = Vec::new();
        let mut warnings: Vec<Option<OffsetDateTime>> = Vec::new();
        let mut from = START;
        let mut carried = 0;
        let mut stopped = false;
        for &cut in &cuts {
            let window = search_window(
                &entry.spec,
                (from, at(cut)),
                &entry.jitter_seed(),
                limits,
                carried,
                None,
                Keep::All,
            );
            times.extend(&window.times);
            warnings.extend(&window.warnings);
            if window.exceeded {
                stopped = true;
                break;
            }
            assert!(window.unfinished, "{excluded:?} {cut}");
            assert_eq!(window.next, None);
            carried = window.excluded;
            from = at(cut) + Duration::nanoseconds(1);
        }
        let next = if stopped {
            None
        } else {
            let ahead = look_ahead(&entry.spec, end, &entry.jitter_seed(), limits, carried);
            assert!(ahead.times.is_empty());
            assert!(!ahead.unfinished);
            warnings.extend(&ahead.warnings);
            stopped = ahead.exceeded;
            ahead.next
        };
        assert_eq!(times, whole.times, "{excluded:?} {cuts:?}");
        assert_eq!(next, whole.next, "{excluded:?} {cuts:?}");
        assert_eq!(warnings, whole.warnings, "{excluded:?} {cuts:?}");
        assert_eq!(stopped, whole.exceeded, "{excluded:?} {cuts:?}");
    }
}

// The tick walks only its own window, even for a spec whose next time only a
// walk to 2100 can find; that walk waits on the blocking pool while the next
// tick fires another schedule's action, and the run's stop follows when it
// ends.
#[tokio::test]
async fn a_look_ahead_to_2100_holds_up_no_due_action() {
    let gate = Arc::new(SearchGate::closed());
    let store = Arc::new(ScheduleStore::with_search_gate(Arc::clone(&gate)));
    let first = day(8) + Duration::seconds(1);
    let slow = never_with_exclusion("slow", first - Duration::seconds(1));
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

    let steps = probe::STEPS.get();
    tick_and_settle(&store, &runtime, first - Duration::seconds(1), first).await;
    assert!(
        probe::STEPS.get() - steps <= 4,
        "{}",
        probe::STEPS.get() - steps
    );
    let arrived = Arc::clone(&gate);
    tokio::task::spawn_blocking(move || arrived.wait_for_arrivals(1))
        .await
        .expect("wait for the look-ahead");

    let second = day(8) + Duration::minutes(1);
    tick_and_settle(&store, &runtime, second - Duration::seconds(1), second).await;
    let fired = store.describe(namespace_id, &due_id).expect("due stays");
    assert_eq!(fired.info.action_count, 1);
    assert!(matches!(
        store
            .describe(namespace_id, &slow_id)
            .expect("slow")
            .info
            .search
            .wakeup,
        Wakeup::Ahead { .. }
    ));
    assert_eq!(gate.counts(), (1, 0));

    gate.open();
    store.background_searches_settled().await;
    assert_eq!(
        store
            .describe(namespace_id, &slow_id)
            .expect("slow stays")
            .info
            .search
            .wakeup,
        Wakeup::Exhausted
    );
    assert_eq!(gate.counts(), (1, 1));
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

#[tokio::test]
async fn a_delayed_paused_tick_keeps_the_jittered_time_after_its_window() {
    let gate = Arc::new(SearchGate::closed());
    let store = ScheduleStore::with_search_gate(Arc::clone(&gate));
    let mut entry = excluding("jittered", 30, (2, 2));
    entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    entry.spec.jitter = Some(Duration::seconds(1));
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let pause = |paused| {
        store
            .update(namespace, &id, &[], |e| e.state.paused = paused)
            .unwrap()
    };
    let first = START + Duration::seconds(1);
    let delayed = START + Duration::seconds(60);
    let due = delayed + Duration::milliseconds(84);
    assert!(store.due_times(&read(), START, first).is_empty());
    assert!(store.due_times(&pause(true), first, delayed).is_empty());
    let wakeup = read().info.search.wakeup;
    let times = store.due_times(&pause(false), delayed, due);
    gate.open();
    store.background_searches_settled().await;
    assert_eq!(
        wakeup,
        Wakeup::At(Occurrence {
            nominal: delayed,
            scheduled: due
        })
    );
    assert_eq!(times, [due]);
}

#[test]
fn paused_window_keeps_only_the_preview_but_walks_as_far_as_an_active_window() {
    let at = |second| START + Duration::seconds(second);
    for held in [0, 4, SCHEDULE_DESCRIBE_ACTION_COUNT] {
        for jitter in [None, Some(Duration::seconds(1))] {
            let mut entry = excluding("jittered", 1, (1, 1));
            entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
            entry.spec.exclude_calendars[0].second = every(41, 44);
            entry.spec.jitter = jitter;
            let seed = entry.jitter_seed();
            let action = |second| apply_jitter(at(second), jitter, &seed);
            entry.info.search.preview_prefix = (1..=held as i64).map(action).collect();
            entry.info.search.wakeup = Wakeup::At(Occurrence {
                nominal: at(held as i64 + 1),
                scheduled: action(held as i64 + 1),
            });
            let now = if jitter.is_some() { at(60) } else { at(43) };
            let (_, full) = entry.window(now, Wake::Timer);
            assert!(full.times.len() > SCHEDULE_DESCRIBE_ACTION_COUNT);

            entry.state.paused = true;
            let (wakeup, mut bounded) = entry.window(now, Wake::Timer);
            let room = SCHEDULE_DESCRIBE_ACTION_COUNT - held;
            assert_eq!(bounded.times.len(), room);
            assert_eq!(bounded.times, full.times[..room]);
            assert_eq!(bounded.first_nominal, full.first_nominal);
            assert_eq!(bounded.warnings, full.warnings);
            assert_eq!(bounded.exceeded, full.exceeded);
            assert_eq!(bounded.unfinished, full.unfinished);
            assert_eq!(bounded.excluded, full.excluded);
            assert_eq!(bounded.next, full.next);
            if jitter.is_some() {
                assert_eq!(wakeup, Wakeup::At(full.next.expect("pending jitter")));
            } else {
                assert_eq!(full.excluded, 3);
                assert_eq!(
                    wakeup,
                    Wakeup::Ahead {
                        from: now,
                        through: now,
                        excluded: 0
                    }
                );
            }
            entry.advance_processed(now, &mut bounded, Wake::Timer);
            assert!(bounded.times.is_empty());
            assert_eq!(entry.info.missed_catchup_window, 0);
            let expected: Vec<_> = (1..=SCHEDULE_DESCRIBE_ACTION_COUNT as i64)
                .map(action)
                .collect();
            assert_eq!(entry.info.search.preview_prefix, expected);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn each_jittered_start_fires_once_on_the_first_tick_that_reaches_it() {
    for (exclusions, stay_paused) in [(false, false), (true, false), (false, true)] {
        let clock = Arc::new(TestClock::new());
        let mut runtime = Arc::new(clocked_runtime(clock.clone()));
        let store = Arc::new(ScheduleStore::new());
        let mut entry = excluding("jittered", 30, (2, 2));
        if !exclusions {
            entry.spec.exclude_calendars.clear();
        }
        entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        entry.spec.jitter = Some(Duration::seconds(10));
        entry.policies.overlap_policy = OverlapPolicy::AllowAll;
        let start = clock.now();
        entry.info = ScheduleInfo::new(start);
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        // Go's UTC MarshalBinary and farm.Fingerprint32 for this seed
        // (service/worker/scheduler/spec.go:388-406 and
        // service/worker/scheduler/workflow.go:1579-1584 @ v1.32.0).
        let expected: Vec<_> = [(10, 19_389), (40, 42_530), (70, 71_546), (100, 109_300)]
            .into_iter()
            .filter(|&(_, ms)| !stay_paused || ms != 42_530)
            .map(|(raw, ms)| {
                (
                    start + Duration::seconds(raw),
                    start + Duration::milliseconds(ms),
                )
            })
            .collect();
        for second in 0..120 {
            let last = clock.now();
            let resume = if stay_paused { 43 } else { 41 };
            if second == 15 || second == 40 || second == resume {
                tokio::time::advance(StdDuration::from_millis(500)).await;
                if second == 15 {
                    let mut replacement = store.describe(namespace, &id).unwrap();
                    replacement.state.notes = "new notes".into();
                    store.replace(replacement, false, clock.now()).unwrap();
                } else {
                    store
                        .pause_and_unpause(
                            namespace,
                            &id,
                            (second == 40).then(|| "pause".into()),
                            (second == resume).then(|| "resume".into()),
                            clock.now(),
                        )
                        .unwrap();
                }
                tokio::time::advance(StdDuration::from_millis(500)).await;
            } else {
                tokio::time::advance(StdDuration::from_secs(1)).await;
            }
            let now = clock.now();
            tick_and_settle(&store, &runtime, last, now).await;
            let info = store.describe(namespace, &id).unwrap().info;
            let count = expected.partition_point(|(_, time)| *time <= now);
            assert_eq!(
                info.action_count, count as i64,
                "{now}, exclusions={exclusions}"
            );
            if let Some(action) = info.recent_actions.last() {
                let (nominal, scheduled) = expected[count - 1];
                assert_eq!(action.schedule_time, scheduled);
                if action.schedule_time > last {
                    let workflow = action.start_workflow_result.as_ref().unwrap();
                    assert_eq!(
                        workflow.workflow_id.0,
                        format!(
                            "wf-{}",
                            nominal
                                .format(&time::format_description::well_known::Rfc3339)
                                .unwrap()
                        )
                    );
                    let LoadedRun::Existing(run) =
                        runtime.repo().load_run(workflow.run_key).await.unwrap()
                    else {
                        panic!("scheduled run")
                    };
                    assert_eq!(
                        run.search_attributes.0["TemporalScheduledStartTime"],
                        SearchAttrValue::Datetime(nominal)
                    );
                    assert_eq!(action.actual_time, now);
                }
            }
        }
        store.background_searches_settled().await;
        shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
    }
}

fn jittered_entry(start: OffsetDateTime) -> ScheduleEntry {
    let mut entry = sample_entry("jittered");
    entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    entry.info = ScheduleInfo::new(start);
    entry.spec.intervals[0].interval = Duration::seconds(30);
    entry.spec.jitter = Some(Duration::seconds(10));
    entry
}

#[tokio::test(start_paused = true)]
async fn an_update_after_a_skipped_wake_cannot_recover_an_earlier_nominal_time() {
    for (pause_ms, resume_ms, update_ms) in [
        (Some(40_500), None, 41_200),
        (Some(39_500), Some(40_200), 41_200),
        (None, None, 41_200),
        (Some(40_200), None, 40_700),
        (Some(40_100), Some(40_600), 41_200),
    ] {
        let clock = TestClock::new();
        let start = clock.now();
        let store = ScheduleStore::new();
        let mut entry = jittered_entry(start);
        entry.state.limited_actions = pause_ms.is_none();
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let read = || store.describe(namespace, &id).unwrap();
        let mut fired = Vec::new();
        let at = |ms| start + Duration::milliseconds(ms);
        for second in 0..73 {
            let last = clock.now();
            if let Some(ms) = pause_ms.filter(|ms| ms / 1000 == second) {
                tokio::time::advance((at(ms) - last).unsigned_abs()).await;
                store
                    .pause_and_unpause(namespace, &id, Some("pause".into()), None, clock.now())
                    .unwrap();
            }
            if let Some(ms) = resume_ms.filter(|ms| ms / 1000 == second) {
                tokio::time::advance((at(ms) - clock.now()).unsigned_abs()).await;
                store
                    .pause_and_unpause(namespace, &id, None, Some("resume".into()), clock.now())
                    .unwrap();
                assert_eq!(read().info.last_processed, at(ms));
            }
            if update_ms / 1000 == second {
                tokio::time::advance((at(update_ms) - clock.now()).unsigned_abs()).await;
                let mut replacement = read();
                replacement.state = ScheduleState::default();
                store.replace(replacement, false, clock.now()).unwrap();
                assert_eq!(
                    read().info.last_processed,
                    at(resume_ms.unwrap_or(update_ms))
                );
            }
            tokio::time::advance((last + Duration::SECOND - clock.now()).unsigned_abs()).await;
            for due in store.due_times(&read(), last, clock.now()) {
                fired.push((second + 1, (due - start).whole_milliseconds()));
            }
        }
        let mut expected = vec![(72, 71_546)];
        if pause_ms.is_some() {
            expected.insert(0, (20, 19_389));
        }
        assert_eq!(
            fired, expected,
            "pause={pause_ms:?}, resume={resume_ms:?}, update={update_ms}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn separate_pause_and_unpause_patches_preserve_a_start_due_before_both() {
    for (jitter, due_ms, pause_ms, resume_ms) in [
        (true, 19_389, 19_500, 19_800),
        (false, 10_000, 10_100, 10_300),
    ] {
        let clock = TestClock::new();
        let start = clock.now();
        let at = |ms| start + Duration::milliseconds(ms);
        let store = ScheduleStore::new();
        let mut entry = jittered_entry(start);
        if !jitter {
            entry.spec.jitter = None;
            tokio::time::advance(StdDuration::from_millis(500)).await;
        }
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let read = || store.describe(namespace, &id).unwrap();
        while clock.now() + Duration::SECOND < at(due_ms) {
            let last = clock.now();
            tokio::time::advance(StdDuration::from_secs(1)).await;
            assert!(store.due_times(&read(), last, clock.now()).is_empty());
        }
        let last = clock.now();
        tokio::time::advance((at(pause_ms) - last).unsigned_abs()).await;
        store
            .pause_and_unpause(namespace, &id, Some("pause".into()), None, clock.now())
            .unwrap();
        tokio::time::advance((at(resume_ms) - clock.now()).unsigned_abs()).await;
        store
            .pause_and_unpause(namespace, &id, None, Some("resume".into()), clock.now())
            .unwrap();
        tokio::time::advance((last + Duration::SECOND - clock.now()).unsigned_abs()).await;
        let tick = clock.now();
        assert_eq!(store.due_times(&read(), last, tick), [at(due_ms)]);
        tokio::time::advance(StdDuration::from_secs(1)).await;
        assert!(store.due_times(&read(), tick, clock.now()).is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn a_delayed_tick_cannot_count_exclusions_already_seen_by_a_patch_twice() {
    let clock = TestClock::new();
    let start = clock.now();
    let store = ScheduleStore::with_search_gate_and_bound(Arc::default(), 1);
    let _held = store.search_permit().await;
    let mut entry = sample_entry("delayed");
    entry.info = ScheduleInfo::new(start);
    entry.spec.intervals[0].interval = Duration::SECOND;
    entry.spec.exclude_calendars = vec![calendar(every(1, 31), every(1, 12))];
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    tokio::time::advance(StdDuration::from_secs(1)).await;
    let tick = clock.now();
    let snapshot = read();
    tokio::time::advance(StdDuration::from_millis(1100)).await;
    store
        .pause_and_unpause(namespace, &id, None, None, clock.now())
        .unwrap();
    assert!(store.due_times(&snapshot, start, tick).is_empty());
    assert!(
        matches!(read().info.search.wakeup, Wakeup::Ahead { through, excluded: 2, .. } if through == clock.now())
    );
    assert!(
        store
            .due_times(&read(), tick, tick + Duration::SECOND)
            .is_empty()
    );
    tokio::time::advance(StdDuration::from_millis(900)).await;
    assert!(
        store
            .due_times(&read(), tick + Duration::SECOND, clock.now())
            .is_empty()
    );
    assert!(matches!(
        read().info.search.wakeup,
        Wakeup::Ahead { excluded: 3, .. }
    ));
}

#[tokio::test(start_paused = true)]
async fn a_start_due_during_dispatch_uses_the_state_of_the_shared_wake() {
    for paused in [true, false] {
        let clock = Arc::new(TestClock::new());
        let start = clock.now();
        let mut runtime = Arc::new(clocked_runtime(clock.clone()));
        let store = Arc::new(ScheduleStore::new());
        let entry = jittered_entry(start);
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let read = || store.describe(namespace, &id).unwrap();
        for second in 0..44 {
            let last = clock.now();
            if second == 19 || second == 20 {
                tokio::time::advance(StdDuration::from_millis(600)).await;
                let mut replacement = read();
                replacement.state.paused = second == 19 && paused;
                replacement.state.limited_actions = second == 19 && !paused;
                store.replace(replacement, false, clock.now()).unwrap();
            }
            if second == 42 {
                tokio::time::advance(StdDuration::from_millis(600)).await;
                store
                    .pause_and_unpause(namespace, &id, Some("pause".into()), None, clock.now())
                    .unwrap();
                tokio::time::advance(StdDuration::from_millis(200)).await;
                store
                    .pause_and_unpause(namespace, &id, None, Some("resume".into()), clock.now())
                    .unwrap();
                tokio::time::advance(StdDuration::from_millis(100)).await;
                let mut replacement = read();
                replacement.action.start_workflow.workflow_id = WorkflowId("replacement".into());
                replacement.state.limited_actions = true;
                replacement.state.remaining_actions = 1;
                store.replace(replacement, false, clock.now()).unwrap();
            }
            tokio::time::advance((last + Duration::SECOND - clock.now()).unsigned_abs()).await;
            tick_and_settle(&store, &runtime, last, clock.now()).await;
            assert_eq!(read().info.action_count, i64::from(second >= 42));
        }
        let mut current = read();
        assert_eq!(current.state.remaining_actions, 0);
        let action = current.info.recent_actions.pop().unwrap();
        assert_eq!(action.schedule_time, start + Duration::milliseconds(42_530));
        assert_eq!(action.actual_time, start + Duration::seconds(43));
        assert!(
            action
                .start_workflow_result
                .unwrap()
                .workflow_id
                .0
                .starts_with("replacement-")
        );
        shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_start_due_during_an_update_is_left_for_one_tick() {
    for jitter in [true, false] {
        let clock = TestClock::new();
        let start = clock.now();
        let store = ScheduleStore::new();
        let mut entry = jittered_entry(start);
        if !jitter {
            entry.spec.jitter = None;
            tokio::time::advance(StdDuration::from_millis(500)).await;
        }
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let read = || store.describe(namespace, &id).unwrap();
        for _ in 0..if jitter { 19 } else { 9 } {
            let last = clock.now();
            tokio::time::advance(StdDuration::from_secs(1)).await;
            assert!(store.due_times(&read(), last, clock.now()).is_empty());
        }
        let last = clock.now();
        tokio::time::advance(StdDuration::from_millis(600)).await;
        let mut replacement = read();
        replacement.state.notes = "new notes".into();
        store.replace(replacement, false, clock.now()).unwrap();
        tokio::time::advance(StdDuration::from_millis(400)).await;
        let tick = clock.now();
        let due = start + Duration::milliseconds(if jitter { 19_389 } else { 10_000 });
        assert_eq!(store.due_times(&read(), last, tick), [due]);
        tokio::time::advance(StdDuration::from_secs(1)).await;
        assert!(store.due_times(&read(), tick, clock.now()).is_empty());
    }
}

#[tokio::test(start_paused = true)]
async fn an_update_at_a_due_second_cannot_jitter_that_start_into_the_next_tick() {
    let clock = TestClock::new();
    let start = clock.now();
    let store = ScheduleStore::new();
    let mut entry = jittered_entry(start);
    entry.spec.jitter = None;
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let mut fired = Vec::new();
    for second in 1..=20 {
        let last = clock.now();
        tokio::time::advance(StdDuration::from_secs(1)).await;
        if second == 10 {
            let mut replacement = read();
            replacement.spec.jitter = Some(Duration::seconds(10));
            store.replace(replacement, false, clock.now()).unwrap();
        }
        fired.extend(store.due_times(&read(), last, clock.now()));
    }
    assert_eq!(fired, [start + Duration::seconds(10)]);
}

#[tokio::test(start_paused = true)]
async fn a_change_between_snapshot_and_publish_delivers_the_due_start_once() {
    for replace in [false, true] {
        let clock = TestClock::new();
        let start = clock.now();
        let store = ScheduleStore::new();
        let entry = jittered_entry(start);
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let read = || store.describe(namespace, &id).unwrap();
        for _ in 0..19 {
            let last = clock.now();
            tokio::time::advance(StdDuration::from_secs(1)).await;
            assert!(store.due_times(&read(), last, clock.now()).is_empty());
        }
        let last = clock.now();
        tokio::time::advance(StdDuration::from_secs(1)).await;
        let tick = clock.now();
        let snapshot = read();
        if replace {
            let mut replacement = read();
            replacement.spec.intervals.clear();
            store.replace(replacement, false, tick).unwrap();
        } else {
            store
                .pause_and_unpause(
                    namespace,
                    &id,
                    Some("pause".into()),
                    Some("resume".into()),
                    tick,
                )
                .unwrap();
        }
        let due = start + Duration::milliseconds(19_389);
        assert_eq!(store.due_times(&snapshot, last, tick), [due]);
        assert!(store.due_times(&snapshot, last, tick).is_empty());
        tokio::time::advance(StdDuration::from_secs(1)).await;
        assert!(store.due_times(&read(), tick, clock.now()).is_empty());
    }
}

#[test]
fn a_delayed_tick_takes_only_its_own_starts_across_two_updates() {
    let store = ScheduleStore::new();
    let mut entry = sample_entry("delayed");
    entry.spec.intervals[0].interval = Duration::SECOND;
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let snapshot = read();
    let first = START + Duration::SECOND;
    let second = first + Duration::SECOND;
    store
        .replace(read(), false, first + Duration::milliseconds(500))
        .unwrap();
    let mut replacement = read();
    replacement.spec.intervals.clear();
    store
        .replace(replacement, false, second + Duration::milliseconds(500))
        .unwrap();
    assert_eq!(store.due_times(&snapshot, START, first), [first]);
    assert_eq!(store.due_times(&read(), first, second), [second]);
    assert!(
        store
            .due_times(&read(), second, second + Duration::SECOND)
            .is_empty()
    );
}

#[test]
fn a_replacement_uses_its_own_jitter_and_keeps_equality_at_the_update() {
    let start = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let due = start + Duration::milliseconds(19_389);
    for (ms, expected) in [(15_500, vec![due]), (19_389, vec![due]), (19_390, vec![])] {
        let store = ScheduleStore::new();
        let mut entry = sample_entry("jittered");
        entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        entry.info = ScheduleInfo::new(start);
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let mut replacement = store.describe(namespace, &id).unwrap();
        replacement.spec.intervals[0].interval = Duration::seconds(30);
        replacement.spec.jitter = Some(Duration::seconds(10));
        let update = start + Duration::milliseconds(ms);
        let changed = store.replace(replacement, false, update).unwrap();
        let tick = start + Duration::seconds(20);
        let preview = changed.future_action_times(1);
        assert_eq!(
            preview[0],
            expected
                .first()
                .copied()
                .unwrap_or(start + Duration::milliseconds(42_530))
        );
        assert_eq!(store.due_times(&changed, update, tick), expected);
        let read = store.describe(namespace, &id).unwrap();
        assert!(
            store
                .due_times(&read, tick, tick + Duration::SECOND)
                .is_empty()
        );
    }
}

#[test]
fn a_new_jitter_setting_cannot_replay_an_already_processed_nominal_time() {
    let start = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    let store = ScheduleStore::new();
    let mut entry = sample_entry("jittered");
    entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    entry.info = ScheduleInfo::new(start);
    entry.spec.intervals[0].interval = Duration::seconds(30);
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let nominal = start + Duration::seconds(10);
    let read = || store.describe(namespace, &id).unwrap();
    assert_eq!(store.due_times(&read(), start, nominal), [nominal]);
    let mut replacement = read();
    replacement.spec.jitter = Some(Duration::seconds(10));
    let update = start + Duration::milliseconds(15_500);
    let changed = store.replace(replacement, false, update).unwrap();
    assert!(
        store
            .due_times(&changed, update, start + Duration::seconds(20))
            .is_empty()
    );
}

#[test]
fn a_patch_between_the_snapshot_and_publish_keeps_the_pending_start() {
    let store = ScheduleStore::new();
    let mut entry = sample_entry("jittered");
    entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    entry.spec.intervals[0].interval = Duration::seconds(30);
    entry.spec.jitter = Some(Duration::seconds(10));
    let nominal = OffsetDateTime::from_unix_timestamp(1_700_000_010).unwrap();
    let due = nominal + Duration::milliseconds(9389);
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let snapshot = read();
    store
        .update(namespace, &id, &[], |e| e.state.paused = true)
        .unwrap();
    assert!(
        store
            .due_times(&snapshot, nominal - Duration::SECOND, nominal)
            .is_empty()
    );
    assert_eq!(
        read().info.search.wakeup,
        Wakeup::At(Occurrence {
            nominal,
            scheduled: due
        })
    );
    store
        .update(namespace, &id, &[], |e| e.state.paused = false)
        .unwrap();
    assert_eq!(store.due_times(&read(), nominal, due), [due]);
}

#[test]
fn the_last_jittered_start_prevents_idle_removal_until_it_fires() {
    let store = ScheduleStore::new();
    let mut entry = sample_entry("jittered");
    let nominal = OffsetDateTime::from_unix_timestamp(1_700_000_010).unwrap();
    let due = nominal + Duration::milliseconds(9389);
    entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    entry.spec.intervals[0].interval = Duration::seconds(30);
    entry.spec.jitter = Some(Duration::seconds(10));
    entry.spec.end_time = Some(nominal);
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    assert!(
        store
            .due_times(&read(), nominal - Duration::SECOND, nominal)
            .is_empty()
    );
    assert!(store.remove_expired(nominal).is_empty());
    assert_eq!(store.due_times(&read(), nominal, due), [due]);
}

#[test]
fn the_previous_ticks_boundary_is_never_due_twice() {
    let store = ScheduleStore::new();
    let entry = sample_entry("boundary");
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let boundary = START + Duration::seconds(60);
    assert_eq!(
        store.due_times(&read(), boundary - Duration::SECOND, boundary),
        [boundary]
    );
    assert!(
        store
            .due_times(&read(), boundary, boundary + Duration::SECOND)
            .is_empty()
    );
}

#[tokio::test]
async fn a_paused_tick_passing_a_cached_start_keeps_the_next_jittered_start() {
    let store = ScheduleStore::new();
    let mut entry = excluding("jittered", 30, (2, 2));
    entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    entry.spec.jitter = Some(Duration::seconds(1));
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let first = START + Duration::seconds(1);
    let delayed = START + Duration::seconds(60);
    let due = delayed + Duration::milliseconds(84);
    assert!(store.due_times(&read(), START, first).is_empty());
    store.background_searches_settled().await;
    assert!(matches!(read().info.search.wakeup, Wakeup::At(time) if time.scheduled < delayed));
    store
        .update(namespace, &id, &[], |e| e.state.paused = true)
        .unwrap();
    assert!(store.due_times(&read(), first, delayed).is_empty());
    store
        .update(namespace, &id, &[], |e| e.state.paused = false)
        .unwrap();
    assert_eq!(store.due_times(&read(), delayed, due), [due]);
}

// A time that falls in a later tick's window fires on that tick while the
// look-ahead for it is still waiting.
#[tokio::test]
async fn a_due_time_fires_on_its_tick_before_the_look_ahead_answers() {
    let gate = Arc::new(SearchGate::closed());
    let store = ScheduleStore::with_search_gate(Arc::clone(&gate));
    let entry = excluding("waiting", 60, (2, 2));
    let (namespace_id, id) = keys(&entry);
    store.create(entry).expect("create");
    let read = || store.describe(namespace_id, &id).expect("read");
    let at = |second| START + Duration::seconds(second);

    assert!(store.due_times(&read(), START, at(1)).is_empty());
    assert!(store.due_times(&read(), at(1), at(59)).is_empty());
    assert_eq!(store.due_times(&read(), at(59), at(60)), [at(60)]);
    assert_eq!(gate.counts().1, 0);
    // The held look-ahead answers for the run before 60 seconds, so its
    // answer is dropped, and the next tick looks ahead for the new run.
    gate.open();
    store.background_searches_settled().await;
    assert!(matches!(
        read().info.search.wakeup,
        Wakeup::Ahead { from, .. } if from == at(60)
    ));
    assert!(store.due_times(&read(), at(60), at(61)).is_empty());
    store.background_searches_settled().await;
    assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(at(120))));
}

// The look-ahead may answer between the tick's read and its write. Its
// answer is then the first time in the tick's window, and the tick still
// fires it, once.
#[tokio::test]
async fn a_tick_fires_the_time_a_look_ahead_answered_meanwhile() {
    let gate = Arc::new(SearchGate::closed());
    let store = ScheduleStore::with_search_gate(Arc::clone(&gate));
    let entry = excluding("raced", 60, (2, 2));
    let (namespace_id, id) = keys(&entry);
    store.create(entry).expect("create");
    let read = || store.describe(namespace_id, &id).expect("read");
    let at = |second| START + Duration::seconds(second);

    assert!(store.due_times(&read(), START, at(1)).is_empty());
    let before = read();
    assert!(matches!(before.info.search.wakeup, Wakeup::Ahead { .. }));
    gate.open();
    store.background_searches_settled().await;
    assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(at(60))));

    assert_eq!(store.due_times(&before, at(1), at(60)), [at(60)]);
    store.background_searches_settled().await;
    assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(at(120))));
    assert!(store.due_times(&read(), at(60), at(61)).is_empty());
    store.background_searches_settled().await;
    assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(at(120))));
}

// The hard stop falls where one search puts it when the run of excluded
// times spans several ticks: each tick carries the count the last one ended
// with.
#[tokio::test]
async fn the_hard_stop_counts_across_tick_windows() {
    let gate = Arc::new(SearchGate::closed());
    let store = ScheduleStore::with_search_gate(Arc::clone(&gate));
    // 2 to 15 January: 14 days of excluded seconds, the whole limit.
    let entry = excluding("spanning", 1, (2, 15));
    assert_eq!(Limits::current().max, 14 * 86_400);
    let (namespace_id, id) = keys(&entry);
    store.create(entry).expect("create");
    let read = || store.describe(namespace_id, &id).expect("read");

    assert_eq!(
        store.due_times(&read(), START, START + Duration::seconds(1)),
        [START + Duration::seconds(1)]
    );
    let fired = store.due_times(
        &read(),
        START + Duration::seconds(1),
        day(1) + Duration::seconds(10),
    );
    // The buffer holds 1,000 of the day's seconds. The cursor passes them all.
    assert_eq!(fired.last(), Some(&(START + Duration::seconds(1001))));
    assert_eq!(read().info.last_processed, day(1) - Duration::seconds(1));
    assert!(matches!(
        read().info.search.wakeup,
        Wakeup::Ahead { excluded: 11, .. }
    ));
    assert!(
        store
            .due_times(
                &read(),
                day(1) + Duration::seconds(10),
                day(15) + Duration::hours(1)
            )
            .is_empty()
    );
    assert_eq!(read().info.search.wakeup, Wakeup::LimitExceeded);
    gate.open();
    store.background_searches_settled().await;
    assert_eq!(read().info.search.wakeup, Wakeup::LimitExceeded);
}

// No more of the tick's searches run on the blocking pool at once than the
// bound allows; one refused a permit is started by a later tick.
#[tokio::test]
async fn the_tick_leaves_searches_past_the_bound_to_a_later_tick() {
    let gate = Arc::new(SearchGate::closed());
    let store = Arc::new(ScheduleStore::with_search_gate_and_bound(
        Arc::clone(&gate),
        1,
    ));
    let first = day(8) + Duration::seconds(1);
    let namespace_id = NamespaceId::new();
    for id in ["one", "two"] {
        let mut entry = never_with_exclusion(id, first - Duration::seconds(1));
        entry.namespace_id = namespace_id;
        store.create(entry).expect("create");
    }
    let mut runtime = Arc::new(make_runtime(Arc::new(InMemoryStore::default())));

    tick_and_settle(&store, &runtime, first - Duration::seconds(1), first).await;
    gate.open();
    store.background_searches_settled().await;
    assert_eq!(gate.counts(), (1, 1));

    tick_and_settle(&store, &runtime, first, first + Duration::seconds(1)).await;
    store.background_searches_settled().await;
    assert_eq!(gate.counts(), (2, 2));
    for id in ["one", "two"] {
        let entry = store
            .describe(namespace_id, &ScheduleId(id.into()))
            .expect("stays");
        assert_eq!(entry.info.search.wakeup, Wakeup::Exhausted);
    }
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn a_cached_wakeup_after_unpause_is_visible_only_to_the_list_cache() {
    let clock = TestClock::new();
    let start = clock.now();
    let store = ScheduleStore::new();
    let entry = jittered_entry(start);
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    for _ in 0..11 {
        let last = clock.now();
        tokio::time::advance(StdDuration::from_secs(1)).await;
        assert!(store.due_times(&read(), last, clock.now()).is_empty());
    }
    store
        .pause_and_unpause(namespace, &id, Some("pause".into()), None, clock.now())
        .unwrap();
    tokio::time::advance(StdDuration::from_secs(1)).await;
    let resumed = store
        .pause_and_unpause(namespace, &id, None, Some("resume".into()), clock.now())
        .unwrap();
    let cached = start + Duration::milliseconds(19_389);
    let next = start + Duration::milliseconds(42_530);
    assert_eq!(resumed.list_future_action_times(2), [cached, next]);
    assert_eq!(resumed.held_future_action_times(1), Some(vec![next]));
    assert_eq!(resumed.held_list_future_action_times(1), Some(vec![cached]));
    store
        .pause_and_unpause(namespace, &id, Some("hold".into()), None, clock.now())
        .unwrap();
    for _ in 12..20 {
        let last = clock.now();
        tokio::time::advance(StdDuration::from_secs(1)).await;
        assert!(store.due_times(&read(), last, clock.now()).is_empty());
    }
    assert_eq!(read().list_future_action_times(2), [cached, next]);
    let resumed = store
        .pause_and_unpause(namespace, &id, None, Some("resume".into()), clock.now())
        .unwrap();
    assert_eq!(resumed.list_future_action_times(1), [next]);
}

#[tokio::test(start_paused = true)]
async fn a_limited_start_charges_the_old_budget_before_awaiting_a_permit() {
    let clock = Arc::new(TestClock::new());
    let start = clock.now();
    let mut runtime = Arc::new(clocked_runtime(clock.clone()));
    let store = Arc::new(ScheduleStore::new());
    let mut entry = jittered_entry(start);
    entry.state.limited_actions = true;
    entry.state.remaining_actions = 1;
    let (namespace, id) = keys(&entry);
    let token = store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    tokio::time::advance(StdDuration::from_millis(19_500)).await;
    store.acquire_start_permit(namespace).await;
    let (started, release) = store.hold_next_start();
    {
        let dispatch = store
            .submit_change(
                &runtime,
                namespace,
                &id,
                ScheduleChange::Patch(SchedulePatch::default()),
                "",
                clock.now(),
            )
            .unwrap();
        let mut finish = std::pin::pin!(dispatch.finish());
        tokio::select! {
            biased;
            () = &mut finish => panic!("start was not held"),
            () = started.notified() => {}
        }
        let mut replacement = read();
        assert_eq!(replacement.state.remaining_actions, 0);
        assert_ne!(replacement.conflict_token, token);
        replacement.state.remaining_actions = 3;
        drop(
            store
                .submit_change(
                    &runtime,
                    namespace,
                    &id,
                    ScheduleChange::Update {
                        replacement: Box::new(replacement),
                        replace_attributes: false,
                    },
                    "",
                    clock.now(),
                )
                .unwrap(),
        );
        release.notify_one();
        finish.await;
    }
    assert_eq!(read().state.remaining_actions, 3);
    assert_eq!(read().info.action_count, 1);
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn a_patch_counts_a_miss_once_without_advancing_the_preview() {
    let clock = Arc::new(TestClock::new());
    let start = clock.now();
    let mut runtime = Arc::new(clocked_runtime(clock.clone()));
    let store = Arc::new(ScheduleStore::new());
    let mut entry = jittered_entry(start);
    entry.policies.catchup_window = Duration::seconds(10);
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    tokio::time::advance(StdDuration::from_secs(31)).await;
    store
        .submit_change(
            &runtime,
            namespace,
            &id,
            ScheduleChange::Patch(SchedulePatch::default()),
            "",
            clock.now(),
        )
        .unwrap()
        .finish()
        .await;
    let patched = store.describe(namespace, &id).unwrap();
    assert_eq!(patched.info.missed_catchup_window, 1);
    assert!(patched.info.due_before_change.is_empty());
    assert_eq!(patched.info.last_processed, start);
    assert_eq!(
        patched.future_action_times(1),
        [start + Duration::milliseconds(19_389)]
    );
    store
        .submit_change(
            &runtime,
            namespace,
            &id,
            ScheduleChange::Update {
                replacement: Box::new(patched),
                replace_attributes: false,
            },
            "",
            clock.now(),
        )
        .unwrap()
        .finish()
        .await;
    let updated = store.describe(namespace, &id).unwrap();
    assert_eq!(updated.info.missed_catchup_window, 2);
    let patched = store
        .pause_and_unpause(namespace, &id, None, None, clock.now())
        .unwrap();
    assert_eq!(patched.info.missed_catchup_window, 2);
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn only_the_next_timer_wake_recounts_a_miss_and_admission_clears_it() {
    let clock = Arc::new(TestClock::new());
    let mut runtime = Arc::new(clocked_runtime(clock.clone()));
    let store = Arc::new(ScheduleStore::new());
    let mut entry = jittered_entry(clock.now());
    entry.policies.catchup_window = Duration::seconds(10);
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    for (seconds, missed) in [(31, 1), (1, 1), (10, 1), (1, 2)] {
        let last = clock.now();
        tokio::time::advance(StdDuration::from_secs(seconds)).await;
        tick_and_settle(&store, &runtime, last, clock.now()).await;
        assert_eq!(read().info.missed_catchup_window, missed);
    }
    assert_eq!(read().info.action_count, 1);
    let patched = store
        .pause_and_unpause(namespace, &id, None, None, clock.now())
        .unwrap();
    assert_eq!(patched.info.missed_catchup_window, 2);
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn a_delayed_tick_dispatches_each_start_admitted_beside_a_patch_miss_once() {
    let clock = Arc::new(TestClock::new());
    let start = clock.now();
    let mut runtime = Arc::new(clocked_runtime(clock.clone()));
    let store = Arc::new(ScheduleStore::new());
    let mut entry = sample_entry("delayed");
    entry.info = ScheduleInfo::new(start);
    entry.spec.intervals[0].interval = Duration::SECOND;
    entry.policies.catchup_window = Duration::seconds(10);
    entry.policies.overlap_policy = OverlapPolicy::AllowAll;
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    tokio::time::advance(StdDuration::from_millis(13_500)).await;
    let tick = clock.now();
    tokio::time::advance(StdDuration::from_secs(1)).await;
    let signal = clock.now();
    let patched = store
        .pause_and_unpause(namespace, &id, None, None, signal)
        .unwrap();
    assert_eq!(patched.info.missed_catchup_window, 4);
    assert_eq!(patched.info.due_before_change.len(), 10);
    tick_and_settle(&store, &runtime, start, tick).await;
    assert_eq!(read().info.action_count, 9);
    assert_eq!(read().info.due_before_change.len(), 1);
    assert_eq!(read().info.search.last_tick, Some(signal));
    let later = signal + Duration::milliseconds(250);
    let due = store.due_times(&read(), signal, later);
    assert_eq!(due, [start + Duration::seconds(14)]);
    for time in due {
        handle_due_action(
            &store,
            &runtime,
            namespace,
            &id,
            time,
            None,
            ActionOrigin::Spec,
            later,
        )
        .await;
    }
    let info = read().info;
    assert_eq!(info.action_count, 10);
    assert_eq!(info.missed_catchup_window, 4);
    assert!(info.due_before_change.is_empty());
    assert_eq!(
        info.recent_actions
            .iter()
            .map(|a| a.schedule_time)
            .collect::<Vec<_>>(),
        (5..=14)
            .map(|n| start + Duration::seconds(n))
            .collect::<Vec<_>>()
    );
    assert!(store.due_times(&read(), tick, later).is_empty());
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn a_busy_schedule_yields_to_the_next_schedule_and_gets_one_retry() {
    for release_in_pass in [true, false] {
        let clock = Arc::new(TestClock::new());
        let start = clock.now();
        let mut runtime = Arc::new(clocked_runtime(clock.clone()));
        let store = Arc::new(ScheduleStore::new());
        let mut busy = sample_entry("busy");
        busy.info = ScheduleInfo::new(start);
        busy.spec.intervals[0].interval = Duration::seconds(10);
        let key = keys(&busy);
        let mut ready = busy.clone();
        ready.schedule_id = ScheduleId("ready".into());
        ready.action.start_workflow.workflow_id = WorkflowId("ready".into());
        let ready_id = ready.schedule_id.clone();
        store.create(busy).unwrap();
        store.create(ready).unwrap();
        let executor = store.describe(key.0, &key.1).unwrap().info.search.executor;
        let held = executor.begin();
        tokio::time::advance(StdDuration::from_secs(10)).await;
        let now = clock.now();
        {
            let mut pass = std::pin::pin!(evaluate_all_schedules(&store, &runtime, now));
            tokio::select! {
                biased;
                () = &mut pass => panic!("the retry must yield to the busy owner"),
                () = std::future::ready(()) => {}
            }
            assert_eq!(
                store
                    .describe(key.0, &ready_id)
                    .unwrap()
                    .info
                    .last_processed,
                now
            );
            tokio::time::advance(StdDuration::from_secs(1)).await;
            if release_in_pass {
                executor.idle();
            }
            pass.await;
        }
        for entry in store.all_schedules() {
            if entry.schedule_id != key.1 || release_in_pass {
                entry.info.search.executor.settle().await;
            }
        }
        assert_eq!(
            store.describe(key.0, &ready_id).unwrap().info.action_count,
            1
        );
        let read = || store.describe(key.0, &key.1).unwrap();
        assert_eq!(read().info.action_count, i64::from(release_in_pass));
        executor.idle();
        drop(held);
        let next = clock.now();
        tick_and_settle(&store, &runtime, start, next).await;
        let info = read().info;
        assert_eq!(info.action_count, 1);
        assert_eq!(info.recent_actions[0].schedule_time, now);
        assert!((next..=clock.now()).contains(&info.recent_actions[0].actual_time));
        shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
    }
}

#[tokio::test(start_paused = true)]
async fn skip_decides_before_a_refusal_and_spends_the_replacement_limit() {
    let clock = Arc::new(TestClock::new());
    let start = clock.now();
    let mut runtime = Arc::new(clocked_runtime(clock.clone()));
    let store = Arc::new(ScheduleStore::new());
    let mut entry = sample_entry("limited");
    entry.info = ScheduleInfo::new(start);
    entry.spec.intervals[0].interval = Duration::SECOND;
    entry.state.limited_actions = true;
    entry.state.remaining_actions = 2;
    let (namespace, id) = keys(&entry);
    let mut other = entry.clone();
    other.schedule_id = ScheduleId("same-workflow-id".into());
    store.create(other.clone()).unwrap();
    store.create(entry).unwrap();
    let first = start + Duration::SECOND;
    trigger_schedule_action(&store, &runtime, namespace, &other.schedule_id, first, true)
        .await
        .unwrap();
    tokio::time::advance(StdDuration::from_secs(3)).await;
    // The refusal cannot resurrect an already skipped time
    // (service/worker/scheduler/buffer.go:58-69 and service/worker/scheduler/workflow.go:1396-1430 @ v1.32.0).
    let mut replacement = store.describe(namespace, &id).unwrap();
    replacement.state.remaining_actions = 7;
    store
        .submit_change(
            &runtime,
            namespace,
            &id,
            ScheduleChange::Update {
                replacement: Box::new(replacement),
                replace_attributes: false,
            },
            "",
            clock.now(),
        )
        .unwrap()
        .finish()
        .await;
    let current = store.describe(namespace, &id).unwrap();
    assert_eq!(current.state.remaining_actions, 6);
    assert_eq!(current.info.action_count, 0);
    assert_eq!(current.info.overlap_skipped, 2);
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}

#[tokio::test(start_paused = true)]
async fn stopped_previews_keep_misses_without_searching_again() {
    for (hard_limit, paused) in [(false, false), (true, false), (true, true)] {
        let clock = TestClock::new();
        let start = clock.now();
        let store = ScheduleStore::new();
        let mut entry = excluding("stopped", 1, (15, 30));
        entry.spec.exclude_calendars[0].month = every(11, 11);
        entry.info = ScheduleInfo::new(start);
        entry.state.paused = paused;
        entry.policies.catchup_window = Duration::seconds(10);
        if !hard_limit {
            entry.spec.end_time = Some(start + Duration::seconds(12));
        }
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let read = || store.describe(namespace, &id).unwrap();
        tokio::time::advance(StdDuration::from_secs(90_000)).await;
        assert!(store.due_times(&read(), start, clock.now()).is_empty());
        store.background_searches_settled().await;
        let stopped = read();
        assert_eq!(stopped.info.missed_catchup_window == 0, paused);
        assert_eq!(
            stopped.info.search.wakeup,
            if hard_limit {
                Wakeup::LimitExceeded
            } else {
                Wakeup::Exhausted
            }
        );
        let searches = probe::NEXT_TIME_SEARCHES.get();
        let expected: Vec<_> = (1..=10).map(|n| start + Duration::seconds(n)).collect();
        assert_eq!(stopped.held_future_action_times(10), Some(expected.clone()));
        assert_eq!(stopped.list_future_action_times(5), expected[..5]);
        assert_eq!(stopped.info.search.preview_prefix.len(), 10);
        let resumed = store
            .pause_and_unpause(namespace, &id, None, Some("active".into()), clock.now())
            .unwrap();
        assert_eq!(resumed.future_action_times(10).is_empty(), paused);
        assert_eq!(probe::NEXT_TIME_SEARCHES.get(), searches);
    }
}

#[tokio::test(start_paused = true)]
async fn a_look_ahead_completed_during_a_backfill_permit_wait_survives_publication() {
    let gate = Arc::new(SearchGate::closed());
    let store = Arc::new(ScheduleStore::with_search_gate_and_bound(gate.clone(), 1));
    let now = START + Duration::SECOND;
    let mut runtime = Arc::new(clocked_runtime(Arc::new(FixedClock(now))));
    let entry = excluding("waiting", 60, (2, 2));
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    assert!(store.due_times(&read(), START, now).is_empty());
    let signal = store
        .submit_change(
            &runtime,
            namespace,
            &id,
            ScheduleChange::Patch(SchedulePatch {
                backfill_request: vec![BackfillRequest {
                    start_time: now,
                    end_time: now + Duration::SECOND,
                    overlap_policy: None,
                }],
                ..Default::default()
            }),
            "",
            now,
        )
        .unwrap();
    store.wait_for_executor_search().await;
    gate.open();
    store.background_searches_settled().await;
    signal.finish().await;
    assert_eq!(
        read().info.search.wakeup,
        Wakeup::At(unjittered(START + Duration::minutes(1)))
    );
    shutdown(Arc::get_mut(&mut runtime).unwrap()).await;
}
