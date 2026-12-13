//! Exclusion boundaries and the different consequences for reads and automatic starts.

use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use super::*;
use crate::schedule::search::Outcome;

const START: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;

fn seconds(start: i32, end: i32) -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        second: vec![Range {
            start,
            end,
            step: 1,
        }],
        minute: vec![],
        hour: vec![],
        day_of_month: vec![],
        month: vec![],
        year: vec![],
        day_of_week: vec![],
        comment: String::new(),
    }
}

fn every_second() -> ScheduleEntry {
    let mut entry = sample_entry("exclusions");
    entry.spec.intervals[0].interval = Duration::seconds(1);
    entry.spec.exclude_calendars.push(seconds(0, 59));
    entry
}

#[test]
fn last_exclusion_counts_before_spec_end_and_across_days() {
    let mut entry = every_second();
    let limits = Limits::current();
    assert_eq!((limits.warn, limits.max), (86_400, 1_209_600));
    let first = day(1) - Duration::seconds(2);
    for (n, expected) in [
        (1, Outcome::Normal),
        (2, Outcome::Warning),
        (3, Outcome::Warning),
        (4, Outcome::Exceeded),
    ] {
        let end = first + Duration::seconds(n - 1);
        entry.spec.end_time = Some(end);
        let result = search(
            &entry.spec,
            first,
            first,
            &entry.schedule_id,
            1,
            Limits { warn: 2, max: 4 },
        );
        assert_eq!(result.outcome, expected);
        assert!(result.times.is_empty());
    }
}

#[test]
fn the_limit_minus_one_allows_a_match_and_the_limit_discards_it() {
    let mut entry = every_second();
    entry.spec.exclude_calendars = vec![seconds(0, 2)];
    let check = |max| {
        search(
            &entry.spec,
            START,
            day(1),
            &entry.schedule_id,
            1,
            Limits { warn: 3, max },
        )
    };
    assert_eq!(check(4).times, [START + Duration::seconds(3)]);
    assert_eq!(check(4).outcome, Outcome::Warning);
    assert!(check(3).times.is_empty());
    assert_eq!(check(3).outcome, Outcome::Exceeded);
}

#[test]
fn sparse_candidates_span_the_preview_horizon() {
    let mut entry = every_second();
    entry.spec.intervals[0].interval = Duration::days(200);
    let result = search(
        &entry.spec,
        START,
        day(1),
        &entry.schedule_id,
        1,
        Limits { warn: 2, max: 3 },
    );
    assert_eq!(result.outcome, Outcome::Exceeded);
}

#[test]
fn interval_and_calendar_ties_count_once_before_jitter() {
    let mut entry = every_second();
    entry.spec.intervals[0].phase = Duration::milliseconds(500);
    entry.spec.structured_calendars.push(seconds(0, 59));
    entry.spec.exclude_calendars = vec![seconds(0, 1)];
    entry.spec.jitter = Some(Duration::seconds(10));
    let matches = search(
        &entry.spec,
        START,
        day(1),
        &entry.schedule_id,
        1,
        Limits { warn: 2, max: 3 },
    );
    assert_eq!(matches.outcome, Outcome::Warning);
    assert_eq!(matches.times[0].unix_timestamp(), 2);
}

#[test]
fn both_occurrences_of_a_repeated_hour_count() {
    let mut entry = every_second();
    entry.spec.timezone_name = "America/New_York".into();
    entry.spec.intervals.clear();
    let mut at_one = seconds(0, 0);
    at_one.minute = vec![Range {
        start: 0,
        end: 0,
        step: 1,
    }];
    at_one.hour = vec![Range {
        start: 1,
        end: 1,
        step: 1,
    }];
    entry.spec.structured_calendars = vec![at_one];
    let start = time::macros::datetime!(2026-11-01 04:00 UTC);
    entry.spec.end_time = Some(start + Duration::hours(2));
    let matches = search(
        &entry.spec,
        start,
        start,
        &entry.schedule_id,
        1,
        Limits { warn: 1, max: 2 },
    );
    assert_eq!(matches.outcome, Outcome::Exceeded);
}

#[test]
fn list_stops_at_the_result_cap_before_another_search() {
    let mut entry = every_second();
    entry.spec.exclude_calendars.clear();
    let times = list_schedule_matching_times(&entry, START, day(1)).unwrap();
    assert_eq!(times.len(), 1000);
    assert_eq!(times[0], START + Duration::seconds(1));
    assert_eq!(times[999], START + Duration::seconds(1000));
}

fn assert_counter(recorder: &DebuggingRecorder, expected: &str) {
    let counters = recorder.snapshotter().snapshot().into_vec();
    let [(key, _, _, value)] = counters.as_slice() else {
        panic!("expected one counter, got {counters:?}");
    };
    assert_eq!(key.key().name(), expected);
    assert_eq!(value, &DebugValue::Counter(1));
    let labels: std::collections::BTreeMap<_, _> =
        key.key().labels().map(|l| (l.key(), l.value())).collect();
    assert_eq!(
        labels,
        [("namespace", "default"), ("scheduler_backend", "chasm")].into()
    );
}

#[test]
fn warning_is_once_per_range_and_reads_are_silent() {
    let mut entry = every_second();
    entry.spec.exclude_calendars[0].day_of_month = vec![Range {
        start: 1,
        end: 3,
        step: 2,
    }];
    entry.spec.end_time = Some(day(3) - Duration::seconds(1));
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        assert_eq!(
            entry.future_action_times(START - Duration::seconds(1), 1),
            [day(1)]
        );
        assert_eq!(
            list_schedule_matching_times(&entry, START - Duration::seconds(1), day(1)).unwrap(),
            [day(1)]
        );
        assert!(recorder.snapshotter().snapshot().into_vec().is_empty());
        let times = schedule_backfill_times(&entry, START, day(3));
        assert_eq!(times.first(), Some(&day(1)));
        assert_eq!(times.last(), Some(&(day(2) - Duration::seconds(1))));
    });
    assert_counter(&recorder, "schedule_compute_limit_warning");
}

#[tokio::test]
async fn a_hard_stop_survives_ticks_until_update_and_obeys_idle_retention() {
    let store = ScheduleStore::new();
    let mut entry = every_second();
    entry.state.notes = "owned by user".into();
    entry.spec.exclude_calendars[0].day_of_month = vec![Range {
        start: 1,
        end: 15,
        step: 1,
    }];
    let (namespace, id) = keys(&entry);
    let token = store.create(entry).unwrap();
    let mut runtime = make_runtime(Arc::new(InMemoryStore::default()));
    let recorder = DebuggingRecorder::new();
    {
        let _guard = metrics::set_default_local_recorder(&recorder);
        evaluate_all_schedules(&store, &runtime, START, START + Duration::seconds(1)).await;
        evaluate_all_schedules(&store, &runtime, day(5), day(5) + Duration::seconds(1)).await;
    }
    assert_counter(&recorder, "schedule_compute_limit_exceeded");
    let stopped = store.describe(namespace, &id).unwrap();
    assert_eq!(stopped.info.wakeup, Wakeup::Stopped);
    assert_eq!(stopped.info.action_count, 0);
    assert_eq!(stopped.state.notes, "owned by user");
    assert!(!stopped.state.paused);
    assert_eq!(stopped.conflict_token, token);
    assert!(stopped.future_action_times(day(5), 10).is_empty());

    let idle = ScheduleStore::new();
    idle.create(stopped).unwrap();
    assert!(
        idle.remove_expired(day(7) - Duration::seconds(1))
            .is_empty()
    );
    assert_eq!(idle.remove_expired(day(7)), [(namespace, id.clone())]);

    store
        .update(namespace, &id, &token, |current| {
            current.spec.exclude_calendars = vec![seconds(0, 0)];
            current.info.update_time = Some(day(5));
        })
        .unwrap();
    evaluate_all_schedules(&store, &runtime, day(5), day(5) + Duration::seconds(1)).await;
    assert_eq!(store.describe(namespace, &id).unwrap().info.action_count, 1);
    shutdown(&mut runtime).await;
}

#[cfg(feature = "conformance")]
#[test]
fn a_failed_lookahead_discards_only_the_query_prefix() {
    crate::conformance::install_registry_reads();
    let key = "scheduler.specMaxIterations";
    tokeira_conformance::overrides()
        .set(key, tokeira_conformance::OverrideValue::Int(3))
        .unwrap();
    let mut entry = every_second();
    entry.spec.exclude_calendars = vec![seconds(2, 4)];
    let end = START + Duration::seconds(1);
    assert!(list_schedule_matching_times(&entry, START, end).is_err());
    assert_eq!(entry.future_action_times(START, 10), [end]);
    let store = ScheduleStore::new();
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let current = store.describe(namespace, &id).unwrap();
    assert_eq!(store.due_times(&current, START, end), [end]);
    assert_eq!(
        store.describe(namespace, &id).unwrap().info.wakeup,
        Wakeup::Stopped
    );
    tokeira_conformance::overrides().clear(key);
}

#[cfg(feature = "conformance")]
#[test]
fn live_override_changes_the_bound_and_clearing_restores_it() {
    crate::conformance::install_registry_reads();
    let registry = tokeira_conformance::overrides();
    let key = "scheduler.specmaxiterations";
    let mut entry = every_second();
    entry.spec.end_time = Some(START + Duration::seconds(1000));
    let list = || list_schedule_matching_times(&entry, START, START + Duration::seconds(1));
    for (value, failed) in [
        (1001, false),
        (1000, true),
        (0, false),
        (-1, false),
        (1, true),
    ] {
        registry
            .set(key, tokeira_conformance::OverrideValue::Int(value))
            .unwrap();
        assert_eq!(list().is_err(), failed);
    }
    registry.clear(key);
    assert!(list().unwrap().is_empty());
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 29
    // Only distinct, consecutive excluded times consume a next-time search.
    #[test]
    fn consecutive_exclusions_match_an_independent_walk(
        cases in prop::collection::vec((any::<bool>(), any::<bool>()), 1..=60),
        period in 1usize..=10,
        warn in 1usize..=6,
        max in 1usize..=10,
    ) {
        let mut entry = every_second();
        entry.spec.intervals[0].interval = Duration::seconds(period as i64);
        entry.spec.intervals.push(entry.spec.intervals[0].clone());
        entry.spec.exclude_calendars.clear();
        for (s, &(include, exclude)) in cases.iter().enumerate() {
            let calendar = seconds(s as i32, s as i32);
            if include {
                entry.spec.structured_calendars.push(calendar.clone());
            }
            if exclude {
                entry.spec.exclude_calendars.extend([calendar.clone(), calendar]);
            }
        }
        let end = START + Duration::seconds(cases.len() as i64 - 1);
        entry.spec.end_time = Some(end);
        let result = search(&entry.spec, START, end, &entry.schedule_id, usize::MAX, Limits { warn, max });
        let mut expected = Vec::new();
        let mut run = 0;
        let mut longest = 0;
        for (s, (include, exclude)) in cases.into_iter().enumerate() {
            if !include && s % period != 0 {
                continue;
            }
            if !exclude {
                expected.push(START + Duration::seconds(s as i64));
                run = 0;
                continue;
            }
            run += 1;
            longest = longest.max(run);
            if run == max {
                break;
            }
        }
        let outcome = if longest == max { Outcome::Exceeded } else if longest >= warn { Outcome::Warning } else { Outcome::Normal };
        prop_assert_eq!(result.outcome, outcome);
        prop_assert_eq!(result.times, expected);
    }
}
