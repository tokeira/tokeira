//! Exclusion boundaries and the different consequences for reads and automatic starts.

use std::{io::Write, sync::Mutex};

use metrics_util::debugging::{DebugValue, DebuggingRecorder};

use super::*;
use crate::{
    schedule::{pass::BUFFER_LIMIT, search::probe},
    test_clock::TestClock,
};
use tokeira_clock::Clock;

const START: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;

fn seconds(start: i32, end: i32) -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        second: vec![Range {
            start,
            end,
            step: 1,
        }],
        minute: every(0, 59),
        hour: every(0, 23),
        day_of_month: every(1, 31),
        month: every(1, 12),
        year: vec![],
        day_of_week: every(0, 6),
        comment: String::new(),
    }
}

fn every(start: i32, end: i32) -> Vec<Range> {
    vec![Range {
        start,
        end,
        step: 1,
    }]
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
    for n in 1..=4 {
        let end = first + Duration::seconds(n - 1);
        entry.spec.end_time = Some(end);
        let result = search(
            &entry.spec,
            first,
            first,
            &entry.jitter_seed(),
            1,
            Limits { warn: 2, max: 4 },
        );
        assert_eq!(result.exceeded, n == 4);
        assert_eq!(
            result.warnings,
            if n == 2 || n == 3 { vec![None] } else { vec![] }
        );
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
            &entry.jitter_seed(),
            1,
            Limits { warn: 3, max },
        )
    };
    let resolved = check(4);
    assert_eq!(resolved.times, [unjittered(START + Duration::seconds(3))]);
    assert_eq!(resolved.warnings, [Some(resolved.times[0].scheduled)]);
    let stopped = check(3);
    assert!(stopped.times.is_empty());
    assert!(stopped.warnings.is_empty());
    assert!(stopped.exceeded);
}

#[test]
fn sparse_candidates_span_the_preview_horizon() {
    let mut entry = every_second();
    entry.spec.intervals[0].interval = Duration::days(200);
    let result = search(
        &entry.spec,
        START,
        day(1),
        &entry.jitter_seed(),
        1,
        Limits { warn: 2, max: 3 },
    );
    assert!(result.exceeded);
}

#[test]
fn interval_and_calendar_ties_count_once_before_jitter() {
    let mut entry = every_second();
    entry.spec.intervals[0].phase = Some(Duration::milliseconds(500));
    entry.spec.structured_calendars.push(seconds(0, 59));
    entry.spec.exclude_calendars = vec![seconds(0, 1)];
    entry.spec.jitter = Some(Duration::seconds(10));
    let matches = search(
        &entry.spec,
        START,
        day(1),
        &entry.jitter_seed(),
        1,
        Limits { warn: 2, max: 3 },
    );
    assert_eq!(matches.warnings, [Some(matches.times[0].scheduled)]);
    assert_eq!(matches.times[0].scheduled.unix_timestamp(), 2);
}

#[test]
fn every_calendar_counts_an_excluded_repeated_time_once() {
    let mut entry = every_second();
    entry.spec.timezone_name = "America/New_York".into();
    entry.spec.intervals.clear();
    let start = time::macros::datetime!(2026-11-01 04:00:01 UTC);
    entry.spec.end_time = Some(start + Duration::hours(2));
    let mut calendar = seconds(0, 0);
    calendar.minute = every(0, 0);
    for hours in [every(1, 1), every(0, 23)] {
        calendar.hour = hours;
        entry.spec.structured_calendars = vec![calendar.clone()];
        let matches = search(
            &entry.spec,
            start,
            start,
            &entry.jitter_seed(),
            1,
            Limits { warn: 1, max: 2 },
        );
        assert_eq!(matches.excluded, 1);
        assert!(!matches.exceeded);
        assert_eq!(matches.warnings, [None]);
    }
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

fn assert_counters(recorder: &DebuggingRecorder, namespace: &str, warnings: u64, exceeded: u64) {
    let counters = recorder.snapshotter().snapshot().into_vec();
    let mut expected = HashMap::from([
        ("schedule_compute_limit_warning", warnings),
        ("schedule_compute_limit_exceeded", exceeded),
    ]);
    expected.retain(|_, count| *count > 0);
    for (key, _, _, value) in counters {
        // A pass awaits, and the runtime's own tasks then count on this thread too.
        if !key.key().name().starts_with("schedule_compute_limit") {
            continue;
        }
        assert_eq!(
            expected.remove(key.key().name()).map(DebugValue::Counter),
            Some(value)
        );
        let labels: HashMap<_, _> = key.key().labels().map(|l| (l.key(), l.value())).collect();
        assert_eq!(
            labels,
            [("namespace", namespace), ("scheduler_backend", "legacy")].into()
        );
    }
    assert!(expected.is_empty(), "missing counters: {expected:?}");
}

#[test]
fn backfill_warns_for_each_search_including_exhaustion_and_reads_are_silent() {
    let mut entry = every_second();
    entry.spec.exclude_calendars[0].day_of_month = vec![Range {
        start: 1,
        end: 3,
        step: 2,
    }];
    entry.spec.end_time = Some(day(3) - Duration::seconds(1));
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        assert_eq!(entry.times_after(START - Duration::seconds(1), 1), [day(1)]);
        assert_eq!(
            list_schedule_matching_times(&entry, START - Duration::seconds(1), day(1)).unwrap(),
            [day(1)]
        );
        assert!(recorder.snapshotter().snapshot().into_vec().is_empty());
        let times = schedule_backfill_times(&entry, START, day(3));
        assert_eq!(times.first(), Some(&day(1)));
        assert_eq!(times.last(), Some(&(day(2) - Duration::seconds(1))));
    });
    assert_counters(&recorder, "default", 2, 0);
}

/// A store whose tick searches record into `recorder` on the blocking pool.
fn recorded_store() -> (ScheduleStore, Arc<DebuggingRecorder>) {
    let recorder = Arc::new(DebuggingRecorder::new());
    let gate = Arc::new(SearchGate::default());
    gate.record_to(Arc::clone(&recorder));
    (ScheduleStore::with_search_gate(gate), recorder)
}

#[tokio::test]
async fn each_resolved_time_warns_once_across_ticks_and_backfill() {
    let mut entry = every_second();
    entry.namespace = "billing".into();
    entry.spec.start_time = Some(day(1));
    entry.spec.exclude_calendars[0].day_of_month = vec![Range {
        start: 2,
        end: 4,
        step: 2,
    }];
    let (store, recorder) = recorded_store();
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    {
        let _guard = metrics::set_default_local_recorder(&*recorder);
        let initial = read();
        let due = store.due_times(&initial, START, day(3));
        // A whole day of seconds is due. The buffer holds the first 1,000.
        assert_eq!(due.len(), BUFFER_LIMIT);
        assert_eq!(due.first(), Some(&day(2)));
        assert_eq!(due.last(), Some(&(day(2) + Duration::seconds(999))));
        assert_eq!(read().info.buffer_dropped, 86_400 - 1_000);
        assert!(store.due_times(&initial, START, day(2)).is_empty());
        store.background_searches_settled().await;
        assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(day(4))));

        store
            .update(namespace, &id, &[], |current| current.state.paused = true)
            .unwrap();
        let paused = read();
        assert_eq!(paused.info.search.wakeup, Wakeup::At(unjittered(day(4))));
        assert!(
            store
                .due_times(&paused, day(3), day(3) + Duration::hours(1))
                .is_empty()
        );
        assert_eq!(schedule_backfill_times(&paused, day(3), day(4)), [day(4)]);
        store
            .update(namespace, &id, &[], |current| current.state.paused = false)
            .unwrap();
        assert_eq!(store.due_times(&read(), day(3), day(4)), [day(4)]);
        assert_eq!(schedule_backfill_times(&read(), day(1), day(2)), [day(2)]);
        store.background_searches_settled().await;
    }
    assert_counters(&recorder, "billing", 2, 0);
}

#[tokio::test]
async fn changing_the_spec_clears_warnings_shared_by_overlapping_backfills() {
    let mut entry = every_second();
    entry.spec.exclude_calendars[0].day_of_month = vec![Range {
        start: 1,
        end: 2,
        step: 1,
    }];
    let (store, recorder) = recorded_store();
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    {
        let _guard = metrics::set_default_local_recorder(&*recorder);
        assert!(schedule_backfill_times(&read(), START, day(1)).is_empty());
        assert_eq!(schedule_backfill_times(&read(), day(1), day(2)), [day(2)]);
        assert!(store.due_times(&read(), START, day(1)).is_empty());
        store.background_searches_settled().await;
        assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(day(2))));
        store
            .update(namespace, &id, &[], |entry| {
                entry.spec.end_time = Some(day(2));
            })
            .unwrap();
        assert_eq!(schedule_backfill_times(&read(), START, day(2)), [day(2)]);
    }
    assert_counters(&recorder, "default", 2, 0);
}

#[tokio::test]
async fn a_full_update_can_warn_again_for_the_same_wakeup() {
    let mut entry = every_second();
    entry.spec.exclude_calendars[0].day_of_month = vec![Range {
        start: 1,
        end: 2,
        step: 1,
    }];
    let (store, recorder) = recorded_store();
    let (namespace, id) = keys(&entry);
    let token = store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    {
        let _guard = metrics::set_default_local_recorder(&*recorder);
        let update = START + Duration::seconds(1);
        assert!(store.due_times(&read(), START, update).is_empty());
        store.background_searches_settled().await;
        assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(day(2))));
        let changed = store
            .update(namespace, &id, &token, |current| {
                current.policies.pause_on_failure = true;
                current.info.update_time = Some(update);
            })
            .unwrap();
        assert!(store.due_times(&changed, update, day(1)).is_empty());
        store.background_searches_settled().await;
        assert_eq!(read().info.search.wakeup, Wakeup::At(unjittered(day(2))));

        let later = store
            .update(namespace, &id, &changed.conflict_token, |current| {
                current.info.update_time = Some(day(2) + Duration::milliseconds(500));
            })
            .unwrap();
        let next = day(2) + Duration::seconds(1);
        assert_eq!(store.due_times(&later, day(1), next), [next]);
        store.background_searches_settled().await;
    }
    assert_counters(&recorder, "default", 2, 0);
}

#[tokio::test(start_paused = true)]
async fn a_paused_schedule_at_the_exclusion_limit_does_not_repeat_a_preview_search() {
    let clock = TestClock::new();
    let store = ScheduleStore::new();
    let mut entry = every_second();
    entry.info = ScheduleInfo::new(clock.now());
    entry.state.paused = true;
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let start = clock.now();
    tokio::time::advance(StdDuration::from_secs(1)).await;
    assert!(store.due_times(&read(), start, clock.now()).is_empty());
    store.background_searches_settled().await;
    assert!(read().future_action_times(10).is_empty());
    let searches = probe::NEXT_TIME_SEARCHES.get();
    tokio::time::advance(StdDuration::from_secs(1)).await;
    assert_eq!(read().held_future_action_times(10), Some(vec![]));
    assert!(read().future_action_times(10).is_empty());
    assert!(read().list_future_action_times(5).is_empty());
    assert_eq!(probe::NEXT_TIME_SEARCHES.get(), searches);
}

#[tokio::test]
async fn a_full_update_retries_a_hard_stop_but_pause_and_unpause_keep_it() {
    let (store, recorder) = recorded_store();
    let entry = every_second();
    let (namespace, id) = keys(&entry);
    let token = store.create(entry).unwrap();
    let read = || store.describe(namespace, &id).unwrap();
    let at = |second| START + Duration::seconds(second);
    {
        let _guard = metrics::set_default_local_recorder(&*recorder);
        assert!(store.due_times(&read(), START, at(1)).is_empty());
        store.background_searches_settled().await;
        assert_eq!(read().info.search.wakeup, Wakeup::LimitExceeded);
        let changed = store
            .update(namespace, &id, &token, |current| {
                current.state.notes = "updated".into();
                current.info.update_time = Some(at(1));
            })
            .unwrap();
        assert_eq!(changed.info.search.wakeup, Wakeup::Unsearched);
        assert!(store.due_times(&changed, at(1), at(2)).is_empty());
        store.background_searches_settled().await;
        assert_eq!(read().info.search.wakeup, Wakeup::LimitExceeded);

        for (second, paused) in [(2, true), (3, false)] {
            let patched = store
                .update(namespace, &id, &[], |current| current.state.paused = paused)
                .unwrap();
            assert_eq!(patched.info.search.wakeup, Wakeup::LimitExceeded);
            assert!(
                store
                    .due_times(&patched, at(second), at(second + 1))
                    .is_empty()
            );
        }
        store.background_searches_settled().await;
    }
    assert_counters(&recorder, "default", 0, 2);
}

#[derive(Clone, Default)]
pub(super) struct Logs(Arc<Mutex<Vec<u8>>>);

impl Logs {
    /// Collect what this thread logs until the guard is dropped.
    pub(super) fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        let logs = Self::default();
        let writer = logs.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .without_time()
            .with_ansi(false)
            .finish();
        (logs, tracing::subscriber::set_default(subscriber))
    }

    pub(super) fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl Write for Logs {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().write(buf)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn hard_stop_keeps_earlier_warnings_and_logs_each_search_with_schedule_identity() {
    let mut entry = every_second();
    entry.namespace = "billing".into();
    entry.spec.exclude_calendars[0].day_of_month = vec![
        Range {
            start: 1,
            end: 1,
            step: 1,
        },
        Range {
            start: 3,
            end: 31,
            step: 1,
        },
    ];
    let (logs, _guard) = Logs::capture();
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        let times = schedule_backfill_times(&entry, START, day(2));
        assert_eq!(times.first(), Some(&day(1)));
        assert_eq!(times.last(), Some(&(day(2) - Duration::seconds(1))));
    });
    assert_counters(&recorder, "billing", 1, 1);
    let text = logs.text();
    let lines: Vec<_> = text.lines().collect();
    assert_eq!(lines.len(), 2, "{text}");
    assert!(lines[0].contains("crossed the warn threshold"));
    assert!(lines[1].contains("taking no further action until the spec is changed"));
    for line in lines {
        assert!(line.contains("WARN"));
        assert!(line.contains("namespace=billing"));
        assert!(line.contains("schedule_id=exclusions"));
    }
}

#[tokio::test]
async fn a_hard_stop_survives_ticks_until_update_and_obeys_idle_retention() {
    let (store, recorder) = recorded_store();
    let store = Arc::new(store);
    let mut entry = every_second();
    entry.state.notes = "owned by user".into();
    entry.spec.exclude_calendars[0].day_of_month = vec![Range {
        start: 1,
        end: 15,
        step: 1,
    }];
    let (namespace, id) = keys(&entry);
    let token = store.create(entry).unwrap();
    let runtime = clocked_runtime(Arc::new(FixedClock(day(5) + Duration::SECOND)));
    // Only the ticks record on this thread: the runtime's own tasks run
    // while the test waits for the look-ahead.
    for now in [START, day(5)] {
        {
            let _guard = metrics::set_default_local_recorder(&*recorder);
            tick_and_settle(&store, &runtime, now, now + Duration::seconds(1)).await;
        }
        store.background_searches_settled().await;
    }
    assert_counters(&recorder, "default", 0, 1);
    let stopped = store.describe(namespace, &id).unwrap();
    assert_eq!(stopped.info.search.wakeup, Wakeup::LimitExceeded);
    assert_eq!(stopped.info.action_count, 0);
    assert_eq!(stopped.state.notes, "owned by user");
    assert!(!stopped.state.paused);
    assert_eq!(stopped.conflict_token, token);
    assert!(stopped.times_after(day(5), 10).is_empty());

    let idle = ScheduleStore::new();
    idle.create(stopped).unwrap();
    assert!(
        idle.remove_expired(day(7) - Duration::seconds(1))
            .await
            .is_empty()
    );
    assert_eq!(idle.remove_expired(day(7)).await, [(namespace, id.clone())]);

    store
        .update(namespace, &id, &token, |current| {
            current.spec.exclude_calendars = vec![seconds(0, 0)];
            current.info.update_time = Some(day(5));
        })
        .unwrap();
    tick_and_settle(&store, &runtime, day(5), day(5) + Duration::seconds(1)).await;
    assert_eq!(store.describe(namespace, &id).unwrap().info.action_count, 1);
    finish(&store, runtime).await;
}

#[cfg(feature = "conformance")]
#[tokio::test]
async fn a_failed_lookahead_discards_only_the_query_prefix() {
    crate::conformance::install_registry_reads();
    let key = "scheduler.specMaxIterations";
    tokeira_conformance::overrides()
        .set(key, tokeira_conformance::OverrideValue::Int(3))
        .unwrap();
    let mut entry = every_second();
    entry.spec.exclude_calendars = vec![seconds(2, 4)];
    let end = START + Duration::seconds(1);
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        assert!(list_schedule_matching_times(&entry, START, end).is_err());
        assert_eq!(entry.future_action_times(10), [end]);
    });
    assert_counters(&recorder, "default", 0, 0);
    let store = ScheduleStore::new();
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let current = store.describe(namespace, &id).unwrap();
    assert_eq!(store.due_times(&current, START, end), [end]);
    store.background_searches_settled().await;
    assert_eq!(
        store.describe(namespace, &id).unwrap().info.search.wakeup,
        Wakeup::LimitExceeded
    );
    tokeira_conformance::overrides().clear(key);
}

// A search that stops before finding any time is not held: a later instant
// starts part way through the run of excluded times and may get past it.
#[cfg(feature = "conformance")]
#[test]
fn a_hard_stop_before_any_time_is_not_held() {
    crate::conformance::install_registry_reads();
    let key = "scheduler.specMaxIterations";
    tokeira_conformance::overrides()
        .set(key, tokeira_conformance::OverrideValue::Int(3))
        .unwrap();
    let mut entry = every_second();
    entry.spec.exclude_calendars = vec![seconds(1, 3)];
    assert!(entry.future_action_times(1).is_empty());
    assert_eq!(
        entry.times_after(START + Duration::seconds(2), 1),
        [START + Duration::seconds(4)]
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
        let result = search(&entry.spec, START, end, &entry.jitter_seed(), usize::MAX, Limits { warn, max });
        let mut expected = Vec::new();
        let mut run = 0;
        let mut warnings = Vec::new();
        for (s, (include, exclude)) in cases.into_iter().enumerate() {
            if !include && s % period != 0 {
                continue;
            }
            if !exclude {
                let time = START + Duration::seconds(s as i64);
                expected.push(time);
                if run >= warn {
                    warnings.push(Some(time));
                }
                run = 0;
                continue;
            }
            run += 1;
            if run == max {
                break;
            }
        }
        if run >= warn && run < max {
            warnings.push(None);
        }
        prop_assert_eq!(result.exceeded, run == max);
        prop_assert_eq!(&result.warnings, &warnings);
        prop_assert_eq!(result.scheduled_times(), expected);
    }
}
