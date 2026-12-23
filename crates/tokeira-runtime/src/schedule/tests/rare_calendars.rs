//! Calendars that fire rarely or never: their next times and idle retention
//! searched to the last calendar year, and the walk that finds them.

use jiff::{SignedDuration, Timestamp};
use time::macros::datetime;

use super::*;
use crate::schedule::search::probe;

const NOW: OffsetDateTime = datetime!(2026-12-17 09:00 UTC);

fn only(value: i32) -> Vec<Range> {
    every(value, value)
}

fn every(start: i32, end: i32) -> Vec<Range> {
    vec![Range {
        start,
        end,
        step: 1,
    }]
}

fn noon(
    day_of_month: Vec<Range>,
    month: Vec<Range>,
    day_of_week: Vec<Range>,
) -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        second: only(0),
        minute: only(0),
        hour: only(12),
        day_of_month,
        month,
        year: Vec::new(),
        day_of_week,
        comment: String::new(),
    }
}

fn daily_at(hour: i32) -> StructuredCalendarSpec {
    let mut calendar = noon(every(1, 31), every(1, 12), every(0, 6));
    calendar.hour = only(hour);
    calendar
}

fn thirtieth_of_february() -> StructuredCalendarSpec {
    noon(only(30), only(2), every(0, 6))
}

fn leap_day_monday() -> StructuredCalendarSpec {
    noon(only(29), only(2), only(1))
}

fn calendar_entry(id: &str, calendar: StructuredCalendarSpec) -> ScheduleEntry {
    let mut entry = sample_entry(id);
    entry.spec = ScheduleSpec {
        structured_calendars: vec![calendar],
        ..Default::default()
    };
    entry.info = ScheduleInfo::new(NOW);
    entry
}

// v1.32.0 searches a calendar to 2100 and finds no 30 February, so the
// schedule has no next time and closes 7 days after its last event
// (service/worker/scheduler/calendar.go:30-35, 115-161 and
// workflow.go:1679-1705 @ v1.32.0).
#[tokio::test]
async fn a_calendar_that_never_matches_expires_seven_days_after_its_last_event() {
    let store = ScheduleStore::new();
    let entry = calendar_entry("thirtieth-of-february", thirtieth_of_february());
    let (namespace_id, schedule_id) = keys(&entry);
    store.create(entry).expect("create");

    assert!(
        store
            .remove_expired(NOW + Duration::days(7) - Duration::seconds(1))
            .await
            .is_empty()
    );
    assert_eq!(
        store.remove_expired(NOW + Duration::days(7)).await,
        vec![(namespace_id, schedule_id.clone())]
    );
    assert_eq!(
        store.describe(namespace_id, &schedule_id),
        Err(ScheduleError::NotFound)
    );
}

// 29 February is a Monday in 2044 and 2072 and in no other year to 2100.
// v1.32.0 shows both as future action times and keeps the schedule
// (service/worker/scheduler/workflow.go:1107-1150, 1679-1691 @ v1.32.0).
#[tokio::test]
async fn a_leap_day_monday_calendar_shows_its_next_times_and_stays() {
    let store = ScheduleStore::new();
    let entry = calendar_entry("leap-day-monday", leap_day_monday());
    let (namespace_id, schedule_id) = keys(&entry);
    assert_eq!(
        entry.future_action_times(10),
        [
            datetime!(2044-02-29 12:00 UTC),
            datetime!(2072-02-29 12:00 UTC)
        ]
    );
    let mut eastern = entry.clone();
    eastern.spec.timezone_name = "America/New_York".to_string();
    eastern.conflict_token = encode_token(2);
    assert_eq!(
        eastern.future_action_times(10),
        [
            datetime!(2044-02-29 17:00 UTC),
            datetime!(2072-02-29 17:00 UTC)
        ]
    );
    store.create(entry).expect("create");

    assert!(
        store
            .remove_expired(NOW + Duration::days(8))
            .await
            .is_empty()
    );
    assert!(store.describe(namespace_id, &schedule_id).is_ok());
}

// The times a search found are held on the entry, but only for that
// version: an update moves the conflict token, and a snapshot read before
// it cannot answer for the schedule after it, even when the update leaves
// the update time, and with it the shared search state, unchanged.
#[test]
fn a_held_answer_speaks_for_its_version_only() {
    let store = ScheduleStore::new();
    let entry = calendar_entry("never-then-daily", thirtieth_of_february());
    let (namespace_id, schedule_id) = keys(&entry);
    let token = store.create(entry).expect("create");
    let before = store
        .describe(namespace_id, &schedule_id)
        .expect("describe");
    let updated = store
        .update(namespace_id, &schedule_id, &token, |entry| {
            entry.spec.structured_calendars = vec![daily_at(12)];
        })
        .expect("update");

    assert!(before.future_action_times(10).is_empty());
    let search = &before.info.search;
    let later = NOW + Duration::days(1);
    assert_eq!(
        search.held_times(&before.conflict_token, later, 10),
        Some(Vec::new())
    );
    assert_eq!(search.held_times(&updated.conflict_token, later, 10), None);
    assert_eq!(
        updated.future_action_times(1),
        [datetime!(2026-12-17 12:00 UTC)]
    );
    let stored = store
        .describe(namespace_id, &schedule_id)
        .expect("describe");
    assert_eq!(
        stored.future_action_times(1),
        [datetime!(2026-12-17 12:00 UTC)]
    );
}

// No time after an instant says nothing about the times before it.
#[test]
fn a_held_answer_speaks_only_for_later_instants() {
    let mut entry = sample_entry("ended");
    entry.spec.end_time = Some(day(5));

    assert!(entry.times_after(day(6), 1).is_empty());
    assert!(entry.times_after(day(7), 1).is_empty());
    assert_eq!(
        entry.times_after(day(4), 1),
        [day(4) + Duration::minutes(1)]
    );
}

// Describe, list and the idle check of a rare calendar search once between
// its next times, not once per call: the times found answer for every later
// instant until the first of them arrives, and for any count they cover.
#[test]
fn describe_list_and_the_idle_check_search_once_per_next_time() {
    let entry = calendar_entry("leap-day-monday", leap_day_monday());
    let searches = || probe::NEXT_TIME_SEARCHES.get();
    let first = datetime!(2044-02-29 12:00 UTC);
    let second = datetime!(2072-02-29 12:00 UTC);

    assert_eq!(entry.future_action_times(10), [first, second]);
    assert_eq!(
        entry.times_after(NOW + Duration::hours(1), 5),
        [first, second]
    );
    assert_eq!(entry.times_after(NOW + Duration::days(8), 1), [first]);
    assert_eq!(
        entry.times_after(first - Duration::nanoseconds(1), 10),
        [first, second]
    );
    assert_eq!(searches(), 1);
    assert_eq!(entry.times_after(first, 10), [second]);
    assert_eq!(searches(), 2);

    // A held answer that stopped at its count cannot answer for more.
    let interval = sample_entry("every-minute");
    assert_eq!(interval.times_after(day(1), 5).len(), 5);
    assert_eq!(interval.times_after(day(1), 10).len(), 10);
    assert_eq!(interval.times_after(day(1), 3).len(), 3);
    assert_eq!(searches(), 4);
}

// A schedule with limited actions shows no more future times than it has
// actions left (`getFutureActionTimes`,
// `service/worker/scheduler/workflow.go:1127-1129 @ v1.32.0`).
#[test]
fn a_limited_schedule_shows_no_more_times_than_actions_left() {
    let mut entry = sample_entry("limited");
    entry.state.limited_actions = true;
    entry.state.remaining_actions = 2;
    assert_eq!(
        entry.times_after(day(1), 10),
        [day(1) + Duration::minutes(1), day(1) + Duration::minutes(2)]
    );
    entry.state.remaining_actions = 0;
    assert!(entry.times_after(day(1), 10).is_empty());
    entry.state.limited_actions = false;
    assert_eq!(entry.times_after(day(1), 10).len(), 10);
}

// v1.32.0 compiles each calendar field but the year into the set of values
// its ranges list, so an empty one matches nothing, while an empty year
// means every year (`makeBitMatcher`, `makeYearMatcher`,
// `service/worker/scheduler/calendar.go:82-93, 344-368 @ v1.32.0`).
#[test]
fn an_empty_calendar_field_matches_nothing_but_an_empty_year_matches_all() {
    let entry = calendar_entry("no-weekday", noon(only(1), only(1), Vec::new()));
    assert!(entry.future_action_times(1).is_empty());
    let mut no_second = daily_at(12);
    no_second.second = Vec::new();
    assert!(
        calendar_entry("no-second", no_second)
            .future_action_times(1)
            .is_empty()
    );

    let entry = calendar_entry("any-year", noon(only(1), only(1), every(0, 6)));
    assert_eq!(
        entry.future_action_times(1),
        [datetime!(2027-01-01 12:00 UTC)]
    );
}

// A field that matches no value in its range, or days of the month that
// fall in none of the calendar's months, rule the calendar out before the
// walk begins, so it costs no step of the walk however often it is asked
// about; the spec's other calendars still fire.
#[test]
fn a_calendar_that_can_match_nothing_is_never_walked() {
    let mut minute_sixty = daily_at(0);
    minute_sixty.hour = every(0, 23);
    minute_sixty.minute = only(60);
    probe::STEPS.set(0);
    for calendar in [minute_sixty.clone(), thirtieth_of_february()] {
        let entry = calendar_entry("never", calendar);
        assert!(entry.future_action_times(1).is_empty());
    }
    assert_eq!(probe::STEPS.get(), 0);

    let mut both = calendar_entry("dead-and-live", minute_sixty);
    both.spec
        .structured_calendars
        .push(noon(only(1), only(1), every(0, 6)));
    assert_eq!(
        both.future_action_times(2),
        [
            datetime!(2027-01-01 12:00 UTC),
            datetime!(2028-01-01 12:00 UTC)
        ]
    );
}

#[test]
fn a_month_skip_finds_only_the_first_copy_of_a_fixed_hour() {
    let mut calendar = noon(only(1), only(11), every(0, 6));
    calendar.hour = only(1);
    calendar.minute = only(30);
    let spec = ScheduleSpec {
        structured_calendars: vec![calendar],
        timezone_name: "America/New_York".to_string(),
        ..Default::default()
    };
    probe::STEPS.set(0);
    let times = compute_matching_times(
        &spec,
        datetime!(2026-09-15 00:00 UTC),
        datetime!(2027-12-31 00:00 UTC),
        &ScheduleId("repeated".to_string()),
    );
    assert_eq!(
        times,
        [
            datetime!(2026-11-01 05:30 UTC),
            datetime!(2027-11-01 05:30 UTC),
        ]
    );
    assert!(probe::STEPS.get() <= STEP_BOUND, "{}", probe::STEPS.get());
}

// v1.32.0's calendar walk gives up past its local year 2100, and any time
// whose UTC year is past 2100 ends the spec (`calendar.go:159-161`,
// `spec.go:301-303 @ v1.32.0`). Tokyo's last 03:00 is on local 31 December
// 2100, though 1 January 2101 03:00 there is still 2100 in UTC; New York's
// last 22:00 is on 30 December, as its 31 December 22:00 is 2101 in UTC.
#[test]
fn the_last_calendar_times_are_those_of_local_and_utc_year_2100() {
    let from = datetime!(2100-12-29 00:00 UTC);
    let mut tokyo = calendar_entry("tokyo", daily_at(3));
    tokyo.spec.timezone_name = "Asia/Tokyo".to_string();
    assert_eq!(
        tokyo.times_after(from, 10),
        [
            datetime!(2100-12-29 18:00 UTC),
            datetime!(2100-12-30 18:00 UTC)
        ]
    );
    let mut new_york = calendar_entry("new-york", daily_at(22));
    new_york.spec.timezone_name = "America/New_York".to_string();
    assert_eq!(
        new_york.times_after(from, 10),
        [
            datetime!(2100-12-29 03:00 UTC),
            datetime!(2100-12-30 03:00 UTC),
            datetime!(2100-12-31 03:00 UTC)
        ]
    );
}

// Go 1.26.8 Time.MarshalBinary and go-farm Fingerprint32 for the
// default namespace and "jittered" give 2230884374 at Unix second 1
// (service/worker/scheduler/spec.go:388-407 @ v1.32.0).
#[test]
fn jitter_uses_the_namespace_and_whole_milliseconds_up_to_the_next_time_or_cap() {
    let start = OffsetDateTime::UNIX_EPOCH;
    let nominal = start + Duration::seconds(1);
    for (interval, jitter, millis) in [
        (60, Duration::microseconds(999), 0),
        (60, Duration::microseconds(1_234_999), 640),
        (1, Duration::days(100), 519),
        (10_000_000, Duration::days(100), 2_230_884_373),
    ] {
        let mut entry = sample_entry("jittered");
        entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
        entry.spec.intervals[0].interval = Duration::seconds(interval);
        entry.spec.intervals[0].phase = Some(Duration::seconds(1 % interval));
        entry.spec.jitter = Some(jitter);
        let expected = nominal + Duration::milliseconds(millis);
        assert_eq!(entry.future_action_times(1), [expected]);
        assert_eq!(
            list_schedule_matching_times(&entry, start, expected).unwrap(),
            [expected]
        );
    }
}

// The end of 2100 is tested against a time's nominal value, before jitter,
// so jitter may carry the last time into 2101 (`spec.go:328, 333-338 @
// v1.32.0`); the last time is shown, not lost.
#[test]
fn jitter_may_carry_the_last_time_past_2100() {
    let mut last_second = daily_at(23);
    last_second.minute = only(59);
    last_second.second = only(59);
    let mut entry = calendar_entry("jittered", last_second);
    entry.namespace_id = tokeira_types::DEFAULT_NAMESPACE_ID;
    entry.spec.jitter = Some(Duration::hours(1));
    let nominal = datetime!(2100-12-31 23:59:59 UTC);
    // Go's Fingerprint32 at Unix second 4_133_980_799 is 1_060_223_461.
    let jittered = nominal + Duration::milliseconds(888_669);
    assert_eq!(
        apply_jitter(nominal, Some(Duration::days(100)), &entry.jitter_seed()),
        nominal + Duration::milliseconds(1_060_223_460)
    );
    assert_eq!(
        entry.times_after(datetime!(2100-12-31 00:00 UTC), 10),
        [jittered]
    );
}

// Bookkeeping the engine does as a schedule's workflow starts and runs
// leaves the conflict token where describe read it, as v1.32.0 moves it
// only on an update, a pause or unpause, a pause on failure and the use of
// a remaining action (`service/worker/scheduler/workflow.go:511, 516, 768,
// 938, 1028 @ v1.32.0`). So an update with that token succeeds, and the idle
// check of a rare calendar searches once, not once per tick.
#[tokio::test]
async fn a_running_workflow_leaves_the_token_and_the_held_times_alone() {
    let store = Arc::new(ScheduleStore::new());
    let entry = calendar_entry("leap-day-monday-running", leap_day_monday());
    let (namespace_id, schedule_id) = keys(&entry);
    store.create(entry).expect("create");
    let runtime = clocked_runtime(Arc::new(FixedClock(NOW)));
    let described = store
        .describe(namespace_id, &schedule_id)
        .expect("describe");
    trigger_schedule_action(&store, &runtime, namespace_id, &schedule_id, NOW, true)
        .await
        .expect("trigger");

    let searches = probe::NEXT_TIME_SEARCHES.get();
    let idle = NOW + Duration::days(8);
    for tick in 1..=3 {
        let now = idle + Duration::seconds(tick);
        tick_and_settle(&store, &runtime, now - Duration::seconds(1), now).await;
        store.background_searches_settled().await;
    }
    let stored = store
        .describe(namespace_id, &schedule_id)
        .expect("describe");
    assert_eq!(stored.info.running_workflows.len(), 1);
    assert_eq!(stored.conflict_token, described.conflict_token);
    assert_eq!(
        probe::NEXT_TIME_SEARCHES.get() - searches + store.background_next_time_searches(),
        1
    );
    store
        .update(
            namespace_id,
            &schedule_id,
            &described.conflict_token,
            |entry| entry.state.notes = "edited".into(),
        )
        .expect("an update with the token describe gave");
    finish(&store, runtime).await;
}

#[test]
fn bookkeeping_moves_the_token_only_for_a_pause_or_a_used_action() {
    let store = ScheduleStore::new();
    let mut entry = sample_entry("bookkeeping");
    entry.state.limited_actions = true;
    entry.state.remaining_actions = 2;
    let (namespace_id, schedule_id) = keys(&entry);
    let token = store.create(entry).expect("create");
    let record = |change: fn(&mut ScheduleEntry)| {
        store
            .record(namespace_id, &schedule_id, change)
            .expect("record")
            .conflict_token
    };

    let counted = record(|entry| {
        entry.info.action_count += 1;
        entry.info.running_workflows.clear();
    });
    assert_eq!(counted, token);
    let used = record(|entry| entry.state.remaining_actions -= 1);
    assert_ne!(used, counted);
    let paused = record(|entry| entry.state.paused = true);
    assert_ne!(paused, used);
}

fn arb_field(low: i32, high: i32) -> impl Strategy<Value = Vec<Range>> {
    prop_oneof![
        Just(every(low, high)),
        prop::collection::vec((low..=high + 1, 0..=(high - low), 1..=5), 1..=2).prop_map(
            move |ranges| {
                ranges
                    .into_iter()
                    .map(|(start, span, step)| Range {
                        start,
                        end: start + span,
                        step,
                    })
                    .collect()
            }
        ),
    ]
}

// Sixteen months, three offset changes with two boundaries each,
// and room to reach both matching days, hours and minutes.
const STEP_BOUND: u64 = 40;

// Every minute value is 0 or 30 and every offset is a whole half hour, so
// every time any of these calendars can match lies on a half-hour grid in UTC.
fn arb_half_hour_calendar() -> impl Strategy<Value = StructuredCalendarSpec> {
    (
        prop_oneof![
            Just(only(0)),
            Just(only(30)),
            Just(vec![Range {
                start: 0,
                end: 30,
                step: 30
            }])
        ],
        arb_field(0, 23),
        arb_field(1, 31),
        arb_field(1, 12),
        arb_field(0, 6),
        prop_oneof![Just(Vec::new()), (2027..=2029).prop_map(only)],
    )
        .prop_map(|(minute, hour, day_of_month, month, day_of_week, year)| {
            StructuredCalendarSpec {
                second: only(0),
                minute,
                hour,
                day_of_month,
                month,
                year,
                day_of_week,
                comment: String::new(),
            }
        })
}

// Feature: v132-lifecycle-fidelity, Property 29
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    // Skipping fields finds the same instants as resolving every half hour in civil order.
    #[test]
    fn prop_the_calendar_walk_finds_every_matching_time(
        calendars in prop::collection::vec(arb_half_hour_calendar(), 1..=2),
        zone in prop_oneof![
            Just(""),
            Just("America/New_York"),
            Just("Europe/London"),
            Just("Australia/Lord_Howe"),
        ],
        start_days in 0i64..1100,
    ) {
        let spec = ScheduleSpec {
            structured_calendars: calendars,
            timezone_name: zone.to_string(),
            ..Default::default()
        };
        let start = datetime!(2026-01-01 00:00 UTC) + Duration::days(start_days);
        let end = start + Duration::days(400);
        let tz = local_time::zone(zone).unwrap();
        let mut expected = Vec::new();
        let mut local = tz.to_datetime(Timestamp::from_second((start - Duration::days(1)).unix_timestamp()).unwrap());
        let until = tz.to_datetime(Timestamp::from_second((end + Duration::days(1)).unix_timestamp()).unwrap());
        while local <= until {
            for cal in &spec.structured_calendars {
                if field_matches(&cal.minute, i32::from(local.minute()))
                    && field_matches(&cal.hour, i32::from(local.hour()))
                    && field_matches(&cal.day_of_month, i32::from(local.day()))
                    && field_matches(&cal.month, i32::from(local.month()))
                    && year_matches(&cal.year, i32::from(local.year()))
                    && field_matches(&cal.day_of_week, i32::from(local.weekday().to_sunday_zero_offset())) {
                    let ts = tz.to_ambiguous_timestamp(local).compatible().unwrap();
                    let time = OffsetDateTime::from_unix_timestamp(ts.as_second()).unwrap();
                    if (start..=end).contains(&time) {
                        expected.push(time);
                    }
                }
            }
            local += SignedDuration::from_secs(1800);
        }
        expected.sort_unstable();
        expected.dedup();
        let found = search(
            &spec,
            start,
            end,
            "walk",
            usize::MAX,
            Limits::current(),
        );
        prop_assert_eq!(found.scheduled_times(), expected);
    }
}
