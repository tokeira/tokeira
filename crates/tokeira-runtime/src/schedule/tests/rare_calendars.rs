//! Calendars that fire rarely or never: their next times and idle retention
//! searched to the last calendar year, and the walk that finds them.

use time::macros::datetime;

use super::*;

const NOW: OffsetDateTime = datetime!(2026-12-17 09:00 UTC);

fn only(value: i32) -> Vec<Range> {
    vec![Range {
        start: value,
        end: value,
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

fn thirtieth_of_february() -> StructuredCalendarSpec {
    noon(only(30), only(2), Vec::new())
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
#[test]
fn a_calendar_that_never_matches_expires_seven_days_after_its_last_event() {
    let store = ScheduleStore::new();
    let entry = calendar_entry("thirtieth-of-february", thirtieth_of_february());
    let (namespace_id, schedule_id) = keys(&entry);
    store.create(entry).expect("create");

    assert!(
        store
            .remove_expired(NOW + Duration::days(7) - Duration::seconds(1))
            .is_empty()
    );
    assert_eq!(
        store.remove_expired(NOW + Duration::days(7)),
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
#[test]
fn a_leap_day_monday_calendar_shows_its_next_times_and_stays() {
    let store = ScheduleStore::new();
    let entry = calendar_entry("leap-day-monday", noon(only(29), only(2), only(1)));
    let (namespace_id, schedule_id) = keys(&entry);
    assert_eq!(
        entry.future_action_times(NOW, 10),
        [
            datetime!(2044-02-29 12:00 UTC),
            datetime!(2072-02-29 12:00 UTC)
        ]
    );
    let mut eastern = entry.clone();
    eastern.spec.timezone_name = "America/New_York".to_string();
    eastern.conflict_token = encode_token(2);
    assert_eq!(
        eastern.future_action_times(NOW, 10),
        [
            datetime!(2044-02-29 17:00 UTC),
            datetime!(2072-02-29 17:00 UTC)
        ]
    );
    store.create(entry).expect("create");

    assert!(store.remove_expired(NOW + Duration::days(8)).is_empty());
    assert!(store.describe(namespace_id, &schedule_id).is_ok());
}

// The answer that a version of the schedule can never fire is remembered on
// the entry, but only for that version: an update moves the conflict token,
// and a snapshot read before it cannot answer for the schedule after it,
// even when the update leaves the update time, and with it the shared search
// state, unchanged.
#[test]
fn a_never_fires_answer_holds_for_its_version_only() {
    let store = ScheduleStore::new();
    let entry = calendar_entry("never-then-daily", thirtieth_of_february());
    let (namespace_id, schedule_id) = keys(&entry);
    let token = store.create(entry).expect("create");
    let before = store
        .describe(namespace_id, &schedule_id)
        .expect("describe");
    let updated = store
        .update(namespace_id, &schedule_id, &token, |entry| {
            entry.spec.structured_calendars = vec![noon(Vec::new(), Vec::new(), Vec::new())];
        })
        .expect("update");

    assert!(before.future_action_times(NOW, 10).is_empty());
    let search = &before.info.search;
    assert!(search.never_fires_after(&before.conflict_token, NOW + Duration::days(1)));
    assert!(!search.never_fires_after(&updated.conflict_token, NOW + Duration::days(1)));
    assert_eq!(
        updated.future_action_times(NOW, 1),
        [datetime!(2026-12-17 12:00 UTC)]
    );
    let stored = store
        .describe(namespace_id, &schedule_id)
        .expect("describe");
    assert_eq!(
        stored.future_action_times(NOW, 1),
        [datetime!(2026-12-17 12:00 UTC)]
    );
}

// No time after an instant says nothing about the times before it.
#[test]
fn a_never_fires_answer_speaks_only_for_later_instants() {
    let mut entry = sample_entry("ended");
    entry.spec.end_time = Some(day(5));

    assert!(entry.future_action_times(day(6), 1).is_empty());
    assert!(entry.future_action_times(day(7), 1).is_empty());
    assert_eq!(
        entry.future_action_times(day(4), 1),
        [day(4) + Duration::minutes(1)]
    );
}

// A field that matches no value in its range rules its calendar out, which
// the walk then skips entirely; the spec's other calendars still fire.
#[test]
fn a_calendar_whose_field_matches_nothing_never_fires() {
    let mut never = noon(only(1), only(1), Vec::new());
    never.second = only(60);
    let entry = calendar_entry("dead-calendar", never.clone());
    assert!(entry.future_action_times(NOW, 1).is_empty());

    let mut both = calendar_entry("dead-and-live", never);
    both.spec
        .structured_calendars
        .push(noon(only(1), only(1), Vec::new()));
    assert_eq!(
        both.future_action_times(NOW, 2),
        [
            datetime!(2027-01-01 12:00 UTC),
            datetime!(2028-01-01 12:00 UTC)
        ]
    );
}

// A month the calendar rules out is skipped whole, landing at local
// midnight on the 1st; the transition that follows that night still yields
// both occurrences of the repeated hour (2026-11-01 in New York).
#[test]
fn a_month_skip_keeps_both_occurrences_of_a_repeated_hour() {
    let mut calendar = noon(only(1), only(11), Vec::new());
    calendar.hour = only(1);
    calendar.minute = only(30);
    let spec = ScheduleSpec {
        structured_calendars: vec![calendar],
        timezone_name: "America/New_York".to_string(),
        ..Default::default()
    };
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
            datetime!(2026-11-01 06:30 UTC),
            datetime!(2027-11-01 05:30 UTC),
        ]
    );
}

fn arb_field(low: i32, high: i32) -> impl Strategy<Value = Vec<Range>> {
    prop_oneof![
        Just(Vec::new()),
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
    // The walk that skips months, days, hours and minutes, and lands on each
    // offset transition, finds exactly the times a check of every half hour
    // in the window finds, in and around repeated and skipped hours.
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
        let mut expected = Vec::new();
        let mut at = start;
        while at <= end {
            let local = to_schedule_local_time(at, zone);
            if spec.structured_calendars.iter().any(|cal| calendar_matches(cal, local)) {
                expected.push(at);
            }
            at += Duration::minutes(30);
        }
        let found = search(
            &spec,
            start,
            end,
            &ScheduleId("walk".to_string()),
            usize::MAX,
            Limits::current(),
        );
        prop_assert_eq!(found.times, expected);
    }
}
