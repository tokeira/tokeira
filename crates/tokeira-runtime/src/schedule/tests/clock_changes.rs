//! Civil matches through gaps and folds, from previews to the tick's
//! admission of due times. All expected instants use UTC.

use jiff::{SignedDuration, Timestamp, civil::Date};
use time::macros::datetime;
use tokeira_clock::Clock;

use super::*;
use crate::test_clock::TestClock;

fn range(start: i32, end: i32, step: i32) -> Range {
    Range { start, end, step }
}

fn daily(hour: i32, minute: i32) -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        second: vec![range(0, 0, 1)],
        minute: vec![range(minute, minute, 1)],
        hour: vec![range(hour, hour, 1)],
        day_of_month: vec![range(1, 31, 1)],
        month: vec![range(1, 12, 1)],
        day_of_week: vec![range(0, 6, 1)],
        year: Vec::new(),
        comment: String::new(),
    }
}

fn frequent(step: i32) -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        hour: vec![range(0, 23, 1)],
        minute: vec![range(0, 59, step)],
        ..daily(0, 0)
    }
}

fn schedule(
    zone: &str,
    calendars: Vec<StructuredCalendarSpec>,
    start: OffsetDateTime,
    end: OffsetDateTime,
) -> ScheduleEntry {
    let mut entry = sample_entry("clock");
    entry.info = ScheduleInfo::new(start);
    entry.spec = ScheduleSpec {
        structured_calendars: calendars,
        timezone_name: zone.into(),
        end_time: Some(end),
        ..Default::default()
    };
    entry.policies.catchup_window = end - start;
    entry
}

fn check_previews(entry: &ScheduleEntry, expected: &[OffsetDateTime]) {
    let describe = &expected[..10.min(expected.len())];
    let list = &expected[..5.min(expected.len())];
    assert_eq!(entry.future_action_times(10), describe);
    assert_eq!(entry.list_future_action_times(5), list);
    assert_eq!(
        entry.held_future_action_times(10).as_deref(),
        Some(describe)
    );
    assert_eq!(
        entry.held_list_future_action_times(5).as_deref(),
        Some(list)
    );
}

async fn check(entry: ScheduleEntry, expected: &[OffsetDateTime]) {
    let start = entry.info.create_time;
    let end = entry.spec.end_time.unwrap();
    let store = ScheduleStore::new();
    let (namespace, id) = keys(&entry);
    store.create(entry).unwrap();
    let entry = store.describe(namespace, &id).unwrap();
    assert_eq!(
        list_schedule_matching_times(&entry, start, end).unwrap(),
        expected,
        "{}",
        entry.spec.timezone_name
    );
    assert_eq!(
        schedule_backfill_times(&entry, start + Duration::NANOSECOND, end),
        expected
    );
    check_previews(&entry, expected);

    let clock = TestClock::new();
    let origin = clock.now();
    let mut last = start;
    let mut fired = Vec::new();
    for &cut in expected.iter().chain([end].iter()) {
        tokio::time::advance((cut - last).unsigned_abs()).await;
        let now = start + (clock.now() - origin);
        let snapshot = store.describe(namespace, &id).unwrap();
        fired.extend(store.due_times(&snapshot, last, now));
        last = now;
    }
    assert_eq!(fired, expected, "{}", entry.spec.timezone_name);
}

#[tokio::test(start_paused = true)]
async fn fixed_hours_fire_once_even_when_skipped_or_repeated() {
    for (zone, hour, minute, expected) in [
        ("Europe/London", 1, 30, datetime!(2027-03-28 01:30 UTC)),
        ("Europe/London", 1, 30, datetime!(2026-10-25 00:30 UTC)),
        ("Europe/London", 0, 30, datetime!(2026-10-24 23:30 UTC)),
        ("US/Pacific", 2, 30, datetime!(2026-03-08 10:30 UTC)),
        ("US/Pacific", 1, 30, datetime!(2026-11-01 08:30 UTC)),
        ("US/Pacific", 0, 30, datetime!(2026-11-01 07:30 UTC)),
        ("Europe/Dublin", 1, 30, datetime!(2026-03-29 01:30 UTC)),
        ("Europe/Dublin", 1, 30, datetime!(2026-10-25 00:30 UTC)),
        (
            "Australia/Lord_Howe",
            2,
            15,
            datetime!(2026-10-03 15:45 UTC),
        ),
        (
            "Australia/Lord_Howe",
            1,
            45,
            datetime!(2026-04-04 14:45 UTC),
        ),
        ("Antarctica/Troll", 2, 30, datetime!(2026-03-29 02:30 UTC)),
        ("Antarctica/Troll", 2, 30, datetime!(2026-10-25 00:30 UTC)),
        ("Asia/Beirut", 0, 0, datetime!(2026-03-28 22:00 UTC)),
    ] {
        check(
            schedule(
                zone,
                vec![daily(hour, minute)],
                expected - Duration::hours(10),
                expected + Duration::hours(10),
            ),
            &[expected],
        )
        .await;
    }
    let start = datetime!(2011-12-29 18:00 UTC);
    let end = datetime!(2011-12-31 18:00 UTC);
    let times = [
        datetime!(2011-12-29 19:00 UTC),
        datetime!(2011-12-30 19:00 UTC),
    ];
    check(
        schedule("Pacific/Apia", vec![daily(9, 0)], start, end),
        &times,
    )
    .await;
    let friday = StructuredCalendarSpec {
        day_of_week: vec![range(5, 5, 1)],
        ..daily(9, 0)
    };
    check(
        schedule("Pacific/Apia", vec![friday], start, end),
        &times[1..],
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn london_quarters_resume_at_two_from_inside_the_fold() {
    let start = datetime!(2026-10-25 01:10 UTC);
    let end = datetime!(2026-10-25 02:00 UTC);
    check(
        schedule("Europe/London", vec![frequent(15)], start, end),
        &[end],
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn london_autumn_quarters_resume_at_two_after_four_runs_in_the_repeated_hour() {
    let first = datetime!(2026-10-25 00:00 UTC);
    let end = datetime!(2026-10-25 02:00 UTC);
    check(
        schedule(
            "Europe/London",
            vec![frequent(15)],
            first - Duration::SECOND,
            end,
        ),
        &[
            first,
            datetime!(2026-10-25 00:15 UTC),
            datetime!(2026-10-25 00:30 UTC),
            datetime!(2026-10-25 00:45 UTC),
            end,
        ],
    )
    .await;
}

fn hourly_at_thirty() -> StructuredCalendarSpec {
    StructuredCalendarSpec {
        hour: vec![range(0, 23, 1)],
        ..daily(0, 30)
    }
}

#[tokio::test(start_paused = true)]
async fn london_autumn_hourly_and_daily_use_only_the_first_one_thirty() {
    let start = datetime!(2026-10-24 23:00 UTC);
    let end = datetime!(2026-10-25 03:00 UTC);
    let times = [
        datetime!(2026-10-24 23:30 UTC),
        datetime!(2026-10-25 00:30 UTC),
        datetime!(2026-10-25 02:30 UTC),
    ];
    check(
        schedule("Europe/London", vec![hourly_at_thirty()], start, end),
        &times,
    )
    .await;
    check(
        schedule("Europe/London", vec![daily(1, 30)], start, end),
        &times[1..2],
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn skipped_times_run_in_order_and_merge_with_spring_quarters() {
    for (zone, hour, gap) in [
        ("Europe/London", 1, datetime!(2027-03-28 01:00 UTC)),
        ("US/Pacific", 2, datetime!(2026-03-08 10:00 UTC)),
    ] {
        let skipped = StructuredCalendarSpec {
            minute: vec![range(15, 45, 30)],
            ..daily(hour, 0)
        };
        let start = gap - Duration::SECOND;
        let end = gap + Duration::HOUR - Duration::SECOND;
        let minutes = |m| gap + Duration::minutes(m);
        check(
            schedule(zone, vec![skipped.clone()], start, end),
            &[minutes(15), minutes(45)],
        )
        .await;
        check(
            schedule(
                zone,
                vec![skipped, daily(hour + 1, 30), daily(hour + 1, 45)],
                start,
                end,
            ),
            &[minutes(15), minutes(30), minutes(45)],
        )
        .await;
        check(
            schedule(zone, vec![frequent(15)], start, end),
            &[gap, minutes(15), minutes(30), minutes(45)],
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn intervals_keep_fifteen_minutes_of_elapsed_time_across_both_changes() {
    for change in [
        datetime!(2026-10-25 01:00 UTC),
        datetime!(2027-03-28 01:00 UTC),
    ] {
        let start = change - Duration::hours(2);
        let end = change + Duration::hours(2);
        let mut entry = schedule("Europe/London", vec![], start, end);
        entry.spec.intervals.push(IntervalSpec {
            interval: Duration::minutes(15),
            phase: None,
        });
        let times: Vec<_> = (1..=16)
            .map(|i| start + Duration::minutes(15 * i))
            .collect();
        check(entry, &times).await;
    }
}

#[tokio::test(start_paused = true)]
async fn exclusions_match_the_displayed_time_before_jitter() {
    let start = datetime!(2026-10-24 23:59 UTC);
    let end = datetime!(2026-10-25 02:01 UTC);
    let mut calendar = schedule("Europe/London", vec![hourly_at_thirty()], start, end);
    calendar.spec.exclude_calendars.push(daily(1, 30));
    check(calendar, &[]).await;

    let mut interval = schedule("Europe/London", vec![], start, end);
    interval.spec.intervals.push(IntervalSpec {
        interval: Duration::HOUR,
        phase: Some(Duration::minutes(30)),
    });
    interval.spec.exclude_calendars.push(daily(1, 30));
    check(interval, &[]).await;

    let start = datetime!(2027-03-28 01:00 UTC);
    let end = start + Duration::HOUR;
    let mut entry = schedule(
        "Europe/London",
        vec![daily(1, 15), daily(2, 30)],
        start,
        end,
    );
    entry.spec.exclude_calendars.push(daily(1, 30));
    let first = datetime!(2027-03-28 01:15 UTC);
    let second = datetime!(2027-03-28 01:30 UTC);
    check(entry, &[first, second]).await;

    // This pins the owner's ruling that "the user provides the exclusion period;
    // the adjustment is producing a local-time outside the window".
    // Sunday's exclusion ends at 01:59, so the run moved to 02:30 BST fires.
    let sunday = StructuredCalendarSpec {
        minute: vec![range(0, 59, 1)],
        day_of_week: vec![range(0, 0, 1)],
        ..daily(1, 0)
    };
    let mut moved = schedule("Europe/London", vec![daily(1, 30)], start, end);
    moved.spec.exclude_calendars.push(sunday);
    check(moved, &[second]).await;

    let mut excluded = schedule("Europe/London", vec![daily(1, 30)], start, end);
    excluded.spec.exclude_calendars.push(daily(2, 30));
    check(excluded, &[]).await;

    let mut jittered = schedule(
        "Europe/London",
        vec![daily(1, 15), daily(2, 30)],
        start,
        end,
    );
    jittered.spec.exclude_calendars.push(daily(2, 30));
    jittered.spec.jitter = Some(Duration::HOUR);
    let expected = apply_jitter(first, Some(second - first), &jittered.jitter_seed());
    assert_eq!(
        search::pending_at_update(&jittered, expected),
        Some(Occurrence {
            nominal: first,
            scheduled: expected
        })
    );
    check(jittered, &[expected]).await;
}

const ZONES: &[&str] = &[
    "Europe/London",
    "US/Pacific",
    "Europe/Dublin",
    "Australia/Lord_Howe",
    "Antarctica/Troll",
    "Asia/Beirut",
    "Pacific/Apia",
    "Europe/Berlin",
    "Australia/Sydney",
    "America/Sao_Paulo",
    "Pacific/Chatham",
    "America/Havana",
    "Atlantic/Azores",
    "America/Santiago",
    "Africa/Cairo",
    "America/New_York",
];

fn instant(ts: Timestamp) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(ts.as_second()).unwrap()
}

#[derive(Debug)]
struct Case {
    name: &'static str,
    at: Timestamp,
    hour: Option<i8>,
    step: i8,
    excluded_hour: i8,
}

fn around_change() -> impl Strategy<Value = Case> {
    (
        prop::sample::select(ZONES),
        2010i16..=2035,
        0usize..3,
        0i64..365,
        any::<bool>(),
        1i8..60,
    )
        .prop_map(|(name, year, index, day, fixed, step)| {
            let tz = local_time::zone(name).unwrap();
            let new_year = Date::new(year, 1, 1).unwrap().at(0, 0, 0, 0);
            let from = tz.to_ambiguous_timestamp(new_year).compatible().unwrap();
            let at = tz
                .following(from)
                .nth(index)
                .map(|change| change.timestamp())
                .filter(|&ts| tz.to_datetime(ts).year() == year)
                .unwrap_or(from + SignedDuration::from_secs(day * 86400));
            let before = tz.to_offset(at - SignedDuration::from_secs(1));
            let affected = before.min(tz.to_offset(at)).to_datetime(at).hour();
            Case {
                name,
                at,
                step,
                hour: fixed.then_some(affected),
                excluded_hour: tz.to_datetime(at).hour(),
            }
        })
}

impl Case {
    const WINDOW: Duration = Duration::hours(5);

    fn start(&self) -> OffsetDateTime {
        instant(self.at) - Duration::hours(2)
    }

    fn end(&self) -> OffsetDateTime {
        self.start() + Self::WINDOW
    }

    fn entry(&self, exclude: bool) -> ScheduleEntry {
        let mut cal = frequent(self.step.into());
        if let Some(h) = self.hour {
            cal.hour = vec![range(h.into(), h.into(), 1)];
        }
        let mut entry = schedule(self.name, vec![cal], self.start(), self.end());
        if exclude {
            entry.spec.exclude_calendars.push(StructuredCalendarSpec {
                minute: vec![range(0, 59, 1)],
                ..daily(self.excluded_hour.into(), 0)
            });
        }
        entry
    }

    fn runs(&self, exclude: bool) -> Vec<OffsetDateTime> {
        self.entry(exclude)
            .window(self.start(), self.end(), Wake::Timer)
            .1
            .scheduled_times()
    }

    fn tick_runs(&self, exclude: bool, cuts: &[OffsetDateTime]) -> Vec<OffsetDateTime> {
        let store = ScheduleStore::new();
        let entry = self.entry(exclude);
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let mut last = self.start();
        let mut fired = Vec::new();
        for &now in cuts {
            let snapshot = store.describe(namespace, &id).unwrap();
            fired.extend(store.due_times(&snapshot, last, now));
            last = now;
        }
        fired
    }

    // Enumerate local fields independently of the search jumps. Two days
    // either side also cover Apia's missing Friday and the preceding night.
    fn expected(&self, exclude: bool) -> Vec<OffsetDateTime> {
        let tz = local_time::zone(self.name).unwrap();
        let mut date = tz
            .to_datetime(self.at)
            .date()
            .yesterday()
            .unwrap()
            .yesterday()
            .unwrap();
        let mut times = Vec::new();
        for _ in 0..5 {
            for hour in 0..24 {
                if self.hour.is_some_and(|h| h != hour) {
                    continue;
                }
                for minute in (0..60).step_by(self.step as usize) {
                    let local = date.at(hour, minute, 0, 0);
                    let ts = tz.to_ambiguous_timestamp(local).compatible().unwrap();
                    let time = instant(ts);
                    if time > self.start()
                        && time <= self.end()
                        && !(exclude && tz.to_datetime(ts).hour() == self.excluded_hour)
                    {
                        times.push(time);
                    }
                }
            }
            date = date.tomorrow().unwrap();
        }
        times.sort_unstable();
        times.dedup();
        times
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    // Feature: v132-lifecycle-fidelity, Property 31
    // Splitting a window across ticks preserves every run exactly once, in order.
    #[test]
    fn prop_no_instant_runs_twice(
        case in around_change(),
        offsets in prop::collection::vec(1..Case::WINDOW.whole_seconds(), 1..=8),
        inside in 1..Duration::minutes(30).whole_seconds(),
    ) {
        // Exclusions can start a background search for the next wakeup.
        let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
        let _guard = runtime.enter();
        for exclude in [false, true] {
            let uncut = case.tick_runs(exclude, &[case.end()]);
            prop_assert_eq!(&uncut, &case.expected(exclude));
            let mut cuts: Vec<_> = offsets.iter()
                .map(|&s| case.start() + Duration::seconds(s))
                .collect();
            // Even Lord Howe's half-hour change contains this cut, so a tick
            // starts inside the second copy or among the shifted spring runs.
            cuts.push(instant(case.at) + Duration::seconds(inside));
            // A run exactly on a boundary belongs to the earlier tick only.
            if let Some(&run) = uncut.get(uncut.len() / 2) {
                cuts.push(run);
            }
            cuts.push(case.end());
            cuts.sort_unstable();
            cuts.dedup();
            let fired = case.tick_runs(exclude, &cuts);
            prop_assert!(
                fired.windows(2).all(|pair| pair[0] < pair[1]),
                "cuts {cuts:?}, fired {fired:?}"
            );
            prop_assert_eq!(fired, uncut);
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 31
    // Each local event contributes its first or shifted instant unless excluded or merged.
    #[test]
    fn prop_each_local_time_runs_once(case in around_change(), short_prefix in any::<bool>()) {
        // Check one successor at a time first. A broken fold skip can send
        // the cursor backwards and keep a full-window search from finishing.
        let prefix = if short_prefix { "TZ" } else { "CRON_TZ" };
        let hour = case.hour.map_or_else(|| "*".to_string(), |h| h.to_string());
        let cron = format!("{prefix}={} */{} {hour} * * *", case.name, case.step);
        let mut cursor = case.start();
        for time in case.expected(false) {
            prop_assert_eq!(cron_initial_backoff(&cron, cursor).unwrap(), time - cursor);
            prop_assert_eq!(cron_backoff_for_next_schedule(&cron, case.start(), time), Some(Duration::ZERO));
            cursor = time;
        }
        prop_assert!(cursor + cron_initial_backoff(&cron, cursor).unwrap() > case.end());
        for exclude in [false, true] {
            prop_assert_eq!(case.runs(exclude), case.expected(exclude));
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 31
    // Exclusions only remove runs by construction because walk advances either way.
    #[test]
    fn prop_exclusions_only_remove_runs(case in around_change()) {
        let all = case.runs(false);
        let filtered = case.runs(true);
        prop_assert!(filtered.iter().all(|time| all.contains(time)));
    }

    // Feature: v132-lifecycle-fidelity, Property 31
    // Fresh and held previews, matching times and backfill agree with the tick.
    #[test]
    fn prop_previews_equal_runs(case in around_change()) {
        for exclude in [false, true] {
            let entry = case.entry(exclude);
            let fired = case.runs(exclude);
            check_previews(&entry, &fired);
            prop_assert_eq!(list_schedule_matching_times(&entry, case.start(), case.end()).unwrap(), &fired[..]);
            prop_assert_eq!(schedule_backfill_times(&entry, case.start() + Duration::NANOSECOND, case.end()), fired);
        }
    }
}
