//! Releases with different time zone data. What becomes of a schedule when nodes that read
//! the same zone differently drive it one after another.
//!
//! Each test has a zone of its own, whose rules it changes when the schedule changes hands.
//! The zone is on UTC in the first release, so that a time in it is easy to read.

use std::collections::{BTreeMap, BTreeSet};

use jiff::{Timestamp, civil::DateTime, tz::TimeZone};

use super::*;
use crate::schedule::{
    local_time::releases::read_zone, tests::fixture::ScheduleStore as Fixture, turns::Reading,
};

const FIRST: &str = "FIRST0";
/// The clock shows every time an hour later than in the first release.
const LATER: &str = "LATER1";
/// And an hour earlier.
const EARLIER: &str = "EARLIER-1";

const MONDAY: OffsetDateTime = datetime!(2026-01-05 06:00 UTC);

fn on(day: i64, hour: i64, minute: i64) -> OffsetDateTime {
    datetime!(2026-01-05 00:00 UTC)
        + Duration::days(day)
        + Duration::hours(hour)
        + Duration::minutes(minute)
}

fn calendar(hours: Range, minutes: Range) -> StructuredCalendarSpec {
    let range = |start, end| {
        vec![Range {
            start,
            end,
            step: 1,
        }]
    };
    StructuredCalendarSpec {
        second: range(0, 0),
        minute: vec![minutes],
        hour: vec![hours],
        day_of_month: range(1, 31),
        month: range(1, 12),
        day_of_week: range(0, 6),
        year: Vec::new(),
        comment: String::new(),
    }
}

fn only(value: i32) -> Range {
    Range {
        start: value,
        end: value,
        step: 1,
    }
}

/// Every day at nine.
fn nine() -> StructuredCalendarSpec {
    calendar(only(9), only(0))
}

fn hourly() -> StructuredCalendarSpec {
    let every = Range {
        start: 0,
        end: 23,
        step: 1,
    };
    calendar(every, only(0))
}

struct Zone {
    name: &'static str,
    cluster: Cluster,
}

impl Zone {
    async fn new(
        name: &'static str,
        calendars: Vec<StructuredCalendarSpec>,
        edit: impl FnOnce(&mut ScheduleEntry),
    ) -> Self {
        read_zone(name, FIRST);
        let cluster = Cluster::new(MONDAY, |entry| {
            entry.spec = ScheduleSpec {
                structured_calendars: calendars,
                timezone_name: name.into(),
                ..Default::default()
            };
            entry.policies.overlap_policy = OverlapPolicy::AllowAll;
            edit(entry);
        })
        .await;
        Self { name, cluster }
    }

    /// A node of a release that has `rule` for the zone drives the schedule until `until`.
    /// Between its wakes the time jumps, because nothing looks at it.
    async fn drive(&self, rule: &str, until: OffsetDateTime) {
        read_zone(self.name, rule);
        let node = self.cluster.node(rule);
        loop {
            self.cluster.pass(3, &[&node]).await;
            let wake = self.cluster.stored().await.head.wake_at;
            let next = wake.filter(|wake| *wake < until).unwrap_or(until);
            let left = next - self.cluster.clock.now() - Duration::seconds(2);
            if left.is_positive() {
                advance(left.unsigned_abs()).await;
            } else if next == until {
                break;
            }
        }
        node.stop().await;
    }

    /// The nominal time of each action, and how long after it the workflow started.
    async fn actions(&self) -> Vec<(OffsetDateTime, Duration)> {
        let entry = self.cluster.describe().await;
        let actions = entry.info.recent_actions.iter();
        let action = |action: &ScheduleActionResult| {
            let late = action.actual_time - action.schedule_time;
            (action.schedule_time, late)
        };
        actions.map(action).collect()
    }

    /// The nominal time of each action. All of them started on time.
    async fn times(&self) -> Vec<OffsetDateTime> {
        let actions = self.actions().await;
        for (time, late) in &actions {
            assert!(*late < Duration::seconds(2), "{time} was {late} late");
        }
        actions.into_iter().map(|(time, _)| time).collect()
    }
}

#[tokio::test(start_paused = true)]
async fn a_time_that_newer_data_moves_runs_when_the_clock_shows_it() {
    // The last two change the offset on Thursday, so that only the next time differs.
    let releases = [
        (LATER, 10),
        (EARLIER, 8),
        ("FIRST0LATER1,J8/0,J300", 10),
        ("FIRST0EARLIER-1,J8/0,J300", 8),
    ];
    for (rule, hour) in releases {
        hooked(async {
            // On Friday, so that a node looks at the new data before that.
            let friday = StructuredCalendarSpec {
                day_of_week: vec![only(5)],
                ..nine()
            };
            let zone = Zone::new("Test/Moved", vec![friday], |_| ()).await;
            zone.drive(FIRST, on(0, 7, 0)).await;
            zone.drive(rule, on(5, 0, 0)).await;
            assert_eq!(zone.times().await, [on(4, hour, 0)]);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// The clock is set back over a time that has just run, once, or by one release after
/// another.
#[tokio::test(start_paused = true)]
async fn a_time_that_has_run_doesnt_run_again() {
    let once: &[(&str, OffsetDateTime)] = &[(FIRST, on(0, 9, 1))];
    let back_and_forth: &[_] = &[
        (FIRST, on(0, 9, 1)),
        (LATER, on(0, 9, 20)),
        (FIRST, on(0, 9, 40)),
        (LATER, on(0, 9, 50)),
        (FIRST, on(0, 9, 55)),
    ];
    for before in [once, back_and_forth] {
        hooked(async {
            let zone = Zone::new("Test/Again", vec![nine()], |_| ()).await;
            for (rule, until) in before {
                zone.drive(rule, *until).await;
            }
            zone.drive(LATER, on(1, 12, 0)).await;
            assert_eq!(zone.times().await, [on(0, 9, 0), on(1, 10, 0)]);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// Half past nine is over for the new data and hasn't run.
#[tokio::test(start_paused = true)]
async fn a_time_that_newer_data_puts_into_the_past_still_runs() {
    hooked(async {
        let half_past = calendar(only(9), only(30));
        let zone = Zone::new("Test/Past", vec![nine(), half_past], |_| ()).await;
        zone.drive(FIRST, on(0, 9, 1)).await;
        zone.drive(EARLIER, on(1, 8, 10)).await;
        let actions = zone.actions().await;
        let times: Vec<_> = actions.iter().map(|(time, _)| *time).collect();
        assert_eq!(times, [on(0, 9, 0), on(0, 8, 30), on(1, 8, 0)]);
        // It starts with the wake for its old time.
        let late = actions[1].1 - Duration::HOUR;
        assert!(late.abs() < Duration::seconds(3), "{late}");
        zone.cluster.stop().await;
    })
    .await;
}

/// One instant is one action, whatever the clock shows then.
#[tokio::test(start_paused = true)]
async fn hourly_times_run_once_when_the_clock_moves() {
    for (rule, next) in [(LATER, 11), (EARLIER, 10)] {
        hooked(async {
            let zone = Zone::new("Test/Hourly", vec![hourly()], |_| ()).await;
            zone.drive(FIRST, on(0, 9, 1)).await;
            zone.drive(rule, on(0, 12, 30)).await;
            let expected = (7..10).chain(next..13).map(|hour| on(0, hour, 0));
            assert_eq!(zone.times().await, expected.collect::<Vec<_>>());
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// The newer data shows nine again at ten, which is left out. Then the earlier data returns,
/// and its ten o'clock has had no action.
#[tokio::test(start_paused = true)]
async fn a_time_whose_instant_was_left_out_still_runs() {
    hooked(async {
        let zone = Zone::new("Test/Return", vec![hourly()], |_| ()).await;
        zone.drive(FIRST, on(0, 9, 1)).await;
        zone.drive(LATER, on(0, 10, 20)).await;
        zone.drive(FIRST, on(0, 12, 30)).await;
        let actions = zone.actions().await;
        let times: Vec<_> = actions.into_iter().map(|(time, _)| time).collect();
        let expected = (7..13).map(|hour| on(0, hour, 0));
        assert_eq!(times, expected.collect::<Vec<_>>());
        zone.cluster.stop().await;
    })
    .await;
}

/// Elapsed time doesn't depend on what a clock shows.
#[tokio::test(start_paused = true)]
async fn an_interval_keeps_its_rhythm() {
    for rule in [LATER, EARLIER] {
        hooked(async {
            let zone = Zone::new("Test/Rhythm", vec![nine()], |entry| {
                entry.spec.intervals = vec![IntervalSpec {
                    interval: Duration::minutes(100),
                    phase: None,
                }];
            })
            .await;
            zone.drive(FIRST, on(0, 9, 1)).await;
            zone.drive(rule, on(0, 17, 0)).await;
            let elapsed = (0..7).map(|n| on(0, 6, 20) + Duration::minutes(100) * n);
            let mut expected: Vec<_> = elapsed.chain([on(0, 9, 0)]).collect();
            expected.sort();
            assert_eq!(zone.times().await, expected);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// A pause skips its times for good, also under newer data.
#[tokio::test(start_paused = true)]
async fn newer_data_makes_up_for_nothing_in_a_pause() {
    for rule in [LATER, EARLIER] {
        hooked(async {
            let half_past = calendar(only(9), only(30));
            let zone = Zone::new("Test/Paused", vec![nine(), half_past], |_| ()).await;
            zone.drive(FIRST, on(0, 8, 0)).await;
            let front = &zone.cluster.front;
            zone.cluster.change(front, pause("p"), "p").await.unwrap();
            zone.drive(FIRST, on(0, 9, 10)).await;
            zone.drive(rule, on(0, 12, 0)).await;
            let unpause = patch(SchedulePatch {
                unpause: Some("u".into()),
                ..Default::default()
            });
            zone.cluster.change(front, unpause, "u").await.unwrap();
            zone.drive(rule, on(1, 7, 0)).await;
            assert!(zone.times().await.is_empty());
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// An update of something else begins a new walk at once, but not the day.
#[tokio::test(start_paused = true)]
async fn an_update_repeats_a_time_only_with_another_spec() {
    for other_spec in [false, true] {
        hooked(async {
            let zone = Zone::new("Test/Update", vec![nine()], |_| ()).await;
            zone.drive(FIRST, on(0, 9, 1)).await;
            zone.drive(LATER, on(0, 9, 10)).await;
            let mut entry = zone.cluster.describe().await;
            entry.conflict_token.clear();
            if other_spec {
                entry.spec.structured_calendars[0].comment = "nine".into();
            }
            let change = update(&entry, "notes");
            let front = &zone.cluster.front;
            zone.cluster.change(front, change, "update").await.unwrap();
            zone.drive(LATER, on(0, 12, 0)).await;
            let again = other_spec.then_some(on(0, 10, 0));
            let expected: Vec<_> = [on(0, 9, 0)].into_iter().chain(again).collect();
            assert_eq!(zone.times().await, expected);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// The start waits for its jitter when the data changes. Its time then comes an hour later,
/// or came an hour ago.
#[tokio::test(start_paused = true)]
async fn a_time_that_waits_for_its_jitter_moves_too() {
    for (rule, hour) in [(LATER, 10), (EARLIER, 8)] {
        hooked(async {
            let zone = Zone::new("Test/Jitter", vec![nine()], |entry| {
                entry.spec.jitter = Some(Duration::HOUR);
                // The jitter depends on it.
                entry.namespace_id = NamespaceId(Uuid::from_u128(1));
            })
            .await;
            zone.drive(FIRST, on(0, 8, 59)).await;
            let shown = zone.cluster.describe().await.future_action_times(1)[0];
            assert!(shown > on(0, 9, 5), "{shown}");
            // A wake that walks past the time while it waits.
            advance((on(0, 9, 2) - zone.cluster.clock.now()).unsigned_abs()).await;
            let front = &zone.cluster.front;
            let nothing = patch(SchedulePatch::default());
            zone.cluster.change(front, nothing, "wake").await.unwrap();
            zone.drive(FIRST, on(0, 9, 3)).await;
            zone.drive(rule, on(0, 23, 0)).await;
            let runs = zone.cluster.runs().await;
            let ids: Vec<_> = runs.into_iter().map(|run| run.workflow_id).collect();
            let id = schedule_workflow_id(&WorkflowId("wf".into()), on(0, hour, 0));
            assert_eq!(ids, [id]);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// A node looks at least once a day whether its data moves the next time. Nobody notices.
#[tokio::test(start_paused = true)]
async fn the_daily_look_changes_nothing_that_a_client_sees() {
    hooked(async {
        let monthly = StructuredCalendarSpec {
            day_of_month: vec![only(28)],
            ..nine()
        };
        let zone = Zone::new("Test/Daily", vec![monthly], |_| ()).await;
        zone.drive(FIRST, on(0, 7, 0)).await;
        let cluster = &zone.cluster;
        let (before, seen) = (cluster.stored().await, cluster.describe().await);
        let wake = before.head.wake_at.expect("a look");
        let ahead = wake - on(0, 6, 0);
        assert!(ahead > Duration::hours(22) && ahead < Duration::hours(25));
        zone.drive(FIRST, on(3, 7, 0)).await;
        let (after, now_seen) = (cluster.stored().await, cluster.describe().await);
        assert!(after.head.version >= before.head.version + 3);
        assert_eq!(after.head.conflict_token, before.head.conflict_token);
        assert_eq!(after.record, before.record);
        assert_eq!(after.listing, before.listing);
        assert_eq!(now_seen, seen);
        assert_eq!(now_seen.future_action_times(3), seen.future_action_times(3));
        zone.cluster.stop().await;

        // Nothing that depends on the clock of a zone, or nothing to do.
        for (name, paused) in [("UTC", false), ("Test/Daily", true)] {
            let zone = Zone::new("Test/Daily", vec![nine()], |entry| {
                entry.spec.structured_calendars[0].day_of_month = vec![only(28)];
                entry.spec.timezone_name = name.into();
                entry.state.paused = paused;
            })
            .await;
            zone.drive(FIRST, on(0, 7, 0)).await;
            let wake = zone.cluster.stored().await.head.wake_at;
            assert_eq!(wake, (!paused).then_some(on(23, 9, 0)));
            zone.cluster.stop().await;
        }
    })
    .await;
}

/// What a client is shown follows the data of the node it asks, before any node has worked
/// the schedule under that data.
#[tokio::test(start_paused = true)]
async fn next_times_follow_the_data_of_the_node_that_shows_them() {
    hooked(async {
        let zone = Zone::new("Test/Shown", vec![nine()], |_| ()).await;
        zone.drive(FIRST, on(0, 9, 1)).await;
        let cluster = &zone.cluster;
        for (rule, hour) in [(FIRST, 9), (LATER, 10), (EARLIER, 8)] {
            read_zone(zone.name, rule);
            let node = cluster.idle_node(rule);
            let described = node.schedules.describe(cluster.key.0, &cluster.key.1).await;
            let shown = described.unwrap().future_action_times(2);
            assert_eq!(shown, [on(1, hour, 0), on(2, hour, 0)]);
            node.crash().await;
        }
        let listed = async || cluster.stored().await.listing.future_action_times;
        assert_eq!(listed().await[0], on(1, 9, 0));
        zone.drive(EARLIER, on(1, 9, 10)).await;
        assert_eq!(listed().await[0], on(2, 8, 0));
        zone.cluster.stop().await;
    })
    .await;
}

/// An action moves no conflict token, so only the readings tell the first node that its
/// answer is out of date.
#[tokio::test(start_paused = true)]
async fn a_node_doesnt_show_a_time_that_ran_under_other_data() {
    hooked(async {
        let zone = Zone::new("Test/Held", vec![nine()], |_| ()).await;
        zone.drive(FIRST, on(0, 7, 30)).await;
        let cluster = &zone.cluster;
        let node = cluster.idle_node("asked twice");
        let shown = async || {
            read_zone(zone.name, LATER);
            let described = node.schedules.describe(cluster.key.0, &cluster.key.1).await;
            described.unwrap().future_action_times(2)
        };
        assert_eq!(shown().await, [on(0, 10, 0), on(1, 10, 0)]);
        zone.drive(FIRST, on(0, 9, 10)).await;
        assert_eq!(zone.times().await, [on(0, 9, 0)]);
        assert_eq!(shown().await, [on(1, 10, 0), on(2, 10, 0)]);
        node.crash().await;
        zone.cluster.stop().await;
    })
    .await;
}

/// A node that only stores the schedule again has worked none of its times.
#[test]
fn a_node_that_stops_before_its_walk_decides_nothing() {
    const NAME: &str = "Test/Unwalked";
    // The hour strikes at half past in both, with two hours between them.
    let (behind, ahead) = ("BEHIND1:30", "AHEAD-0:30");
    let store = Fixture::new();
    let mut entry = sample_entry("unwalked");
    entry.info = ScheduleInfo::new(on(0, 0, 0));
    entry.spec = ScheduleSpec {
        structured_calendars: vec![hourly()],
        timezone_name: NAME.into(),
        ..Default::default()
    };
    let (namespace, id) = keys(&entry);
    store.set_time(on(0, 0, 0));
    read_zone(NAME, behind);
    store.create(entry).unwrap();
    let mut ran = Vec::new();
    for (minute, rule, walks) in [
        (30, behind, true),
        (31, ahead, false),
        (32, behind, false),
        (33, ahead, true),
    ] {
        let now = on(0, 0, minute);
        store.set_time(now);
        read_zone(NAME, rule);
        let work = |entry: &mut ScheduleEntry| {
            if walks {
                ran.extend(entry.elapsed(Wake::Timer, now));
            }
        };
        store.record(namespace, &id, work).unwrap();
    }
    let ran: Vec<_> = ran.iter().map(|time| time.nominal).collect();
    assert_eq!(ran, [on(0, 0, 30)]);
}

/// The rules of one release: a change of the offset, on the Tuesday or the Wednesday.
#[derive(Clone, Debug)]
struct Rules {
    before: i32,
    after: i32,
    hour: i32,
}

impl Rules {
    fn posix(&self) -> String {
        // A POSIX rule counts what has to be added to get UTC.
        let offset = |minutes: i32| {
            let sign = if minutes > 0 { "-" } else { "" };
            format!("{sign}{}:{:02}", minutes.abs() / 60, minutes.abs() % 60)
        };
        let (before, after) = (offset(self.before), offset(self.after));
        format!("AAA{before}BBB{after},J6/{},J300/0", self.hour)
    }

    fn zone(&self) -> TimeZone {
        TimeZone::posix(&self.posix()).unwrap()
    }
}

fn rules() -> impl Strategy<Value = Rules> {
    (-4..=4i32, -4..=4i32, 0..=30i32).prop_map(|(before, after, hour)| Rules {
        before: before * 30,
        after: after * 30,
        hour,
    })
}

fn instant(zone: &TimeZone, local: DateTime) -> i64 {
    let time = zone.to_ambiguous_timestamp(local).compatible().unwrap();
    time.as_second()
}

/// How far a node comes with the schedule before it stops.
#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
enum Work {
    /// It stores the schedule as it read it.
    Loads,
    Walks,
    /// It also searches for the next time.
    Searches,
}

/// Which release has the schedule next, after how many minutes.
fn steps() -> impl Strategy<Value = Vec<(usize, i64, Work)>> {
    let minutes = prop_oneof![1..90i64, 1..900i64];
    let work = prop_oneof![Just(Work::Loads), Just(Work::Walks), Just(Work::Searches)];
    prop::collection::vec((0..2usize, minutes, work), 1..30)
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 38
    // Nodes of two releases take turns. Each local time runs once, unless its instant had an
    // action already.
    #[test]
    fn prop_each_local_time_runs_once_across_releases(
        releases in [rules(), rules()],
        steps in steps(),
        hours in (0..24i32, 1..12i32),
        minutes in prop_oneof![Just(60), Just(30), Just(20)],
        interval in prop::option::of(5..200i64),
        jitter in prop::option::of(1..120i64),
    ) {
        const NAME: &str = "Test/Property";
        let start = on(0, 0, 0);
        let zones = releases.each_ref().map(Rules::zone);
        let calendar = calendar(
            Range { start: hours.0 % hours.1, end: 23, step: hours.1 },
            Range { start: 0, end: 59, step: minutes },
        );
        let mut entry = sample_entry("releases");
        entry.info = ScheduleInfo::new(start);
        entry.spec = ScheduleSpec {
            structured_calendars: vec![calendar],
            intervals: interval
                .map(|minutes| IntervalSpec { interval: Duration::minutes(minutes), phase: None })
                .into_iter()
                .collect(),
            jitter: jitter.map(Duration::minutes),
            timezone_name: NAME.into(),
            ..Default::default()
        };
        let locals: Vec<DateTime> = (0..15 * 24 * 60)
            .step_by(minutes as usize)
            .map(|minute| jiff::civil::date(2026, 1, 1).at(0, 0, 0, 0) + jiff::ToSpan::minutes(minute))
            .filter(|local| i32::from(local.hour()) % hours.1 == hours.0 % hours.1)
            .collect();
        let turns = zones.each_ref().map(|zone| {
            let mut turns: BTreeMap<i64, Vec<DateTime>> = BTreeMap::new();
            for local in &locals {
                turns.entry(instant(zone, *local)).or_default().push(*local);
            }
            turns
        });

        let store = Fixture::new();
        store.set_time(start);
        read_zone(NAME, &releases[0].posix());
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let (mut now, mut ran) = (start, BTreeSet::new());
        let (mut had_turn, mut processed) = (BTreeSet::new(), start);
        // A time at the creation itself is no time of the schedule.
        let end = start + Duration::minutes(steps.iter().map(|step| step.1).sum());
        let inside = start.unix_timestamp() + 1..=end.unix_timestamp();
        // By the last step no time from before it waits for its jitter any more.
        let last = (steps[0].0, 3 * 60, Work::Walks);
        for (release, minutes, work) in steps.into_iter().chain([last]) {
            now += Duration::minutes(minutes);
            store.set_time(now);
            read_zone(NAME, &releases[release].posix());
            let mut due = Vec::new();
            let entry = store.record(namespace, &id, |entry| {
                if work >= Work::Walks {
                    due = entry.elapsed(Wake::Timer, now);
                }
                if work == Work::Searches {
                    entry.find_next();
                }
            });
            let info = entry.unwrap().info;
            let before = std::mem::replace(&mut processed, info.last_processed);
            prop_assert!(before <= processed);
            // At most one for each release and each side of its change.
            prop_assert!(info.search.readings.len() <= 6, "{:?}", info.search.readings);
            for time in due {
                let second = time.nominal.unix_timestamp();
                prop_assert!(ran.insert(second), "{} ran twice", time.nominal);
                let turns = turns[release].get(&second).into_iter().flatten();
                let new = turns.filter(|local| had_turn.insert(**local)).count();
                let elapsed = interval.is_some_and(|minutes| second % (minutes * 60) == 0);
                prop_assert!(new > 0 || elapsed, "{} has nothing new", time.nominal);
            }
        }
        for local in &locals {
            let instants = zones.each_ref().map(|zone| instant(zone, *local));
            if instants.iter().all(|instant| inside.contains(instant)) {
                let done = had_turn.contains(local) || instants.iter().any(|at| ran.contains(at));
                prop_assert!(done, "{local} never ran");
            }
        }
        if let Some(minutes) = interval {
            for second in inside.filter(|second| second % (minutes * 60) == 0) {
                prop_assert!(ran.contains(&second), "the interval left out {second}");
            }
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 38
    // A reading answers for its stretch of the clock as the zone itself does.
    #[test]
    fn prop_a_reading_stands_for_its_zone(
        rules in rules(),
        through in 0..4 * 24 * 60i64,
        minutes in 0..=26 * 60i64,
    ) {
        let zone = rules.zone();
        let through = on(0, 0, 0).unix_timestamp() + through * 60;
        let reading = Reading::at(&zone, through).unwrap();
        let second = through - minutes * 60;
        let shown = zone.to_datetime(Timestamp::from_second(second).unwrap());
        prop_assert_eq!(reading.clock_at(second), Some(shown));
        prop_assert_eq!(reading.is_over(shown), instant(&zone, shown) <= through);
        for local in reading.turns_at(second) {
            prop_assert_eq!(instant(&zone, local), second);
        }
        if instant(&zone, shown) == second {
            prop_assert!(reading.turns_at(second).any(|local| local == shown));
        }
    }
}
