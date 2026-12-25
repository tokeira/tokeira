//! Releases with different time zone data. What becomes of a schedule when nodes that read
//! the same zone differently drive it one after another.
//!
//! Each test has a zone of its own, whose rules it changes when the schedule changes hands.
//! The zone is on UTC in the first release, so that a time in it is easy to read.

use std::collections::{BTreeMap, BTreeSet};

use jiff::{Timestamp, civil::DateTime, tz::TimeZone};
use tokeira_storage::schedule::FoundSchedule;
use tokio::time::Instant;

use super::*;
use crate::schedule::{
    local_time::releases::{forget_zone, read_zone},
    tests::{fixture::ScheduleStore as Fixture, zone_files::zone_file},
    turns::Reading,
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
        Self::created(name, MONDAY, calendars, edit).await
    }

    async fn created(
        name: &'static str,
        start: OffsetDateTime,
        calendars: Vec<StructuredCalendarSpec>,
        edit: impl FnOnce(&mut ScheduleEntry),
    ) -> Self {
        read_zone(name, FIRST);
        let cluster = Cluster::new(start, |entry| {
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
        self.drive_as(rule, until).await;
    }

    /// A node of a release that doesn't have the zone drives the schedule until `until`.
    async fn drive_without_zone(&self, until: OffsetDateTime) {
        forget_zone(self.name);
        self.drive_as("no zone", until).await;
    }

    async fn drive_as(&self, node: &str, until: OffsetDateTime) {
        let node = self.cluster.node(node);
        loop {
            self.cluster.pass(3, &[&node]).await;
            let wake = self.cluster.stored().await.head.wake_at;
            let next = wake.filter(|wake| *wake < until).unwrap_or(until);
            let now = self.cluster.clock.now();
            let left = next - now - Duration::seconds(2);
            if left.is_positive() {
                advance(left.unsigned_abs()).await;
            } else if next == until || now >= until {
                break;
            }
        }
        node.stop().await;
    }

    async fn change(&self, change: ScheduleChange, request_id: &str) {
        let front = &self.cluster.front;
        let accepted = self.cluster.change(front, change, request_id).await;
        accepted.expect("the change");
    }

    /// The time of each action. All of them started on time.
    async fn times(&self) -> Vec<OffsetDateTime> {
        let entry = self.cluster.describe().await;
        let actions = entry.info.recent_actions.iter();
        let time = |action: &ScheduleActionResult| {
            let (time, late) = (
                action.schedule_time,
                action.actual_time - action.schedule_time,
            );
            assert!(late < Duration::seconds(3), "{time} was {late} late");
            time
        };
        actions.map(time).collect()
    }

    /// The instant that each workflow ID names, which is when its local time comes under the
    /// data that it was started with.
    async fn named(&self) -> Vec<OffsetDateTime> {
        let runs = self.cluster.runs().await;
        let named = |run: WorkflowState| {
            let time = run.workflow_id.0.strip_prefix("wf-").expect("a prefix");
            OffsetDateTime::parse(time, &time::format_description::well_known::Rfc3339).unwrap()
        };
        runs.into_iter().map(named).collect()
    }
}

fn unpause() -> ScheduleChange {
    patch(SchedulePatch {
        unpause: Some("u".into()),
        ..Default::default()
    })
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
        assert_eq!(zone.named().await, [on(0, 8, 30), on(0, 9, 0), on(1, 8, 0)]);
        // It starts with the wake for its old time, and counts from then.
        assert_eq!(zone.times().await, [on(0, 9, 0), on(0, 9, 30), on(1, 8, 0)]);
        zone.cluster.stop().await;
    })
    .await;
}

/// The time has come by the clock of the new data before a node looks, and that by more than
/// the catchup window. It starts when it would have started without that data.
#[tokio::test(start_paused = true)]
async fn a_time_that_newer_data_moved_isnt_missed() {
    // In the last one the clock goes from eight to nine this morning, so that only the next
    // time differs.
    for (rule, jitter) in [
        (EARLIER, None),
        (EARLIER, Some(Duration::HOUR)),
        ("FIRST0EARLIER-1,J5/8,J300", None),
    ] {
        hooked(async {
            let zone = Zone::new("Test/Window", vec![nine()], |entry| {
                entry.policies.catchup_window = Duration::minutes(5);
                entry.spec.jitter = jitter;
                // The jitter depends on it.
                entry.namespace_id = NamespaceId(Uuid::from_u128(1));
            })
            .await;
            zone.drive(FIRST, on(0, 7, 0)).await;
            let old = zone.cluster.describe().await.future_action_times(1)[0];
            assert!(jitter.is_none() || old > on(0, 9, 5), "{old}");
            zone.drive(rule, on(0, 12, 0)).await;
            assert_eq!(zone.named().await, [on(0, 8, 0)]);
            let info = zone.cluster.describe().await.info;
            assert_eq!(info.missed_catchup_window, 0);
            let [action] = &info.recent_actions[..] else {
                panic!("{:?}", info.recent_actions);
            };
            assert_eq!(action.schedule_time, old);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// But an outage that is longer than the window still costs the run.
#[tokio::test(start_paused = true)]
async fn a_time_that_nobody_started_in_its_window_is_missed_under_newer_data_too() {
    hooked(async {
        let zone = Zone::new("Test/Outage", vec![nine()], |entry| {
            entry.policies.catchup_window = Duration::minutes(5);
        })
        .await;
        zone.drive(FIRST, on(0, 7, 0)).await;
        advance((on(0, 9, 10) - zone.cluster.clock.now()).unsigned_abs()).await;
        zone.drive(EARLIER, on(0, 12, 0)).await;
        // The next day only the newer data counts, which has nine o'clock at 8:00.
        advance((on(1, 8, 10) - zone.cluster.clock.now()).unsigned_abs()).await;
        zone.drive(EARLIER, on(1, 12, 0)).await;
        assert!(zone.named().await.is_empty());
        let info = zone.cluster.describe().await.info;
        // The second walk counts the first miss again, because a miss doesn't move the last
        // processed time (`processTimeRange`, service/worker/scheduler/workflow.go @ v1.32.0).
        assert_eq!(info.missed_catchup_window, 3);
        zone.cluster.stop().await;
    })
    .await;
}

/// A new schedule or spec has the times that were still to come by the clock when it was
/// made. An update of something else has no part in this.
#[tokio::test(start_paused = true)]
async fn newer_data_takes_no_time_from_a_change() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Change {
        Create,
        Notes,
        Spec,
    }
    for change in [Change::Create, Change::Notes, Change::Spec] {
        hooked(async {
            let changed = on(0, 9, 10);
            let start = if change == Change::Create {
                changed
            } else {
                MONDAY
            };
            let mut calendars = vec![calendar(only(9), only(30))];
            if change != Change::Spec {
                calendars.push(hourly());
            }
            let zone = Zone::created("Test/Change", start, calendars, |_| ()).await;
            zone.drive(FIRST, changed + Duration::seconds(10)).await;
            if change != Change::Create {
                let mut entry = zone.cluster.describe().await;
                if change == Change::Spec {
                    entry.spec.structured_calendars.push(hourly());
                }
                zone.change(update(&entry, "notes"), "update").await;
            }
            zone.drive(FIRST, on(0, 9, 15)).await;
            zone.drive(EARLIER, on(0, 10, 30)).await;
            // The new data has half past nine at 8:30, and ten at 9:00. Both were still to
            // come. At 9:00 the old notes had an action already, and the others had none.
            let mut expected = vec![on(0, 8, 30), on(0, 9, 0), on(0, 10, 0)];
            if change == Change::Notes {
                expected.extend([on(0, 7, 0), on(0, 8, 0)]);
                expected.sort();
            }
            assert_eq!(zone.named().await, expected, "{change:?}");
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// The start waits for its jitter while the notes are updated, and then the data changes.
#[tokio::test(start_paused = true)]
async fn an_update_leaves_a_time_that_waits_for_its_jitter() {
    for (rule, hour) in [(LATER, 10), (EARLIER, 8)] {
        hooked(async {
            let zone = Zone::new("Test/Waiting", vec![nine()], |entry| {
                entry.spec.jitter = Some(Duration::HOUR);
                // The jitter depends on it.
                entry.namespace_id = NamespaceId(Uuid::from_u128(1));
            })
            .await;
            zone.drive(FIRST, on(0, 9, 2)).await;
            let entry = zone.cluster.describe().await;
            assert!(entry.future_action_times(1)[0] > on(0, 9, 5));
            zone.change(update(&entry, "notes"), "update").await;
            zone.drive(FIRST, on(0, 9, 4)).await;
            zone.drive(rule, on(0, 23, 0)).await;
            assert_eq!(zone.named().await, [on(0, hour, 0)]);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// An instant whose time the clock showed as excluded had no action.
#[tokio::test(start_paused = true)]
async fn an_exclusion_follows_the_clock_of_the_data() {
    // At 9:00 the first data shows nine, which is excluded. The newer data shows eight or ten.
    for (rule, instants) in [(LATER, &[11, 12][..]), (EARLIER, &[9, 10, 11, 12])] {
        hooked(async {
            let zone = Zone::new("Test/Excluded", vec![hourly()], |entry| {
                let every = Range {
                    start: 0,
                    end: 59,
                    step: 1,
                };
                entry.spec.exclude_calendars = vec![calendar(only(9), every)];
            })
            .await;
            zone.drive(FIRST, on(0, 9, 1)).await;
            // Nothing is due then, so only a request makes the walk pass nine o'clock.
            zone.change(patch(SchedulePatch::default()), "wake").await;
            zone.drive(FIRST, on(0, 9, 2)).await;
            zone.drive(rule, on(0, 12, 30)).await;
            let expected = [7, 8].iter().chain(instants).map(|hour| on(0, *hour, 0));
            assert_eq!(zone.named().await, expected.collect::<Vec<_>>());
            zone.cluster.stop().await;
        })
        .await;
    }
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
        let expected = (7..13).map(|hour| on(0, hour, 0));
        assert_eq!(zone.named().await, expected.collect::<Vec<_>>());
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

/// When the pause ends, half past nine and ten are still to come. Then newer data puts them
/// into it.
#[tokio::test(start_paused = true)]
async fn a_pause_covers_no_time_that_was_still_to_come_at_its_end() {
    hooked(async {
        let half_past = calendar(only(9), only(30));
        let zone = Zone::new("Test/Unpaused", vec![hourly(), half_past], |_| ()).await;
        zone.drive(FIRST, on(0, 8, 10)).await;
        zone.change(pause("p"), "p").await;
        zone.drive(FIRST, on(0, 9, 10)).await;
        zone.change(unpause(), "u").await;
        zone.drive(FIRST, on(0, 9, 15)).await;
        zone.drive(EARLIER, on(0, 10, 30)).await;
        // Nine itself was over at the end. Its instant had no action, so ten can have it.
        let expected = [
            on(0, 7, 0),
            on(0, 8, 0),
            on(0, 8, 30),
            on(0, 9, 0),
            on(0, 10, 0),
        ];
        assert_eq!(zone.named().await, expected);
        zone.cluster.stop().await;
    })
    .await;
}

/// What newer data puts into a pause while that lasts is skipped for good.
#[tokio::test(start_paused = true)]
async fn newer_data_makes_up_for_nothing_in_a_pause() {
    for rule in [LATER, EARLIER] {
        hooked(async {
            let half_past = calendar(only(9), only(30));
            let zone = Zone::new("Test/Paused", vec![nine(), half_past], |_| ()).await;
            zone.drive(FIRST, on(0, 8, 0)).await;
            zone.change(pause("p"), "p").await;
            zone.drive(FIRST, on(0, 9, 10)).await;
            zone.drive(rule, on(0, 12, 0)).await;
            zone.change(unpause(), "u").await;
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

/// Newer data moves the time after the next one to before the end of the next one's jitter.
#[tokio::test(start_paused = true)]
async fn a_time_that_newer_data_moves_into_a_wait_runs_too() {
    for outage in [false, true] {
        hooked(async {
            let ten = calendar(only(10), only(0));
            let zone = Zone::new("Test/Wait", vec![nine(), ten], |entry| {
                entry.spec.jitter = Some(Duration::HOUR);
                // The jitter depends on it.
                entry.namespace_id = NamespaceId(Uuid::from_u128(1));
                entry.policies.catchup_window = Duration::MINUTE;
            })
            .await;
            zone.drive(FIRST, on(0, 8, 59)).await;
            let wake = zone.cluster.stored().await.head.wake_at.expect("a wake");
            assert!(wake > on(0, 9, 5), "{wake}");
            if outage {
                // No node had to look before the wake, so nothing is missed.
                advance((wake - zone.cluster.clock.now()).unsigned_abs()).await;
            }
            // At 9:01 the clock goes forward by 57 minutes, and at 9:03 it shows ten.
            zone.drive("AAA0BBB-0:57,J5/9:01,J300/0", on(0, 12, 0))
                .await;
            assert_eq!(zone.named().await, [on(0, 9, 0), on(0, 9, 3)]);
            assert_eq!(zone.times().await.len(), 2);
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

/// An older release doesn't have the zone. Its nodes must not read nine o'clock from UTC, and
/// what the others stored about the clock goes through their hands unchanged.
#[tokio::test(start_paused = true)]
async fn a_node_leaves_a_zone_it_doesnt_know_to_the_others() {
    hooked(async {
        let zone = Zone::new("Test/Unknown", vec![nine()], |_| ()).await;
        zone.drive(LATER, on(0, 7, 0)).await;
        let before = zone.cluster.stored().await;
        zone.drive_without_zone(on(0, 10, 0) + Duration::seconds(4))
            .await;
        assert!(zone.named().await.is_empty());
        let after = zone.cluster.stored().await;
        assert_eq!(
            (after.record, after.listing),
            (before.record, before.listing)
        );
        zone.drive(LATER, on(0, 10, 10)).await;
        assert_eq!(zone.named().await, [on(0, 10, 0)]);
        // It takes a request if nobody else does.
        zone.change(patch(SchedulePatch::default()), "wake").await;
        zone.drive_without_zone(on(0, 10, 20)).await;
        let stored = zone.cluster.stored().await;
        assert!(stored.inbox.is_empty(&stored.record.applied));
        zone.drive(FIRST, on(1, 12, 0)).await;
        assert_eq!(zone.named().await, [on(0, 10, 0), on(1, 9, 0)]);
        zone.cluster.stop().await;
    })
    .await;
}

/// The node that accepted the update knows the zone, and this one doesn't.
#[tokio::test(start_paused = true)]
async fn a_node_leaves_an_update_with_an_unknown_zone_to_the_others() {
    hooked(async {
        let zone = Zone::new("Test/Newer", vec![nine()], |entry| {
            entry.spec.timezone_name = "UTC".into();
        })
        .await;
        zone.drive(FIRST, on(0, 7, 0)).await;
        let mut entry = zone.cluster.describe().await;
        entry.spec.timezone_name = "Test/Newer".into();
        zone.change(update(&entry, "notes"), "update").await;
        zone.drive_without_zone(on(0, 7, 0)).await;
        let stored = zone.cluster.stored().await;
        assert!(!stored.inbox.is_empty(&stored.record.applied));
        zone.drive(EARLIER, on(0, 9, 30)).await;
        assert_eq!(zone.named().await, [on(0, 8, 0)]);
        zone.cluster.stop().await;
    })
    .await;
}

/// The times that come while no node knows the zone run once one does.
#[tokio::test(start_paused = true)]
async fn a_schedule_whose_zone_nobody_knows_takes_only_requests() {
    hooked(async {
        let zone = Zone::new("Test/Nobody", vec![nine()], |entry| {
            entry.spec.intervals = vec![IntervalSpec {
                interval: Duration::HOUR,
                phase: None,
            }];
        })
        .await;
        zone.drive(FIRST, on(0, 7, 1)).await;
        zone.drive_without_zone(on(0, 9, 30)).await;
        assert_eq!(zone.named().await, [on(0, 7, 0)]);
        zone.cluster.trigger("t").await;
        zone.drive_without_zone(on(0, 9, 31)).await;
        let named = zone.named().await;
        assert_eq!(named.len(), 2);
        assert!(named[1] > on(0, 9, 29), "{named:?}");
        let stored = zone.cluster.stored().await;
        assert!(stored.listing.future_action_times.is_empty());
        let entry = zone.cluster.describe().await;
        assert!(entry.future_action_times(1).is_empty());
        let unknown = "unknown time zone Test/Nobody";
        assert_eq!(entry.invalid_spec_error().as_deref(), Some(unknown));
        let times = list_schedule_matching_times(&entry, on(0, 9, 0), on(1, 9, 0));
        let refused = ScheduleError::InvalidArgument(format!("invalid schedule: {unknown}"));
        assert_eq!(times, Err(refused));
        let backfill = schedule_backfill_times(&entry, on(0, 9, 0), on(1, 9, 0));
        assert!(backfill.is_empty());
        // Another release can know the zone, so it is kept however long this lasts.
        assert_eq!(entry.next_wake(), NextWake::Never);
        zone.drive(FIRST, on(0, 10, 1)).await;
        let mut expected: Vec<_> = (7..11).map(|hour| on(0, hour, 0)).collect();
        expected.push(named[1]);
        expected.sort();
        assert_eq!(zone.named().await, expected);
        zone.cluster.stop().await;
    })
    .await;
}

/// The next time is days ahead, so only the look itself can fill the list again.
#[tokio::test(start_paused = true)]
async fn a_list_shows_the_next_times_again_once_a_node_knows_the_zone() {
    hooked(async {
        let friday = StructuredCalendarSpec {
            day_of_week: vec![only(5)],
            ..nine()
        };
        let zone = Zone::new("Test/Listed", vec![friday], |_| ()).await;
        let listed = async || zone.cluster.stored().await.listing.future_action_times;
        zone.drive(FIRST, on(0, 7, 0)).await;
        let times = listed().await;
        assert_eq!(times[0], on(4, 9, 0));
        // The daily look comes to a node that can't tell them.
        zone.drive_without_zone(on(1, 8, 0)).await;
        assert!(listed().await.is_empty());
        zone.drive(FIRST, on(1, 8, 5)).await;
        assert_eq!(listed().await, times);
        zone.cluster.stop().await;
    })
    .await;
}

/// The node that knows the zone is away for a moment, and is back before the next time.
#[tokio::test(start_paused = true)]
async fn a_time_soon_after_a_node_without_the_zone_is_on_time() {
    hooked(async {
        let zone = Zone::new("Test/Restarted", vec![nine()], |_| ()).await;
        zone.drive(FIRST, on(0, 8, 59) + Duration::seconds(20))
            .await;
        zone.cluster.trigger("t").await;
        zone.drive_without_zone(on(0, 8, 59) + Duration::seconds(45))
            .await;
        assert_eq!(zone.named().await.len(), 1);
        zone.drive(FIRST, on(0, 9, 10)).await;
        let entry = zone.cluster.describe().await;
        let mut actions = entry.info.recent_actions.iter();
        let scheduled = actions.find(|action| action.schedule_time == on(0, 9, 0));
        let late = scheduled.expect("the start at nine").actual_time - on(0, 9, 0);
        assert!(late < Duration::seconds(3), "{late} late");
        zone.cluster.stop().await;
    })
    .await;
}

/// About forty schedules are due in each bucket, and one read returns sixteen of them. So a
/// node that leaves them to the others never sees them all at once.
#[tokio::test(start_paused = true)]
async fn many_schedules_in_an_unknown_zone_take_their_requests() {
    for nodes in [1, 2] {
        hooked(async {
            let zone = Zone::new("Test/Many", vec![nine()], |_| ()).await;
            let mut entry = zone.cluster.describe().await;
            let front = &zone.cluster.front;
            let mut names = vec![name_of(entry.namespace_id, &entry.schedule_id)];
            for number in 1..SCHEDULE_DUE_PER_BUCKET * 40 {
                entry.schedule_id = ScheduleId(format!("many-{number}"));
                front.create(entry.clone()).await.expect("create");
                names.push(name_of(entry.namespace_id, &entry.schedule_id));
            }
            for name in &names {
                let id = ScheduleId(name.schedule_id.clone());
                let paused = front.submit_change(
                    &zone.cluster.runtime,
                    name.namespace_id,
                    &id,
                    pause("p"),
                    "p",
                );
                paused.await.expect("the pause");
            }
            forget_zone(zone.name);
            // So that one which a node leaves to the others is due after all that wait for it.
            zone.cluster.pass(1, &[]).await;

            // One claim leaves a schedule to the others, and one takes it. Two nodes that want the
            // same one at once can need another.
            let most = names.len() * (1 + nodes);
            let driving: Vec<_> = (0..nodes)
                .map(|number| {
                    let mut node = zone.cluster.idle_node(&format!("node-{number}"));
                    node.hook.hold("claim_schedule", most + 1);
                    node.drive(&zone.cluster);
                    node
                })
                .collect();
            let all: Vec<_> = driving.iter().collect();
            // Those that aren't paused yet, or that don't rest.
            let left = async || {
                let now = zone.cluster.clock.now();
                let mut left = 0;
                for name in &names {
                    let load = zone.cluster.repository.load_schedule(name).await;
                    let ScheduleLoad::Found(stored) = load.unwrap() else {
                        panic!("{name:?} is gone");
                    };
                    let rests = stored.head.wake_at.is_some_and(|at| at > now);
                    let paused = stored.record.definition.state.paused;
                    left += usize::from(!paused || !rests || stored.head.lease.is_held(now));
                }
                left
            };
            // Five seconds for each node that leaves them to the others, and time to get to
            // them. With two nodes, those left at the same moment hide each other.
            let limit = [10, 30][nodes - 1];
            let mut seconds = 0;
            while left().await > 0 && seconds < limit {
                zone.cluster.pass(1, &all).await;
                seconds += 1;
            }
            let claims: Vec<_> = (driving.iter())
                .map(|node| node.hook.count("claim_schedule"))
                .collect();
            let left = left().await;
            assert!(
                left == 0 && claims.iter().all(|claims| *claims <= most),
                "{left} left after {seconds} s, {claims:?} claims"
            );
            for node in driving {
                node.stop().await;
            }
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// A look says since when a schedule is due, and that tells whether another node has had it.
#[tokio::test(start_paused = true)]
async fn an_offer_lasts_until_nobody_has_touched_the_schedule_for_five_seconds() {
    hooked(async {
        let cluster = Cluster::new(MONDAY, |_| ()).await;
        let node = cluster.idle_node("node");
        let store = &node.schedules;
        let found = |number: u128, second| FoundSchedule {
            name: name_of(cluster.key.0, &cluster.key.1),
            key: Uuid::from_u128(number),
            due_since: Some(MONDAY + Duration::seconds(second)),
        };
        // Which of `due` the node claims.
        let claims = |mut due: Vec<FoundSchedule>| {
            store.leave_offered(&mut due);
            due.iter().map(|due| due.key.as_u128()).collect::<Vec<_>>()
        };
        for number in 1..4 {
            store.offer(Uuid::from_u128(number), Instant::now(), MONDAY);
        }
        // Another node offers the second one too, and one that knows the zone has the third.
        let due = || vec![found(1, 0), found(2, 1)];
        assert!(claims(due()).is_empty());
        advance(StdDuration::from_millis(4_999)).await;
        assert!(claims(due()).is_empty());
        advance(StdDuration::from_millis(1)).await;
        // So many that others can stand behind them. That the third is missing says nothing.
        let mut many: Vec<_> = (4..20).map(|number| found(number, 0)).collect();
        many.extend(due());
        let first = (4..20).chain([1]).collect::<Vec<_>>();
        assert_eq!(claims(many), first);
        let nobody_took = |number, second| {
            let due_since = Some(MONDAY + Duration::seconds(second));
            store.nobody_took(Uuid::from_u128(number), due_since)
        };
        assert!(nobody_took(1, 0));
        // The next time, the others get their chance again.
        assert!(!nobody_took(1, 0));
        assert!(!nobody_took(2, 1));
        advance(StdDuration::from_secs(1)).await;
        assert_eq!(claims(vec![found(2, 1), found(3, 6)]), [2]);
        // It came due again just now.
        assert!(!nobody_took(3, 6));
        assert!(nobody_took(3, 0));
        // This look sees everything that is due, so the second one has been taken.
        assert!(claims(Vec::new()).is_empty());
        assert!(!nobody_took(2, 1));
        // A request or a create brought this node to it, and no look.
        store.offer(Uuid::from_u128(1), Instant::now(), MONDAY);
        advance(StdDuration::from_secs(5)).await;
        assert!(!store.nobody_took(Uuid::from_u128(1), None));
        node.crash().await;
        cluster.stop().await;
    })
    .await;
}

/// Once the node can tell the times itself, it leaves nothing more to the others.
#[tokio::test(start_paused = true)]
async fn an_offer_ends_when_the_node_finds_the_zone() {
    hooked(async {
        let zone = Zone::new("Test/Found", vec![nine()], |_| ()).await;
        zone.drive(FIRST, on(0, 7, 0)).await;
        forget_zone(zone.name);
        let node = zone.cluster.node("node");
        zone.cluster.trigger("first").await;
        zone.cluster.pass(1, &[&node]).await;
        assert!(zone.cluster.runs().await.is_empty());
        read_zone(zone.name, FIRST);
        for _ in 0..10 {
            if !zone.cluster.runs().await.is_empty() {
                break;
            }
            zone.cluster.pass(1, &[&node]).await;
        }
        zone.cluster.trigger("second").await;
        zone.cluster.pass(2, &[&node]).await;
        assert_eq!(zone.cluster.runs().await.len(), 2);
        node.stop().await;
        zone.cluster.stop().await;
    })
    .await;
}

/// Clients never leave the schedule alone for as long as it waits for another node.
#[tokio::test(start_paused = true)]
async fn requests_dont_keep_a_schedule_in_an_unknown_zone_waiting() {
    hooked(async {
        let zone = Zone::new("Test/Asked", vec![nine()], |_| ()).await;
        zone.drive(FIRST, on(0, 7, 0)).await;
        forget_zone(zone.name);
        let node = zone.cluster.node("no zone");
        // Half of them reach the node itself.
        for number in 0..10 {
            let on = [&zone.cluster.front, &node.schedules][number % 2];
            let id = format!("p{number}");
            let paused = zone.cluster.change(on, pause(&id), &id).await;
            paused.expect("the pause");
            zone.cluster.pass(1, &[&node]).await;
        }
        let stored = zone.cluster.stored().await;
        assert!(stored.record.definition.state.paused);
        node.stop().await;
        zone.cluster.stop().await;
    })
    .await;
}

/// A pause covers its time and a new spec begins, although nobody can tell which times that
/// takes from the old one.
#[tokio::test(start_paused = true)]
async fn a_definition_changes_while_nobody_knows_the_zone() {
    for new_zone in [false, true] {
        hooked(async {
            let zone = Zone::new("Test/Changed", vec![hourly()], |_| ()).await;
            zone.drive(FIRST, on(0, 7, 1)).await;
            zone.change(pause("p"), "p").await;
            zone.drive_without_zone(on(0, 8, 30)).await;
            zone.change(unpause(), "u").await;
            zone.drive_without_zone(on(0, 8, 40)).await;
            if new_zone {
                let mut entry = zone.cluster.describe().await;
                entry.spec.timezone_name = "UTC".into();
                zone.change(update(&entry, "notes"), "update").await;
                zone.drive_without_zone(on(0, 10, 1)).await;
            } else {
                zone.drive(FIRST, on(0, 10, 1)).await;
            }
            let expected = [on(0, 7, 0), on(0, 9, 0), on(0, 10, 0)];
            assert_eq!(zone.named().await, expected);
            zone.cluster.stop().await;
        })
        .await;
    }
}

/// The data that a client supplies gives the times, whatever the name says. No node has newer
/// data for it.
#[tokio::test(start_paused = true)]
async fn supplied_zone_data_gives_the_times() {
    for name in ["UTC", "", "Test/Supplied", "No/Such/Zone"] {
        hooked(async {
            let zone = Zone::new("Test/Supplied", vec![nine()], |entry| {
                entry.spec.timezone_name = name.into();
                entry.spec.timezone_data = zone_file(LATER).into();
                entry.spec.structured_calendars[0].day_of_month = vec![only(5), only(28)];
            })
            .await;
            zone.drive(FIRST, on(0, 9, 30)).await;
            zone.drive(EARLIER, on(0, 12, 0)).await;
            assert_eq!(zone.named().await, [on(0, 10, 0)]);
            let next = on(23, 10, 0);
            // Nothing can change when it comes, so no node looks before.
            assert_eq!(zone.cluster.stored().await.head.wake_at, Some(next));
            let entry = zone.cluster.describe().await;
            assert_eq!(entry.future_action_times(1), [next]);
            assert_eq!(*entry.spec.timezone_data, *zone_file(LATER));
            let day = (on(23, 0, 0), on(24, 0, 0));
            let times = list_schedule_matching_times(&entry, day.0, day.1);
            assert_eq!(times.unwrap(), [next]);
            assert_eq!(schedule_backfill_times(&entry, day.0, day.1), [next]);
            zone.cluster.stop().await;
        })
        .await;
    }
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
    // At the create the clock showed 22:30, so midnight was still to come. The newer data
    // puts it half an hour before that, and no walk of a node with that data left it out.
    let midnight = on(0, 0, 0) - Duration::minutes(30);
    assert_eq!(ran, [on(0, 0, 30), midnight]);
}

/// A node can store a schedule under newer data before it walks, as when it first finishes a
/// start. The time is still late only because of the data.
#[test]
fn a_moved_time_keeps_its_old_instant_until_a_walk() {
    const NAME: &str = "Test/Stored";
    let store = Fixture::new();
    let mut entry = sample_entry("stored");
    entry.info = ScheduleInfo::new(MONDAY);
    entry.policies.catchup_window = Duration::minutes(5);
    entry.spec = ScheduleSpec {
        structured_calendars: vec![nine()],
        timezone_name: NAME.into(),
        ..Default::default()
    };
    let (namespace, id) = keys(&entry);
    store.set_time(MONDAY);
    read_zone(NAME, FIRST);
    store.create(entry).unwrap();
    store
        .record(namespace, &id, |entry| {
            entry.elapsed(Wake::Timer, MONDAY);
            entry.find_next();
        })
        .unwrap();
    read_zone(NAME, EARLIER);
    let now = on(0, 9, 1);
    store.set_time(now);
    store.record(namespace, &id, |_| ()).unwrap();
    let mut due = Vec::new();
    let entry = store.record(namespace, &id, |entry| {
        due = entry.elapsed(Wake::Timer, now)
    });
    assert_eq!(entry.unwrap().info.missed_catchup_window, 0);
    let [time] = &due[..] else {
        panic!("{due:?}");
    };
    assert_eq!((time.nominal, time.scheduled), (on(0, 8, 0), on(0, 9, 0)));
}

/// The rules of one release: a change of the offset, on the Tuesday or the Wednesday.
#[derive(Clone, Debug)]
struct Rules {
    before: i32,
    after: i32,
    /// When it comes, in minutes of the clock from Tuesday on.
    minute: i32,
}

impl Rules {
    fn posix(&self) -> String {
        // A POSIX rule counts what has to be added to get UTC.
        let offset = |minutes: i32| {
            let sign = if minutes > 0 { "-" } else { "" };
            format!("{sign}{}:{:02}", minutes.abs() / 60, minutes.abs() % 60)
        };
        let (before, after) = (offset(self.before), offset(self.after));
        let (hour, minute) = (self.minute / 60, self.minute % 60);
        format!("AAA{before}BBB{after},J6/{hour}:{minute:02},J300/0")
    }

    fn zone(&self) -> TimeZone {
        TimeZone::posix(&self.posix()).unwrap()
    }
}

fn rules() -> impl Strategy<Value = Rules> {
    (-4..=4i32, -4..=4i32, 0..=30 * 60).prop_map(|(before, after, minute)| Rules {
        before: before * 30,
        after: after * 30,
        minute,
    })
}

/// Half of the time the two differ only from the change on.
fn two_releases() -> impl Strategy<Value = [Rules; 2]> {
    (rules(), rules(), any::<bool>()).prop_map(|(first, mut second, alike)| {
        if alike {
            second.before = first.before;
        }
        [first, second]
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

/// A node of one release takes the schedule over.
#[derive(Clone, Copy, Debug)]
struct Step {
    release: usize,
    /// How long after the step before.
    minutes: i64,
    work: Work,
    /// Whether a client pauses the schedule then, or ends the pause. That takes a walk.
    paused: bool,
}

fn steps() -> impl Strategy<Value = Vec<Step>> {
    let minutes = prop_oneof![1..90i64, 1..900i64];
    let work = prop_oneof![Just(Work::Loads), Just(Work::Walks), Just(Work::Searches)];
    let step = (0..2usize, minutes, work, prop::bool::weighted(0.2));
    let step = step.prop_map(|(release, minutes, work, paused)| Step {
        release,
        minutes,
        work,
        paused,
    });
    prop::collection::vec(step, 1..30)
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 50
    // Nodes of two releases take turns. Each local time that was still to come when the
    // schedule was made runs once, unless its instant had an action already, or it came in a
    // pause or an exclusion by the clock of the node that worked the schedule then.
    #[test]
    fn prop_each_local_time_runs_once_across_releases(
        releases in two_releases(),
        steps in steps(),
        hours in (0..24i32, prop_oneof![Just(1), 1..12i32]),
        minutes in prop_oneof![Just(60), Just(30), Just(20)],
        interval in prop::option::of(5..200i64),
        jitter in prop::option::of(1..120i64),
        without in prop::option::of(0..24i32),
        // The jitter depends on it.
        namespace in any::<u128>(),
    ) {
        const NAME: &str = "Test/Property";
        let start = on(0, 0, 0);
        let zones = releases.each_ref().map(Rules::zone);
        let times = calendar(
            Range { start: hours.0 % hours.1, end: 23, step: hours.1 },
            Range { start: 0, end: 59, step: minutes },
        );
        let mut entry = sample_entry("releases");
        entry.namespace_id = NamespaceId(Uuid::from_u128(namespace));
        entry.info = ScheduleInfo::new(start);
        entry.spec = ScheduleSpec {
            structured_calendars: vec![times],
            intervals: interval
                .map(|minutes| IntervalSpec { interval: Duration::minutes(minutes), phase: None })
                .into_iter()
                .collect(),
            jitter: jitter.map(Duration::minutes),
            exclude_calendars: without
                .map(|hour| calendar(only(hour), Range { start: 0, end: 59, step: 1 }))
                .into_iter()
                .collect(),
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
        let excluded = |release: usize, second: i64| {
            let shown = zones[release].to_datetime(Timestamp::from_second(second).unwrap());
            without == Some(i32::from(shown.hour()))
        };

        let store = Fixture::new();
        store.set_time(start);
        read_zone(NAME, &releases[0].posix());
        let (namespace, id) = keys(&entry);
        store.create(entry).unwrap();
        let (mut now, mut ran) = (start, BTreeSet::new());
        // What was over when the schedule was made is no time of it.
        let first = start.unix_timestamp() + 1;
        let mut had_turn: BTreeSet<_> = turns[0].range(..first).flat_map(|turn| turn.1).collect();
        let (mut processed, mut pauses) = (start, Vec::new());
        let end = start + Duration::minutes(steps.iter().map(|step| step.minutes).sum());
        let end = end.unix_timestamp();
        // By the last step no time from before it waits for its jitter any more.
        let last = Step { release: steps[0].release, minutes: 3 * 60, work: Work::Walks, paused: false };
        for Step { release, minutes, work, paused } in steps.into_iter().chain([last]) {
            now += Duration::minutes(minutes);
            store.set_time(now);
            read_zone(NAME, &releases[release].posix());
            let mut due = Vec::new();
            let (mut walked, mut was_paused) = (first..first, false);
            let entry = store.record(namespace, &id, |entry| {
                if work >= Work::Walks {
                    walked.start = entry.first_unwalked();
                    due = entry.elapsed(Wake::Timer, now);
                    walked.end = entry.first_unwalked();
                    was_paused = std::mem::replace(&mut entry.state.paused, paused);
                }
                if work == Work::Searches {
                    entry.find_next();
                }
            });
            let info = entry.unwrap().info;
            let before = std::mem::replace(&mut processed, info.last_processed);
            prop_assert!(before <= processed);
            // At most one for each release and each side of its change.
            let readings = &info.search.clocks.readings;
            prop_assert!(readings.len() <= 6, "{readings:?}");
            for time in due {
                let second = time.nominal.unix_timestamp();
                prop_assert!(ran.insert(second), "{} ran twice", time.nominal);
                prop_assert!(!excluded(release, second), "{} is excluded", time.nominal);
                let turns = turns[release].get(&second).into_iter().flatten();
                let new = turns.filter(|local| had_turn.insert(*local)).count();
                let elapsed = interval.is_some_and(|minutes| second % (minutes * 60) == 0);
                let elapsed = elapsed && walked.contains(&second);
                prop_assert!(new > 0 || elapsed, "{} has nothing new", time.nominal);
            }
            let over = turns[release].range(..walked.end);
            let over = over.filter(|(second, _)| was_paused || excluded(release, **second));
            had_turn.extend(over.flat_map(|turn| turn.1));
            if was_paused {
                pauses.push(walked);
            }
        }
        for local in &locals {
            let instants = zones.each_ref().map(|zone| instant(zone, *local));
            if instants.iter().all(|instant| *instant <= end) {
                let done = had_turn.contains(local) || instants.iter().any(|at| ran.contains(at));
                prop_assert!(done, "{local} never ran");
            }
        }
        if let Some(minutes) = interval {
            let left_out = |second: &i64| {
                excluded(0, *second)
                    || excluded(1, *second)
                    || pauses.iter().any(|pause| pause.contains(second))
            };
            for second in (first..=end).filter(|second| second % (minutes * 60) == 0) {
                let done = ran.contains(&second) || left_out(&second);
                prop_assert!(done, "the interval left out {second}");
            }
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 50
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
