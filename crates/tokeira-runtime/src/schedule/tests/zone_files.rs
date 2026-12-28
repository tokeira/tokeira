//! Time zone files that a client supplies. The two real ones are from the time zone database,
//! which is in the public domain.

use jiff::{Timestamp, tz::TimeZone};

use super::*;
use crate::schedule::{compute_next_times, local_time};

const LORD_HOWE: &[u8] = include_bytes!("Lord_Howe.tzif");
const SAO_PAULO: &[u8] = include_bytes!("Sao_Paulo.tzif");

const YEAR_1900: i64 = -2_208_988_800;
const YEAR_1902: i64 = -2_145_916_800;
const YEAR_2037: i64 = 2_114_380_800;
const YEAR_2100: i64 = 4_102_444_800;

/// An offset from UTC in seconds, and whether it is that of summer time.
type Type = (i32, bool);

#[derive(Clone, Debug, Default)]
struct File {
    version: u8,
    changes: Vec<(i64, u8)>,
    types: Vec<Type>,
    leaps: usize,
    /// What follows the data.
    rest: String,
}

impl File {
    fn bytes(&self) -> Vec<u8> {
        if self.version == 0 {
            return [self.section(4), self.rest.clone().into_bytes()].concat();
        }
        let other = Self {
            types: vec![(4_242, false)],
            version: self.version,
            ..Self::default()
        };
        let rest = self.rest.clone().into_bytes();
        [other.section(4), self.section(8), rest].concat()
    }

    fn section(&self, size: usize) -> Vec<u8> {
        let mut data = b"TZif".to_vec();
        data.push(self.version);
        data.extend([0; 15]);
        let types = self.types.len();
        for count in [types, types, self.leaps, self.changes.len(), types, 4] {
            data.extend((count as u32).to_be_bytes());
        }
        for (at, _) in &self.changes {
            data.extend(&at.to_be_bytes()[8 - size..]);
        }
        data.extend(self.changes.iter().map(|(_, index)| index));
        for (offset, summer) in &self.types {
            data.extend(offset.to_be_bytes());
            data.extend([u8::from(*summer), 0]);
        }
        data.extend(b"ABC\0");
        data.extend(vec![0; self.leaps * (size + 4) + 2 * types]);
        data
    }
}

fn rest(rule: &str) -> String {
    format!("\n{rule}\n")
}

/// A file that has nothing but `rule`.
#[cfg(feature = "test-support")]
pub(super) fn zone_file(rule: &str) -> Vec<u8> {
    let file = File {
        version: b'3',
        types: vec![(0, false)],
        rest: rest(rule),
        ..File::default()
    };
    file.bytes()
}

fn read(data: &[u8]) -> TimeZone {
    let spec = ScheduleSpec {
        timezone_data: data.to_vec().into(),
        ..ScheduleSpec::default()
    };
    spec.zone().expect("a zone file")
}

fn offset_at(zone: &TimeZone, second: i64) -> i32 {
    let at = Timestamp::from_second(second).unwrap();
    zone.to_offset(at).seconds()
}

/// When the clock changes in the seconds `from..to`, and by which offset it goes then.
fn changes(zone: &TimeZone, from: i64, to: i64) -> Vec<(i64, i32)> {
    let mut offset = offset_at(zone, from);
    let mut changes = vec![(from, offset)];
    for change in zone.following(Timestamp::from_second(from).unwrap()) {
        let at = change.timestamp().as_second();
        if at >= to {
            break;
        }
        if std::mem::replace(&mut offset, change.offset().seconds()) != offset {
            changes.push((at, offset));
        }
    }
    changes
}

#[test]
fn a_real_file_reads_like_the_zone_it_is_from() {
    for (data, name) in [
        (LORD_HOWE, "Australia/Lord_Howe"),
        (SAO_PAULO, "America/Sao_Paulo"),
    ] {
        let zone = local_time::zone(name).unwrap();
        let expected = changes(&zone, YEAR_1900, YEAR_2100);
        assert!(expected.len() > 40);
        assert_eq!(changes(&read(data), YEAR_1900, YEAR_2100), expected);

        // Its first section is a file of the first version, from late 1901 to 2037.
        let count = |nth: usize| {
            let at = 20 + 4 * nth;
            u32::from_be_bytes(data[at..at + 4].try_into().unwrap()) as usize
        };
        let indicators = count(0) + count(1) + count(2) * 8;
        let end = 44 + indicators + count(3) * 5 + count(4) * 6 + count(5);
        let mut first = data[..end].to_vec();
        first[4] = 0;
        let expected = changes(&zone, YEAR_1902, YEAR_2037);
        assert_eq!(changes(&read(&first), YEAR_1902, YEAR_2037), expected);
    }
}

/// What Go finds in files that other readers refuse or read in another way
/// (`src/time/zoneinfo_read.go` and `zoneinfo.go` at Go 1.26.8).
#[test]
fn an_odd_file_is_read_as_v1_32_0_reads_it() {
    let (winter, summer) = (1_767_225_600, 1_782_864_000); // January and July 2026.
    let hours = |offset: i32| offset * 3_600;
    let eastern = [(winter, hours(-5)), (summer, hours(-4))];
    let file = |changes: &[(i64, u8)], types: &[Type], rest: String| File {
        version: b'2',
        changes: changes.to_vec(),
        types: types.to_vec(),
        leaps: 0,
        rest,
    };
    let utc = (0, false);
    let cases: [(&str, File, &[(i64, i32)]); 11] = [
        (
            "a rule without dates",
            file(&[], &[utc], rest("EST5EDT")),
            &eastern,
        ),
        (
            "a rule in a file of the first version",
            File {
                version: 0,
                ..file(&[(0, 0)], &[utc], rest("EST5EDT"))
            },
            &[(-1, 0), eastern[0], eastern[1]],
        ),
        (
            "leap seconds",
            File {
                leaps: 27,
                ..file(&[], &[utc], rest("EST5EDT"))
            },
            &eastern,
        ),
        (
            "no rule",
            file(&[(0, 1)], &[utc, (hours(1), true)], String::new()),
            &[(-1, 0), (0, hours(1)), (YEAR_2100, hours(1))],
        ),
        (
            "an empty rule",
            file(&[(0, 1)], &[utc, (hours(1), true)], rest("")),
            &[(-1, 0), (YEAR_2100, hours(1))],
        ),
        (
            "something else than a rule",
            file(&[], &[(hours(1), false)], "UTC0".into()),
            &[(0, hours(1))],
        ),
        (
            "two changes in one second",
            file(
                &[(0, 1), (0, 2), (10, 0)],
                &[utc, (hours(1), false), (hours(2), false)],
                String::new(),
            ),
            &[(0, hours(2)), (9, hours(2)), (10, 0)],
        ),
        (
            "the standard time before the first summer time",
            file(
                &[(0, 2), (10, 0)],
                &[(hours(3), false), (hours(1), false), (hours(2), true)],
                String::new(),
            ),
            &[(-1, hours(1)), (0, hours(2)), (10, hours(3))],
        ),
        (
            "the first standard time",
            file(
                &[(0, 0)],
                &[(hours(2), true), (hours(1), false)],
                String::new(),
            ),
            &[(-1, hours(1)), (0, hours(2))],
        ),
        (
            "a change from before all time",
            file(
                &[(-(1 << 59), 1), (0, 2)],
                &[utc, (hours(1), false), (hours(2), false)],
                String::new(),
            ),
            &[(YEAR_1900, hours(1)), (0, hours(2))],
        ),
        (
            "a rule from after all time",
            file(
                &[(0, 1), (1 << 59, 0)],
                &[utc, (hours(1), false)],
                rest("EST5EDT"),
            ),
            &[(-1, 0), (YEAR_2100, hours(1))],
        ),
    ];
    for (case, file, offsets) in cases {
        let zone = read(&file.bytes());
        for (second, offset) in offsets {
            assert_eq!(offset_at(&zone, *second), *offset, "{case} at {second}");
        }
    }
}

/// Ten minutes after the clock was set, only the name of its time changes. That is no reason
/// to leave out a time that was skipped, or to run one that repeats a second time.
#[test]
fn a_change_that_leaves_the_offset_moves_no_time() {
    let hour = |hour: i64| on_monday() + hour * 3_600;
    let forward = [(hour(2), 1), (hour(2) + 600, 2)];
    let back = [(hour(9), 0), (hour(9) + 600, 3)];
    let cases = [
        ("no rule", [forward, back].concat(), String::new()),
        // The rule counts from the last change on, whatever that changes.
        ("a rule", forward.to_vec(), rest("AAA-1BBB0,J5/10,J300")),
    ];
    for (case, changes, rest) in cases {
        let file = File {
            version: b'2',
            changes,
            types: vec![(0, false), (3_600, true), (3_600, false), (0, true)],
            leaps: 0,
            rest,
        };
        let range = |value| Range {
            start: value,
            end: value,
            step: 1,
        };
        let spec = ScheduleSpec {
            structured_calendars: vec![StructuredCalendarSpec {
                second: vec![range(0)],
                minute: vec![range(30)],
                hour: vec![range(2), range(9)],
                day_of_month: vec![range(5)],
                month: vec![range(1)],
                day_of_week: vec![range(1)],
                year: vec![range(2026)],
                comment: String::new(),
            }],
            timezone_data: file.bytes().into(),
            ..ScheduleSpec::default()
        };
        let now = OffsetDateTime::from_unix_timestamp(on_monday()).unwrap();
        let times = compute_next_times(&spec, now, 5, &ScheduleId("named".into()));
        let times: Vec<_> = times.iter().map(|time| time.unix_timestamp()).collect();
        assert_eq!(times, [hour(2) + 1_800, hour(8) + 1_800], "{case}");
    }
}

/// A file that names its offset anew each second would have a search look past all of them
/// again and again, for minutes.
#[test]
fn a_file_of_changes_that_change_nothing_is_searched_quickly() {
    let file = File {
        version: b'3',
        changes: (0..150_000)
            .map(|second| (on_monday() + second, 0))
            .collect(),
        types: vec![(3_600, false)],
        leaps: 0,
        rest: String::new(),
    };
    let plain = File {
        changes: Vec::new(),
        ..file.clone()
    };
    assert_eq!(times(&file, 9, 1), times(&plain, 9, 1));
}

#[test]
fn a_file_that_leaves_the_times_open_is_refused() {
    let refused = [
        ("out of order", vec![(10, 0), (0, 1)], 3_600, String::new()),
        ("26 hours", vec![(0, 1)], 26 * 3_600, String::new()),
        ("no rule at all", Vec::new(), 0, rest("nonsense")),
        ("half a rule", Vec::new(), 0, rest("EST5EDT,M3.2.0")),
        ("day 366", Vec::new(), 0, rest("EST5EDT,365/0,M1.1.0")),
    ];
    for (case, changes, offset, rest) in refused {
        let file = File {
            version: b'2',
            changes,
            types: vec![(0, false), (offset, false)],
            leaps: 0,
            rest,
        };
        assert_eq!(
            check_schedule_time_zone_data(&file.bytes()),
            Err("malformed time zone information".to_owned()),
            "{case}"
        );
    }
}

/// Any rule whose days every year has, sensible or not.
fn rules() -> impl Strategy<Value = String> {
    let offset =
        (-24..=24i32, 0..60u32).prop_map(|(hours, minutes)| format!("{hours}:{minutes:02}"));
    let day = prop_oneof![
        (1..=12u32, 1..=5u32, 0..=6u32)
            .prop_map(|(month, week, day)| format!("M{month}.{week}.{day}")),
        (1..=365u32).prop_map(|day| format!("J{day}")),
        (0..365u32).prop_map(|day| day.to_string()),
    ];
    let date = (day, -167..=167i32).prop_map(|(day, hour)| format!("{day}/{hour}"));
    let summer = prop::option::of((offset.clone(), date.clone(), date));
    (offset, summer).prop_map(|(standard, summer)| match summer {
        Some((summer, start, end)) => format!("AAA{standard}BBB{summer},{start},{end}"),
        None => format!("AAA{standard}"),
    })
}

/// Changes that can come faster than the clock can follow.
fn files() -> impl Strategy<Value = File> {
    let offset = prop_oneof![
        -93_599..=93_599i32,
        (-24..=24i32).prop_map(|hours| hours * 3_600)
    ];
    let types = prop::collection::vec((offset, any::<bool>()), 1..6);
    let wait = prop_oneof![1..100i64, 1..200_000i64, 1..30_000_000i64];
    let changes = prop::collection::vec((wait, any::<prop::sample::Index>()), 0..20);
    (types, changes, prop::option::of(rules())).prop_map(|(types, changes, rule)| {
        let mut at = on_monday();
        let changes = changes.into_iter().map(|(wait, index)| {
            at += wait;
            (at, index.index(types.len()) as u8)
        });
        File {
            version: b'3',
            changes: changes.collect(),
            types,
            leaps: 0,
            rest: rule.map_or_else(String::new, |rule| rest(&rule)),
        }
    })
}

fn on_monday() -> i64 {
    time::macros::datetime!(2026-01-05 00:00 UTC).unix_timestamp()
}

/// The next 200 times by the clock of `file`, from its `hour` on every five hours, and
/// `every` so many minutes.
fn times(file: &File, hour: i32, every: i32) -> Vec<OffsetDateTime> {
    let range = |start, end, step| vec![Range { start, end, step }];
    let spec = ScheduleSpec {
        structured_calendars: vec![StructuredCalendarSpec {
            second: range(0, 0, 1),
            minute: range(0, 59, every),
            hour: range(hour, 23, 5),
            day_of_month: range(1, 31, 1),
            month: range(1, 12, 1),
            day_of_week: range(0, 6, 1),
            year: Vec::new(),
            comment: String::new(),
        }],
        timezone_data: file.bytes().into(),
        ..ScheduleSpec::default()
    };
    let now = OffsetDateTime::from_unix_timestamp(on_monday()).unwrap();
    compute_next_times(&spec, now, 200, &ScheduleId("any".into()))
}

proptest! {
    // Feature: v132-lifecycle-fidelity, Property 50
    // A file gives each instant the offset of its last change, or of its rule from then on.
    #[test]
    fn prop_a_file_says_what_the_clock_shows(
        file in files(),
        waits in prop::collection::vec(0..40_000_000i64, 1..20),
    ) {
        let zone = read(&file.bytes());
        let rule = file.rest.trim();
        let rule = (!rule.is_empty()).then(|| TimeZone::posix(rule).unwrap());
        let near = file.changes.iter().flat_map(|(at, _)| [at - 1, *at, at + 1]);
        let far = waits.into_iter().map(|wait| on_monday() + wait);
        for second in near.chain(far) {
            let nth = file.changes.partition_point(|(at, _)| *at <= second);
            let expected = match (&rule, nth.checked_sub(1)) {
                (Some(rule), _) if nth == file.changes.len() => offset_at(rule, second),
                (_, Some(last)) => file.types[usize::from(file.changes[last].1)].0,
                // Which type counts before the first change, the other test tells.
                (_, None) => continue,
            };
            prop_assert_eq!(offset_at(&zone, second), expected, "at {}", second);
        }
    }

    // Feature: v132-lifecycle-fidelity, Property 50
    // A change that leaves the offset as it was moves no time.
    #[test]
    fn prop_a_change_to_the_same_offset_moves_no_time(
        file in files(),
        waits in prop::collection::vec(1..8_000i64, 20),
        hour in 0..24i32,
        every in 1..60i32,
    ) {
        let mut renamed = file.clone();
        // The rule begins with the last change, so nothing may come between them.
        let last = if file.rest.is_empty() { i64::MAX } else { i64::MIN };
        let next = file.changes.iter().skip(1).map(|(at, _)| *at).chain([last]);
        let between = file.changes.iter().zip(next).zip(waits);
        renamed.changes.extend(between.filter_map(|(((at, index), next), wait)| {
            (at + wait < next).then_some((at + wait, *index))
        }));
        renamed.changes.sort_unstable();
        prop_assert_eq!(times(&renamed, hour, every), times(&file, hour, every));
    }

    // Feature: v132-lifecycle-fidelity, Property 50
    // No file makes a search stand still or go back.
    #[test]
    fn prop_a_search_moves_on_in_any_file(file in files(), hour in 0..24i32, every in 1..60i32) {
        let zone = read(&file.bytes());
        let start = Timestamp::from_second(on_monday() - 1).unwrap();
        let mut last = start;
        for change in zone.following(start).take(60) {
            prop_assert!(change.timestamp() > last, "{} after {last}", change.timestamp());
            last = change.timestamp();
        }
        for change in zone.preceding(last).take(60) {
            prop_assert!(change.timestamp() < last, "{} before {last}", change.timestamp());
            last = change.timestamp();
        }
        let times = times(&file, hour, every);
        prop_assert_eq!(times.len(), 200);
        prop_assert!(times.is_sorted_by(|a, b| a < b));
    }
}
