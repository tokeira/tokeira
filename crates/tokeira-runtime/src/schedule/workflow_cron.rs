//! Workflow cron uses robfig/cron v3.0.1 (go.mod:48 and common/backoff/cron.go:14-64
//! @ v1.32.0). Its day rule and search horizon belong to workflow starts and
//! successors alone. Schedule calendars have their own parser and search.

use chrono::{
    DateTime, Datelike, Months, NaiveDate, NaiveDateTime, Offset, TimeDelta, TimeZone, Timelike,
};
use chrono_tz::Tz;
use time::{Duration, OffsetDateTime};

use super::ScheduleError;

/// Validate a client's cron and compute its first workflow task delay. An
/// impossible date and a malformed expression have distinct admission errors
/// (common/backoff/cron.go:14-28, common/util.go:576 @ v1.32.0).
pub fn cron_initial_backoff(cron: &str, now: OffsetDateTime) -> Result<Duration, ScheduleError> {
    let schedule = Cron::parse(cron)
        .ok_or_else(|| ScheduleError::InvalidArgument("invalid CronSchedule.".into()))?;
    schedule.backoff(now, now).ok_or_else(|| {
        ScheduleError::InvalidArgument(
            "invalid CronSchedule, no time can be found to satisfy the schedule".into(),
        )
    })
}

/// A closing run keeps its execution time as the anchor. A malformed stored
/// expression or a search with no next time ends the chain. A match exactly
/// at `now` is a successor with zero backoff (common/backoff/cron.go:33-63
/// @ v1.32.0).
pub fn cron_backoff_for_next_schedule(
    cron: &str,
    scheduled_time: OffsetDateTime,
    now: OffsetDateTime,
) -> Option<Duration> {
    Cron::parse(cron)?.backoff(scheduled_time, now)
}

enum Cron {
    Every(i64),
    Calendar(Calendar),
}

impl Cron {
    fn parse(text: &str) -> Option<Self> {
        // ParseStandard selects five fields and descriptors. The parser
        // looks for a zone before interpreting either form (robfig/cron
        // v3.0.1 parser.go:88-119, 217-230, 365-433).
        let (zone, spec) = match text
            .strip_prefix("CRON_TZ=")
            .or_else(|| text.strip_prefix("TZ="))
        {
            Some(rest) => {
                let (name, spec) = rest.split_once(' ')?;
                // robfig treats time.Local as the caller's zone. The
                // workflow clock is UTC (common/backoff/cron.go:43-44 @ v1.32.0).
                let zone = match name {
                    "" | "Local" => Tz::UTC,
                    _ => name.parse().ok()?,
                };
                (zone, spec.trim())
            }
            None => (Tz::UTC, text),
        };
        if let Some(duration) = spec.strip_prefix("@every ") {
            return every_seconds(duration).map(Self::Every);
        }
        let mut fields = match spec {
            "@yearly" | "@annually" => "0 0 1 1 *",
            "@monthly" => "0 0 1 * *",
            "@weekly" => "0 0 * * 0",
            "@daily" | "@midnight" => "0 0 * * *",
            "@hourly" => "0 * * * *",
            _ => spec,
        }
        .split_whitespace();
        let calendar = Calendar {
            zone,
            minute: Field::parse(fields.next()?, 0, 59, &[])?,
            hour: Field::parse(fields.next()?, 0, 23, &[])?,
            day: Field::parse(fields.next()?, 1, 31, &[])?,
            month: Field::parse(fields.next()?, 1, 12, &MONTHS)?,
            weekday: Field::parse(fields.next()?, 0, 6, &WEEKDAYS)?,
        };
        fields.next().is_none().then_some(Self::Calendar(calendar))
    }

    fn backoff(&self, scheduled: OffsetDateTime, now: OffsetDateTime) -> Option<Duration> {
        let next = if now < scheduled {
            scheduled
        } else {
            // Next is strict at the anchor but catch-up includes an exact
            // match at now. Both forms return whole seconds, even for a
            // fractional anchor (common/backoff/cron.go:46-63 @ v1.32.0,
            // robfig/cron v3.0.1 constantdelay.go:14-26, spec.go:81-82).
            let anchor = scheduled.unix_timestamp();
            let target = now.unix_timestamp() + i64::from(now.nanosecond() != 0);
            let second = match self {
                Self::Every(period) => {
                    let elapsed = (target - anchor).max(1);
                    anchor + (1 + (elapsed - 1) / period) * period
                }
                Self::Calendar(calendar) => calendar.next(anchor + 1, target.max(anchor + 1))?,
            };
            OffsetDateTime::from_unix_timestamp(second).ok()?
        };
        Some(Duration::seconds(
            (next - now).as_seconds_f64().ceil() as i64
        ))
    }
}

const MONTHS: [&str; 12] = [
    "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec",
];
const WEEKDAYS: [&str; 7] = ["sun", "mon", "tue", "wed", "thu", "fri", "sat"];

#[derive(Default)]
struct Field {
    bits: u64,
    wildcard: bool,
}

impl Field {
    fn contains(&self, n: u32) -> bool {
        self.bits & (1 << n) != 0
    }

    fn parse(text: &str, min: u32, max: u32, names: &[&str]) -> Option<Self> {
        let value = |part: &str| {
            // Go uses simple Unicode lowercase. In particular U+0130 maps
            // to i alone, while Rust's full mapping adds a combining dot
            // (robfig/cron v3.0.1 parser.go:321-327, Go 1.26.8
            // src/strings/strings.go:727-763, src/unicode/tables.go:8635).
            let lower = part.chars().map(|c| c.to_lowercase().next().unwrap_or(c));
            names
                .iter()
                .position(|name| name.chars().eq(lower.clone()))
                .map(|index| min + index as u32)
                .or_else(|| part.parse::<u32>().ok())
        };
        let mut field = Self::default();
        for range in text.split(',').filter(|s| !s.is_empty()) {
            let (base, stride) = range
                .split_once('/')
                .map_or((range, None), |(b, s)| (b, Some(s)));
            let step = stride.unwrap_or("1").parse::<i64>().ok()?;
            if step <= 0 {
                return None;
            }
            let (first, last) = base
                .split_once('-')
                .map_or((base, None), |(a, b)| (a, Some(b)));
            // A stepped star loses its wildcard flag. An explicit full
            // range never gets one (robfig/cron v3.0.1 parser.go:236-317).
            let (start, end) = if matches!(first, "*" | "?") {
                field.wildcard |= step == 1;
                (min, max)
            } else {
                let start = value(first)?;
                let end = match last {
                    Some(last) => value(last)?,
                    None if stride.is_some() => max,
                    None => start,
                };
                (start, end)
            };
            if start < min || start > end || end > max {
                return None;
            }
            for n in (start..=end).step_by(step as usize) {
                field.bits |= 1 << n;
            }
        }
        Some(field)
    }
}

struct Calendar {
    zone: Tz,
    minute: Field,
    hour: Field,
    day: Field,
    month: Field,
    weekday: Field,
}

impl Calendar {
    fn matches_day(&self, date: NaiveDate) -> bool {
        let day = self.day.contains(date.day());
        let weekday = self.weekday.contains(date.weekday().num_days_from_sunday());
        // robfig/cron v3.0.1 spec.go:177-187 uses OR only for two
        // restricted fields. Schedule calendars always require both.
        if self.day.wildcard || self.weekday.wildcard {
            day && weekday
        } else {
            day || weekday
        }
    }

    fn local_date(&self, wall: NaiveDateTime) -> DateTime<Tz> {
        // Go's Date resolves ambiguous and missing wall times by looking
        // up the offset first at the wall fields read as UTC, then at the
        // proposed instant. The second lookup can pick the other side of
        // a transition (Go 1.26.8 src/time/time.go:1750-1772). AddDate
        // uses the same resolution (src/time/time.go:1262-1266).
        let offset = |t| self.zone.offset_from_utc_datetime(t).fix();
        let guess = wall - offset(&wall);
        self.zone.from_utc_datetime(&(wall - offset(&guess)))
    }

    fn next(&self, first: i64, target: i64) -> Option<i64> {
        let local = |second| self.zone.timestamp_opt(second, 0).single();
        let mut start = local(first)?;
        if self.zone != Tz::UTC {
            // A clock change can make the result depend on which field
            // was advancing. Restarting at the close could find a time
            // that the walk from execution skipped, or miss one it found
            // (common/backoff/cron.go:46-55 @ v1.32.0). This costs one
            // walk per missed occurrence inline on the closing lane. A
            // year of minutely starts means about 525,600 walks, delaying
            // other work on that lane until the close finishes.
            loop {
                let next = self.find(start)?;
                if next.timestamp() >= target {
                    return Some(next.timestamp());
                }
                start = next + TimeDelta::seconds(1);
            }
        }

        // In UTC the fields wrap together, so the first match at or
        // after target is independent of the walk's starting point. Do
        // not jump over a five-year gap (e.g. 2096 to 2104). All matches
        // in a year extend the limit equally since they fire at second zero.
        let answer = self.find(local(target)?)?;
        while answer.year() > start.year() + 5 {
            let january = NaiveDate::from_ymd_opt(start.year() + 1, 1, 1)?;
            let witness = self.find(self.local_date(january.and_hms_opt(0, 0, 0)?))?;
            if witness.year() > start.year() + 5 {
                return None;
            }
            start = witness;
        }
        Some(answer.timestamp())
    }

    fn find(&self, mut time: DateTime<Tz>) -> Option<DateTime<Tz>> {
        // The upcoming whole second and the five following local years
        // cover at most 72 months and 2,192 dates. The day must match
        // when the hour walk begins, but a clock change can carry it
        // into a different day (robfig/cron v3.0.1 spec.go:81-174).
        if self.minute.bits == 0 || self.hour.bits == 0 || self.month.bits == 0 {
            return None;
        }
        let limit = time.year() + 5;
        // Only the first field that advances truncates smaller fields.
        // A wrap restarts the checks without resetting this flag, so
        // partial hours left by an offset change survive the restart.
        let mut added = false;
        'wrap: while time.year() <= limit {
            while !self.month.contains(time.month()) {
                if !added {
                    time = self.local_date(time.date_naive().with_day(1)?.and_hms_opt(0, 0, 0)?);
                    added = true;
                }
                // AddDate normalizes a day beyond the new month's end
                // into the following month, unlike a clamped month add.
                let first = time
                    .date_naive()
                    .with_day(1)?
                    .checked_add_months(Months::new(1))?;
                let date = first + TimeDelta::days(i64::from(time.day0()));
                time = self.local_date(date.and_time(time.time()));
                if time.month() == 1 {
                    continue 'wrap;
                }
            }
            while !self.matches_day(time.date_naive()) {
                if !added {
                    time = self.local_date(time.date_naive().and_hms_opt(0, 0, 0)?);
                    added = true;
                }
                let previous = time;
                time = self.local_date(time.date_naive().succ_opt()?.and_time(time.time()));
                // Only the day loop compensates for a missing midnight.
                // The correction itself can cross the change in offset
                // (robfig/cron v3.0.1 spec.go:112-136).
                let hour = i64::from(time.hour());
                time += TimeDelta::hours(if hour > 12 { 24 - hour } else { -hour });
                if time == previous {
                    // Deliberately end the search where robfig repeats
                    // forever (e.g. Apia skipped 30 December 2011).
                    // Repeating the same step would block the whole lane.
                    return None;
                }
                if time.day() == 1 {
                    continue 'wrap;
                }
            }
            // These are elapsed hours and minutes. Only landing on zero
            // rechecks the larger fields. A 23 to 1 step skips that check,
            // as does a minute step from 01:59 to 02:30 on Lord Howe
            // (robfig/cron v3.0.1 spec.go:138-160).
            while !self.hour.contains(time.hour()) {
                if !added {
                    time = self.local_date(time.date_naive().and_hms_opt(time.hour(), 0, 0)?);
                    added = true;
                }
                time += TimeDelta::hours(1);
                if time.hour() == 0 {
                    continue 'wrap;
                }
            }
            while !self.minute.contains(time.minute()) {
                if !added {
                    // Truncate works on the instant, even for historic
                    // offsets with seconds (Go 1.26.8 src/time/time.go:1775-1789).
                    time -= TimeDelta::seconds(time.timestamp().rem_euclid(60));
                    added = true;
                }
                time += TimeDelta::minutes(1);
                if time.minute() == 0 {
                    continue 'wrap;
                }
            }
            if time.second() == 0 {
                return Some(time);
            }
            // ParseStandard fixes seconds at zero. The initial time is
            // already whole, and reaching zero always wraps to the year
            // check (robfig/cron v3.0.1 spec.go:81-82,162-174).
            added = true;
            // Modern offsets change by whole minutes. If a historic
            // change also shifts seconds, keep the one-second walk
            // across it so the first local zero cannot be skipped.
            let boundary = time + TimeDelta::seconds(60 - i64::from(time.second()));
            if boundary.second() == 0 {
                time = boundary;
            } else {
                while time.second() != 0 {
                    time += TimeDelta::seconds(1);
                }
            }
        }
        None
    }
}

/// Go accumulates each component in nanoseconds before robfig drops
/// fractional seconds and enforces a one-second minimum. In particular,
/// two half seconds make one, and a negative duration still fires every
/// second (Go 1.26.8 src/time/format.go:1574-1603, 1615-1728 and
/// robfig/cron v3.0.1 constantdelay.go:14-20).
fn every_seconds(text: &str) -> Option<i64> {
    let negative = text.starts_with('-');
    let mut rest = text.strip_prefix(['+', '-']).unwrap_or(text);
    if rest == "0" {
        return Some(1);
    }
    if rest.is_empty() {
        return None;
    }
    let mut nanos = 0_u64;
    while !rest.is_empty() {
        let whole = rest.bytes().take_while(u8::is_ascii_digit).count();
        let amount = if whole == 0 {
            0
        } else {
            rest[..whole].parse::<u64>().ok()?
        };
        rest = &rest[whole..];
        let mut fraction = 0_u64;
        let mut scale = 1.0;
        if let Some(after_dot) = rest.strip_prefix('.') {
            let digits = after_dot.bytes().take_while(u8::is_ascii_digit).count();
            for digit in after_dot[..digits].bytes() {
                let Some(next) = fraction
                    .checked_mul(10)
                    .and_then(|n| n.checked_add(u64::from(digit - b'0')))
                else {
                    break;
                };
                if next > 1 << 63 {
                    break;
                }
                fraction = next;
                scale *= 10.0;
            }
            rest = &after_dot[digits..];
        }
        if whole == 0 && scale == 1.0 {
            return None;
        }
        let end = rest
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(rest.len());
        let unit = match &rest[..end] {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        rest = &rest[end..];
        let part = amount
            .checked_mul(unit)?
            .checked_add((fraction as f64 * (unit as f64 / scale)) as u64)?;
        nanos = nanos.checked_add(part)?;
        if nanos > i64::MAX as u64 + u64::from(negative) {
            return None;
        }
    }
    Some(if negative {
        1
    } else {
        (nanos as i64 / 1_000_000_000).max(1)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::macros::datetime;

    #[test]
    fn day_restrictions_form_a_union_unless_either_has_a_wildcard() {
        let from = datetime!(2026-01-01 00:00 UTC);
        for (spec, day) in [
            ("0 0 13 * FRI", 2),
            ("0 0 3 * SUN", 3),
            ("0 0 */2 * fri", 2),
            ("0 0 13 * ?", 13),
            ("0 0 * * FRI", 2),
            ("0 0 * * FRİ", 2),
            ("0 0 */1 * FRI", 2),
            ("0 0 1-31 * SAT", 2),
        ] {
            assert_eq!(
                cron_initial_backoff(spec, from).unwrap(),
                Duration::days(day - 1),
                "{spec}"
            );
        }
    }

    #[test]
    fn zone_prefixes_apply_to_descriptors_and_both_sides_of_daylight_saving() {
        for (spec, from, next) in [
            (
                "TZ=Asia/Kathmandu @midnight",
                datetime!(2026-01-01 00:00 UTC),
                datetime!(2026-01-01 18:15 UTC),
            ),
            (
                "CRON_TZ=America/New_York 30 2 * * *",
                datetime!(2026-03-08 06:45 UTC),
                datetime!(2026-03-09 06:30 UTC),
            ),
            (
                "TZ=America/New_York 30 1 * * *",
                datetime!(2026-11-01 05:30 UTC),
                datetime!(2026-11-01 06:30 UTC),
            ),
        ] {
            assert_eq!(cron_initial_backoff(spec, from).unwrap(), next - from);
        }
    }

    #[test]
    fn the_hour_walk_crosses_a_missing_midnight_without_rechecking_the_day() {
        for (spec, from, next) in [
            (
                "CRON_TZ=Atlantic/Azores 0 1 * * SAT",
                datetime!(2026-03-28 02:00 UTC),
                datetime!(2026-03-29 01:00 UTC),
            ),
            (
                "CRON_TZ=America/Havana 0 1 7 3 *",
                datetime!(2026-03-07 06:00 UTC),
                datetime!(2026-03-08 05:00 UTC),
            ),
            (
                "CRON_TZ=America/Santiago 0 1 * * SAT",
                datetime!(2026-09-05 06:00 UTC),
                datetime!(2026-09-06 04:00 UTC),
            ),
            (
                "CRON_TZ=Asia/Beirut 0 1 * * SAT",
                datetime!(2026-03-28 00:00 UTC),
                datetime!(2026-03-28 22:00 UTC),
            ),
            (
                "CRON_TZ=Asia/Beirut 0 1 * * SUN",
                datetime!(2026-03-28 00:00 UTC),
                datetime!(2026-04-04 22:00 UTC),
            ),
            (
                "CRON_TZ=Africa/Cairo 0 1 * * THU",
                datetime!(2026-04-23 00:00 UTC),
                datetime!(2026-04-23 22:00 UTC),
            ),
        ] {
            assert_eq!(
                cron_initial_backoff(spec, from).unwrap(),
                next - from,
                "{spec}"
            );
        }
    }

    #[test]
    fn lord_howe_keeps_the_half_hour_until_the_walk_wraps() {
        for (spec, from, next) in [
            (
                "CRON_TZ=Australia/Lord_Howe 0 2 * * *",
                datetime!(2026-04-04 13:00 UTC),
                datetime!(2026-04-05 15:30 UTC),
            ),
            (
                "CRON_TZ=Australia/Lord_Howe 0 3 * * *",
                datetime!(2026-10-03 13:30 UTC),
                datetime!(2026-10-04 16:00 UTC),
            ),
            (
                "CRON_TZ=Australia/Lord_Howe 30 1 * * *",
                datetime!(2026-10-03 15:15 UTC),
                datetime!(2026-10-03 15:30 UTC),
            ),
        ] {
            assert_eq!(
                cron_initial_backoff(spec, from).unwrap(),
                next - from,
                "{spec}"
            );
        }
    }

    #[test]
    fn catch_up_walks_from_the_last_match_across_clock_changes() {
        for (spec, from, now, next) in [
            (
                "CRON_TZ=Atlantic/Azores 0 1 * * SAT",
                datetime!(2026-03-21 02:00 UTC),
                datetime!(2026-03-29 00:00 UTC),
                datetime!(2026-03-29 01:00 UTC),
            ),
            (
                "CRON_TZ=Australia/Lord_Howe 0 2 * * *",
                datetime!(2026-04-03 13:00 UTC),
                datetime!(2026-04-04 15:00 UTC),
                datetime!(2026-04-05 15:30 UTC),
            ),
            // A fresh search starting at close would accept the
            // 15:30 instant the walk from execution skipped.
            (
                "CRON_TZ=Australia/Lord_Howe 0 2 * * *",
                datetime!(2026-04-03 13:00 UTC),
                datetime!(2026-04-04 15:30 UTC),
                datetime!(2026-04-05 15:30 UTC),
            ),
        ] {
            assert_eq!(
                cron_backoff_for_next_schedule(spec, from, now),
                Some(next - now),
                "{spec}"
            );
        }
    }

    #[test]
    fn horizon_starts_at_the_next_local_second_and_includes_the_entire_fifth_year() {
        for (spec, from, next) in [
            (
                "0 0 31 * *",
                datetime!(2026-04-01 00:00 UTC),
                datetime!(2026-05-31 00:00 UTC),
            ),
            (
                "0 0 29 FEB *",
                datetime!(2026-03-01 00:00:00.500 UTC),
                datetime!(2028-02-29 00:00 UTC),
            ),
            (
                "0 0 29 2 *",
                datetime!(2030-03-01 00:00:00.100 UTC),
                datetime!(2032-02-29 00:00 UTC),
            ),
        ] {
            let Cron::Calendar(calendar) = Cron::parse(spec).unwrap() else {
                panic!("calendar")
            };
            let first = from.unix_timestamp() + 1;
            assert_eq!(calendar.next(first, first), Some(next.unix_timestamp()));
        }
        let from = datetime!(2098-12-31 23:59:59 UTC);
        let next = datetime!(2104-02-29 00:00 UTC);
        let spec = "0 0 29 2 *";
        assert_eq!(cron_initial_backoff(spec, from).unwrap(), next - from);
        assert_eq!(
            cron_initial_backoff(spec, from - Duration::seconds(1)),
            Err(ScheduleError::InvalidArgument(
                "invalid CronSchedule, no time can be found to satisfy the schedule".into()
            ))
        );
        assert_eq!(
            cron_backoff_for_next_schedule(spec, datetime!(2096-02-29 00:00 UTC), next),
            None
        );
        assert_eq!(
            cron_backoff_for_next_schedule(
                spec,
                datetime!(2020-02-29 00:00 UTC),
                datetime!(2040-02-29 00:00 UTC)
            ),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn steps_extend_through_the_field_and_intervals_keep_whole_second_phase() {
        let from = datetime!(2026-01-01 00:05 UTC);
        assert_eq!(
            cron_initial_backoff("5/15 * * JAN-MAR *", from).unwrap(),
            Duration::minutes(15)
        );
        for (duration, seconds) in [
            ("0", 1),
            ("-3s", 1),
            ("7ms", 1),
            ("3.8s", 3),
            (".5m1.99s", 31),
        ] {
            assert_eq!(
                cron_initial_backoff(&format!("@every {duration}"), from).unwrap(),
                Duration::seconds(seconds)
            );
        }
        assert_eq!(
            cron_backoff_for_next_schedule("@every 1.9s", from, from + Duration::days(3650)),
            Some(Duration::ZERO)
        );
        assert_eq!(cron_backoff_for_next_schedule("invalid", from, from), None);
    }
}
