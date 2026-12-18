//! Workflow cron uses robfig/cron v3.0.1 (go.mod:48 and common/backoff/cron.go:14-64
//! @ v1.32.0). Its day rule and search horizon belong to workflow starts and
//! successors alone. Schedule calendars have their own parser and search.

use chrono::{DateTime, Datelike, Months, NaiveDate, TimeDelta, TimeZone, Timelike};
use chrono_tz::{GapInfo, Tz};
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
            // match at now. Both forms return whole seconds, so skip missed
            // occurrences without enumerating them (common/backoff/cron.go:
            // 46-63 @ v1.32.0, robfig/cron v3.0.1 constantdelay.go:14-26).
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
            names
                .iter()
                .position(|name| name.eq_ignore_ascii_case(part))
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

    fn midnight(&self, date: NaiveDate) -> Option<DateTime<Tz>> {
        // A change in offset can remove midnight or an entire local date.
        // Start at the first real instant after the gap, then recheck the
        // calendar (robfig/cron v3.0.1 spec.go:112-136).
        let midnight = date.and_hms_opt(0, 0, 0)?;
        self.zone
            .from_local_datetime(&midnight)
            .earliest()
            .or_else(|| GapInfo::new(&midnight, &self.zone)?.end)
    }

    fn next(&self, first: i64, target: i64) -> Option<i64> {
        let local = |second| self.zone.timestamp_opt(second, 0).single();
        let mut year = local(first)?.year();
        let answer = self.find(local(target)?)?;
        // Skipping missed fires must never jump across a five-year gap
        // (e.g. 2096 to 2104). Each match in a later year extends the
        // horizon, all matches in one year give the same limit because
        // they fire at second zero. One witness per year suffices.
        while answer.year() > year + 5 {
            let january = self.midnight(NaiveDate::from_ymd_opt(year + 1, 1, 1)?)?;
            let witness = self.find(january)?;
            if witness.year() > year + 5 {
                return None;
            }
            year = witness.year();
        }
        Some(answer.timestamp())
    }

    fn find(&self, mut time: DateTime<Tz>) -> Option<DateTime<Tz>> {
        // The limit includes all of the fifth following local year,
        // measured from the upcoming whole second (robfig/cron v3.0.1
        // spec.go:68-110). Empty lists can never match.
        if self.minute.bits == 0 || self.hour.bits == 0 || self.month.bits == 0 {
            return None;
        }
        let limit = time.year() + 5;
        while time.year() <= limit {
            let date = time.date_naive();
            if !self.month.contains(time.month()) {
                time = self.midnight(date.with_day(1)?.checked_add_months(Months::new(1))?)?;
            } else if !self.matches_day(date) {
                time = self.midnight(date.succ_opt()?)?;
            } else if !self.hour.contains(time.hour()) {
                // Hours advance on the instant timeline so a repeated
                // hour can fire twice and a missing hour never fires
                // (robfig/cron v3.0.1 spec.go:138-174).
                time +=
                    TimeDelta::seconds(i64::from(3600 - time.num_seconds_from_midnight() % 3600));
            } else if !self.minute.contains(time.minute()) || time.second() != 0 {
                let later = self.minute.bits >> (time.minute() + 1);
                let minutes = (1 + later.trailing_zeros()).min(60 - time.minute());
                time += TimeDelta::seconds(i64::from(minutes * 60 - time.second()));
            } else {
                return Some(time);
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
    fn horizon_starts_at_the_next_local_second_and_includes_the_entire_fifth_year() {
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
