//! The workflow scheduler compiles authored strings before validating
//! structured ranges. Keep the compact proto here so admission, sizing and
//! execution all see the same parse (service/worker/scheduler/spec.go:143-214
//! @ v1.32.0). Workflow execution cron has a different grammar.

use std::num::IntErrorKind;

use tokeira_proto::public::temporal::api::schedule::v1::{
    CalendarSpec, IntervalSpec, Range, ScheduleSpec, StructuredCalendarSpec,
};
use tokeira_runtime::go_quote::go_quote;
use tonic::Status;

use super::duration::parse_duration;

fn invalid(reason: String) -> Status {
    Status::invalid_argument(format!("Invalid schedule spec: {reason}"))
}

/// Append parsed inclusions and exclusions after their structured peers.
/// Parsing consumes the strings. Discard the request on error.
#[allow(deprecated)] // The public API still admits exclude_calendar.
pub(super) fn compile(spec: &mut ScheduleSpec) -> Result<(), Status> {
    for cal in std::mem::take(&mut spec.calendar) {
        spec.structured_calendar.push(calendar(cal)?);
    }
    for cal in std::mem::take(&mut spec.exclude_calendar) {
        spec.exclude_structured_calendar.push(calendar(cal)?);
    }

    // Missing prefixes must agree too. Only after comparing all strings
    // does a nonempty name compete with the spec's own zone or data
    // (service/worker/scheduler/spec.go:167-197 @ v1.32.0).
    const UNSET: &str = "__unset__";
    let conflict = || invalid("conflicting timezone names".into());
    let strings = std::mem::take(&mut spec.cron_string);
    let mut zone = UNSET;
    for text in &strings {
        let parsed = cron(text, spec)?;
        if zone != UNSET && parsed != zone {
            return Err(conflict());
        }
        zone = parsed;
    }
    if zone != UNSET && !zone.is_empty() {
        if (!spec.timezone_name.is_empty() && spec.timezone_name != zone)
            || !spec.timezone_data.is_empty()
        {
            return Err(conflict());
        }
        spec.timezone_name = zone.into();
    }
    Ok(())
}

fn cron<'a>(text: &'a str, spec: &mut ScheduleSpec) -> Result<&'a str, Status> {
    // Both prefixes and @every split on a literal space. Only calendar
    // fields split on arbitrary whitespace. An interval contributes no
    // zone or comment (service/worker/scheduler/calendar.go:241-342 @ v1.32.0).
    let text = text.trim();
    let (zone, body) = match text
        .strip_prefix("TZ=")
        .or_else(|| text.strip_prefix("CRON_TZ="))
    {
        Some(rest) => rest
            .split_once(' ')
            .ok_or_else(|| invalid("CronString has time zone but missing fields".into()))?,
        None => ("", text),
    };
    let (body, comment) = body.split_once('#').unwrap_or((body, ""));
    let body = body.trim();
    if body.starts_with("@every") {
        let (_, interval) = body
            .split_once(' ')
            .ok_or_else(|| invalid("CronString does not have interval after @every".into()))?;
        let (interval, phase) = interval.split_once('/').unwrap_or((interval, ""));
        spec.interval.push(IntervalSpec {
            interval: Some(parse_duration(interval).map_err(invalid)?),
            phase: (!phase.is_empty())
                .then(|| parse_duration(phase))
                .transpose()
                .map_err(invalid)?,
        });
        return Ok("");
    }
    let expression = match body {
        "@yearly" | "@annually" => "0 0 1 1 *",
        "@monthly" => "0 0 1 * *",
        "@weekly" => "0 0 * * 0",
        "@daily" | "@midnight" => "0 0 * * *",
        "@hourly" => "0 * * * *",
        _ => body,
    };
    // A sixth field adds a year. Only the seventh shifts the minute
    // right. Reject the eighth without collecting an unbounded list.
    let mut fields = expression.split_whitespace();
    let tokens: [Option<&str>; 7] = std::array::from_fn(|_| fields.next());
    let (second, minute, hour, day, month, weekday, year) = match tokens {
        [Some(a), Some(b), Some(c), Some(d), Some(e), f, None] => {
            ("0", a, b, c, d, e, f.unwrap_or("*"))
        }
        [
            Some(a),
            Some(b),
            Some(c),
            Some(d),
            Some(e),
            Some(f),
            Some(g),
        ] if fields.next().is_none() => (a, b, c, d, e, f, g),
        _ => return Err(invalid("CronString does not have 5-7 fields".into())),
    };
    spec.structured_calendar.push(calendar(CalendarSpec {
        second: second.into(),
        minute: minute.into(),
        hour: hour.into(),
        day_of_month: day.into(),
        month: month.into(),
        day_of_week: weekday.into(),
        year: year.into(),
        comment: comment.trim().into(),
    })?);
    Ok(zone)
}

/// Collect the first problem in each field, in parse order. Structured
/// validation visits the weekday last instead
/// (service/worker/scheduler/calendar.go:216-239, spec.go:237-243 @ v1.32.0).
pub(super) fn calendar(cal: CalendarSpec) -> Result<StructuredCalendarSpec, Status> {
    let mut errors = Vec::new();
    let mut field = |value: &str, name, default, min, max| {
        ranges(value, name, default, min, max).unwrap_or_else(|err| {
            errors.push(err);
            Vec::new()
        })
    };
    let result = StructuredCalendarSpec {
        second: field(&cal.second, "Second", "0", 0, 59),
        minute: field(&cal.minute, "Minute", "0", 0, 59),
        hour: field(&cal.hour, "Hour", "0", 0, 23),
        day_of_week: field(&cal.day_of_week, "DayOfWeek", "*", 0, 7),
        day_of_month: field(&cal.day_of_month, "DayOfMonth", "*", 1, 31),
        month: field(&cal.month, "Month", "*", 1, 12),
        year: field(&cal.year, "Year", "*", 2000, 2100),
        comment: cal.comment,
    };
    if errors.is_empty() {
        Ok(result)
    } else {
        Err(invalid(errors.join(", ")))
    }
}

fn value(text: &str, name: &str, min: i32, max: i32) -> Option<i32> {
    // Prefix lengths count UTF-8 bytes. Go uses simple lowercase, so
    // U+0130 contributes just 'i' (service/worker/scheduler/calendar.go:
    // 56-79,507-542 @ v1.32.0, Go 1.26.8 src/strings/strings.go:727-763).
    let number = text.parse::<i32>().ok().or_else(|| {
        let names: &[&str] = match name {
            "Month" if text.len() >= 3 => &[
                "january",
                "february",
                "march",
                "april",
                "may",
                "june",
                "july",
                "august",
                "september",
                "october",
                "november",
                "december",
            ],
            "DayOfWeek" if text.len() >= 2 => &[
                "sunday",
                "monday",
                "tuesday",
                "wednesday",
                "thursday",
                "friday",
                "saturday",
            ],
            _ => return None,
        };
        let lower: String = text
            .chars()
            .filter_map(|c| c.to_lowercase().next())
            .collect();
        let index = names.iter().position(|s| s.starts_with(&lower))?;
        Some(index as i32 + i32::from(name == "Month"))
    })?;
    (min..=max).contains(&number).then_some(number)
}

/// A bare wildcard year is unrestricted, whereas a stepped wildcard
/// starts at 2000 (service/worker/scheduler/calendar.go:410-475 @ v1.32.0).
pub(super) fn ranges(
    text: &str,
    name: &str,
    default: &str,
    min: i32,
    max: i32,
) -> Result<Vec<Range>, String> {
    let text = match text.trim() {
        "" => default,
        other => other,
    };
    if name == "Year" && text == "*" {
        return Ok(Vec::new());
    }
    let mut ranges = Vec::new();
    for part in text.split(',') {
        let (base, step) = match part.split_once('/') {
            Some((_, tail)) if tail.contains('/') => {
                return Err(format!("{name} has too many slashes"));
            }
            Some((_, "")) => return Err(format!("{name} missing step value")),
            Some((base, tail)) => {
                // Atoi reads a machine integer before the proto narrows
                // it to int32. A negative result of that conversion is
                // caught by structured validation, after all strings.
                let step = tail.parse::<i64>().map_err(|err| {
                    // Atoi checks the unsigned magnitude for syntax before
                    // it checks the signed range (service/worker/scheduler/calendar.go:437-439
                    // @ v1.32.0, Go 1.26.8 internal/strconv/atoi.go:106-137,187-204).
                    let magnitude = tail.strip_prefix('-').unwrap_or(tail);
                    let invalid_digit = magnitude
                        .parse::<u64>()
                        .is_err_and(|e| *e.kind() == IntErrorKind::InvalidDigit);
                    let why = match err.kind() {
                        IntErrorKind::PosOverflow | IntErrorKind::NegOverflow if !invalid_digit => {
                            "value out of range"
                        }
                        _ => "invalid syntax",
                    };
                    format!("strconv.Atoi: parsing {}: {why}", go_quote(tail))
                })?;
                if step < 1 {
                    return Err(format!("{name} has invalid Step"));
                }
                (base, Some(step))
            }
            None => (part, None),
        };
        let (start, mut end) = if base == "*" {
            (min, max)
        } else if let Some((first, last)) = base.split_once('-') {
            if last.contains('-') {
                return Err(format!("{name} has too many dashes"));
            }
            let first = value(first, name, min, max)
                .ok_or_else(|| format!("{name} Start is not in range [{min}-{max}]"))?;
            let last = value(last, name, first, max).ok_or_else(|| {
                format!("{name} End is before Start or not in range [{min}-{max}]")
            })?;
            (first, last)
        } else {
            let n = value(base, name, min, max)
                .ok_or_else(|| format!("{name} is not in range [{min}-{max}]"))?;
            (n, if step.is_some() { max } else { n })
        };
        let step = step.unwrap_or(1);
        // Preserve range order and makeRange's special case for 1-7.
        // Compact defaults matter for the scheduler input size
        // (service/worker/scheduler/calendar.go:487-502 @ v1.32.0).
        if name == "DayOfWeek" && end == 7 {
            if i64::from(7 - start) % step == 0 && (step > 1 || start > 1) {
                ranges.push(Range::default());
                if start == 7 {
                    continue;
                }
            }
            end = 6;
        }
        ranges.push(Range {
            start,
            end: if start == end { 0 } else { end },
            step: if step == 1 { 0 } else { step as i32 },
        });
    }
    Ok(ranges)
}
