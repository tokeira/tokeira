//! One ordered stream of nominal schedule times for queries and range processing.
//! Only a rejected member of that stream consumes a search iteration. A caller's
//! time window limits the answer, never the search for its next member.

use time::{Duration, OffsetDateTime, macros::datetime};

use super::{
    ScheduleEntry, ScheduleError, ScheduleId, ScheduleSpec, StructuredCalendarSpec, apply_jitter,
    calendar_matches, month_number, ranges_match, to_schedule_local_time, weekday_number,
};

// The installed getters use these defaults even with no dynamic configuration
// (common/dynamicconfig/constants.go:3517-3530, chasm/lib/scheduler/fx.go:22-23 @ v1.32.0).
const WARN_ITERATIONS: usize = 24 * 60 * 60;
const MAX_ITERATIONS: usize = 2 * 7 * WARN_ITERATIONS;

// The last year bounds sparse and exhausted calendars independently of the
// exclusion count (service/worker/scheduler/calendar.go:35, spec.go:301-303 @ v1.32.0).
pub(super) const CALENDAR_END: OffsetDateTime = datetime!(2100-12-31 23:59:59 UTC);

#[derive(Clone, Copy, Debug)]
pub(super) struct Limits {
    pub(super) warn: usize,
    pub(super) max: usize,
}

impl Limits {
    pub(super) fn current() -> Self {
        #[cfg(not(feature = "conformance"))]
        let max = MAX_ITERATIONS;
        #[cfg(feature = "conformance")]
        let max = crate::conformance::reads()
            .get_i64("scheduler.specMaxIterations")
            .map_or(MAX_ITERATIONS, |value| {
                // Nonpositive settings disable the hard bound
                // (service/worker/scheduler/spec.go:308-311 @ v1.32.0).
                usize::try_from(value)
                    .ok()
                    .filter(|&n| n > 0)
                    .unwrap_or(usize::MAX)
            });
        Self {
            warn: WARN_ITERATIONS,
            max,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Outcome {
    #[default]
    Normal,
    Warning,
    Exceeded,
}

impl Outcome {
    pub(super) fn record(self, entry: &ScheduleEntry) {
        // Range processing folds warnings into the terminal result. A hard
        // stop takes precedence, and read-only previews never record either
        // counter (chasm/lib/scheduler/spec_processor.go:197-238, util.go:43-49,
        // common/metrics/metric_defs.go:627-629,1550-1557 @ v1.32.0).
        let (counter, message) = match self {
            Self::Normal => return,
            Self::Warning => (
                "schedule_compute_limit_warning",
                "Schedule search crossed the exclusion warning threshold and will continue",
            ),
            Self::Exceeded => (
                "schedule_compute_limit_exceeded",
                "Schedule search hit the exclusion limit. Edit the schedule spec to resume automatic actions",
            ),
        };
        metrics::counter!(counter, "namespace" => entry.namespace.clone(), "scheduler_backend" => "chasm").increment(1);
        tracing::warn!(namespace = %entry.namespace, schedule_id = %entry.schedule_id.0, "{message}");
    }
}

#[derive(Debug, Default)]
pub(super) struct Matches {
    pub(super) times: Vec<OffsetDateTime>,
    pub(super) next: Option<OffsetDateTime>,
    pub(super) outcome: Outcome,
}

/// Search strictly after the request start, including the request end. Failure
/// of even the last lookahead discards the entire list. The query does not
/// change the schedule or emit scheduler metrics.
pub fn list_schedule_matching_times(
    entry: &ScheduleEntry,
    start: OffsetDateTime,
    end: OffsetDateTime,
) -> Result<Vec<OffsetDateTime>, ScheduleError> {
    // Both handlers check the request end only after GetNextTime succeeds
    // (chasm/lib/scheduler/scheduler.go:107,811-825 and
    // service/worker/scheduler/workflow.go:94,1173-1189 @ v1.32.0).
    let Some(first) = start.checked_add(Duration::nanoseconds(1)) else {
        return Ok(Vec::new());
    };
    let matches = search(
        &entry.spec,
        first,
        end,
        &entry.schedule_id,
        1000,
        Limits::current(),
    );
    if matches.outcome == Outcome::Exceeded {
        // The public error differs from the scheduler's internal compute error
        // (service/worker/scheduler/spec.go:60-61 @ v1.32.0).
        return Err(ScheduleError::InvalidArgument(
            "the schedule calendar specification has too many exclusions. Please modify the specification.".into(),
        ));
    }
    Ok(matches.times)
}

/// Backfill keeps the successfully resolved prefix even if no further start
/// can be scheduled. A manual search has no effect on the automatic wakeup.
pub fn schedule_backfill_times(
    entry: &ScheduleEntry,
    start: OffsetDateTime,
    end: OffsetDateTime,
) -> Vec<OffsetDateTime> {
    let matches = search(
        &entry.spec,
        start,
        end,
        &entry.schedule_id,
        usize::MAX,
        Limits::current(),
    );
    matches.outcome.record(entry);
    matches.times
}

pub(super) fn search(
    spec: &ScheduleSpec,
    start: OffsetDateTime,
    end: OffsetDateTime,
    id: &ScheduleId,
    count: usize,
    limits: Limits,
) -> Matches {
    let mut result = Matches::default();
    let mut cursor = spec
        .start_time
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        .max(start);
    // With no exclusions the next candidate beyond the window cannot
    // produce an error. Otherwise the same search can span many windows.
    let ceiling = if spec.exclude_calendars.is_empty() {
        end
    } else {
        CALENDAR_END
    };
    let through = spec.end_time.map_or(ceiling, |t| t.min(ceiling));
    let mut excluded = 0;
    while cursor <= through && result.times.len() < count {
        let Some(nominal) = next_nominal(spec, cursor, through) else {
            break;
        };
        let local = to_schedule_local_time(nominal, &spec.timezone_name);
        if spec
            .exclude_calendars
            .iter()
            .any(|cal| calendar_matches(cal, local))
        {
            // The next iteration tests the bound before looking for another
            // candidate, even if the spec ends exactly here
            // (service/worker/scheduler/spec.go:315-330 @ v1.32.0).
            excluded += 1;
            if excluded >= limits.max {
                result.outcome = Outcome::Exceeded;
                break;
            }
            if excluded >= limits.warn {
                result.outcome = Outcome::Warning;
            }
        } else {
            excluded = 0;
            // A later nominal time cannot fire before this one. This makes
            // it safe to stop at the first action beyond the requested end
            // (service/worker/scheduler/spec.go:333-340,403-406 @ v1.32.0).
            let jitter = spec.jitter.map(|amount| {
                if amount < Duration::seconds(1) {
                    return amount;
                }
                let Some(first) = nominal.checked_add(Duration::seconds(1)) else {
                    return amount;
                };
                let through = nominal.saturating_add(amount);
                next_nominal(spec, first, through)
                    .map_or(amount, |next| next - nominal - Duration::nanoseconds(1))
            });
            let actual = apply_jitter(nominal, jitter, id);
            if actual > end {
                result.next = Some(actual);
                break;
            }
            result.times.push(actual);
        }
        let Some(next) = nominal.checked_add(Duration::seconds(1)) else {
            break;
        };
        cursor = next;
    }
    result
}

// Advancing past the minimum of all inclusions coalesces ties before
// exclusions, without materialising a day of dense candidates or walking
// every second of a sparse interval (service/worker/scheduler/spec.go:344-368 @ v1.32.0).
fn next_nominal(
    spec: &ScheduleSpec,
    start: OffsetDateTime,
    end: OffsetDateTime,
) -> Option<OffsetDateTime> {
    // Calendar and interval candidates share whole-second precision, so a
    // fractional phase cannot cause a tie to count twice
    // (service/worker/scheduler/spec.go:356-375 @ v1.32.0).
    let second = start.unix_timestamp() + i64::from(start.nanosecond() != 0);
    let interval = spec
        .intervals
        .iter()
        .filter_map(|interval| {
            if interval.interval <= Duration::ZERO {
                return None;
            }
            let period = interval.interval.whole_seconds().max(1);
            let phase = interval.phase.whole_seconds().max(0);
            let delta = (phase - second).rem_euclid(period);
            OffsetDateTime::from_unix_timestamp(second.checked_add(delta)?).ok()
        })
        .min()
        .filter(|time| *time <= end);
    if spec.structured_calendars.is_empty() {
        return interval;
    }
    let mut at = OffsetDateTime::from_unix_timestamp(second).ok()?;
    while at <= interval.unwrap_or(end) {
        let local = to_schedule_local_time(at, &spec.timezone_name);
        let mut wait = spec
            .structured_calendars
            .iter()
            .map(|cal| calendar_wait(cal, local))
            .min()?;
        if wait == 0 {
            return Some(at);
        }
        let mut next = at.checked_add(Duration::seconds(wait))?;
        // A wall-clock field can change early at an offset transition.
        // Recheck inside that gap so neither occurrence of a repeated hour
        // is skipped. The largest jump is one local day.
        while wait > 1
            && to_schedule_local_time(next, &spec.timezone_name).offset() != local.offset()
        {
            wait /= 2;
            next = at.checked_add(Duration::seconds(wait))?;
        }
        at = next;
    }
    interval
}

// Skip only the remainder of a field that already rules out this calendar.
// In particular, a gap between inclusions costs zero exclusion iterations.
fn calendar_wait(cal: &StructuredCalendarSpec, local: OffsetDateTime) -> i64 {
    let second = i64::from(local.second());
    let minute = i64::from(local.minute());
    let hour = i64::from(local.hour());
    if !ranges_match(&cal.year, local.year())
        || !ranges_match(&cal.month, month_number(local.month()))
        || !ranges_match(&cal.day_of_month, i32::from(local.day()))
        || !ranges_match(&cal.day_of_week, weekday_number(local.weekday()))
    {
        return ((24 - hour) * 60 - minute) * 60 - second;
    }
    if !ranges_match(&cal.hour, i32::from(local.hour())) {
        return (60 - minute) * 60 - second;
    }
    if !ranges_match(&cal.minute, i32::from(local.minute())) {
        return 60 - second;
    }
    (second..60)
        .find(|&s| ranges_match(&cal.second, s as i32))
        .unwrap_or(60)
        - second
}
