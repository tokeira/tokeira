//! One ordered stream of nominal schedule times for queries and range processing.
//! Only a rejected member of that stream consumes a search iteration. A caller's
//! time window limits the answer, never the search for its next member.

use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};

use time::{Duration, OffsetDateTime, macros::datetime};

use super::{
    Range, ScheduleEntry, ScheduleError, ScheduleId, ScheduleSpec, StructuredCalendarSpec, Wakeup,
    apply_jitter, calendar_matches, month_number, ranges_match, to_schedule_local_time,
    weekday_number,
};

// The installed getters use these defaults even with no dynamic configuration
// (common/dynamicconfig/constants.go:3517-3530 and
// service/worker/scheduler/workflow.go:231-238 @ v1.32.0).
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

#[derive(Clone, Debug, Default)]
pub(super) struct SearchState {
    pub(super) wakeup: Wakeup,
    // Independent backfills can overlap each other or revisit a wakeup
    // after it fired. Snapshots share the times that warned until the next
    // full update. Each requires another WARN_ITERATIONS distinct whole seconds
    // before CALENDAR_END, so even a dense spec contributes at most one
    // entry per day of candidates. This never gates an action.
    warned: Arc<Mutex<BTreeSet<OffsetDateTime>>>,
    // A complete search to CALENDAR_END that found no time after an instant
    // proves that this version of the schedule can never fire after it, so
    // describe, list and the idle check need not repeat the search on every
    // call or tick. Snapshots share the answer, keyed by the conflict token
    // it was found at: every change to the schedule moves the token, so an
    // answer found for an older version never speaks for a newer one, even
    // from a snapshot taken before the change. Losing it on restart costs
    // one more search.
    never_after: Arc<Mutex<Option<(Vec<u8>, OffsetDateTime)>>>,
}

impl PartialEq for SearchState {
    fn eq(&self, other: &Self) -> bool {
        // Publishing a metric or remembering a search cannot change the
        // schedule's value.
        self.wakeup == other.wakeup
    }
}

impl SearchState {
    pub(super) fn reset_shared(&mut self) {
        // A caller may create a schedule from a clone of another entry.
        // Its snapshots must not suppress each other's warnings, and an
        // answer remembered for the other entry must not speak for it.
        self.warned = Arc::default();
        self.never_after = Arc::default();
    }

    /// Whether a complete search of the version at `token` found no time
    /// after an instant no later than `now`. No time after `now` exists
    /// then either.
    pub(super) fn never_fires_after(&self, token: &[u8], now: OffsetDateTime) -> bool {
        self.never_after
            .lock()
            .expect("never-fires lock is not poisoned")
            .as_ref()
            .is_some_and(|(at, since)| at == token && *since <= now)
    }

    pub(super) fn remember_never_fires_after(&self, token: &[u8], since: OffsetDateTime) {
        *self
            .never_after
            .lock()
            .expect("never-fires lock is not poisoned") = Some((token.to_vec(), since));
    }

    fn first_warning(&self, time: OffsetDateTime) -> bool {
        // Claim the time atomically across snapshots. Release the lock
        // before calling either the metrics recorder or the subscriber.
        self.warned
            .lock()
            .expect("warning times lock is not poisoned")
            .insert(time)
    }
}

#[derive(Debug, Default)]
pub(super) struct Matches {
    pub(super) times: Vec<OffsetDateTime>,
    pub(super) next: Option<OffsetDateTime>,
    // A search that exhausts the calendar can still warn, even though it
    // resolves to no time.
    pub(super) warnings: Vec<Option<OffsetDateTime>>,
    pub(super) exceeded: bool,
}

impl Matches {
    // The default workflow scheduler reports each search while filling its
    // cache. A hard stop replaces only its own warning. Defer reporting until
    // the caller accepts the search so stale ticks and reads stay silent
    // (service/worker/scheduler/workflow.go:246-250,578-596,611-628 and
    // common/metrics/metric_defs.go:627-629,1550-1557 @ v1.32.0).
    pub(super) fn record(&self, entry: &ScheduleEntry) {
        for &time in &self.warnings {
            if let Some(time) = time
                && !entry.info.search.first_warning(time)
            {
                continue;
            }
            metrics::counter!(
                "schedule_compute_limit_warning",
                "namespace" => entry.namespace.clone(),
                "scheduler_backend" => "legacy"
            )
            .increment(1);
            tracing::warn!(
                namespace = %entry.namespace,
                schedule_id = %entry.schedule_id.0,
                "schedule spec next-time search crossed the warn threshold; continuing (spec may be over-excluded)"
            );
        }
        if self.exceeded {
            metrics::counter!(
                "schedule_compute_limit_exceeded",
                "namespace" => entry.namespace.clone(),
                "scheduler_backend" => "legacy"
            )
            .increment(1);
            tracing::warn!(
                namespace = %entry.namespace,
                schedule_id = %entry.schedule_id.0,
                "schedule spec next-time search hit the compute limit; taking no further action until the spec is changed"
            );
        }
    }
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
    if matches.exceeded {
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
    matches.record(entry);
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
    let calendars = live_calendars(spec);
    let mut excluded = 0;
    while cursor <= through && result.times.len() < count {
        let Some(nominal) = next_nominal(spec, &calendars, cursor, through) else {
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
                result.exceeded = true;
                break;
            }
        } else {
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
                next_nominal(spec, &calendars, first, through)
                    .map_or(amount, |next| next - nominal - Duration::nanoseconds(1))
            });
            let actual = apply_jitter(nominal, jitter, id);
            if excluded >= limits.warn {
                result.warnings.push(Some(actual));
            }
            excluded = 0;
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
    // GetNextTime returns the warning even at the spec end. The workflow
    // checks it before testing for a zero next time
    // (service/worker/scheduler/spec.go:319-330 and
    // service/worker/scheduler/workflow.go:613-628 @ v1.32.0).
    if !result.exceeded && excluded >= limits.warn {
        result.warnings.push(None);
    }
    result
}

// The calendars that can produce a time at all. A calendar whose second,
// minute, hour, day of month, month or day of week matches no value in that
// field's range never matches, so it is left out rather than walked to the
// last calendar year a second, minute or hour at a time. Every calendar kept
// matches at least one time on each day whose date fields it matches, which
// is what bounds the walk below to one step per local day or month without
// a match.
fn live_calendars(spec: &ScheduleSpec) -> Vec<&StructuredCalendarSpec> {
    let some = |ranges: &[Range], values: std::ops::RangeInclusive<i32>| {
        values.into_iter().any(|value| ranges_match(ranges, value))
    };
    spec.structured_calendars
        .iter()
        .filter(|cal| {
            some(&cal.second, 0..=59)
                && some(&cal.minute, 0..=59)
                && some(&cal.hour, 0..=23)
                && some(&cal.day_of_month, 1..=31)
                && some(&cal.month, 1..=12)
                && some(&cal.day_of_week, 0..=6)
        })
        .collect()
}

// Advancing past the minimum of all inclusions coalesces ties before
// exclusions, without materialising a day of dense candidates or walking
// every second of a sparse interval (service/worker/scheduler/spec.go:344-368 @ v1.32.0).
fn next_nominal(
    spec: &ScheduleSpec,
    calendars: &[&StructuredCalendarSpec],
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
    if calendars.is_empty() {
        return interval;
    }
    let offset_at =
        |time: OffsetDateTime| to_schedule_local_time(time, &spec.timezone_name).offset();
    let mut at = OffsetDateTime::from_unix_timestamp(second).ok()?;
    while at <= interval.unwrap_or(end) {
        let local = to_schedule_local_time(at, &spec.timezone_name);
        let wait = calendars
            .iter()
            .map(|cal| calendar_wait(cal, local))
            .min()?;
        if wait == 0 {
            return Some(at);
        }
        let mut next = at.checked_add(Duration::seconds(wait))?;
        // A wall-clock field can change early at an offset transition, so
        // a jump that crosses one lands on the transition's first second
        // instead, and the walk goes on from there in the new offset.
        // Neither occurrence of a repeated hour is skipped. Every second
        // before the transition keeps the old offset, so the bisection
        // finds the transition in about 22 look-ups; the largest jump is one
        // local month, which holds at most one transition.
        if wait > 1 && offset_at(next) != local.offset() {
            let (mut kept, mut changed) = (0, wait);
            while changed - kept > 1 {
                let middle = kept + (changed - kept) / 2;
                if offset_at(at.checked_add(Duration::seconds(middle))?) == local.offset() {
                    kept = middle;
                } else {
                    changed = middle;
                }
            }
            next = at.checked_add(Duration::seconds(changed))?;
        }
        at = next;
    }
    interval
}

// Skip only the remainder of a field that already rules out this calendar.
// In particular, a gap between inclusions costs zero exclusion iterations.
// A year or month that rules it out skips to the first of the next month,
// so a calendar that matches rarely or never costs one step per local month
// outside its months and one per day inside them, up to the last calendar
// year (service/worker/scheduler/calendar.go:159-181 @ v1.32.0 skips the
// same way, a year or month at a time).
fn calendar_wait(cal: &StructuredCalendarSpec, local: OffsetDateTime) -> i64 {
    let second = i64::from(local.second());
    let minute = i64::from(local.minute());
    let hour = i64::from(local.hour());
    if !ranges_match(&cal.year, local.year())
        || !ranges_match(&cal.month, month_number(local.month()))
    {
        let later_days = i64::from(local.month().length(local.year()) - local.day());
        return ((later_days * 24 + 24 - hour) * 60 - minute) * 60 - second;
    }
    if !ranges_match(&cal.day_of_month, i32::from(local.day()))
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
