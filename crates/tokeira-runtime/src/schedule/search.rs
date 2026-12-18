//! One ordered stream of nominal schedule times for queries and range processing.
//! Only a rejected member of that stream consumes a search iteration. A caller's
//! time window limits the answer, never the search for its next member, except
//! for the engine's tick, which walks only its own window ([`search_window`])
//! and leaves the rest of the run to [`look_ahead`] on the blocking pool.

use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
};

use time::{Duration, OffsetDateTime, macros::datetime};

use super::{
    Range, ScheduleEntry, ScheduleError, ScheduleSpec, StructuredCalendarSpec, Wakeup,
    apply_jitter, calendar_matches, field_matches, local_time_in, month_number, schedule_zone,
    weekday_number, year_matches,
};

// The installed getters use these defaults even with no dynamic configuration
// (common/dynamicconfig/constants.go:3517-3530 and
// service/worker/scheduler/workflow.go:231-238 @ v1.32.0).
const WARN_ITERATIONS: usize = 24 * 60 * 60;
const MAX_ITERATIONS: usize = 2 * 7 * WARN_ITERATIONS;

// The last year bounds sparse and exhausted calendars independently of the
// exclusion count. v1.32.0 bounds it twice: a calendar's own walk gives up
// past its local year 2100 (`maxCalendarYear`, `calendar.go:35, 159-161`),
// and any next time, calendar or interval, ends once its nominal time's UTC
// year passes 2100 (`pastEndTime`, `spec.go:301-303, 328 @ v1.32.0`).
// CALENDAR_END is the second bound; `calendar_wait` keeps the first.
pub(super) const CALENDAR_END: OffsetDateTime = datetime!(2100-12-31 23:59:59 UTC);
const MAX_CALENDAR_YEAR: i32 = 2100;
// Only 32 bits of jitter contribute to the timestamp. A more distant
// raw match cannot reduce it (service/worker/scheduler/spec.go:400-406 @ v1.32.0).
const MAX_JITTER: Duration = Duration::milliseconds(u32::MAX as i64);

/// A window end no search reaches, for a search bounded only by the spec's
/// end and the last calendar year. v1.32.0 tests those against the nominal
/// time, so jitter may carry the last time past them (`spec.go:328, 333-338
/// @ v1.32.0`); a finite window end would test the jittered time instead.
pub(super) const NO_WINDOW_END: OffsetDateTime = datetime!(9999-12-31 23:59:59.999_999_999 UTC);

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
    // Snapshots of a schedule must share a turn even across recompilation.
    // A fresh create gets its own mutex, including a create from a clone.
    pub(super) dispatch: Arc<tokio::sync::Mutex<()>>,
    pub(super) executor: Arc<super::dispatch::Executor>,
    // Only queued entries sharing this compilation can spend this
    // balance once a replacement owns the live remaining-actions field.
    retired: Arc<AtomicI64>,
    pub(super) wakeup: Wakeup,
    // A fresh walk from last_processed to last_tick would find this many
    // misses before the next new time. Discard with the walk on replacement.
    pub(super) missed_since_processed: i64,
    // Maintenance may reach the end before the workflow advances its
    // cursor. Keep only the visible part of that gap, even without a prior
    // query. A replacement drops it with the rest of this compilation.
    pub(super) preview_prefix: Vec<OffsetDateTime>,
    // Remember the replacement's first qualifying nominal time even
    // after paused ticks have moved the driver's wakeup past it.
    pub(super) update_nominal: Option<OffsetDateTime>,
    // List projects the cache at the signal that skipped a range. Its
    // first time stays visible even as maintenance walks past it in a
    // pause (service/worker/scheduler/workflow.go:801-804,1120-1125,1270-1272 @ v1.32.0).
    pub(super) list_wakeup: Option<OffsetDateTime>,
    // Walking past a nominal time need not reach its jittered start.
    // A replacement needs the extent of this compilation's walk, even
    // when the last processed action is much earlier.
    pub(super) last_tick: Option<OffsetDateTime>,
    // Independent backfills can overlap each other or revisit a wakeup
    // after it fired. Snapshots share the times that warned until the next
    // full update. Each requires another WARN_ITERATIONS distinct whole seconds
    // before CALENDAR_END, so even a dense spec contributes at most one
    // entry per day of candidates. This never gates an action.
    warned: Arc<Mutex<BTreeSet<OffsetDateTime>>>,
    // The last answer to "which times follow this instant", so describe,
    // list and the idle check do not repeat a search that may run to the
    // last calendar year on every call or tick. Snapshots share it. The
    // tick's look-ahead answers a different question, the next time of a
    // run with its excluded count carried, and keeps its answer in the
    // wakeup.
    held: Arc<Mutex<Option<HeldTimes>>>,
}

/// The times a search found after `since` for one version of a schedule.
///
/// They answer for any later instant before the first of them: no nominal
/// time lies between `since` and that instant, so a search from there walks
/// the same candidates, finds the same times and draws the same jitter. The
/// answer is keyed by the conflict token it was found at. v1.32.0 moves the
/// token on every change that can alter a schedule's next times (an update,
/// a pause or unpause, a pause on failure and the use of a remaining action,
/// `service/worker/scheduler/workflow.go:511, 516, 768, 938, 1028 @ v1.32.0`),
/// and Tokeira moves it at the same points, so an answer found for one
/// version never speaks for another, even from a snapshot read before the
/// change. A matching answer still applies when the driver stops, since
/// the query starts at the workflow cursor and can include earlier times
/// (service/worker/scheduler/workflow.go:1112-1155 @ v1.32.0).
/// Losing the answer on restart costs one more search.
#[derive(Debug)]
struct HeldTimes {
    token: Vec<u8>,
    since: OffsetDateTime,
    /// The first nominal time found, or `None` when there is none.
    until: Option<OffsetDateTime>,
    times: Vec<OffsetDateTime>,
    /// The search ended before it found as many times as were asked for, so
    /// these are all the times there are.
    all: bool,
}

impl PartialEq for SearchState {
    fn eq(&self, other: &Self) -> bool {
        // Publishing a metric or remembering a search cannot change the
        // schedule's value.
        self.wakeup == other.wakeup
    }
}

impl SearchState {
    // Patches share the warning set with snapshots. Replacements and
    // recreations allocate a new one even at the same clock instant.
    pub(super) fn same_compilation(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.warned, &other.warned)
    }

    // The schedule map serializes replacement and all budget decisions.
    // The atomic only shares the old balance between detached snapshots.
    pub(super) fn retire(&self, remaining: i64) {
        self.retired.store(remaining, Ordering::Relaxed);
    }

    pub(super) fn retired_remaining(&self) -> i64 {
        self.retired.load(Ordering::Relaxed)
    }

    pub(super) fn spend_retired_action(&self) {
        self.retired.fetch_sub(1, Ordering::Relaxed);
    }

    pub(super) fn refund_retired_action(&self) {
        self.retired.fetch_add(1, Ordering::Relaxed);
    }

    pub(super) fn recompile(&mut self) {
        *self = Self {
            dispatch: Arc::clone(&self.dispatch),
            executor: Arc::clone(&self.executor),
            ..Self::default()
        };
    }

    pub(super) fn reset_shared(&mut self) {
        // A caller may create a schedule from a clone of another entry.
        // Its snapshots must not suppress each other's warnings, and an
        // answer held for the other entry must not speak for it.
        self.dispatch = Arc::default();
        self.executor = Arc::default();
        self.retired = Arc::default();
        self.warned = Arc::default();
        self.held = Arc::default();
    }

    /// The first `count` times after `now` of the version at `token`, if an
    /// earlier search already answers them.
    pub(super) fn held_times(
        &self,
        token: &[u8],
        now: OffsetDateTime,
        count: usize,
    ) -> Option<Vec<OffsetDateTime>> {
        let held = self.held.lock().expect("held times lock is not poisoned");
        let held = held.as_ref()?;
        (held.token == token
            && held.since <= now
            && held.until.is_none_or(|until| now < until)
            && (held.all || held.times.len() >= count))
            .then(|| held.times.iter().take(count).copied().collect())
    }

    /// Keep the answer a search for `count` times after `since` gave.
    pub(super) fn hold_times(
        &self,
        token: &[u8],
        since: OffsetDateTime,
        count: usize,
        matches: &Matches,
    ) {
        // A hard stop before any time depends on where the search began: a
        // later start enters the run of excluded candidates part way through
        // and may get past it. A stop after a time was found does not, since
        // every start the answer covers precedes that time.
        if matches.exceeded && matches.times.is_empty() {
            return;
        }
        *self.held.lock().expect("held times lock is not poisoned") = Some(HeldTimes {
            token: token.to_vec(),
            since,
            until: matches.first_nominal,
            times: matches.times.clone(),
            all: matches.times.len() < count,
        });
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
    /// The first match before jitter, even if a full preview kept no times.
    pub(super) first_nominal: Option<OffsetDateTime>,
    pub(super) next: Option<OffsetDateTime>,
    // A search that exhausts the calendar can still warn, even though it
    // resolves to no time.
    pub(super) warnings: Vec<Option<OffsetDateTime>>,
    pub(super) exceeded: bool,
    /// The walk reached its horizon before it found a time past the window,
    /// ran out of candidates or hit the limit, so the run's next time is
    /// still to be found from the horizon on.
    pub(super) unfinished: bool,
    /// The excluded candidates since the run's last time, or since it began:
    /// where a search that goes on from the horizon starts counting.
    pub(super) excluded: usize,
}

/// A skipped window needs only the part of the preview still missing.
#[derive(Clone, Copy, Debug)]
pub(super) struct Preview {
    /// Times already processed cannot take a place in the preview.
    pub(super) after: OffsetDateTime,
    /// Free places after accounting for the cached wakeup.
    pub(super) room: usize,
}

/// Where one walk of a longer run starts counting and where it stops.
///
/// v1.32.0 counts the excluded candidates between one time and the next in
/// one `GetNextTime` call (`service/worker/scheduler/spec.go:308-330
/// @ v1.32.0`). The tick walks that run a window at a time, so a walk that
/// continues another carries the count the last one ended with, and the
/// warning and the hard stop fall on the same candidate as in one call.
#[derive(Clone, Copy, Debug)]
pub(super) struct Run {
    /// Excluded candidates already counted in this run.
    pub(super) excluded: usize,
    /// The last nominal time this walk may look at.
    pub(super) horizon: OffsetDateTime,
    preview: Option<Preview>,
}

impl Run {
    const WHOLE: Self = Self {
        excluded: 0,
        horizon: NO_WINDOW_END,
        preview: None,
    };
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
        &entry.jitter_seed(),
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
        &entry.jitter_seed(),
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
    seed: &str,
    count: usize,
    limits: Limits,
) -> Matches {
    walk(spec, start, end, seed, count, limits, Run::WHOLE)
}

/// The tick walks every time from `start` through `end`, continuing a run
/// that has already counted `excluded` excluded candidates. A preview
/// bounds only the retained times. The walk still reaches the same stop.
///
/// It looks at no more candidates than the window holds seconds, so its cost
/// does not grow with the distance to the run's next time. When the window
/// ends the run, by a time past `end`, the hard stop or the end of the spec,
/// the answer is the whole search's; otherwise it is
/// [`unfinished`](Matches::unfinished) and [`look_ahead`] goes on from `end`.
pub(super) fn search_window(
    spec: &ScheduleSpec,
    start: OffsetDateTime,
    end: OffsetDateTime,
    seed: &str,
    limits: Limits,
    excluded: usize,
    preview: Option<Preview>,
) -> Matches {
    walk(
        spec,
        start,
        end,
        seed,
        usize::MAX,
        limits,
        Run {
            excluded,
            horizon: end,
            preview,
        },
    )
}

/// The rest of a run the tick walked through `after`, `excluded` candidates
/// in: the run's next time, which lies after `after`, or the hard stop or
/// the end of the spec. This search may walk to the last calendar year, so
/// it runs on the blocking pool.
pub(super) fn look_ahead(
    spec: &ScheduleSpec,
    after: OffsetDateTime,
    seed: &str,
    limits: Limits,
    excluded: usize,
) -> Matches {
    let Some(start) = after.checked_add(Duration::nanoseconds(1)) else {
        return Matches::default();
    };
    walk(
        spec,
        start,
        after,
        seed,
        usize::MAX,
        limits,
        Run {
            excluded,
            ..Run::WHOLE
        },
    )
}

// Jitter is strictly below both the next raw match (even an excluded
// one) and the u32 millisecond cap. Only the last raw match in that
// window can survive the update (service/worker/scheduler/spec.go:333-340,
// 400-406, workflow.go:715-719 @ v1.32.0). Bisect whole seconds using
// the forward search so the cost grows logarithmically with the span.
pub(super) fn pending_at_update(
    entry: &ScheduleEntry,
    update: OffsetDateTime,
) -> Option<(OffsetDateTime, OffsetDateTime)> {
    let spec = &entry.spec;
    let jitter = spec.jitter?.min(MAX_JITTER);
    if jitter <= Duration::ZERO {
        return None;
    }
    let start = update
        .saturating_sub(jitter)
        .max(spec.start_time.unwrap_or(OffsetDateTime::UNIX_EPOCH));
    let end = update
        .min(CALENDAR_END)
        .min(spec.end_time.unwrap_or(CALENDAR_END));
    let calendars = live_calendars(spec, start);
    let zone = schedule_zone(&spec.timezone_name);
    let mut nominal = next_nominal(spec, &calendars, zone, start, end)?;
    let mut high = end.unix_timestamp();
    while nominal.unix_timestamp() < high {
        let middle = (nominal.unix_timestamp() + high + 1).div_euclid(2);
        let probe = OffsetDateTime::from_unix_timestamp(middle).ok()?;
        if let Some(found) = next_nominal(spec, &calendars, zone, probe, end) {
            nominal = found;
        } else {
            high = middle - 1;
        }
    }
    let result = search_window(
        spec,
        nominal,
        nominal,
        &entry.jitter_seed(),
        Limits::current(),
        0,
        None,
    );
    let actual = result.next.or_else(|| result.times.first().copied())?;
    (actual >= update).then_some((nominal, actual))
}

fn walk(
    spec: &ScheduleSpec,
    start: OffsetDateTime,
    end: OffsetDateTime,
    seed: &str,
    count: usize,
    limits: Limits,
    run: Run,
) -> Matches {
    let mut result = Matches::default();
    let mut cursor = spec
        .start_time
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        .max(start);
    // With no exclusions the next candidate beyond the window cannot
    // produce an error. Otherwise the same search can span many windows.
    let ceiling = if spec.exclude_calendars.is_empty() {
        end.min(CALENDAR_END)
    } else {
        CALENDAR_END
    };
    let through = spec.end_time.map_or(ceiling, |t| t.min(ceiling));
    let walk_to = through.min(run.horizon);
    let zone = schedule_zone(&spec.timezone_name);
    let calendars = live_calendars(spec, start);
    let mut excluded = run.excluded;
    while cursor <= walk_to && result.times.len() < count {
        let Some(nominal) = next_nominal(spec, &calendars, zone, cursor, walk_to) else {
            break;
        };
        let local = local_time_in(nominal, zone);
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
            // The following nominal time that caps the jitter is looked for
            // past the spec's end and the last calendar year, as v1.32.0's
            // `rawNextTime` does (`spec.go:335-337`).
            let jitter = spec.jitter.map(|amount| {
                if amount < Duration::seconds(1) {
                    return amount;
                }
                let Some(first) = nominal.checked_add(Duration::seconds(1)) else {
                    return amount;
                };
                let through = nominal.saturating_add(amount.min(MAX_JITTER));
                next_nominal(spec, &calendars, zone, first, through)
                    .map_or(amount, |next| next - nominal)
            });
            let actual = apply_jitter(nominal, jitter, seed);
            if excluded >= limits.warn {
                result.warnings.push(Some(actual));
            }
            excluded = 0;
            if actual > end {
                result.next = Some(actual);
                break;
            }
            result.first_nominal.get_or_insert(nominal);
            if run
                .preview
                .is_none_or(|preview| actual > preview.after && result.times.len() < preview.room)
            {
                result.times.push(actual);
            }
        }
        let Some(next) = nominal.checked_add(Duration::seconds(1)) else {
            break;
        };
        cursor = next;
    }
    // A walk stopped by its horizon has not found where the run ends; the
    // search that goes on from there will.
    result.unfinished = !result.exceeded
        && result.next.is_none()
        && result.times.len() < count
        && walk_to < through;
    result.excluded = excluded;
    // GetNextTime returns the warning even at the spec end. The workflow
    // checks it before testing for a zero next time
    // (service/worker/scheduler/spec.go:319-330 and
    // service/worker/scheduler/workflow.go:613-628 @ v1.32.0).
    if !result.exceeded && !result.unfinished && excluded >= limits.warn {
        result.warnings.push(None);
    }
    result
}

// The calendars that can produce a time at or after `start`. A calendar is
// left out, rather than walked to the last calendar year, when one of its
// fields matches no value in that field's range, when none of its days of
// the month falls in any of its months (30 February, 31 April), or when its
// years all lie before `start`'s year or after 2100. Each test reads the
// ranges directly, so leaving calendars out costs a few comparisons per
// range, less than one step of the walk. Every calendar kept matches some
// second of each hour and some minute of each day it matches, which is what
// lets the walk below skip whole hours, days and months.
fn live_calendars(spec: &ScheduleSpec, start: OffsetDateTime) -> Vec<&StructuredCalendarSpec> {
    // The year a calendar reads may be a day behind UTC's.
    let first_year = start.year() - 1;
    spec.structured_calendars
        .iter()
        .filter(|cal| {
            matches_in(&cal.second, 0, 59)
                && matches_in(&cal.minute, 0, 59)
                && matches_in(&cal.hour, 0, 23)
                && matches_in(&cal.day_of_week, 0, 6)
                && (1..=12).any(|month| {
                    field_matches(&cal.month, month)
                        && matches_in(&cal.day_of_month, 1, longest_month(month))
                })
                && (cal.year.is_empty() || matches_in(&cal.year, first_year, MAX_CALENDAR_YEAR))
        })
        .collect()
}

/// Whether some value from `low` to `high` matches `ranges`, found from each
/// range's bounds and step rather than by trying every value.
fn matches_in(ranges: &[Range], low: i32, high: i32) -> bool {
    ranges.iter().any(|range| {
        let (start, step) = (i64::from(range.start), i64::from(range.step.max(1)));
        let end = i64::from(range.end.max(range.start)).min(i64::from(high));
        let low = i64::from(low);
        let first = if start >= low {
            start
        } else {
            // Both differences are positive here.
            start + (low - start + step - 1) / step * step
        };
        first <= end
    })
}

fn longest_month(month: i32) -> i32 {
    match month {
        2 => 29,
        4 | 6 | 9 | 11 => 30,
        _ => 31,
    }
}

// Advancing past the minimum of all inclusions coalesces ties before
// exclusions, without materialising a day of dense candidates or walking
// every second of a sparse interval (service/worker/scheduler/spec.go:344-368 @ v1.32.0).
fn next_nominal(
    spec: &ScheduleSpec,
    calendars: &[&StructuredCalendarSpec],
    zone: Option<chrono_tz::Tz>,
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
            let phase = interval.phase.unwrap_or_default().whole_seconds().max(0);
            let delta = (phase - second).rem_euclid(period);
            OffsetDateTime::from_unix_timestamp(second.checked_add(delta)?).ok()
        })
        .min()
        .filter(|time| *time <= end);
    if calendars.is_empty() {
        return interval;
    }
    let offset_at = |time: OffsetDateTime| local_time_in(time, zone).offset();
    let mut at = OffsetDateTime::from_unix_timestamp(second).ok()?;
    while at <= interval.unwrap_or(end) {
        #[cfg(test)]
        probe::STEPS.set(probe::STEPS.get() + 1);
        let local = local_time_in(at, zone);
        // A calendar past its local year 2100 has nothing more to give.
        let Some(wait) = calendars
            .iter()
            .filter_map(|cal| calendar_wait(cal, local))
            .min()
        else {
            return interval;
        };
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

// How many seconds from `local` to the first wall-clock time the calendar
// might match, assuming the offset holds that long (`next_nominal` lands on
// any transition first), or `None` once the calendar's local year passes
// 2100 (service/worker/scheduler/calendar.go:159-161 @ v1.32.0). The wait
// goes to the first day this month whose day of month and weekday both
// match, else to the 1st of the next month; on a matching day, to its first
// matching hour, minute and second. v1.32.0 skips by the same fields, a
// year, month, day, hour or minute at a time (`calendar.go:162-200`). So a
// calendar costs at most one step for each local month it rules out or
// finds no day in, and on a day it matches, one each for the hour, the
// minute and the second.
fn calendar_wait(cal: &StructuredCalendarSpec, local: OffsetDateTime) -> Option<i64> {
    const DAY: i64 = 24 * 60 * 60;
    if local.year() > MAX_CALENDAR_YEAR {
        return None;
    }
    let second = i64::from(local.second());
    let minute = i64::from(local.minute());
    let hour = i64::from(local.hour());
    let day = local.day();
    let month_days = local.month().length(local.year());
    let to_midnight = ((24 - hour) * 60 - minute) * 60 - second;
    let to_next_month = i64::from(month_days - day) * DAY + to_midnight;
    if !year_matches(&cal.year, local.year())
        || !field_matches(&cal.month, month_number(local.month()))
    {
        return Some(to_next_month);
    }
    let weekday = weekday_number(local.weekday());
    let matching_day = (day..=month_days).find(|&later| {
        let ahead = i32::from(later - day);
        field_matches(&cal.day_of_month, i32::from(later))
            && field_matches(&cal.day_of_week, (weekday + ahead) % 7)
    });
    match matching_day {
        None => return Some(to_next_month),
        Some(later) if later > day => {
            return Some(i64::from(later - day - 1) * DAY + to_midnight);
        }
        Some(_) => {}
    }
    match (local.hour()..24).find(|&h| field_matches(&cal.hour, i32::from(h))) {
        None => return Some(to_midnight),
        Some(h) if h > local.hour() => {
            return Some(((i64::from(h) - hour) * 60 - minute) * 60 - second);
        }
        Some(_) => {}
    }
    match (local.minute()..60).find(|&m| field_matches(&cal.minute, i32::from(m))) {
        None => return Some((60 - minute) * 60 - second),
        Some(m) if m > local.minute() => return Some((i64::from(m) - minute) * 60 - second),
        Some(_) => {}
    }
    Some(
        (local.second()..60)
            .find(|&s| field_matches(&cal.second, i32::from(s)))
            .map_or(60, i64::from)
            - second,
    )
}

/// Counters a test reads to bound the work a search does. Each test runs on
/// its own thread, so the counts are its own.
#[cfg(test)]
pub(super) mod probe {
    use std::cell::Cell;

    thread_local! {
        /// Steps of the calendar walk.
        pub(in super::super) static STEPS: Cell<u64> = const { Cell::new(0) };
        /// Searches for a schedule's next times that no held answer spared.
        pub(in super::super) static NEXT_TIME_SEARCHES: Cell<u64> = const { Cell::new(0) };
        /// Bookkeeping writes through `ScheduleStore::record`.
        pub(in super::super) static RECORDS: Cell<u64> = const { Cell::new(0) };
    }
}
