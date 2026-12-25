//! One ordered stream of nominal schedule times for queries and range processing.
//! Only a rejected member of that stream consumes a search iteration. A caller's
//! time window limits the answer, never the search for its next member, except
//! for the walk of the past, which ends at its window ([`search_window`]) and
//! leaves the rest of the run to [`look_ahead`] on the blocking pool.

use std::{
    collections::BTreeSet,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};

use jiff::{Timestamp, civil::DateTime, tz::TimeZone};
use time::{Duration, OffsetDateTime, macros::datetime};

use super::{
    IntervalSpec, Range, ScheduleEntry, ScheduleError, ScheduleSpec, StructuredCalendarSpec,
    Wakeup, apply_jitter, field_matches, local_time,
    turns::{Clocks, Reading, Stretch, Turns},
    year_matches,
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

/// What one node has found out about one definition of a schedule, and keeps
/// between its reads of the schedule. No row has it, and losing it costs a
/// search or a repeated warning.
#[derive(Clone, Debug, Default)]
pub(super) struct Known {
    // Independent backfills can overlap each other or revisit a wakeup
    // after it fired. Snapshots share the times that warned until the next
    // full update. Each requires another WARN_ITERATIONS distinct whole seconds
    // before CALENDAR_END, so even a dense spec contributes at most one
    // entry per day of candidates. This never gates an action.
    warned: Arc<Mutex<BTreeSet<OffsetDateTime>>>,
    // The last answer to "which times follow this instant", so that describe
    // and the pass do not repeat a search that may run to the last calendar
    // year. Snapshots share it. The look-ahead answers a different question,
    // the next time of a run with its excluded count carried, and keeps its
    // answer in the wakeup.
    held: Arc<Mutex<Option<HeldTimes>>>,
    // Whether it has warned that no node knows the zone.
    zone_warned: Arc<AtomicBool>,
}

impl Known {
    pub(super) fn first_warning_of_zone(&self) -> bool {
        !self.zone_warned.swap(true, Ordering::Relaxed)
    }
}

#[derive(Clone, Debug, Default)]
pub(super) struct SearchState {
    pub(super) wakeup: Wakeup,
    // A fresh walk from last_processed to last_tick would find this many
    // misses before the next new time. Discard with the walk on replacement.
    pub(super) missed_since_processed: i64,
    // The walk may reach the end before the workflow advances its
    // cursor. Keep only the visible part of that gap, even without a prior
    // query. A replacement drops it with the rest of this compilation.
    pub(super) preview_prefix: Vec<OffsetDateTime>,
    // Remember the replacement's first qualifying nominal time even
    // after a walk during a pause has moved the wakeup past it.
    pub(super) update_nominal: Option<OffsetDateTime>,
    // List projects the cache at the signal that skipped a range. Its
    // first time stays visible even as a later walk goes past it in a
    // pause (service/worker/scheduler/workflow.go:801-804,1120-1125,1270-1272 @ v1.32.0).
    pub(super) list_wakeup: Option<OffsetDateTime>,
    // Walking past a nominal time need not reach its jittered start.
    // A replacement needs the extent of this compilation's walk, even
    // when the last processed action is much earlier.
    pub(super) last_tick: Option<OffsetDateTime>,
    /// What was over under other time zone data.
    pub(super) clocks: Clocks,
    /// Set on the copy that a describe works out, so that it reports nothing:
    /// the pass that applies the same changes for good will.
    pub(super) quiet: bool,
    pub(super) known: Known,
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
/// change. A matching answer still applies when the walk has ended, since
/// the query starts at the workflow cursor and can include earlier times
/// (service/worker/scheduler/workflow.go:1112-1155 @ v1.32.0).
/// Losing the answer on restart costs one more search.
#[derive(Debug)]
struct HeldTimes {
    token: Vec<u8>,
    /// Another node's walk can change these without a change to the token.
    over: (Vec<Reading>, Vec<Stretch>),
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
    /// Forget the walk, and all that was found for the definition before. Which local times
    /// are over is still true.
    pub(super) fn recompile(&mut self) {
        *self = Self {
            quiet: self.quiet,
            clocks: std::mem::take(&mut self.clocks),
            ..Self::default()
        };
    }

    /// What decides whether a held answer still holds. Without readings, nothing uses the
    /// rest.
    fn over(&self) -> (&[Reading], &[Stretch]) {
        let Clocks { readings, idle, .. } = &self.clocks;
        (readings, if readings.is_empty() { &[] } else { idle })
    }

    /// The first `count` times after `now` of the version at `token`, if an
    /// earlier search already answers them.
    pub(super) fn held_times(
        &self,
        token: &[u8],
        now: OffsetDateTime,
        count: usize,
    ) -> Option<Vec<OffsetDateTime>> {
        let held = self.known.held.lock();
        let held = held.expect("held times lock is not poisoned");
        let held = held.as_ref()?;
        (held.token == token
            && (&held.over.0[..], &held.over.1[..]) == self.over()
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
        let held = &self.known.held;
        let (readings, idle) = self.over();
        *held.lock().expect("held times lock is not poisoned") = Some(HeldTimes {
            token: token.to_vec(),
            over: (readings.to_vec(), idle.to_vec()),
            since,
            until: matches.first_nominal,
            times: matches.times.iter().map(|time| time.scheduled).collect(),
            all: matches.times.len() < count,
        });
    }

    fn first_warning(&self, time: OffsetDateTime) -> bool {
        // Claim the time atomically across snapshots. Release the lock
        // before calling either the metrics recorder or the subscriber.
        self.known
            .warned
            .lock()
            .expect("warning times lock is not poisoned")
            .insert(time)
    }
}

// Jitter can cross a second or a calendar boundary. Keep the pair through
// look-ahead, updates and overlap waits so dispatch never has to invert
// jitter or search a calendar that may have been replaced
// (service/worker/scheduler/workflow.go:578-591,739,1354-1367 @ v1.32.0).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Occurrence {
    pub(super) nominal: OffsetDateTime,
    pub(super) scheduled: OffsetDateTime,
}

#[derive(Debug, Default)]
pub(super) struct Matches {
    pub(super) times: Vec<Occurrence>,
    /// The walk's first match before jitter, whether or not it was kept.
    pub(super) first_nominal: Option<OffsetDateTime>,
    pub(super) next: Option<Occurrence>,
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
    /// The last time the walk itself found, whether or not it was kept. The
    /// run that is still open began after it.
    pub(super) last_found: Option<OffsetDateTime>,
    /// Times older than the catchup window.
    pub(super) missed: i64,
    /// The first of them, for a preview that still stands before them.
    pub(super) missed_prefix: Vec<OffsetDateTime>,
    /// Times within the catchup window that found the buffer full.
    pub(super) dropped: i64,
    /// The last time within the catchup window, even one that was dropped.
    /// It moves the schedule's cursor either way
    /// (service/worker/scheduler/workflow.go:734-739 @ v1.32.0).
    pub(super) last_due: Option<OffsetDateTime>,
}

/// Which of the times it finds a walk returns.
#[derive(Clone, Copy, Debug)]
pub(super) enum Keep {
    /// Every one. The caller limits the count or the window.
    All,
    /// A skipped window needs only the part of the preview still missing.
    Preview {
        /// Times already processed cannot take a place in the preview.
        after: OffsetDateTime,
        /// Free places in the preview.
        room: usize,
    },
    /// An elapsed window holds a time for every second since the last pass,
    /// which can be a year ago. Return what the buffer can take and
    /// count the rest, so that the answer is never larger than the buffer.
    Due {
        /// Times already processed are neither returned nor counted.
        after: OffsetDateTime,
        /// The first instant within the catchup window.
        since: OffsetDateTime,
        /// Free places in the buffer.
        room: usize,
        /// Free places in the preview, which missed times can fill.
        preview: usize,
    },
}

/// Where one walk of a longer run starts counting and where it stops.
///
/// v1.32.0 counts the excluded candidates between one time and the next in
/// one `GetNextTime` call (`service/worker/scheduler/spec.go:308-330
/// @ v1.32.0`). The passes walk that run a window at a time, so a walk that
/// continues another carries the count the last one ended with, and the
/// warning and the hard stop fall on the same candidate as in one call.
#[derive(Clone, Copy, Debug)]
pub(super) struct Run<'a> {
    /// Excluded candidates already counted in this run.
    pub(super) excluded: usize,
    /// The last nominal time this walk may look at.
    pub(super) horizon: OffsetDateTime,
    /// Find the first time after the window too, however far away it is.
    pub(super) to_next: bool,
    /// A time before the window that an earlier walk of the run found, and that is due in it.
    pub(super) cached: Option<Occurrence>,
    /// This bounds only the retained times. The walk still reaches the same stop.
    pub(super) keep: Keep,
    /// The calendar matches to leave out.
    pub(super) turns: Turns<'a>,
    /// How earlier time zone data read the clock when the next start was due under it. A match
    /// is due no sooner than that start, nor than the match itself was under that data.
    pub(super) earlier: Option<Reading>,
}

impl Run<'_> {
    pub(super) const WHOLE: Run<'static> = Run {
        excluded: 0,
        horizon: NO_WINDOW_END,
        to_next: false,
        cached: None,
        keep: Keep::All,
        turns: Turns::NONE,
        earlier: None,
    };
}

impl Matches {
    // Times arrive in order, so every miss precedes the first time that is
    // still within the window, and every drop follows the last one kept.
    //
    // `due` is when the action was to be taken. That is later than the time
    // itself if newer time zone data has moved the time forward. The catchup
    // window counts from it, and so does everything about the action from now
    // on. The cursor still moves with the times that the spec has now.
    fn take(&mut self, time: Occurrence, due: OffsetDateTime, keep: Keep) {
        match keep {
            Keep::All => self.times.push(time),
            Keep::Preview { after, room } => {
                if time.scheduled > after && self.times.len() < room {
                    self.times.push(time);
                }
            }
            Keep::Due { after, .. } if time.scheduled <= after => {}
            Keep::Due { since, preview, .. } if due < since => {
                self.missed += 1;
                if self.missed_prefix.len() < preview {
                    self.missed_prefix.push(time.scheduled);
                }
            }
            Keep::Due { room, .. } => {
                self.last_due = Some(time.scheduled);
                if self.times.len() < room {
                    self.times.push(Occurrence {
                        scheduled: due,
                        ..time
                    });
                } else {
                    self.dropped += 1;
                }
            }
        }
    }

    pub(super) fn scheduled_times(self) -> Vec<OffsetDateTime> {
        self.times.into_iter().map(|time| time.scheduled).collect()
    }

    // The default workflow scheduler reports each search while filling its
    // cache. A hard stop replaces only its own warning. Defer reporting until
    // the caller accepts the search, so that reads stay silent
    // (service/worker/scheduler/workflow.go:246-250,578-596,611-628 and
    // common/metrics/metric_defs.go:627-629,1550-1557 @ v1.32.0).
    pub(super) fn record(&self, entry: &ScheduleEntry) {
        if entry.info.search.quiet {
            return;
        }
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
    // A query that its handler fails is an invalid argument to the client
    // (`handleListMatchingTimesQuery`, service/worker/scheduler/workflow.go:1165-1171
    // and service/history/api/queryworkflow/api.go @ v1.32.0).
    if let Some(error) = entry.invalid_spec_error() {
        let error = format!("invalid schedule: {error}");
        return Err(ScheduleError::InvalidArgument(error));
    }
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
    Ok(matches.scheduled_times())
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
    matches.scheduled_times()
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

/// The first `count` times after `after`, however far away they are.
pub(super) fn next_times(
    spec: &ScheduleSpec,
    after: OffsetDateTime,
    count: usize,
    seed: &str,
    turns: Turns<'_>,
) -> Matches {
    let Some(start) = after.checked_add(Duration::NANOSECOND) else {
        return Matches::default();
    };
    let run = Run {
        turns,
        ..Run::WHOLE
    };
    let limits = Limits::current();
    walk(spec, start, NO_WINDOW_END, seed, count, limits, run)
}

/// A pass walks every time from `start` through `end`, continuing `run`.
///
/// It looks at no more candidates than the window holds seconds, so its cost
/// does not grow with the distance to the run's next time. When the window
/// ends the run, by a time past `end`, the hard stop or the end of the spec,
/// the answer is the whole search's; otherwise it is
/// [`unfinished`](Matches::unfinished) and [`look_ahead`] goes on from `end`.
pub(super) fn search_window(
    spec: &ScheduleSpec,
    (start, end): (OffsetDateTime, OffsetDateTime),
    seed: &str,
    limits: Limits,
    run: Run<'_>,
) -> Matches {
    let run = Run {
        horizon: end,
        ..run
    };
    walk(spec, start, end, seed, usize::MAX, limits, run)
}

/// The rest of a run that passes walked through `after`, `excluded` candidates
/// in: the run's next time, which lies after `after`, or the hard stop or
/// the end of the spec. This search may walk to the last calendar year, so
/// it runs on the blocking pool.
pub(super) fn look_ahead(
    spec: &ScheduleSpec,
    after: OffsetDateTime,
    seed: &str,
    limits: Limits,
    excluded: usize,
    turns: Turns<'_>,
) -> Matches {
    let Some(start) = after.checked_add(Duration::nanoseconds(1)) else {
        return Matches::default();
    };
    let run = Run {
        excluded,
        to_next: true,
        turns,
        ..Run::WHOLE
    };
    walk(spec, start, after, seed, usize::MAX, limits, run)
}

// Jitter is strictly below both the next raw match (even an excluded
// one) and the u32 millisecond cap. Only the last raw match in that
// window can survive the update (service/worker/scheduler/spec.go:333-340,
// 400-406, workflow.go:715-719 @ v1.32.0). Bisect whole seconds using
// the forward search so the cost grows logarithmically with the span.
pub(super) fn pending_at_update(
    entry: &ScheduleEntry,
    update: OffsetDateTime,
) -> Option<Occurrence> {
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
    let zone = spec.zone().ok()?;
    let turns = entry.turns();
    let next = |start| next_nominal(spec, &calendars, &zone, start, end, turns);
    let mut nominal = next(start)?;
    let mut high = end.unix_timestamp();
    while nominal.unix_timestamp() < high {
        let middle = (nominal.unix_timestamp() + high + 1).div_euclid(2);
        let probe = OffsetDateTime::from_unix_timestamp(middle).ok()?;
        if let Some(found) = next(probe) {
            nominal = found;
        } else {
            high = middle - 1;
        }
    }
    let result = search_window(
        spec,
        (nominal, nominal),
        &entry.jitter_seed(),
        Limits::current(),
        Run {
            turns,
            ..Run::WHOLE
        },
    );
    let time = result.next.or_else(|| result.times.first().copied())?;
    (time.scheduled >= update).then_some(time)
}

fn walk(
    spec: &ScheduleSpec,
    start: OffsetDateTime,
    end: OffsetDateTime,
    seed: &str,
    count: usize,
    limits: Limits,
    run: Run<'_>,
) -> Matches {
    let mut result = Matches::default();
    // Without its zone nobody can say when a time comes, an interval's included, because
    // the exclusions apply to it. v1.32.0 finds none either (`processTimeRange`,
    // service/worker/scheduler/workflow.go:689-691 @ v1.32.0).
    let Ok(zone) = spec.zone() else {
        return result;
    };
    if let Some(time) = run.cached {
        result.take(time, time.scheduled, run.keep);
    }
    let mut cursor = spec
        .start_time
        .unwrap_or(OffsetDateTime::UNIX_EPOCH)
        .max(start);
    // With no exclusions the next candidate beyond the window cannot
    // produce an error. Otherwise the same search can span many windows.
    let ceiling = if spec.exclude_calendars.is_empty() && !run.to_next {
        end.min(CALENDAR_END)
    } else {
        CALENDAR_END
    };
    let through = spec.end_time.map_or(ceiling, |t| t.min(ceiling));
    let walk_to = through.min(run.horizon);
    let calendars = live_calendars(spec, start);
    let mut excluded = run.excluded;
    while cursor <= walk_to && result.times.len() < count {
        let next = next_nominal(spec, &calendars, &zone, cursor, walk_to, run.turns);
        let Some(nominal) = next else {
            break;
        };
        if excluded_at(spec, &zone, nominal.unix_timestamp()) {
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
                // Like an excluded match, one whose turn is over caps it too.
                next_nominal(spec, &calendars, &zone, first, through, Turns::NONE)
                    .map_or(amount, |next| next - nominal)
            });
            // A match that newer time zone data has put into the past gets none. It is late
            // already, and while it waited the walk would stand before the place that it
            // reached under other data.
            let late = nominal.unix_timestamp() < run.turns.first_new();
            let actual = apply_jitter(nominal, jitter.filter(|_| !late), seed);
            if excluded >= limits.warn {
                result.warnings.push(Some(actual));
            }
            excluded = 0;
            let time = Occurrence {
                nominal,
                scheduled: actual,
            };
            if actual > end {
                result.next = Some(time);
                break;
            }
            result.first_nominal.get_or_insert(nominal);
            result.last_found = Some(actual);
            // No node had to look before the wake that the earlier data set. A time that
            // came after that under it was due later still.
            let due = run.earlier.map_or(actual, |earlier| {
                let wake = OffsetDateTime::from_unix_timestamp(earlier.through).ok();
                let before = came_at(spec, &zone, &earlier, nominal.unix_timestamp());
                let before = before.map(|before| apply_jitter(before, jitter, seed));
                let due = wake.max(before).map_or(actual, |due| due.min(end));
                due.max(actual)
            });
            result.take(time, due, run.keep);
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
    zone: &TimeZone,
    start: OffsetDateTime,
    end: OffsetDateTime,
    turns: Turns<'_>,
) -> Option<OffsetDateTime> {
    // Calendar and interval candidates share whole-second precision, so a
    // fractional phase cannot cause a tie to count twice
    // (service/worker/scheduler/spec.go:356-375 @ v1.32.0).
    let second = start.unix_timestamp() + i64::from(start.nanosecond() != 0);
    let elapsed = second.max(turns.first_new());
    let interval = spec
        .intervals
        .iter()
        .filter_map(|interval| {
            let delta = interval_wait(interval, elapsed)?;
            OffsetDateTime::from_unix_timestamp(elapsed.checked_add(delta)?).ok()
        })
        .min()
        .filter(|time| *time <= end);
    if calendars.is_empty() {
        return interval;
    }
    let last = interval.unwrap_or(end).unix_timestamp();
    let wait = |local| {
        #[cfg(test)]
        probe::STEPS.set(probe::STEPS.get() + 1);
        calendars
            .iter()
            .filter_map(|cal| calendar_wait(cal, local))
            .min()
    };
    let is_over = |local, second| is_over(spec, turns, local, second);
    local_time::next(zone, second, last, wait, is_over)
        .and_then(|second| OffsetDateTime::from_unix_timestamp(second).ok())
        .or(interval)
}

/// The seconds from `second` to the next time of an interval.
fn interval_wait(interval: &IntervalSpec, second: i64) -> Option<i64> {
    if interval.interval <= Duration::ZERO {
        return None;
    }
    let period = interval.interval.whole_seconds().max(1);
    let phase = interval.phase.unwrap_or_default().whole_seconds().max(0);
    Some((phase - second).rem_euclid(period))
}

/// Whether the calendar match `local`, which comes at `second` under the data in use, has
/// had its turn.
///
/// Two local times can come at one instant, as when the clock is set forward. That is one
/// action, whose workflow ID names the instant. So a match is over too if its instant had
/// an action, although the clock showed another time then.
fn is_over(spec: &ScheduleSpec, turns: Turns<'_>, local: DateTime, second: i64) -> bool {
    turns.each().any(|(before, reading)| {
        reading.is_over(local) || second <= reading.through && acted(spec, before, reading, second)
    })
}

/// Whether a walk under `reading` found an action at `second`. `before` is what was over
/// when it began.
fn acted(spec: &ScheduleSpec, before: Turns<'_>, reading: &Reading, second: i64) -> bool {
    let first = second >= before.first_new();
    // A walk that only came back to such a second can have taken an action there.
    if first && before.was_idle(second) {
        return false;
    }
    let shown = reading.clock_at(second);
    if shown.is_none_or(|shown| excludes(spec, shown)) {
        return false;
    }
    let mut waits = spec
        .intervals
        .iter()
        .map(|interval| interval_wait(interval, second));
    first && waits.any(|wait| wait == Some(0))
        || (reading.turns_at(second))
            .any(|local| includes(spec, local) && !is_over(spec, before, local, second))
}

fn includes(spec: &ScheduleSpec, local: DateTime) -> bool {
    let mut calendars = spec.structured_calendars.iter();
    calendars.any(|cal| calendar_wait(cal, local) == Some(0))
}

/// When the calendar match that comes at `second` in `zone` came under earlier data. If
/// there are two, the later one has not run yet.
fn came_at(
    spec: &ScheduleSpec,
    zone: &TimeZone,
    earlier: &Reading,
    second: i64,
) -> Option<OffsetDateTime> {
    let now = Reading::at(zone, second)?;
    let locals = now.turns_at(second).filter(|local| includes(spec, *local));
    let before = locals.filter_map(|local| earlier.turn_of(local)).max()?;
    OffsetDateTime::from_unix_timestamp(before).ok()
}

// Exclusions describe the clock at the nominal instant, before jitter.
// A skipped time can move outside the exclusion, and an interval can
// reach either occurrence of a repeated time
// (service/worker/scheduler/calendar.go:96-110 and
// service/worker/scheduler/spec.go:315-340,377-385 @ v1.32.0).
fn excluded_at(spec: &ScheduleSpec, zone: &TimeZone, second: i64) -> bool {
    if spec.exclude_calendars.is_empty() {
        return false;
    }
    let at = Timestamp::from_second(second).expect("schedule timestamps through 2100 fit Jiff");
    excludes(spec, zone.to_datetime(at))
}

fn excludes(spec: &ScheduleSpec, local: DateTime) -> bool {
    spec.exclude_calendars.iter().any(|cal| {
        field_matches(&cal.second, i32::from(local.second()))
            && field_matches(&cal.minute, i32::from(local.minute()))
            && field_matches(&cal.hour, i32::from(local.hour()))
            && field_matches(&cal.day_of_month, i32::from(local.day()))
            && field_matches(&cal.month, i32::from(local.month()))
            && field_matches(
                &cal.day_of_week,
                i32::from(local.weekday().to_sunday_zero_offset()),
            )
            && year_matches(&cal.year, i32::from(local.year()))
    })
}

// The calendar stops at local year 2100. Jump over impossible months
// and dates before checking the smaller fields
// (service/worker/scheduler/calendar.go:159-200 @ v1.32.0).
fn calendar_wait(cal: &StructuredCalendarSpec, local: DateTime) -> Option<i64> {
    const DAY: i64 = 24 * 60 * 60;
    if i32::from(local.year()) > MAX_CALENDAR_YEAR {
        return None;
    }
    let second = i64::from(local.second());
    let minute = i64::from(local.minute());
    let hour = i64::from(local.hour());
    let day = local.day();
    let month_days = local.days_in_month();
    let to_midnight = ((24 - hour) * 60 - minute) * 60 - second;
    let to_next_month = i64::from(month_days - day) * DAY + to_midnight;
    if !year_matches(&cal.year, i32::from(local.year()))
        || !field_matches(&cal.month, i32::from(local.month()))
    {
        return Some(to_next_month);
    }
    let weekday = i32::from(local.weekday().to_sunday_zero_offset());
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
        /// Chain reads by schedule passes.
        pub(in super::super) static RUN_READS: Cell<u64> = const { Cell::new(0) };
        /// Fail only the next chain lookup, leaving lane reads unaffected.
        pub(in super::super) static FAIL_RUN_READ: Cell<bool> = const { Cell::new(false) };
    }
}
