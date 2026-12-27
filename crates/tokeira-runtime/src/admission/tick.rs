//! The scheduling-delay probe and the once-a-second tick loop.
//!
//! The probe is one task. It is due 5 ms after its last turn ended; on its turn
//! it goes to the back of its worker's queue, and when it runs again it works
//! out how late it is. Late by `L`, it leaves one sample for each 5 ms of `L`:
//! what a task that joined the queue at each of those moments would have
//! waited. So the window holds about 300 samples or more however late the
//! probe runs, and the signal never falls silent when the CPU is spent. It is
//! reported, and no decision depends on it.
//!
//! An idle worker takes tasks from a busy one's queue, so the probe waits long
//! only when every worker is busy.
//!
//! The tick loop runs on the runtime it measures. On a CPU-bound engine its
//! ticks come late, but they still come. Each tick takes every measurement
//! once, reads the signals, moves the start limit and reports the outcome.

use std::{
    fmt::Write as _,
    future::poll_fn,
    sync::{Arc, Mutex, MutexGuard, PoisonError, atomic::Ordering},
    task::Poll,
    time::Duration,
};

use tokeira_observability::{LatencyHistogram, WorkTimes};
use tokeira_storage::StorageSignals;
use tokio::{
    task::JoinHandle,
    time::{Instant, MissedTickBehavior},
};
use tokio_util::sync::CancellationToken;

use super::{
    Decision, StartLimit, TICK, TickOutcome,
    signals::{COMMIT_FAILURES, LoadSignals, Measurements, SIGNALS, SignalReading, WorkCounts},
};
use crate::lane::ActivationWaits;

/// How long the probe rests between turns, and the time that one sample of a
/// late probe stands for.
pub(crate) const PROBE_INTERVAL: Duration = Duration::from_millis(5);

/// Spawn the probe and the tick loop for `limit`. `activation_waits` is the
/// runtime's; `storage` is `None` for the in-memory store, whose engine judges
/// load from those waits alone. Both tasks stop when `shutdown` is cancelled;
/// the handle is the tick loop's, and the probe ends with it.
pub fn spawn(
    limit: Arc<StartLimit>,
    activation_waits: Arc<ActivationWaits>,
    storage: Option<Arc<StorageSignals>>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    let scheduling_delay = Arc::new(SchedulingDelay::new(Instant::now()));
    let probe = tokio::spawn(run_probe(Arc::clone(&scheduling_delay), shutdown.clone()));
    // The guard is built here, not in the loop's body, so it also opens the
    // limit if the loop's task is dropped before it first runs.
    let guard = FailOpen {
        limit: Arc::clone(&limit),
        probe,
        shutdown: shutdown.clone(),
    };
    let ticks = TickLoop::new(limit, scheduling_delay, activation_waits, storage);
    tokio::spawn(run_ticks(ticks, guard, shutdown))
}

/// How late the probe ran, and when it is due next.
///
/// When it is due is kept where the tick can read it, so that a probe still
/// waiting counts with its time so far. One lock covers both: a turn's samples
/// are recorded and the next turn becomes due in one step, so no tick counts a
/// turn twice or misses it.
#[derive(Debug)]
pub(crate) struct SchedulingDelay {
    ended: LatencyHistogram,
    due: Mutex<Instant>,
}

impl SchedulingDelay {
    /// A probe that is first due one interval after `now`.
    pub(crate) fn new(now: Instant) -> Self {
        Self {
            ended: LatencyHistogram::new(),
            due: Mutex::new(now + PROBE_INTERVAL),
        }
    }

    fn due(&self) -> Instant {
        *self.lock()
    }

    /// The probe had its turn at `now`.
    pub(crate) fn turn_ended(&self, now: Instant) {
        let mut due = self.lock();
        for sample in lateness(now.saturating_duration_since(*due)) {
            self.ended.record(sample);
        }
        *due = now + PROBE_INTERVAL;
    }

    /// Take the turns that ended since the last call, and the time so far of a
    /// turn that is late at `now`.
    pub(crate) fn measure(&self, now: Instant, counts: &mut WorkCounts) {
        let due = self.lock();
        self.ended.drain_into(&mut counts.ended);
        counts.under_way.fill(0);
        let late = now.saturating_duration_since(*due);
        if !late.is_zero() {
            for sample in lateness(late) {
                LatencyHistogram::count_into(&mut counts.under_way, sample);
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, Instant> {
        // The lock guards one instant, which no panic can leave half-written.
        self.due.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// The samples one turn leaves: for a probe late by `late`, one for each 5 ms
/// of it, whole or begun, each as long as the time left from there. A probe on
/// time leaves one of zero.
pub(crate) fn lateness(late: Duration) -> impl Iterator<Item = Duration> {
    std::iter::successors(Some(late), |&left| {
        left.checked_sub(PROBE_INTERVAL)
            .filter(|left| !left.is_zero())
    })
}

async fn run_probe(scheduling_delay: Arc<SchedulingDelay>, shutdown: CancellationToken) {
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep_until(scheduling_delay.due()) => {}
        }
        probe_once(&scheduling_delay).await;
    }
}

/// Wait behind everything that is ready on this worker, then record how late
/// the turn is.
pub(crate) async fn probe_once(scheduling_delay: &SchedulingDelay) {
    // Tokio puts a task that was woken while it ran at the back of its
    // worker's queue (`Harness::poll`, then the scheduler's `yield_now`), so
    // this waits behind every task that was ready first. Despite its name,
    // `tokio::task::yield_now` does not: the worker sets that task aside and
    // runs it again after at most 61 more turns, however many tasks are ready.
    // It measures less when more is waiting, and so never shows a spent CPU.
    let mut waited = false;
    poll_fn(|context| {
        if waited {
            return Poll::Ready(());
        }
        waited = true;
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
    scheduling_delay.turn_ended(Instant::now());
}

async fn run_ticks(mut ticks: TickLoop, _guard: FailOpen, shutdown: CancellationToken) {
    let mut interval = tokio::time::interval(TICK);
    // A late tick is followed by a full tick, never by a catch-up burst that
    // would read near-empty windows.
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    // The first tick is immediate; the first reading waits for a whole tick of
    // measurements.
    interval.tick().await;
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = interval.tick() => {}
        }
        ticks.tick_at(Instant::now());
    }
}

/// Held by the tick loop. If the loop ends while the engine runs, nothing can
/// raise or reopen the limit any more, or tell that an overload is over. The
/// guard does both, so the engine fails open rather than throttled, and its
/// gauges say so. It also stops the probe, which has no reader left.
struct FailOpen {
    limit: Arc<StartLimit>,
    probe: JoinHandle<()>,
    shutdown: CancellationToken,
}

impl Drop for FailOpen {
    fn drop(&mut self) {
        self.probe.abort();
        self.limit.fail_open();
        crate::metrics::set_admission_start_limit(None);
        crate::metrics::set_admission_overloaded(false);
        if !self.shutdown.is_cancelled() {
            tracing::error!(
                "start admission's tick loop ended while the engine runs; new-run starts are \
                 admitted without a limit until the engine restarts"
            );
        }
    }
}

/// The state one tick reads and moves.
pub(crate) struct TickLoop {
    limit: Arc<StartLimit>,
    scheduling_delay: Arc<SchedulingDelay>,
    activation_waits: Arc<ActivationWaits>,
    storage: Option<Arc<StorageSignals>>,
    signals: LoadSignals,
    measurements: Measurements,
}

impl std::fmt::Debug for TickLoop {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TickLoop")
            .field("limit", &self.limit)
            .field("storage", &self.storage.is_some())
            .finish_non_exhaustive()
    }
}

impl TickLoop {
    pub(crate) fn new(
        limit: Arc<StartLimit>,
        scheduling_delay: Arc<SchedulingDelay>,
        activation_waits: Arc<ActivationWaits>,
        storage: Option<Arc<StorageSignals>>,
    ) -> Self {
        Self {
            limit,
            scheduling_delay,
            activation_waits,
            storage,
            signals: LoadSignals::new(),
            measurements: Measurements::default(),
        }
    }

    /// Take every measurement once, read the signals, move the limit and
    /// report. Returns the decision and the readings it was made from.
    pub(crate) fn tick_at(&mut self, now: Instant) -> (Decision, [SignalReading; SIGNALS]) {
        self.measure(now);
        let readings = self.signals.read(&self.measurements);
        let decision = tick_and_report(&self.limit, self.limit.time_of(now), &readings);
        (decision, readings)
    }

    /// Each signal's work under way is read before what ended is drained. Work
    /// that ends records its time first and leaves the work under way second,
    /// so in this order a piece that ends meanwhile is counted in one of the
    /// two and never in neither; it may be the one that shows the engine is
    /// stuck. At worst it is counted in both, for this tick.
    fn measure(&mut self, now: Instant) {
        let measurements = &mut self.measurements;
        self.scheduling_delay
            .measure(now, &mut measurements.scheduling_delay);

        let waits = &mut measurements.activation_wait;
        waits.under_way.fill(0);
        self.activation_waits
            .add_under_way(now, &mut waits.under_way);
        self.activation_waits.drain_into(&mut waits.ended);

        let Some(storage) = &self.storage else {
            // The other fields keep their first, empty value.
            return;
        };
        take_work(&storage.commit_time, now, &mut measurements.commit_time);
        take_work(&storage.permit_wait, now, &mut measurements.permit_wait);
        // A commit counted between the two swaps lands in its failure next
        // tick at worst: the ratio is over a three-tick window, and each count
        // is drained exactly once.
        measurements.commits = storage.commits.swap(0, Ordering::Relaxed);
        measurements.failed_commits = storage.failed_commits.swap(0, Ordering::Relaxed);
    }
}

fn take_work(times: &WorkTimes, now: Instant, counts: &mut WorkCounts) {
    counts.under_way.fill(0);
    times.add_under_way(now, &mut counts.under_way);
    times.drain_into(&mut counts.ended);
}

/// Move `limit` by one tick's readings and report the outcome.
pub(crate) fn tick_and_report(
    limit: &StartLimit,
    now: Duration,
    readings: &[SignalReading],
) -> Decision {
    let outcome = limit.tick_outcome_at(now, readings);
    report(&outcome, readings);
    outcome.decision
}

/// Export one tick: every reading, the limit, the overloaded state, the
/// decision, and a log line if the limit was set, cut or opened, or if the
/// state changed without one.
fn report(outcome: &TickOutcome, readings: &[SignalReading]) {
    for reading in readings {
        crate::metrics::set_admission_signal(reading.signal, reading.value, reading.target);
    }
    crate::metrics::set_admission_start_limit(outcome.limit);
    crate::metrics::set_admission_overloaded(outcome.overloaded);
    crate::metrics::record_admission_decision(outcome.decision);
    let Some(line) = log_line(outcome, readings) else {
        return;
    };
    let decision = outcome.decision.as_str();
    // Whatever is logged, the engine is overloaded after the tick or has just
    // stopped being so.
    if outcome.overloaded {
        tracing::warn!(decision, start_limit = outcome.limit, "{line}");
    } else {
        tracing::info!(decision, "{line}");
    }
}

/// The line that one tick logs, if any: what changed, and every signal above
/// its target with its value and target, for example
/// `start limit cut to 846 starts/s; commit_time p99 917.5 ms above target 786.4 ms`.
///
/// An overload that begins with a set limit or ends with an opened one is told
/// by that line.
pub(crate) fn log_line(outcome: &TickOutcome, readings: &[SignalReading]) -> Option<String> {
    let mut line = match (outcome.decision, outcome.limit) {
        (Decision::Set, Some(limit)) => format!("start limit set to {limit:.0} starts/s"),
        (Decision::Cut, Some(limit)) => format!("start limit cut to {limit:.0} starts/s"),
        (Decision::Reopen, _) => "start limit opened".to_owned(),
        _ if !outcome.state_changed => return None,
        _ if outcome.overloaded => format!(
            "engine overloaded, no start limit at {:.1} starts/s",
            outcome.admitted_rate
        ),
        _ => "engine no longer overloaded".to_owned(),
    };
    let mut separator = "; ";
    for reading in readings.iter().filter(|reading| reading.is_over_target()) {
        // A reading over its target has both.
        let value = reading.value.unwrap_or_default();
        let target = reading.target.unwrap_or_default();
        // Writing to a String cannot fail.
        let _ = if reading.signal == COMMIT_FAILURES {
            write!(
                line,
                "{separator}{} {:.2}% above target {:.2}%",
                reading.signal,
                value * 100.0,
                target * 100.0
            )
        } else {
            write!(
                line,
                "{separator}{} p99 {:.1} ms above target {:.1} ms",
                reading.signal,
                value * 1_000.0,
                target * 1_000.0
            )
        };
        separator = ", ";
    }
    Some(line)
}
