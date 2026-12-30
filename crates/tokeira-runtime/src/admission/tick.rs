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
    signals::{
        COMMIT_FAILURES, FAST_PATH_SIGNALS, FastPathSignals, LoadSignals, Measurements, SIGNALS,
        SignalReading, WorkCounts,
    },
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
        probe: Some(probe),
        shutdown: shutdown.clone(),
    };
    let mut ticks = TickLoop::new(limit, scheduling_delay, activation_waits, storage);
    let tick = move |now| {
        ticks.tick_at(now);
    };
    tokio::spawn(run_ticks(tick, guard, shutdown))
}

/// Spawn the tick loop for `limit`, the fast path's own start limit, so that trouble on
/// one path refuses no starts on the other.
///
/// `appends` is what is measured of the fast path's appends: how long each took, whether it
/// failed, and how long it waited for a connection. The DSQL store measures that wait around
/// its own acquire. A store in memory leaves `appends` empty. `hand_over` times each request
/// from its arrival until its change is handed to the writer.
///
/// `appends` must be the fast path's own and not those of the pool, although the pool measures
/// the same waits. Each reading empties a signal, so two limits that read the same one would
/// take samples from each other.
///
/// The limit moves by the same rule as the normal engine's. The loop leaves the start
/// admission's gauges and its count of decisions to that engine and only logs what
/// changed. It stops when `shutdown` is cancelled, and opens the limit when it ends.
pub fn spawn_for_fast_path(
    limit: Arc<StartLimit>,
    appends: Arc<StorageSignals>,
    hand_over: Arc<WorkTimes>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    let guard = FailOpen {
        limit: Arc::clone(&limit),
        probe: None,
        shutdown: shutdown.clone(),
    };
    let mut ticks = FastPathTicks::new(limit, appends, hand_over);
    let tick = move |now| {
        ticks.tick_at(now);
    };
    tokio::spawn(run_ticks(tick, guard, shutdown))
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

/// Call `tick` once a second until `shutdown` is cancelled.
async fn run_ticks(mut tick: impl FnMut(Instant), _guard: FailOpen, shutdown: CancellationToken) {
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
        tick(Instant::now());
    }
}

/// Held by the tick loop. If the loop ends while the engine runs, nothing can
/// raise or reopen the limit any more, or tell that an overload is over. The
/// guard does both, so the engine fails open rather than throttled, and its
/// gauges say so. It also stops the probe, which has no reader left.
struct FailOpen {
    limit: Arc<StartLimit>,
    /// The normal engine's probe. The fast path has none, and the gauges aren't its own.
    probe: Option<JoinHandle<()>>,
    shutdown: CancellationToken,
}

impl Drop for FailOpen {
    fn drop(&mut self) {
        self.limit.fail_open();
        let path = if let Some(probe) = &self.probe {
            probe.abort();
            crate::metrics::set_admission_start_limit(None);
            crate::metrics::set_admission_overloaded(false);
            ""
        } else {
            FAST_PATH
        };
        if !self.shutdown.is_cancelled() {
            tracing::error!(
                "{path}start admission's tick loop ended while the engine runs; new-run starts \
                 are admitted without a limit until the engine restarts"
            );
        }
    }
}

/// How the lines that the fast path logs begin. The normal engine's have no such word.
const FAST_PATH: &str = "fast path: ";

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

        // Without a store the other fields keep their first, empty value.
        if let Some(storage) = &self.storage {
            take_commits(storage, now, measurements);
        }
    }
}

/// The state one tick of the fast path reads and moves.
#[derive(Debug)]
pub(crate) struct FastPathTicks {
    limit: Arc<StartLimit>,
    appends: Arc<StorageSignals>,
    hand_over: Arc<WorkTimes>,
    signals: FastPathSignals,
    measured_appends: Measurements,
    measured_hand_over: WorkCounts,
}

impl FastPathTicks {
    pub(crate) fn new(
        limit: Arc<StartLimit>,
        appends: Arc<StorageSignals>,
        hand_over: Arc<WorkTimes>,
    ) -> Self {
        Self {
            limit,
            appends,
            hand_over,
            signals: FastPathSignals::new(),
            measured_appends: Measurements::default(),
            measured_hand_over: WorkCounts::default(),
        }
    }

    /// Take every measurement once, read the signals, move the limit and log what
    /// changed. Returns the decision and the readings it was made from.
    pub(crate) fn tick_at(
        &mut self,
        now: Instant,
    ) -> (Decision, [SignalReading; FAST_PATH_SIGNALS]) {
        take_work(&self.hand_over, now, &mut self.measured_hand_over);
        take_commits(&self.appends, now, &mut self.measured_appends);
        let readings = self
            .signals
            .read(&self.measured_hand_over, &self.measured_appends);
        let outcome = self
            .limit
            .tick_outcome_at(self.limit.time_of(now), &readings);
        log(FAST_PATH, &outcome, &readings);
        (outcome.decision, readings)
    }
}

/// Take what a store measured of its commits into `measurements`.
fn take_commits(storage: &StorageSignals, now: Instant, measurements: &mut Measurements) {
    take_work(&storage.commit_time, now, &mut measurements.commit_time);
    take_work(&storage.permit_wait, now, &mut measurements.permit_wait);
    // A commit counted between the two swaps lands in its failure next
    // tick at worst: the ratio is over a three-tick window, and each count
    // is drained exactly once.
    measurements.commits = storage.commits.swap(0, Ordering::Relaxed);
    measurements.failed_commits = storage.failed_commits.swap(0, Ordering::Relaxed);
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

/// Export one tick of the normal engine: every reading, the limit, the
/// overloaded state, the decision, and what [`log`] says.
fn report(outcome: &TickOutcome, readings: &[SignalReading]) {
    for reading in readings {
        crate::metrics::set_admission_signal(reading.signal, reading.value, reading.target);
    }
    crate::metrics::set_admission_start_limit(outcome.limit);
    crate::metrics::set_admission_overloaded(outcome.overloaded);
    crate::metrics::record_admission_decision(outcome.decision);
    log("", outcome, readings);
}

/// Log one tick if the limit was set, cut or opened, or if the state changed
/// without one. The line begins with `path`.
fn log(path: &str, outcome: &TickOutcome, readings: &[SignalReading]) {
    let Some(line) = log_line(outcome, readings) else {
        return;
    };
    let decision = outcome.decision.as_str();
    // Whatever is logged, the engine is overloaded after the tick or has just
    // stopped being so.
    if outcome.overloaded {
        tracing::warn!(decision, start_limit = outcome.limit, "{path}{line}");
    } else {
        tracing::info!(decision, "{path}{line}");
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
