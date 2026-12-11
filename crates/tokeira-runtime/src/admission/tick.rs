//! The scheduling-delay probe and the once-a-second tick loop.
//!
//! The probe is one task that, every 5 ms, notes the time, yields, and records
//! how long it took to run again. A yielded task goes to the back of its
//! worker's run queue, so the wait is the time a woken task spends queued
//! behind others: 200 samples a tick, 600 a window.
//!
//! The tick loop runs on the runtime it measures. On a CPU-bound engine its
//! ticks come late, but they still come, and the lateness is what the probe
//! measures. Each tick drains every measurement once, reads the signals, moves
//! the start limit and reports the outcome.

use std::{fmt::Write as _, sync::Arc, time::Duration};

use tokeira_observability::LatencyHistogram;
use tokeira_storage::StorageSignals;
use tokio::{task::JoinHandle, time::MissedTickBehavior};
use tokio_util::sync::CancellationToken;

use super::{
    Decision, StartLimit, TICK,
    signals::{COMMIT_FAILURES, LoadSignals, Measurements, SignalReading},
};

/// How often the probe yields.
pub(crate) const PROBE_INTERVAL: Duration = Duration::from_millis(5);

/// Spawn the probe and the tick loop for `limit`. `storage` is `None` for the
/// in-memory store, whose engine then judges load from its scheduling delay
/// alone. Both tasks stop when `shutdown` is cancelled; the handle is the tick
/// loop's, and the probe ends with it.
pub fn spawn(
    limit: Arc<StartLimit>,
    storage: Option<Arc<StorageSignals>>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    let scheduling_delay = Arc::new(LatencyHistogram::new());
    let probe = tokio::spawn(run_probe(Arc::clone(&scheduling_delay), shutdown.clone()));
    // The guard is built here, not in the loop's body, so it also opens the
    // limit if the loop's task is dropped before it first runs.
    let guard = FailOpen {
        limit: Arc::clone(&limit),
        probe,
        shutdown: shutdown.clone(),
    };
    let ticks = TickLoop::new(limit, scheduling_delay, storage);
    tokio::spawn(run_ticks(ticks, guard, shutdown))
}

async fn run_probe(scheduling_delay: Arc<LatencyHistogram>, shutdown: CancellationToken) {
    let mut interval = tokio::time::interval(PROBE_INTERVAL);
    // A late probe must not fire a burst of catch-up samples: each sample is
    // one woken task's queueing delay, not a measure of the interval.
    interval.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = shutdown.cancelled() => return,
            _ = interval.tick() => {}
        }
        probe_once(&scheduling_delay).await;
    }
}

/// Yield once and record how long the task waited to run again.
pub(crate) async fn probe_once(scheduling_delay: &LatencyHistogram) {
    let yielded = tokio::time::Instant::now();
    tokio::task::yield_now().await;
    scheduling_delay.record(yielded.elapsed());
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
        let now = ticks.limit.now();
        ticks.tick_at(now);
    }
}

/// Held by the tick loop. If the loop ends while the engine runs, nothing can
/// raise or reopen the limit any more, so the guard opens it and the engine
/// fails open rather than throttled. It also stops the probe, which has no
/// reader left.
struct FailOpen {
    limit: Arc<StartLimit>,
    probe: JoinHandle<()>,
    shutdown: CancellationToken,
}

impl Drop for FailOpen {
    fn drop(&mut self) {
        self.probe.abort();
        self.limit.fail_open();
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
    scheduling_delay: Arc<LatencyHistogram>,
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
        scheduling_delay: Arc<LatencyHistogram>,
        storage: Option<Arc<StorageSignals>>,
    ) -> Self {
        Self {
            limit,
            scheduling_delay,
            storage,
            signals: LoadSignals::new(),
            measurements: Measurements::default(),
        }
    }

    /// Drain every measurement once, read the signals, move the limit and
    /// report. Returns the decision and the readings it was made from.
    pub(crate) fn tick_at(&mut self, now: Duration) -> (Decision, [SignalReading; 4]) {
        self.drain();
        let readings = self.signals.read(&self.measurements);
        let decision = tick_and_report(&self.limit, now, &readings);
        (decision, readings)
    }

    fn drain(&mut self) {
        let measurements = &mut self.measurements;
        self.scheduling_delay
            .drain_into(&mut measurements.scheduling_delay);
        match &self.storage {
            Some(storage) => {
                storage
                    .commit_time
                    .drain_into(&mut measurements.commit_time);
                storage
                    .permit_wait
                    .drain_into(&mut measurements.permit_wait);
                // A commit counted between the two swaps lands in its failure
                // next tick at worst: the ratio is over a three-tick window,
                // and each count is drained exactly once.
                measurements.commits = storage
                    .commits
                    .swap(0, std::sync::atomic::Ordering::Relaxed);
                measurements.failed_commits = storage
                    .failed_commits
                    .swap(0, std::sync::atomic::Ordering::Relaxed);
            }
            None => {
                measurements.commit_time.fill(0);
                measurements.permit_wait.fill(0);
                measurements.commits = 0;
                measurements.failed_commits = 0;
            }
        }
    }
}

/// Move `limit` by one tick's readings and report the outcome.
pub(crate) fn tick_and_report(
    limit: &StartLimit,
    now: Duration,
    readings: &[SignalReading],
) -> Decision {
    let decision = limit.tick_at(now, readings);
    report(decision, limit.limit(), readings);
    decision
}

/// Export one tick: every reading, the limit, the decision, and a log line on
/// a set, cut or reopen.
fn report(decision: Decision, limit: Option<f64>, readings: &[SignalReading]) {
    for reading in readings {
        crate::metrics::set_admission_signal(reading.signal, reading.value, reading.target);
    }
    crate::metrics::set_admission_start_limit(limit);
    crate::metrics::record_admission_decision(decision);
    match decision {
        Decision::Set | Decision::Cut => {
            tracing::warn!(
                decision = decision.as_str(),
                start_limit = limit,
                "{}",
                log_line(decision, limit, readings)
            );
        }
        Decision::Reopen => {
            tracing::info!(
                decision = decision.as_str(),
                "{}",
                log_line(decision, limit, readings)
            );
        }
        Decision::Open | Decision::Hold | Decision::Raise => {}
    }
}

/// The line logged on a set, cut or reopen: the new limit and every signal
/// above its target, with its value and target, for example
/// `start limit cut to 9180 starts/s; scheduling_delay p99 4.1 ms above target 2.0 ms`.
pub(crate) fn log_line(
    decision: Decision,
    limit: Option<f64>,
    readings: &[SignalReading],
) -> String {
    let mut line = match (decision, limit) {
        (Decision::Set, Some(limit)) => format!("start limit set to {limit:.0} starts/s"),
        (Decision::Cut, Some(limit)) => format!("start limit cut to {limit:.0} starts/s"),
        _ => "start limit opened".to_owned(),
    };
    let mut separator = "; ";
    for reading in readings.iter().filter(|reading| reading.is_over_target()) {
        let value = reading.value.unwrap_or_default();
        // Writing to a String cannot fail.
        let _ = if reading.signal == COMMIT_FAILURES {
            write!(
                line,
                "{separator}{} {:.2}% above target {:.2}%",
                reading.signal,
                value * 100.0,
                reading.target * 100.0
            )
        } else {
            write!(
                line,
                "{separator}{} p99 {:.1} ms above target {:.1} ms",
                reading.signal,
                value * 1_000.0,
                reading.target * 1_000.0
            )
        };
        separator = ", ";
    }
    line
}
