//! Turning one tick's drained measurements into one reading per load signal.
//!
//! A latency signal's value is its p99 over the window (the latest three
//! ticks), never below the signal's resolution. Its target is twice its
//! baseline, the lowest value it showed over the last 600 ticks, or its
//! ceiling if that is lower. The error-ratio signal's value is failed commits
//! over commits in the window, and its target is 1%. A signal with fewer than
//! 100 samples in the window has no measurement and counts as within target.

use std::{collections::VecDeque, time::Duration};

use tokeira_observability::LatencyHistogram;

use super::WINDOW_TICKS;

/// The baseline is the lowest window value of the last ten minutes of ticks.
pub(crate) const BASELINE_TICKS: usize = 600;
/// A signal with fewer samples than this in the window has no measurement.
///
/// At low traffic a window holds a handful of commits, so one slow commit is
/// the p99 and one failure in twenty is a 5% error ratio; either would cut the
/// limit with nothing overloaded. The probe gives 600 samples a window, so the
/// scheduling delay is always measured, and the DSQL signals are measured once
/// traffic is high enough for overload to be possible.
pub(crate) const FEWEST_SAMPLES: u64 = 100;
/// The error-ratio signal's fixed target.
pub(crate) const ERROR_RATIO_TARGET: f64 = 0.01;

/// One latency signal's fixed constants.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LatencySpec {
    pub(crate) name: &'static str,
    /// The shortest duration the signal tells apart, so its lowest value and
    /// half its lowest target. An idle runtime wakes a task in a few
    /// microseconds; twice that would be a target that ordinary jitter at
    /// moderate load exceeds, cutting the limit with nothing overloaded.
    pub(crate) resolution: Duration,
    /// The value no baseline may excuse: it bounds the target when the engine
    /// started under load and learned a high baseline, or when a long plateau
    /// raised it.
    pub(crate) ceiling: Duration,
}

/// Time from a yield to the probe task's next poll.
pub(crate) const SCHEDULING_DELAY: LatencySpec = LatencySpec {
    name: "scheduling_delay",
    resolution: Duration::from_millis(1),
    ceiling: Duration::from_millis(50),
};
/// Time of one DSQL `commit_transition`.
pub(crate) const COMMIT_TIME: LatencySpec = LatencySpec {
    name: "commit_time",
    resolution: Duration::from_millis(1),
    ceiling: Duration::from_millis(250),
};
/// Time to take a DSQL class permit.
pub(crate) const PERMIT_WAIT: LatencySpec = LatencySpec {
    name: "permit_wait",
    resolution: Duration::from_millis(1),
    ceiling: Duration::from_millis(100),
};
/// Failed DSQL commits over DSQL commits.
pub(crate) const COMMIT_FAILURES: &str = "commit_failures";

/// One load signal's reading for one tick.
#[derive(Clone, Debug, PartialEq)]
pub struct SignalReading {
    /// `scheduling_delay`, `commit_time`, `permit_wait` or `commit_failures`.
    pub signal: &'static str,
    /// Seconds for a latency signal, a ratio for `commit_failures`; `None`
    /// when the window holds too few samples to measure.
    pub value: Option<f64>,
    /// The value above which the signal shows overload, in the same unit.
    pub target: f64,
}

impl SignalReading {
    /// Whether this reading shows overload. A signal with no measurement is
    /// within its target.
    pub fn is_over_target(&self) -> bool {
        self.value.is_some_and(|value| value > self.target)
    }
}

/// One tick's drained measurements.
#[derive(Clone, Debug)]
pub(crate) struct Measurements {
    pub(crate) scheduling_delay: [u64; LatencyHistogram::BUCKETS],
    pub(crate) commit_time: [u64; LatencyHistogram::BUCKETS],
    pub(crate) permit_wait: [u64; LatencyHistogram::BUCKETS],
    pub(crate) commits: u64,
    pub(crate) failed_commits: u64,
}

impl Default for Measurements {
    fn default() -> Self {
        Self {
            scheduling_delay: [0; LatencyHistogram::BUCKETS],
            commit_time: [0; LatencyHistogram::BUCKETS],
            permit_wait: [0; LatencyHistogram::BUCKETS],
            commits: 0,
            failed_commits: 0,
        }
    }
}

/// Every load signal's window and baseline, read once a tick.
#[derive(Debug)]
pub(crate) struct LoadSignals {
    scheduling_delay: LatencySignal,
    commit_time: LatencySignal,
    permit_wait: LatencySignal,
    commit_failures: ErrorRatioSignal,
}

impl LoadSignals {
    pub(crate) fn new() -> Self {
        Self {
            scheduling_delay: LatencySignal::new(SCHEDULING_DELAY),
            commit_time: LatencySignal::new(COMMIT_TIME),
            permit_wait: LatencySignal::new(PERMIT_WAIT),
            commit_failures: ErrorRatioSignal::default(),
        }
    }

    /// One tick's readings, in a fixed order.
    pub(crate) fn read(&mut self, measurements: &Measurements) -> [SignalReading; 4] {
        [
            self.scheduling_delay.read(&measurements.scheduling_delay),
            self.commit_time.read(&measurements.commit_time),
            self.permit_wait.read(&measurements.permit_wait),
            self.commit_failures
                .read(measurements.commits, measurements.failed_commits),
        ]
    }
}

#[derive(Debug)]
struct LatencySignal {
    spec: LatencySpec,
    /// The window's ticks, oldest first.
    window: VecDeque<[u64; LatencyHistogram::BUCKETS]>,
    /// The window values of the last [`BASELINE_TICKS`] ticks, oldest first.
    history: VecDeque<Option<Duration>>,
}

impl LatencySignal {
    fn new(spec: LatencySpec) -> Self {
        Self {
            spec,
            window: VecDeque::with_capacity(WINDOW_TICKS),
            history: VecDeque::with_capacity(BASELINE_TICKS),
        }
    }

    fn read(&mut self, drained: &[u64; LatencyHistogram::BUCKETS]) -> SignalReading {
        if self.window.len() == WINDOW_TICKS {
            self.window.pop_front();
        }
        self.window.push_back(*drained);
        let mut merged = [0u64; LatencyHistogram::BUCKETS];
        for tick in &self.window {
            for (sum, count) in merged.iter_mut().zip(tick) {
                *sum = sum.saturating_add(*count);
            }
        }
        // Taking the larger of the p99 and the resolution equals the p99 of
        // the samples with each one shorter than the resolution counted as the
        // resolution, so the histogram stays the same for every signal.
        let value = (LatencyHistogram::samples(&merged) >= FEWEST_SAMPLES)
            .then(|| LatencyHistogram::p99(&merged))
            .flatten()
            .map(|p99| p99.max(self.spec.resolution));
        if self.history.len() == BASELINE_TICKS {
            self.history.pop_front();
        }
        self.history.push_back(value);
        // The current window is in the history, so a measured value always has
        // a baseline; a signal never measured has only its ceiling.
        let ceiling = self.spec.ceiling.as_secs_f64();
        let target = self
            .history
            .iter()
            .flatten()
            .min()
            .map_or(ceiling, |baseline| {
                (2.0 * baseline.as_secs_f64()).min(ceiling)
            });
        SignalReading {
            signal: self.spec.name,
            value: value.map(|value| value.as_secs_f64()),
            target,
        }
    }
}

#[derive(Debug, Default)]
struct ErrorRatioSignal {
    /// The window's ticks as `(commits, failed)`, oldest first.
    window: VecDeque<(u64, u64)>,
}

impl ErrorRatioSignal {
    fn read(&mut self, commits: u64, failed: u64) -> SignalReading {
        if self.window.len() == WINDOW_TICKS {
            self.window.pop_front();
        }
        self.window.push_back((commits, failed));
        let (commits, failed) = self
            .window
            .iter()
            .fold((0u64, 0u64), |(commits, failed), &(c, f)| {
                (commits.saturating_add(c), failed.saturating_add(f))
            });
        // Each commit is one sample of the ratio.
        let value = (commits >= FEWEST_SAMPLES).then(|| failed as f64 / commits as f64);
        SignalReading {
            signal: COMMIT_FAILURES,
            value,
            target: ERROR_RATIO_TARGET,
        }
    }
}
