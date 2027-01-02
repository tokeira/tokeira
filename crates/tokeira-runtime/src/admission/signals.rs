//! Turning one tick's measurements into one reading per signal.
//!
//! A latency signal's value is its p99 over the window: what ended in the
//! latest three ticks, and the time so far of what is under way now. Its target
//! is twice its baseline, the lowest value it showed over the last 600 ticks,
//! held between the signal's minimum and its ceiling and then taken to the end
//! of its histogram bucket. The error-ratio signal's value is failed commits
//! over commits in the window, and its target is 1%.
//!
//! The scheduling delay has a value of the same kind and no target. It is
//! reported beside the load signals and decides nothing.
//!
//! With fewer than 100 samples in the window, a latency signal's value is the
//! second-longest time so far among what is under way, and it has none with
//! fewer than two pieces under way. The error ratio has none either. A signal
//! without a value counts as within its target.

use std::{collections::VecDeque, time::Duration};

use tokeira_observability::LatencyHistogram;

use super::WINDOW_TICKS;

/// The baseline is the lowest window value of the last ten minutes of ticks.
pub(crate) const BASELINE_TICKS: usize = 600;
/// A window with fewer samples than this has no p99.
///
/// At low traffic a window holds a handful of commits, so one slow commit
/// would be the p99 and one failure in twenty a 5% error ratio; either would
/// set a limit with nothing overloaded. A window is also nearly empty when
/// everything is stuck, and then the times so far say so.
pub(crate) const FEWEST_SAMPLES: u64 = 100;
/// The error-ratio signal's fixed target.
pub(crate) const ERROR_RATIO_TARGET: f64 = 0.01;

/// One latency signal's fixed constants.
///
/// Both bounds come from measurements, and no configuration moves them. A
/// minimum is at least twice what the signal was recorded to read on an engine
/// that kept up with ten starts a second or more, and below what it read under
/// overload.
#[derive(Clone, Copy, Debug)]
pub struct LatencySpec {
    /// The signal's name, its `signal` label.
    pub name: &'static str,
    /// The lowest target. Twice the usual value is not overload when the usual
    /// value is tiny: while connections are free a commit gets one in under a
    /// millisecond, and twice that is a delay no client can notice and one busy
    /// moment exceeds. This is where a delay starts to say something, whatever
    /// the engine is used to.
    pub minimum: Duration,
    /// The value no baseline may excuse. It bounds the target when the engine
    /// started under load and learned a high baseline, or when a long plateau
    /// raised it.
    pub ceiling: Duration,
}

impl LatencySpec {
    /// The target for a signal whose lowest value of late was `baseline`, or
    /// that has shown none yet.
    ///
    /// The histogram tells two durations apart only when they fall in
    /// different buckets, and reports each as its bucket's end. A target
    /// inside a bucket would make that very bucket read as above it, although
    /// the true value may be below. With the target at its bucket's end, a
    /// value above it lies in a later bucket, so the true one is above the
    /// target too.
    pub fn target(&self, baseline: Option<Duration>) -> Duration {
        LatencyHistogram::bucket_end(baseline.map_or(self.ceiling, |baseline| {
            (2 * baseline).clamp(self.minimum, self.ceiling)
        }))
    }
}

/// How long a task at the back of the runtime's queue waits for its turn.
///
/// It has no target, because no number tells an engine that keeps up from one
/// that is overloaded. On one core it read 12 to 115 ms while the engine
/// finished everything, and from 22 ms on when it was offered more than it
/// could finish. The likely reason is that the lanes bound how many runs work
/// at once, so this queue stays short. What is too much waits for a slot,
/// which [`ACTIVATION_WAIT`] measures, or for a worker.
///
/// It is reported because nothing else shows a program that blocks the
/// engine's threads.
pub(crate) const SCHEDULING_DELAY: &str = "scheduling_delay";
/// How long a run with work waits for an activation slot.
///
/// Both numbers come from `tests/activation_wait_load.rs`, which puts loads on
/// 32 and on 50 slots with commits of 60 and of 180 ms, and checks them.
/// Minimum: at loads of up to 90% of what the slots can finish the longest wait
/// read was 229.4 ms. Ceiling: from the tenth second of an overload of 120% or
/// more the shortest was 2.6 s.
pub const ACTIVATION_WAIT: LatencySpec = LatencySpec {
    name: "activation_wait",
    minimum: Duration::from_millis(500),
    ceiling: Duration::from_secs(1),
};
/// How long one durable commit takes, its wait for a connection included.
///
/// Minimum: an engine that kept up read 360.4 ms in its first seconds and
/// 213.0 ms after them. Ceiling: with 9,000 connections at 1,000 starts a
/// second, the mean commit took 2.0 s and half of them more than 0.9 s.
pub(crate) const COMMIT_TIME: LatencySpec = LatencySpec {
    name: "commit_time",
    minimum: Duration::from_millis(750),
    ceiling: Duration::from_millis(1_500),
};
/// How long a commit or a read waits for a DSQL connection.
///
/// Minimum: an engine that kept up on 50 connections read 131.1 ms in its first
/// seconds and 53.2 ms after them. Ceiling: at 1,000 starts a second a read
/// waited 0.51 s with 9,000 connections and 2.36 s with 50.
pub(crate) const PERMIT_WAIT: LatencySpec = LatencySpec {
    name: "permit_wait",
    minimum: Duration::from_millis(300),
    ceiling: Duration::from_millis(400),
};
/// How long a request of the fast path takes from its arrival until its change is handed
/// to the writer.
///
/// The fast path's appends stay short under a load that is too much for it, because the
/// work waits before them: past what the prototype's machine could do, an append took
/// 12.6 ms and a workflow 3.6 seconds. The bounds are those of the wait for a connection.
/// Both are waits in front of a write, which are over almost at once on a server that
/// keeps up.
pub(crate) const HAND_OVER: LatencySpec = LatencySpec {
    name: "hand_over",
    minimum: PERMIT_WAIT.minimum,
    ceiling: PERMIT_WAIT.ceiling,
};
/// Failed durable commits over durable commits.
pub(crate) const COMMIT_FAILURES: &str = "commit_failures";

/// The number of readings a tick takes: the scheduling delay's and the four
/// load signals'.
pub(crate) const SIGNALS: usize = 5;
/// The number of readings a tick of the fast path takes.
pub(crate) const FAST_PATH_SIGNALS: usize = 4;

/// One signal's reading for one tick.
#[derive(Clone, Debug, PartialEq)]
pub struct SignalReading {
    /// `scheduling_delay`, `activation_wait`, `commit_time`, `permit_wait` or
    /// `commit_failures`; on the fast path also `hand_over`.
    pub signal: &'static str,
    /// Seconds for a latency, a ratio for `commit_failures`; `None` when there
    /// is too little to measure.
    pub value: Option<f64>,
    /// The value above which the signal shows overload, in the same unit;
    /// `None` for `scheduling_delay`, which is only reported.
    pub target: Option<f64>,
}

impl SignalReading {
    /// Whether this reading shows overload. One without a value or without a
    /// target doesn't, and neither does one whose value equals its target.
    pub fn is_over_target(&self) -> bool {
        self.value
            .zip(self.target)
            .is_some_and(|(value, target)| value > target)
    }
}

/// One latency's samples at one tick.
#[derive(Clone, Debug)]
pub(crate) struct WorkCounts {
    /// How long each piece took that ended since the last tick.
    pub(crate) ended: [u64; LatencyHistogram::BUCKETS],
    /// How long each piece still under way has taken so far.
    pub(crate) under_way: [u64; LatencyHistogram::BUCKETS],
}

impl Default for WorkCounts {
    fn default() -> Self {
        Self {
            ended: [0; LatencyHistogram::BUCKETS],
            under_way: [0; LatencyHistogram::BUCKETS],
        }
    }
}

/// One tick's measurements.
#[derive(Clone, Debug, Default)]
pub(crate) struct Measurements {
    pub(crate) scheduling_delay: WorkCounts,
    pub(crate) activation_wait: WorkCounts,
    pub(crate) commit_time: WorkCounts,
    pub(crate) permit_wait: WorkCounts,
    pub(crate) commits: u64,
    pub(crate) failed_commits: u64,
}

/// Every signal's window, and the latency signals' baselines, read once a tick.
#[derive(Debug)]
pub(crate) struct LoadSignals {
    scheduling_delay: LatencyWindow,
    activation_wait: LatencySignal,
    commit_time: LatencySignal,
    permit_wait: LatencySignal,
    commit_failures: ErrorRatioSignal,
}

impl LoadSignals {
    pub(crate) fn new() -> Self {
        Self {
            scheduling_delay: LatencyWindow::default(),
            activation_wait: LatencySignal::new(ACTIVATION_WAIT),
            commit_time: LatencySignal::new(COMMIT_TIME),
            permit_wait: LatencySignal::new(PERMIT_WAIT),
            commit_failures: ErrorRatioSignal::default(),
        }
    }

    /// One tick's readings, in a fixed order.
    pub(crate) fn read(&mut self, measurements: &Measurements) -> [SignalReading; SIGNALS] {
        let scheduling_delay = self.scheduling_delay.value(&measurements.scheduling_delay);
        [
            SignalReading {
                signal: SCHEDULING_DELAY,
                value: scheduling_delay.map(|value| value.as_secs_f64()),
                target: None,
            },
            self.activation_wait.read(&measurements.activation_wait),
            self.commit_time.read(&measurements.commit_time),
            self.permit_wait.read(&measurements.permit_wait),
            self.commit_failures
                .read(measurements.commits, measurements.failed_commits),
        ]
    }
}

/// The same for the fast path. It has no activation slots, and its commits are its
/// appends.
#[derive(Debug)]
pub(crate) struct FastPathSignals {
    hand_over: LatencySignal,
    commit_time: LatencySignal,
    permit_wait: LatencySignal,
    commit_failures: ErrorRatioSignal,
}

impl FastPathSignals {
    pub(crate) fn new() -> Self {
        Self {
            hand_over: LatencySignal::new(HAND_OVER),
            commit_time: LatencySignal::new(COMMIT_TIME),
            permit_wait: LatencySignal::new(PERMIT_WAIT),
            commit_failures: ErrorRatioSignal::default(),
        }
    }

    /// One tick's readings, in a fixed order. Of `appends` only what the store measures
    /// is read.
    pub(crate) fn read(
        &mut self,
        hand_over: &WorkCounts,
        appends: &Measurements,
    ) -> [SignalReading; FAST_PATH_SIGNALS] {
        [
            self.hand_over.read(hand_over),
            self.commit_time.read(&appends.commit_time),
            self.permit_wait.read(&appends.permit_wait),
            self.commit_failures
                .read(appends.commits, appends.failed_commits),
        ]
    }
}

/// What ended in each of the window's ticks, oldest first.
#[derive(Debug, Default)]
struct LatencyWindow(VecDeque<[u64; LatencyHistogram::BUCKETS]>);

impl LatencyWindow {
    /// Take one tick's samples in, and answer the window's value.
    fn value(&mut self, counts: &WorkCounts) -> Option<Duration> {
        if self.0.len() == WINDOW_TICKS {
            self.0.pop_front();
        }
        self.0.push_back(counts.ended);
        // What is under way joins only this tick's window: at the next one its
        // times will have grown, or it will be among what ended.
        let mut merged = counts.under_way;
        for tick in &self.0 {
            for (sum, count) in merged.iter_mut().zip(tick) {
                *sum = sum.saturating_add(*count);
            }
        }
        if LatencyHistogram::samples(&merged) >= FEWEST_SAMPLES {
            LatencyHistogram::p99(&merged)
        } else {
            // The second-longest, because one piece that hangs says something
            // about that piece and not about the engine. The p99 of 100
            // samples ignores exactly the longest one, so the two rules agree
            // where one takes over from the other.
            LatencyHistogram::second_longest(&counts.under_way)
        }
    }
}

#[derive(Debug)]
struct LatencySignal {
    spec: LatencySpec,
    window: LatencyWindow,
    /// The values of the last [`BASELINE_TICKS`] ticks, oldest first.
    history: VecDeque<Option<Duration>>,
}

impl LatencySignal {
    fn new(spec: LatencySpec) -> Self {
        Self {
            spec,
            window: LatencyWindow::default(),
            history: VecDeque::with_capacity(BASELINE_TICKS),
        }
    }

    fn read(&mut self, counts: &WorkCounts) -> SignalReading {
        let value = self.window.value(counts);
        if self.history.len() == BASELINE_TICKS {
            self.history.pop_front();
        }
        self.history.push_back(value);
        let baseline = self.history.iter().flatten().min().copied();
        SignalReading {
            signal: self.spec.name,
            value: value.map(|value| value.as_secs_f64()),
            target: Some(self.spec.target(baseline).as_secs_f64()),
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
        let value = (commits >= FEWEST_SAMPLES).then_some(failed as f64 / commits as f64);
        SignalReading {
            signal: COMMIT_FAILURES,
            value,
            target: Some(ERROR_RATIO_TARGET),
        }
    }
}
