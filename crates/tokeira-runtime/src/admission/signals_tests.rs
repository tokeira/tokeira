use std::time::Duration;

use proptest::prelude::*;
use tokeira_observability::LatencyHistogram;

use super::signals::{
    COMMIT_TIME, LatencySpec, LoadSignals, Measurements, PERMIT_WAIT, SCHEDULING_DELAY,
    SignalReading,
};

const BUCKETS: usize = LatencyHistogram::BUCKETS;
/// Ticks before this bucket are "low" so a baseline learned early must leave
/// the 600-tick history.
const LOW_BUCKETS: usize = 40;

type Sparse = Vec<(usize, u64)>;

#[derive(Clone, Debug)]
struct TickMeasurements {
    latencies: [Sparse; 3],
    commits: u64,
    failed: u64,
}

fn sparse() -> impl Strategy<Value = Sparse> {
    prop::collection::vec((0usize..BUCKETS, 0u64..=150), 0..=4)
}

fn tick_measurements() -> impl Strategy<Value = TickMeasurements> {
    (prop::array::uniform3(sparse()), 0u64..=120, 0u64..=120).prop_map(
        |(latencies, commits, failed)| TickMeasurements {
            latencies,
            commits,
            failed: failed % (commits + 1),
        },
    )
}

fn dense(sparse: &Sparse, low: bool) -> [u64; BUCKETS] {
    let mut counts = [0u64; BUCKETS];
    for (index, count) in sparse {
        let index = if low {
            index % LOW_BUCKETS
        } else {
            LOW_BUCKETS + index % (BUCKETS - LOW_BUCKETS)
        };
        counts[index] += count;
    }
    counts
}

/// The signal rules, applied from the whole history of drained ticks.
struct ReferenceLatency {
    spec: LatencySpec,
    ticks: Vec<[u64; BUCKETS]>,
    values: Vec<Option<Duration>>,
}

impl ReferenceLatency {
    fn new(spec: LatencySpec) -> Self {
        Self {
            spec,
            ticks: Vec::new(),
            values: Vec::new(),
        }
    }

    fn read(&mut self, drained: [u64; BUCKETS]) -> SignalReading {
        self.ticks.push(drained);
        let window = &self.ticks[self.ticks.len().saturating_sub(3)..];
        let mut merged = [0u64; BUCKETS];
        for tick in window {
            for (sum, count) in merged.iter_mut().zip(tick) {
                *sum += count;
            }
        }
        let samples: u64 = merged.iter().sum();
        let value = if samples >= 100 {
            LatencyHistogram::p99(&merged).map(|p99| p99.max(self.spec.resolution))
        } else {
            None
        };
        self.values.push(value);
        let history = &self.values[self.values.len().saturating_sub(600)..];
        let ceiling = self.spec.ceiling.as_secs_f64();
        let target = match history.iter().flatten().min() {
            Some(baseline) => f64::min(2.0 * baseline.as_secs_f64(), ceiling),
            None => ceiling,
        };
        SignalReading {
            signal: self.spec.name,
            value: value.map(|value| value.as_secs_f64()),
            target,
        }
    }
}

#[derive(Default)]
struct ReferenceRatio {
    ticks: Vec<(u64, u64)>,
}

impl ReferenceRatio {
    fn read(&mut self, commits: u64, failed: u64) -> SignalReading {
        self.ticks.push((commits, failed));
        let window = &self.ticks[self.ticks.len().saturating_sub(3)..];
        let commits: u64 = window.iter().map(|(commits, _)| commits).sum();
        let failed: u64 = window.iter().map(|(_, failed)| failed).sum();
        SignalReading {
            signal: "commit_failures",
            value: (commits >= 100).then(|| failed as f64 / commits as f64),
            target: 0.01,
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 6: Readings follow the signal rules
    #[test]
    fn readings_follow_the_signal_rules(
        low_ticks in 0usize..=60,
        ticks in prop::collection::vec(tick_measurements(), 601..=660),
    ) {
        let mut signals = LoadSignals::new();
        let mut references = [
            ReferenceLatency::new(SCHEDULING_DELAY),
            ReferenceLatency::new(COMMIT_TIME),
            ReferenceLatency::new(PERMIT_WAIT),
        ];
        let mut ratio = ReferenceRatio::default();
        for (index, tick) in ticks.iter().enumerate() {
            let low = index < low_ticks;
            let drained = [
                dense(&tick.latencies[0], low),
                dense(&tick.latencies[1], low),
                dense(&tick.latencies[2], low),
            ];
            let measurements = Measurements {
                scheduling_delay: drained[0],
                commit_time: drained[1],
                permit_wait: drained[2],
                commits: tick.commits,
                failed_commits: tick.failed,
            };
            let readings = signals.read(&measurements);
            for ((reading, reference), drained) in readings.iter().zip(&mut references).zip(drained) {
                prop_assert_eq!(reading, &reference.read(drained), "tick {}", index);
            }
            prop_assert_eq!(&readings[3], &ratio.read(tick.commits, tick.failed), "tick {}", index);
            for reading in &readings {
                prop_assert_eq!(
                    reading.is_over_target(),
                    reading.value.is_some_and(|value| value > reading.target)
                );
            }
        }
    }
}

fn record(spec_samples: &[(Duration, u64)]) -> [u64; BUCKETS] {
    let histogram = LatencyHistogram::new();
    for (duration, count) in spec_samples {
        for _ in 0..*count {
            histogram.record(*duration);
        }
    }
    let mut counts = [0u64; BUCKETS];
    histogram.drain_into(&mut counts);
    counts
}

fn scheduling_delay(samples: &[(Duration, u64)]) -> Measurements {
    Measurements {
        scheduling_delay: record(samples),
        ..Measurements::default()
    }
}

#[test]
fn fewer_than_the_minimum_samples_is_no_measurement() {
    let mut signals = LoadSignals::new();
    let reading = &signals.read(&scheduling_delay(&[(Duration::from_millis(30), 99)]))[0];
    assert_eq!(reading.value, None);
    assert!(!reading.is_over_target());
    assert_eq!(reading.target, SCHEDULING_DELAY.ceiling.as_secs_f64());
    // The window now holds 100.
    let reading = &signals.read(&scheduling_delay(&[(Duration::from_millis(30), 1)]))[0];
    assert!(reading.value.is_some());
}

#[test]
fn a_value_never_reads_below_the_resolution() {
    let mut signals = LoadSignals::new();
    let reading = &signals.read(&scheduling_delay(&[(Duration::from_micros(10), 200)]))[0];
    assert_eq!(reading.value, Some(0.001));
    assert_eq!(reading.target, 0.002);
}

#[test]
fn a_target_never_exceeds_the_ceiling() {
    let mut signals = LoadSignals::new();
    let reading = &signals.read(&scheduling_delay(&[(Duration::from_millis(40), 200)]))[0];
    assert!(reading.value.is_some_and(|value| value >= 0.04));
    assert_eq!(reading.target, 0.05);
    assert!(!reading.is_over_target());
}

#[test]
fn a_rise_to_twice_the_baseline_is_overload() {
    let mut signals = LoadSignals::new();
    let reading = &signals.read(&scheduling_delay(&[(Duration::from_millis(2), 600)]))[0];
    assert!(!reading.is_over_target());
    for _ in 0..3 {
        signals.read(&scheduling_delay(&[(Duration::from_millis(6), 600)]));
    }
    let reading = &signals.read(&scheduling_delay(&[(Duration::from_millis(6), 600)]))[0];
    assert!(reading.is_over_target(), "{reading:?}");
}

#[test]
fn the_commit_failure_share_is_over_the_window() {
    let mut signals = LoadSignals::new();
    let failures = |commits, failed_commits| Measurements {
        commits,
        failed_commits,
        ..Measurements::default()
    };
    assert_eq!(signals.read(&failures(99, 50))[3].value, None);
    let reading = &signals.read(&failures(101, 0))[3];
    assert_eq!(reading.value, Some(50.0 / 200.0));
    assert!(reading.is_over_target());
    signals.read(&failures(0, 0));
    // The first tick has left the window.
    assert_eq!(signals.read(&failures(0, 0))[3].value, Some(0.0));
}
