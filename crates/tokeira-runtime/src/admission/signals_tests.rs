use std::time::Duration;

use proptest::prelude::*;
use tokeira_observability::LatencyHistogram;

use super::signals::{
    ACTIVATION_WAIT, COMMIT_TIME, LatencySpec, LoadSignals, Measurements, PERMIT_WAIT, SIGNALS,
    SignalReading, WorkCounts,
};

const BUCKETS: usize = LatencyHistogram::BUCKETS;
/// The latency signals. Their readings follow the scheduling delay's, in this
/// order.
const LATENCIES: [LatencySpec; 3] = [ACTIVATION_WAIT, COMMIT_TIME, PERMIT_WAIT];
/// Where the share of failed commits stands among the readings.
const COMMIT_FAILURES: usize = 4;

/// Durations with how many samples each has.
type Samples = Vec<(Duration, u64)>;

/// One signal's samples at one tick, before the case's scale is applied.
#[derive(Clone, Debug)]
struct Work {
    ended: Vec<(f64, u64)>,
    under_way: Vec<(f64, u64)>,
}

#[derive(Clone, Debug)]
struct TickMeasurements {
    /// The scheduling delay, then the latency signals.
    latencies: [Work; 4],
    commits: u64,
    failed: u64,
}

/// Up to eight doublings above the scale. Most counts are small, so that many
/// windows hold fewer than 100 samples.
fn samples() -> impl Strategy<Value = Vec<(f64, u64)>> {
    let count = prop_oneof![3 => 0u64..=3, 1 => 0u64..=150];
    prop::collection::vec((0.0..8.0, count), 0..=4)
}

fn tick_measurements() -> impl Strategy<Value = TickMeasurements> {
    let work = (samples(), samples()).prop_map(|(ended, under_way)| Work { ended, under_way });
    (prop::array::uniform4(work), 0u64..=120, 0u64..=120).prop_map(
        |(latencies, commits, failed)| TickMeasurements {
            latencies,
            commits,
            failed: failed % (commits + 1),
        },
    )
}

/// `low` samples lie below `scale`, the others above it, so that a baseline
/// learned from the low ones has to leave the 600-tick history again.
fn scaled(samples: &[(f64, u64)], scale: f64, low: bool) -> Samples {
    samples
        .iter()
        .map(|&(doublings, count)| {
            let factor = doublings.exp2();
            let seconds = if low {
                scale / (2.0 * factor)
            } else {
                scale * factor
            };
            (Duration::from_secs_f64(seconds), count)
        })
        .collect()
}

fn counts(samples: &Samples) -> [u64; BUCKETS] {
    let mut counts = [0; BUCKETS];
    for &(duration, count) in samples {
        for _ in 0..count {
            LatencyHistogram::count_into(&mut counts, duration);
        }
    }
    counts
}

/// The sample at `rank` from the shortest, the first being 1.
fn at_rank(samples: &Samples, rank: u64) -> Option<Duration> {
    let mut sorted = samples.clone();
    sorted.sort_unstable();
    let mut below = 0;
    sorted.into_iter().find_map(|(duration, count)| {
        below += count;
        (rank >= 1 && below >= rank).then_some(duration)
    })
}

fn size(samples: &Samples) -> u64 {
    samples.iter().map(|(_, count)| count).sum()
}

/// The signal rules, applied to the durations themselves over the whole
/// history of ticks.
struct ReferenceLatency {
    signal: &'static str,
    /// `None` for the scheduling delay, which has no target.
    spec: Option<LatencySpec>,
    ended: Vec<Samples>,
    values: Vec<Option<Duration>>,
}

impl ReferenceLatency {
    fn new(signal: &'static str, spec: Option<LatencySpec>) -> Self {
        Self {
            signal,
            spec,
            ended: Vec::new(),
            values: Vec::new(),
        }
    }

    /// The reading, and the exact duration behind its value.
    fn read(&mut self, ended: Samples, under_way: &Samples) -> (SignalReading, Option<Duration>) {
        self.ended.push(ended);
        let mut window = under_way.clone();
        for tick in self.ended.iter().rev().take(3) {
            window.extend(tick);
        }
        let exact = if size(&window) >= 100 {
            at_rank(&window, (99 * size(&window)).div_ceil(100))
        } else {
            at_rank(under_way, size(under_way).saturating_sub(1))
        };
        let value = exact.map(LatencyHistogram::bucket_end);
        self.values.push(value);
        let baseline = self.values.iter().rev().take(600).flatten().min();
        let target = self.spec.map(|spec| match baseline {
            Some(baseline) => (*baseline * 2).max(spec.minimum).min(spec.ceiling),
            None => spec.ceiling,
        });
        let reading = SignalReading {
            signal: self.signal,
            value: value.map(|value| value.as_secs_f64()),
            target: target.map(seconds_to_bucket_end),
        };
        (reading, exact)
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
            value: (commits >= 100).then_some(failed as f64 / commits as f64),
            target: Some(0.01),
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: load-driven-admission, Property 6: Readings follow the signal rules
    #[test]
    fn readings_follow_the_signal_rules(
        // From 1 ms to about 1.4 s, so a baseline can move each target.
        scale in (-10.0..0.5).prop_map(f64::exp2),
        low_ticks in 0usize..=60,
        ticks in prop::collection::vec(tick_measurements(), 601..=660),
    ) {
        let mut signals = LoadSignals::new();
        let [activation_wait, commit_time, permit_wait] =
            LATENCIES.map(|spec| ReferenceLatency::new(spec.name, Some(spec)));
        let scheduling_delay = ReferenceLatency::new("scheduling_delay", None);
        let mut references = [scheduling_delay, activation_wait, commit_time, permit_wait];
        let mut ratio = ReferenceRatio::default();
        for (index, tick) in ticks.iter().enumerate() {
            let low = index < low_ticks;
            let work = tick.latencies.each_ref().map(|work| {
                (scaled(&work.ended, scale, low), scaled(&work.under_way, scale, low))
            });
            let [scheduling_delay, activation_wait, commit_time, permit_wait] =
                work.each_ref().map(|(ended, under_way)| WorkCounts {
                    ended: counts(ended),
                    under_way: counts(under_way),
                });
            let readings = signals.read(&Measurements {
                scheduling_delay,
                activation_wait,
                commit_time,
                permit_wait,
                commits: tick.commits,
                failed_commits: tick.failed,
            });
            let latencies = readings.iter().zip(&mut references).zip(work);
            for ((reading, reference), (ended, under_way)) in latencies {
                let (expected, exact) = reference.read(ended, &under_way);
                prop_assert_eq!(reading, &expected, "tick {}", index);
                if reading.is_over_target() {
                    let exact = exact.expect("a value").as_secs_f64();
                    prop_assert!(Some(exact) > reading.target, "{reading:?} from {exact} s");
                }
            }
            let failures = &readings[COMMIT_FAILURES];
            prop_assert_eq!(failures, &ratio.read(tick.commits, tick.failed), "tick {}", index);
            for reading in &readings {
                let is_over = match (reading.value, reading.target) {
                    (Some(value), Some(target)) => value > target,
                    _ => false,
                };
                prop_assert_eq!(reading.is_over_target(), is_over);
            }
        }
    }
}

fn ended(samples: &[(Duration, u64)]) -> WorkCounts {
    WorkCounts {
        ended: counts(&samples.to_vec()),
        ..WorkCounts::default()
    }
}

fn under_way(samples: &[(Duration, u64)]) -> WorkCounts {
    WorkCounts {
        under_way: counts(&samples.to_vec()),
        ..WorkCounts::default()
    }
}

/// The commit time's reading for `commit_time` alone.
fn read_commits(signals: &mut LoadSignals, commit_time: WorkCounts) -> SignalReading {
    let [_, _, reading, ..]: [SignalReading; SIGNALS] = signals.read(&Measurements {
        commit_time,
        ..Measurements::default()
    });
    assert_eq!(reading.signal, COMMIT_TIME.name);
    reading
}

fn seconds_to_bucket_end(duration: Duration) -> f64 {
    LatencyHistogram::bucket_end(duration).as_secs_f64()
}

#[test]
fn fewer_than_100_samples_that_ended_are_no_measurement() {
    let mut signals = LoadSignals::new();
    let slow = Duration::from_secs(3);
    let reading = read_commits(&mut signals, ended(&[(slow, 99)]));
    assert_eq!(reading.value, None);
    assert!(!reading.is_over_target());
    let ceiling = seconds_to_bucket_end(COMMIT_TIME.ceiling);
    assert_eq!(reading.target, Some(ceiling));
    // The window now holds 100.
    let reading = read_commits(&mut signals, ended(&[(slow, 1)]));
    assert_eq!(reading.value, Some(seconds_to_bucket_end(slow)));
}

#[test]
fn on_a_quiet_node_the_second_longest_piece_under_way_counts() {
    let mut signals = LoadSignals::new();
    let (hangs, slow) = (Duration::from_secs(60), Duration::from_secs(5));
    let reading = read_commits(&mut signals, under_way(&[(hangs, 1)]));
    assert_eq!(reading.value, None);
    let reading = read_commits(&mut signals, under_way(&[(hangs, 1), (slow, 1)]));
    assert_eq!(reading.value, Some(seconds_to_bucket_end(slow)));
    // What was under way at the last tick is not kept for this one.
    let reading = read_commits(&mut signals, WorkCounts::default());
    assert_eq!(reading.value, None);
}

/// The next bucket begins one microsecond after `duration`'s ends.
fn just_past_the_bucket_of(duration: Duration) -> Duration {
    LatencyHistogram::bucket_end(duration) + Duration::from_micros(1)
}

#[test]
fn a_value_in_the_targets_own_bucket_is_not_above_it() {
    let mut signals = LoadSignals::new();
    let reading = read_commits(&mut signals, ended(&[(COMMIT_TIME.minimum, 200)]));
    // The baseline is this very value, so the target is twice it: the ceiling.
    let ceiling = seconds_to_bucket_end(COMMIT_TIME.ceiling);
    assert_eq!(reading.target, Some(ceiling));
    let mut signals = LoadSignals::new();
    read_commits(&mut signals, ended(&[(Duration::ZERO, 200)]));
    for _ in 0..3 {
        read_commits(&mut signals, WorkCounts::default());
    }
    let reading = read_commits(&mut signals, ended(&[(COMMIT_TIME.minimum, 200)]));
    assert!(reading.value.is_some());
    assert_eq!(reading.value, reading.target);
    assert!(!reading.is_over_target());
}

#[test]
fn a_value_in_the_bucket_after_the_targets_is_above_it() {
    let mut signals = LoadSignals::new();
    read_commits(&mut signals, ended(&[(Duration::ZERO, 200)]));
    for _ in 0..3 {
        read_commits(&mut signals, WorkCounts::default());
    }
    let above = just_past_the_bucket_of(COMMIT_TIME.minimum);
    let reading = read_commits(&mut signals, ended(&[(above, 200)]));
    let minimum = seconds_to_bucket_end(COMMIT_TIME.minimum);
    assert_eq!(reading.target, Some(minimum));
    assert!(reading.is_over_target(), "{reading:?}");
}

#[test]
fn a_baseline_raises_the_target_to_the_ceiling_and_no_further() {
    for spec in LATENCIES {
        let target = |baseline| spec.target(Some(baseline));
        let minimum = LatencyHistogram::bucket_end(spec.minimum);
        let ceiling = LatencyHistogram::bucket_end(spec.ceiling);
        assert!(minimum < ceiling, "{}", spec.name);
        assert_eq!(target(Duration::ZERO), minimum, "{}", spec.name);
        assert_eq!(target(spec.minimum / 2), minimum, "{}", spec.name);
        assert_eq!(target(spec.ceiling / 2), ceiling, "{}", spec.name);
        assert_eq!(target(Duration::from_secs(60)), ceiling, "{}", spec.name);
        assert_eq!(spec.target(None), ceiling, "{}", spec.name);
    }
}

#[test]
fn the_commit_failure_share_is_over_the_window() {
    let mut signals = LoadSignals::new();
    let failures = |commits, failed_commits| Measurements {
        commits,
        failed_commits,
        ..Measurements::default()
    };
    let mut read = |commits, failed| {
        let reading = &signals.read(&failures(commits, failed))[COMMIT_FAILURES];
        (reading.value, reading.is_over_target())
    };
    assert_eq!(read(99, 50), (None, false));
    assert_eq!(read(101, 0), (Some(50.0 / 200.0), true));
    read(0, 0);
    // The first tick has left the window.
    assert_eq!(read(0, 0), (Some(0.0), false));
}

#[test]
fn exactly_one_commit_in_a_hundred_failing_is_within_the_target() {
    let mut signals = LoadSignals::new();
    let read = |signals: &mut LoadSignals, commits, failed_commits| {
        signals.read(&Measurements {
            commits,
            failed_commits,
            ..Measurements::default()
        })[COMMIT_FAILURES]
            .is_over_target()
    };
    assert!(!read(&mut signals, 100, 1));
    assert!(read(&mut signals, 0, 1));
}

/// What a healthy engine of 50 connections read at 100 starts a second, one
/// row a second.
const HEALTHY_SECONDS: &str =
    include_str!("../../tests/fixtures/start-admission-healthy-50-connections.csv");

/// The recorded `(commit_time, permit_wait)` of each second.
pub(super) fn healthy_seconds() -> Vec<[Option<Duration>; 2]> {
    let millis = |field: &str| {
        let field = field.trim();
        (!field.is_empty())
            .then(|| Duration::from_secs_f64(field.parse::<f64>().expect("milliseconds") / 1_000.0))
    };
    HEALTHY_SECONDS
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .filter_map(|line| line.split_once(','))
        .filter(|(first, _)| !first.starts_with(char::is_alphabetic))
        .map(|(commit_time, permit_wait)| [millis(commit_time), millis(permit_wait)])
        .collect()
}

/// The readings behind the constants, as the spec's *What the signals read*
/// gives them.
#[test]
fn the_constants_stand_clear_of_what_was_recorded() {
    let ms = |millis: f64| Duration::from_secs_f64(millis / 1_000.0);

    // The highest of engines that kept up with ten starts a second or more.
    let kept_up = [(COMMIT_TIME, ms(360.4)), (PERMIT_WAIT, ms(131.1))];
    for (spec, highest) in kept_up {
        assert!(2 * highest <= spec.minimum, "{} {highest:?}", spec.name);
    }
    for [commit_time, permit_wait] in healthy_seconds() {
        assert!(commit_time.is_none_or(|value| 2 * value <= COMMIT_TIME.minimum));
        assert!(permit_wait.is_none_or(|value| 2 * value <= PERMIT_WAIT.minimum));
    }

    // At 1,000 starts a second the engine fell behind with either number of
    // connections: with 9,000 both signals show it, and with 50 the wait does.
    let fell_behind = [
        (COMMIT_TIME, ms(2_000.0)),
        (PERMIT_WAIT, ms(510.0)),
        (PERMIT_WAIT, ms(2_360.0)),
    ];
    for (spec, reading) in fell_behind {
        let highest_target = LatencyHistogram::bucket_end(spec.ceiling);
        assert!(reading > highest_target, "{} {reading:?}", spec.name);
    }
}
