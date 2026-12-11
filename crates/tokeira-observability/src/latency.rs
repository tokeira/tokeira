//! A lock-free latency histogram that hot paths record into and one reader
//! drains on a fixed cadence.
//!
//! The engine's start admission (`load-driven-admission`) reads several
//! latencies once a second — how late a runtime task runs after it is woken,
//! how long a DSQL commit takes, how long a DSQL operation waits for a
//! connection permit — and judges overload from each one's p99. The recorders
//! live in different crates (`tokeira-storage`, `tokeira-runtime`), and both
//! already depend on this one, so the histogram lives here.
//!
//! The metrics exporter's histograms cannot serve: they are write-only from
//! the process's point of view. This one keeps its counts in process, and the
//! reader takes them with [`LatencyHistogram::drain_into`].
//!
//! # Buckets
//!
//! Values are kept in whole microseconds, rounded up, with eight buckets per
//! doubling. Below 8 µs each microsecond has its own bucket. From 8 µs up, a
//! value `v` with `2^e ≤ v < 2^(e+1)` falls in one of eight equal buckets of
//! width `2^(e-3)`, so a bucket's upper bound is less than 12.5% above any
//! value in it. Values from 2^26 µs (about 67 s) upwards share the last bucket.
//! Rounding up keeps a reported value from ever being below the true one.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

/// Buckets below this many microseconds hold one value each.
const EXACT: u64 = 8;
/// Buckets per doubling above [`EXACT`]: `2^SUB_BITS`.
const SUB_BITS: u32 = 3;
/// The first microsecond value that shares the last bucket: 2^26 µs, about 67 s.
const LAST_BUCKET_FROM_MICROS: u64 = 1 << 26;

/// Durations recorded on hot paths and drained once a tick. Values are kept in
/// microseconds with eight buckets per doubling, so a reported value is at most
/// 12.5% above the true one. Values from about 67 s upwards share the last bucket.
pub struct LatencyHistogram {
    counts: [AtomicU64; LatencyHistogram::BUCKETS],
}

impl LatencyHistogram {
    /// The number of buckets: eight exact ones below 8 µs, eight per doubling
    /// from 2^3 to 2^26 µs, and the last one.
    pub const BUCKETS: usize = EXACT as usize
        + (LAST_BUCKET_FROM_MICROS.trailing_zeros() - SUB_BITS) as usize * (1 << SUB_BITS)
        + 1;

    /// An empty histogram.
    pub fn new() -> Self {
        Self {
            counts: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }

    /// Record one duration. One relaxed atomic add: it never blocks and never
    /// allocates, so it is safe on any hot path.
    ///
    /// Relaxed ordering is enough because the reader wants each sample counted
    /// once, not ordered against anything else. A sample recorded while a drain
    /// is under way lands in that drain or the next one.
    pub fn record(&self, duration: Duration) {
        let micros = u64::try_from(duration.as_nanos().div_ceil(1_000)).unwrap_or(u64::MAX);
        self.counts[bucket_index(micros)].fetch_add(1, Ordering::Relaxed);
    }

    /// Move every count into `counts`, overwriting what it held, and zero this
    /// histogram. Each bucket is swapped on its own, so concurrent records are
    /// never lost: one lands either in this drain or in the next.
    pub fn drain_into(&self, counts: &mut [u64; LatencyHistogram::BUCKETS]) {
        for (drained, count) in counts.iter_mut().zip(&self.counts) {
            *drained = count.swap(0, Ordering::Relaxed);
        }
    }

    /// The upper bound of the bucket holding the sample at rank ⌈0.99·n⌉, or
    /// `None` for no samples.
    ///
    /// For values below the last bucket the result is at least the true p99
    /// and less than 12.5% above it. A p99 in the last bucket is reported as
    /// that bucket's lower bound, about 67 s: no load signal's target comes
    /// anywhere near it, so "at least 67 s" is all a reader needs.
    pub fn p99(counts: &[u64; LatencyHistogram::BUCKETS]) -> Option<Duration> {
        let total: u128 = counts.iter().map(|&count| u128::from(count)).sum();
        if total == 0 {
            return None;
        }
        let rank = (total * 99).div_ceil(100);
        let mut seen = 0u128;
        for (index, &count) in counts.iter().enumerate() {
            seen += u128::from(count);
            if seen >= rank {
                return Some(Duration::from_micros(bucket_upper_bound(index)));
            }
        }
        unreachable!("the cumulative count reaches the total by the last bucket")
    }

    /// The number of samples in drained `counts`.
    pub fn samples(counts: &[u64; LatencyHistogram::BUCKETS]) -> u64 {
        counts
            .iter()
            .fold(0u64, |sum, &count| sum.saturating_add(count))
    }
}

impl Default for LatencyHistogram {
    fn default() -> Self {
        Self::new()
    }
}

// Manual impl: the derived one would print all of the buckets.
impl std::fmt::Debug for LatencyHistogram {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let pending: u64 = self
            .counts
            .iter()
            .map(|count| count.load(Ordering::Relaxed))
            .sum();
        f.debug_struct("LatencyHistogram")
            .field("pending_samples", &pending)
            .finish()
    }
}

fn bucket_index(micros: u64) -> usize {
    if micros < EXACT {
        return micros as usize;
    }
    if micros >= LAST_BUCKET_FROM_MICROS {
        return LatencyHistogram::BUCKETS - 1;
    }
    let exponent = 63 - micros.leading_zeros();
    let sub = (micros >> (exponent - SUB_BITS)) & ((1 << SUB_BITS) - 1);
    EXACT as usize + (exponent - SUB_BITS) as usize * (1 << SUB_BITS) + sub as usize
}

fn bucket_upper_bound(index: usize) -> u64 {
    if index < EXACT as usize {
        return index as u64;
    }
    if index == LatencyHistogram::BUCKETS - 1 {
        return LAST_BUCKET_FROM_MICROS;
    }
    let offset = (index - EXACT as usize) as u64;
    let exponent = offset / (1 << SUB_BITS) + u64::from(SUB_BITS);
    let sub = offset % (1 << SUB_BITS);
    let width = 1u64 << (exponent - u64::from(SUB_BITS));
    ((1 << SUB_BITS) + sub + 1) * width - 1
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn drained(histogram: &LatencyHistogram) -> [u64; LatencyHistogram::BUCKETS] {
        let mut counts = [0; LatencyHistogram::BUCKETS];
        histogram.drain_into(&mut counts);
        counts
    }

    fn exact_p99(samples: &mut [u64]) -> u64 {
        samples.sort_unstable();
        let rank = (samples.len() * 99).div_ceil(100);
        samples[rank - 1]
    }

    #[test]
    fn buckets_cover_every_value_in_order() {
        assert_eq!(LatencyHistogram::BUCKETS, 193);
        let mut previous = 0;
        for micros in 0..(1 << 14) {
            let index = bucket_index(micros);
            assert!(index == previous || index == previous + 1);
            assert!(bucket_upper_bound(index) >= micros);
            previous = index;
        }
        assert_eq!(
            bucket_index(LAST_BUCKET_FROM_MICROS - 1),
            LatencyHistogram::BUCKETS - 2
        );
        assert_eq!(
            bucket_upper_bound(LatencyHistogram::BUCKETS - 2),
            LAST_BUCKET_FROM_MICROS - 1
        );
        assert_eq!(bucket_index(u64::MAX), LatencyHistogram::BUCKETS - 1);
    }

    #[test]
    fn an_empty_histogram_has_no_p99() {
        let histogram = LatencyHistogram::new();
        assert_eq!(LatencyHistogram::p99(&drained(&histogram)), None);
    }

    #[test]
    fn a_drain_zeroes_the_histogram() {
        let histogram = LatencyHistogram::new();
        histogram.record(Duration::from_millis(3));
        histogram.record(Duration::from_millis(3));
        assert_eq!(LatencyHistogram::samples(&drained(&histogram)), 2);
        assert_eq!(LatencyHistogram::samples(&drained(&histogram)), 0);
    }

    #[test]
    fn a_sub_microsecond_duration_rounds_up() {
        let histogram = LatencyHistogram::new();
        histogram.record(Duration::from_nanos(1));
        assert_eq!(
            LatencyHistogram::p99(&drained(&histogram)),
            Some(Duration::from_micros(1))
        );
    }

    #[test]
    fn a_p99_in_the_last_bucket_is_reported_as_its_lower_bound() {
        let histogram = LatencyHistogram::new();
        histogram.record(Duration::from_secs(3_600));
        assert_eq!(
            LatencyHistogram::p99(&drained(&histogram)),
            Some(Duration::from_micros(LAST_BUCKET_FROM_MICROS))
        );
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        // Feature: load-driven-admission, Property 7: The histogram's p99 is close and never low
        #[test]
        fn p99_is_close_and_never_low(
            mut samples in prop::collection::vec(
                prop_oneof![
                    0u64..64,
                    64u64..100_000,
                    0u64..LAST_BUCKET_FROM_MICROS,
                ],
                1..2_000,
            )
        ) {
            let histogram = LatencyHistogram::new();
            for &micros in &samples {
                histogram.record(Duration::from_micros(micros));
            }
            let reported = LatencyHistogram::p99(&drained(&histogram))
                .expect("samples were recorded");
            let reported = u64::try_from(reported.as_micros()).expect("fits");
            let exact = exact_p99(&mut samples);
            prop_assert!(reported >= exact, "{reported} below the true p99 {exact}");
            prop_assert!(
                u128::from(reported) * 8 <= u128::from(exact) * 9,
                "{reported} more than 12.5% above the true p99 {exact}"
            );
        }
    }
}
