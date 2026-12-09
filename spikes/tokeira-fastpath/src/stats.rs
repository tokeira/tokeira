//! What the store did, counted: every log call, every batch, and how long each
//! append took. These counters are the evidence for claims 3 (one write per
//! batch, no store reads on the hot path or while idle) and 4 (latency per
//! durable step), so they count at the log boundary, never at a cache.

use std::{
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

use serde::Serialize;

/// Power-of-two buckets; bucket `i` holds values in `[2^(i-1), 2^i)`, bucket 0
/// holds zero, and the last bucket holds everything above.
const BUCKETS: usize = 32;

/// Seconds from a batch's first append to its known commit.
pub const APPEND_DURATION_SECONDS: &str = "tokeira_fastpath_append_duration_seconds";
/// Records per durable batch.
pub const BATCH_RECORDS: &str = "tokeira_fastpath_batch_records";
/// Seconds from a record's submission to its waiter's reply: one durable step.
pub const STEP_DURATION_SECONDS: &str = "tokeira_fastpath_step_duration_seconds";

/// A lock-free histogram over power-of-two buckets.
#[derive(Debug)]
pub struct Histogram {
    buckets: [AtomicU64; BUCKETS],
}

impl Default for Histogram {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl Histogram {
    /// Count one value.
    pub fn record(&self, value: u64) {
        let bucket = (u64::BITS - value.leading_zeros()) as usize;
        self.buckets[bucket.min(BUCKETS - 1)].fetch_add(1, Ordering::Relaxed);
    }

    /// The counts, bucket by bucket.
    pub fn counts(&self) -> Vec<u64> {
        self.buckets
            .iter()
            .map(|b| b.load(Ordering::Relaxed))
            .collect()
    }

    /// The upper bound of the bucket holding quantile `q` (0.0–1.0); a bucketed
    /// estimate, accurate to a factor of two.
    pub fn quantile_upper_bound(&self, q: f64) -> Option<u64> {
        let counts = self.counts();
        let total: u64 = counts.iter().sum();
        if total == 0 {
            return None;
        }
        // Ceiling of q·total, at least 1: the rank of the value that answers q.
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let rank = ((q * total as f64).ceil() as u64).max(1);
        let mut seen = 0;
        for (i, count) in counts.into_iter().enumerate() {
            seen += count;
            if seen >= rank {
                return Some(if i == 0 { 0 } else { 1_u64 << i.min(63) });
            }
        }
        None
    }
}

/// The store's counters.
#[derive(Debug, Default)]
pub struct Stats {
    /// Appends attempted, retries included.
    pub appends: AtomicU64,
    /// Appends that returned an error and needed resolving.
    pub append_errors: AtomicU64,
    /// Reads made to resolve an unknown append outcome.
    pub resolution_reads: AtomicU64,
    /// Reads made by replay at start.
    pub replay_reads: AtomicU64,
    /// Batches made durable.
    pub batches: AtomicU64,
    /// Records made durable.
    pub records: AtomicU64,
    /// Segments written.
    pub segments: AtomicU64,
    /// Segment bytes written.
    pub bytes: AtomicU64,
    /// Claim segments written at open, one per log of a store of several. Their
    /// appends count in `appends`; they are not batches.
    pub claims: AtomicU64,
    /// Records per durable batch.
    pub batch_records: Histogram,
    /// Microseconds from a batch's first append to its known commit.
    pub append_micros: Histogram,
    /// Microseconds from a record's submission to its waiter's reply.
    pub step_micros: Histogram,
}

/// A copy of [`Stats`] at one moment, for reports.
#[derive(Debug, Clone, Serialize)]
pub struct StatsSnapshot {
    /// Appends attempted, retries included.
    pub appends: u64,
    /// Appends that returned an error.
    pub append_errors: u64,
    /// Reads made to resolve unknown outcomes.
    pub resolution_reads: u64,
    /// Reads made by replay.
    pub replay_reads: u64,
    /// Batches made durable.
    pub batches: u64,
    /// Records made durable.
    pub records: u64,
    /// Segments written.
    pub segments: u64,
    /// Segment bytes written.
    pub bytes: u64,
    /// Claim segments written at open.
    pub claims: u64,
    /// Records per batch: p50 and p99 bucket bounds.
    pub batch_records_p50: Option<u64>,
    /// Records per batch, p99.
    pub batch_records_p99: Option<u64>,
    /// Append latency in microseconds, p50 bucket bound.
    pub append_micros_p50: Option<u64>,
    /// Append latency, p99.
    pub append_micros_p99: Option<u64>,
    /// Durable step latency (submit to reply) in microseconds, p50 bucket bound.
    pub step_micros_p50: Option<u64>,
    /// Durable step latency, p99.
    pub step_micros_p99: Option<u64>,
}

impl Stats {
    /// Count a durable batch.
    pub(crate) fn batch(&self, records: usize, segments: usize, bytes: usize, took: Duration) {
        self.batches.fetch_add(1, Ordering::Relaxed);
        self.records.fetch_add(records as u64, Ordering::Relaxed);
        self.segments.fetch_add(segments as u64, Ordering::Relaxed);
        self.bytes.fetch_add(bytes as u64, Ordering::Relaxed);
        self.batch_records.record(records as u64);
        self.append_micros.record(micros(took));
        // Exact values for the engine's Prometheus exporter, beside the
        // factor-of-two buckets above: the measurement compares these with the
        // existing path's `tokeira_storage_commit_transition_duration_seconds`.
        metrics::histogram!(APPEND_DURATION_SECONDS).record(took.as_secs_f64());
        #[allow(clippy::cast_precision_loss)]
        metrics::histogram!(BATCH_RECORDS).record(records as f64);
    }

    /// Count one durable step: a record's submission to its waiter's reply.
    pub(crate) fn step(&self, took: Duration) {
        self.step_micros.record(micros(took));
        metrics::histogram!(STEP_DURATION_SECONDS).record(took.as_secs_f64());
    }

    /// Copy the counters.
    pub fn snapshot(&self) -> StatsSnapshot {
        let load = |c: &AtomicU64| c.load(Ordering::Relaxed);
        StatsSnapshot {
            appends: load(&self.appends),
            append_errors: load(&self.append_errors),
            resolution_reads: load(&self.resolution_reads),
            replay_reads: load(&self.replay_reads),
            batches: load(&self.batches),
            records: load(&self.records),
            segments: load(&self.segments),
            bytes: load(&self.bytes),
            claims: load(&self.claims),
            batch_records_p50: self.batch_records.quantile_upper_bound(0.5),
            batch_records_p99: self.batch_records.quantile_upper_bound(0.99),
            append_micros_p50: self.append_micros.quantile_upper_bound(0.5),
            append_micros_p99: self.append_micros.quantile_upper_bound(0.99),
            step_micros_p50: self.step_micros.quantile_upper_bound(0.5),
            step_micros_p99: self.step_micros.quantile_upper_bound(0.99),
        }
    }
}

/// A duration in whole microseconds, saturating.
pub(crate) fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quantiles_report_the_bucket_bound() {
        let h = Histogram::default();
        for v in [1, 2, 3, 100] {
            h.record(v);
        }
        assert_eq!(h.quantile_upper_bound(0.5), Some(4));
        assert_eq!(h.quantile_upper_bound(1.0), Some(128));
        assert_eq!(Histogram::default().quantile_upper_bound(0.5), None);
    }
}
