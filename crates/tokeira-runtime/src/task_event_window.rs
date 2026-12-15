//! Disposable matching counters. The broker supplies elapsed monotonic time
//! under its queue lock, so a snapshot and a handout use the same timeline.
//! The current bucket is only partly measured. Keep six complete buckets too,
//! as in service/matching/task_tracker.go:51-116 and
//! service/matching/matching_engine.go:3820-3822 @ v1.32.0.

use std::time::Duration;

const BUCKET_SECONDS: u64 = 5;
const WINDOW_SECONDS: u64 = 30;
const BUCKETS: usize = (WINDOW_SECONDS / BUCKET_SECONDS) as usize + 1;

/// A fixed-size counter for one event stream. All observations must use
/// the same monotonic origin. A late observation cannot rewind the ring.
#[derive(Debug, Clone, Copy)]
pub(crate) struct TaskEventWindow {
    start: Duration,
    bucket_start: Duration,
    current: usize,
    counts: [u64; BUCKETS],
}

impl TaskEventWindow {
    /// Smallest interval over which a full bucket can expire.
    pub(crate) const BUCKET: Duration = Duration::from_secs(BUCKET_SECONDS);

    /// The first partial window measures only time since this instant.
    pub(crate) fn new(start: Duration) -> Self {
        Self {
            start,
            bucket_start: start,
            current: 0,
            counts: [0; BUCKETS],
        }
    }

    fn advance(&mut self, now: Duration) {
        let elapsed = now.saturating_sub(self.bucket_start).as_secs() / BUCKET_SECONDS;
        // After a long idle period every slot is stale. Preserve the bucket
        // boundary even when we skip whole revolutions of the ring.
        for _ in 0..elapsed.min(BUCKETS as u64) {
            self.current = (self.current + 1) % BUCKETS;
            self.counts[self.current] = 0;
        }
        self.bucket_start += Duration::from_secs(elapsed * BUCKET_SECONDS);
    }

    /// Late events stay in the current bucket so a sample taken before the
    /// caller acquired the lock cannot expire newer events.
    pub(crate) fn inc(&mut self, now: Duration, n: u64) {
        self.advance(now);
        self.counts[self.current] += n;
    }

    #[cfg(test)]
    fn has_events(mut self, now: Duration) -> bool {
        self.advance(now);
        self.counts.iter().any(|count| *count > 0)
    }

    /// Events per second, or zero at startup. Advancing a copy lets readers
    /// sample all priority bands without mutating the ready queue.
    pub(crate) fn rate(mut self, now: Duration) -> f32 {
        self.advance(now);
        let span = now
            .saturating_sub(self.start)
            .min(Duration::from_secs(WINDOW_SECONDS) + now.saturating_sub(self.bucket_start));
        if span.is_zero() {
            return 0.0;
        }
        self.counts.iter().sum::<u64>() as f32 / span.as_secs_f32()
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn an_out_of_order_sample_does_not_rewind_the_window() {
        let start = Duration::from_secs(10);
        let mut window = TaskEventWindow::new(start);
        window.inc(start + TaskEventWindow::BUCKET, 1);
        window.inc(start, 1);
        assert_eq!(window.rate(Duration::ZERO), 0.0);
        assert_eq!(window.rate(start + Duration::from_secs(1)), 2.0);
        assert_eq!(window.rate(start + TaskEventWindow::BUCKET), 0.4);
    }

    // Feature: v132-batch-operations-and-workers, Property 9: window arithmetic
    // Each rate counts precisely the events in the current and six preceding buckets.
    proptest! {
        #[test]
        fn property_window_arithmetic(
            start in 0u64..100_000,
            steps in prop::collection::vec((prop_oneof![0..6000u64, Just(0), Just(5000), Just(35000), Just(86400000)], 0u64..8), 1..100)
        ) {
            let mut window = TaskEventWindow::new(Duration::from_millis(start));
            let mut events = Vec::new();
            let mut elapsed = 0;
            for (step, n) in steps {
                elapsed += step;
                let now = Duration::from_millis(start + elapsed);
                if n != 0 {
                    window.inc(now, n);
                    events.push((elapsed, n));
                }
                let total: u64 = events.iter().filter(|(at, _)| at / 5000 + 6 >= elapsed / 5000)
                    .map(|(_, count)| count).sum();
                let span = elapsed.min(30_000 + elapsed % 5000);
                let expected = if span == 0 { 0.0 } else { total as f32 / Duration::from_millis(span).as_secs_f32() };
                prop_assert_eq!(window.has_events(now), total > 0);
                prop_assert_eq!(window.rate(now), expected);
                prop_assert_eq!(window.rate(now) > 0.0, span > 0 && total > 0);
            }
        }
    }

    #[test]
    fn partial_bucket_counts_until_the_next_boundary() {
        let mut window = TaskEventWindow::new(Duration::ZERO);
        window.inc(Duration::ZERO, 3);
        assert_eq!(window.rate(Duration::ZERO), 0.0);
        assert_eq!(window.rate(Duration::from_secs(30)), 3.0 / 30.0);
        assert_eq!(window.rate(Duration::from_secs(34)), 3.0 / 34.0);
        assert_eq!(window.rate(Duration::from_secs(35)), 0.0);
    }
}
