//! How long one kind of work takes, work still under way included.
//!
//! A duration is known only once the work ends. Where nothing ends, a
//! histogram alone stays empty, and a reader takes the silence for health
//! while the engine does nothing. [`WorkTimes`] therefore also keeps when each
//! piece still under way began, so that the reader can count its time so far.
//!
//! The recorders are DSQL commits and waits for a DSQL connection. Both take
//! far longer than the one map insertion or removal that this adds to each.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use tokio::time::Instant;

use crate::LatencyHistogram;

/// One kind of work that a load signal measures: how long each piece took, and
/// when each one still under way began.
///
/// Times come from Tokio's clock, so paused-time tests see them move.
#[derive(Debug, Default)]
pub struct WorkTimes {
    ended: LatencyHistogram,
    /// How many pieces began at each instant and have not ended.
    under_way: Mutex<BTreeMap<Instant, usize>>,
}

impl WorkTimes {
    /// Start timing one piece of work. Dropping the timer ends it, however the
    /// work ended: done, failed or given up.
    pub fn begin(self: &Arc<Self>) -> WorkTimer {
        let began = Instant::now();
        *self.lock().entry(began).or_default() += 1;
        WorkTimer {
            times: Arc::clone(self),
            began,
        }
    }

    /// Record a piece of work that ended as it began, without the lock.
    pub fn record(&self, duration: Duration) {
        self.ended.record(duration);
    }

    /// Move what ended since the last call into `counts`, overwriting what it
    /// held.
    pub fn drain_into(&self, counts: &mut [u64; LatencyHistogram::BUCKETS]) {
        self.ended.drain_into(counts);
    }

    /// Add the time so far, at `now`, of everything under way to `counts`.
    pub fn add_under_way(&self, now: Instant, counts: &mut [u64; LatencyHistogram::BUCKETS]) {
        for (&began, &pieces) in self.lock().iter() {
            let so_far = now.saturating_duration_since(began);
            for _ in 0..pieces {
                LatencyHistogram::count_into(counts, so_far);
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, BTreeMap<Instant, usize>> {
        // Every critical section is one map operation, which leaves the map
        // whole, so a holder that panicked elsewhere left it usable.
        self.under_way
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// One piece of work under way; see [`WorkTimes::begin`].
#[derive(Debug)]
pub struct WorkTimer {
    times: Arc<WorkTimes>,
    began: Instant,
}

impl Drop for WorkTimer {
    fn drop(&mut self) {
        // The time is recorded before the piece leaves `under_way`. A reader
        // that runs between the two counts it twice, for that one reading. In
        // the other order the reader could miss it, and the piece may be the
        // one that shows the engine is stuck.
        self.times.ended.record(self.began.elapsed());
        let mut under_way = self.times.lock();
        if let Some(pieces) = under_way.get_mut(&self.began) {
            *pieces -= 1;
            if *pieces == 0 {
                under_way.remove(&self.began);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ended(times: &WorkTimes) -> u64 {
        let mut counts = [0; LatencyHistogram::BUCKETS];
        times.drain_into(&mut counts);
        LatencyHistogram::samples(&counts)
    }

    fn under_way(times: &WorkTimes, now: Instant) -> [u64; LatencyHistogram::BUCKETS] {
        let mut counts = [0; LatencyHistogram::BUCKETS];
        times.add_under_way(now, &mut counts);
        counts
    }

    #[test]
    fn a_piece_counts_while_it_is_under_way_and_once_when_it_has_ended() {
        let times = Arc::new(WorkTimes::default());
        let (first, second) = (times.begin(), times.begin());
        assert_eq!(ended(&times), 0);
        let counts = under_way(&times, first.began + Duration::from_secs(60));
        assert_eq!(LatencyHistogram::samples(&counts), 2);

        drop(first);
        let counts = under_way(&times, Instant::now());
        assert_eq!(LatencyHistogram::samples(&counts), 1);
        assert_eq!(ended(&times), 1);

        drop(second);
        let counts = under_way(&times, Instant::now());
        assert_eq!(LatencyHistogram::samples(&counts), 0);
        assert_eq!(ended(&times), 1);
        assert_eq!(ended(&times), 0);
    }

    #[test]
    fn pieces_that_began_at_one_instant_are_counted_apart() {
        let times = Arc::new(WorkTimes::default());
        let first = times.begin();
        let second = WorkTimer {
            times: Arc::clone(&times),
            began: first.began,
        };
        *times.lock().entry(first.began).or_default() += 1;

        let so_far = Duration::from_millis(40);
        let counts = under_way(&times, first.began + so_far);
        assert_eq!(LatencyHistogram::samples(&counts), 2);
        assert_eq!(
            LatencyHistogram::second_longest(&counts),
            Some(LatencyHistogram::bucket_end(so_far))
        );
        drop(second);
        let counts = under_way(&times, first.began + so_far);
        assert_eq!(LatencyHistogram::samples(&counts), 1);
    }
}
