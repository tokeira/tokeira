//! Test wall clock anchored away from host time and advanced by Tokio time.
//!
//! Deadline tests share this clock with their scanners so pausing or advancing
//! Tokio affects both the wait and the wall-clock deadline check.

use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;

/// A fixed-epoch clock that follows Tokio's elapsed time, including paused time.
#[derive(Debug)]
pub struct TestClock(tokio::time::Instant);

impl TestClock {
    /// Begin at the test epoch independently of the host's current wall time.
    pub fn new() -> Self {
        Self(tokio::time::Instant::now())
    }
}

impl Clock for TestClock {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(1_700_000_000)
            .expect("fixed test epoch is representable")
            + Duration::try_from(self.0.elapsed())
                .expect("test elapsed time fits a signed duration")
    }
}

impl Default for TestClock {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(all(test, feature = "test-support"))]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn elapsed_time_is_explicit_and_each_epoch_is_independent() {
        let first = TestClock::new();
        let epoch = first.now();
        tokio::time::advance(std::time::Duration::from_secs(7)).await;
        assert_eq!(first.now() - epoch, Duration::seconds(7));
        let second = TestClock::new();
        assert_eq!(second.now(), epoch);
    }
}
