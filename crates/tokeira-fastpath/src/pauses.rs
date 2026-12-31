//! How long something that has failed waits before it is tried again.
//!
//! The pauses get longer and differ at random, so that what failed together doesn't come back all
//! at once.

use std::time::Duration;

use tokeira_types::Uuid;

/// The first pause. Each later one is twice as long.
const FIRST: Duration = Duration::from_millis(100);

/// Once the cause is gone, everything that waits is tried again within this time.
const LONGEST: Duration = Duration::from_secs(10);

/// The pauses between the attempts at one thing.
#[derive(Debug)]
pub(crate) struct Pauses(Duration);

impl Default for Pauses {
    fn default() -> Self {
        Self(FIRST)
    }
}

impl Pauses {
    /// The next one. At random it is up to half shorter than it could be.
    pub(crate) fn next(&mut self) -> Duration {
        let pause = self.0;
        self.0 = (2 * pause).min(LONGEST);
        let half = pause / 2;
        let drawn = Uuid::new_v4().as_u128() % (half.as_millis() + 1);
        half + Duration::from_millis(drawn as u64)
    }
}
