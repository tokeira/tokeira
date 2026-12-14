//! The wall clock the ledger keeps its times on.
//!
//! Every ledger time is microseconds since the Unix epoch, because the fleet
//! shares the items: one node's arrival time or pause end must mean the same
//! instant on every other node. Nodes' clocks differ by their skew, which the
//! policy tolerates (a skewed node books a little early or late against the
//! shared arrival time, and its conditions still hold the fleet's pace).

use std::{
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};

/// A source of the current wall-clock time.
pub(crate) trait WallClock: fmt::Debug + Send + Sync {
    /// Microseconds since the Unix epoch.
    fn now_us(&self) -> i64;
}

/// The system's clock.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct SystemWallClock;

impl WallClock for SystemWallClock {
    fn now_us(&self) -> i64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |elapsed| {
                i64::try_from(elapsed.as_micros()).unwrap_or(i64::MAX)
            })
    }
}

/// A wall clock that follows Tokio's clock from a fixed origin, so tests on
/// paused time advance it.
#[cfg(any(test, feature = "dsql-integration"))]
#[derive(Debug)]
pub(crate) struct VirtualWallClock {
    origin_us: i64,
    origin: tokio::time::Instant,
}

#[cfg(any(test, feature = "dsql-integration"))]
impl VirtualWallClock {
    /// A clock reading `origin_us` now.
    pub(crate) fn at(origin_us: i64) -> Self {
        Self {
            origin_us,
            origin: tokio::time::Instant::now(),
        }
    }
}

#[cfg(any(test, feature = "dsql-integration"))]
impl WallClock for VirtualWallClock {
    fn now_us(&self) -> i64 {
        self.origin_us + i64::try_from(self.origin.elapsed().as_micros()).unwrap_or(i64::MAX)
    }
}
