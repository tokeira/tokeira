//! The DSQL measurements the engine's start admission reads.
//!
//! Storage owns DSQL connections and the commit path, so it records how long a
//! commit takes, how long a commit or a read waits for a connection, and how
//! many commits fail. The runtime's start admission (`load-driven-admission`)
//! reads them once a second and judges overload from them. Storage only
//! records: it never decides anything from these values.
//!
//! The in-memory store records nothing, so an in-memory engine's admission has
//! no DSQL measurement. It judges load from how long its runs wait for an
//! activation slot.

use std::sync::{Arc, atomic::AtomicU64};

use tokeira_observability::WorkTimes;

/// The DSQL measurements the runtime's start limit reads. One per DSQL director.
///
/// The counts are recorded with relaxed atomics on the hot path and drained by
/// one reader. Relaxed is enough: the reader wants each commit counted once,
/// not ordered against other memory, and one that races a drain lands in that
/// drain or the next.
#[derive(Debug, Default)]
pub struct StorageSignals {
    /// Time of one durable commit, from the repository call to its outcome,
    /// its wait for a connection included.
    pub commit_time: Arc<WorkTimes>,
    /// Time a commit or a read waits for a connection, until it gets one or
    /// gives up, including the near-zero wait of one that gets it at once.
    ///
    /// A client's start reads and then commits, so these two lines are the ones
    /// it would stand in. Work of another class waits in a line of its own,
    /// which can be long while a start is served at once, and no refused start
    /// would shorten it.
    pub permit_wait: Arc<WorkTimes>,
    /// Durable commits attempted, whatever their outcome.
    pub commits: AtomicU64,
    /// Durable commits that failed with an error: neither a serialization
    /// conflict nor a lost lease fence.
    pub failed_commits: AtomicU64,
}
