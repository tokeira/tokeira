//! The DSQL measurements the engine's start admission reads.
//!
//! Storage owns DSQL connection permits and the commit path, so it records how
//! long a commit takes, how long an operation waits for a class permit, and how
//! many commits fail. The runtime's start admission (`load-driven-admission`)
//! drains them once a second and judges overload from them. Storage only
//! records: it never decides anything from these values.
//!
//! The in-memory store records nothing, so an in-memory engine's admission has
//! no DSQL measurement and judges load from its scheduling delay alone.

use std::sync::atomic::AtomicU64;

use tokeira_observability::LatencyHistogram;

/// The DSQL measurements the runtime's start limit reads. One per DSQL director.
///
/// Every field is recorded with relaxed atomics on the hot path and drained by
/// one reader. Relaxed is enough: the reader wants each sample counted once,
/// not ordered against other memory, and a sample that races a drain lands in
/// that drain or the next.
#[derive(Debug, Default)]
pub struct StorageSignals {
    /// Time of one durable commit, from the repository call to its outcome.
    pub commit_time: LatencyHistogram,
    /// Time to take a DSQL class permit, including the near-zero wait of a
    /// permit taken at once.
    pub permit_wait: LatencyHistogram,
    /// Durable commits attempted, whatever their outcome.
    pub commits: AtomicU64,
    /// Durable commits that failed with an error: neither a serialization
    /// conflict nor a lost lease fence.
    pub failed_commits: AtomicU64,
}
