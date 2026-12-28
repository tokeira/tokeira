//! What the lease readers and writers share: the values that a rolling upgrade
//! writes, and how long a renewal waits for its answer.

use std::{collections::BTreeSet, future::Future, sync::Mutex, time::Duration};

use anyhow::Result;
use thiserror::Error;
use time::OffsetDateTime;
use tokeira_types::{ShardId, data_version::own_data_version};
use tokio::time::Instant;

/// No execution home can reach this id. Leadership covers no runs, so both
/// releases must still be able to take the autoscaler lease.
pub const AUTOSCALER_LEASE_BUNDLE: ShardId = ShardId(u32::MAX);

/// Earlier readers decode a timestamp into their own time type. A finite
/// 2200-01-01 UTC keeps their takeover predicate false without using infinity.
pub const FAR_EXPIRY: OffsetDateTime = time::macros::datetime!(2200-01-01 0:00 UTC);

/// A release is immediately visible to every clock, including a slow one.
pub const FREE_SINCE: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;

/// Earlier routers parse a UUID, and no process generates the nil UUID.
/// Keeping a previous holder's name instead would let it refresh a lease
/// released on its behalf, since it still sees an expiry in 2200.
pub const RELEASED_OWNER: &str = "00000000-0000-0000-0000-000000000000";

/// How long the store may take over a renewal once it has been asked.
///
/// A connection can fall silent without an error. A renewer that waited on it
/// until the lease ran out would lose the shard to one lost message, while the
/// next renewal, on another connection, would have kept it. Several of these
/// fit into a lease, and a healthy store answers in a small part of one.
///
/// The wait for a connection comes before it and has no such limit. It lasts as
/// long as the lease: a renewal that gave up its place in the line would only
/// have to wait again behind the others.
pub const RENEWAL_ANSWER: Duration = Duration::from_secs(4);

/// The store was asked to renew a lease and didn't answer within
/// [`RENEWAL_ANSWER`].
///
/// Whether the renewal took effect, or still will, is unknown. If it does, it
/// only extends the row of this owner at this epoch, so the owner asks again.
#[derive(Clone, Copy, Debug, Error)]
#[error("the store didn't answer a lease renewal within {:?}", RENEWAL_ANSWER)]
pub struct RenewalUnanswered;

/// What the store answers to a renewal, or [`RenewalUnanswered`] after
/// [`RENEWAL_ANSWER`] without an answer.
///
/// A caller that states no `deadline` sets no limit, and its renewal waits for the
/// answer as long as it takes, also past the end of the lease.
pub(crate) async fn renewal_answer<T>(
    deadline: Option<Instant>,
    asked: impl Future<Output = Result<T>>,
) -> Result<T> {
    if deadline.is_none() {
        return asked.await;
    }
    tokio::time::timeout(RENEWAL_ANSWER, asked)
        .await
        .unwrap_or_else(|_silent| Err(RenewalUnanswered.into()))
}

/// Keep repeated offers from flooding the log. This state belongs to the
/// repository's lifetime, outside any persisted lease or memory snapshot.
#[derive(Debug, Default)]
pub(crate) struct LeaseWarnings(Mutex<BTreeSet<(u32, i64)>>);

impl LeaseWarnings {
    /// Releases never lower the stored version. Keep all observed pairs
    /// because rejected attempts can report their snapshots out of order.
    pub(crate) fn newer_version(&self, bundle: ShardId, version: i64) {
        if self.first(bundle, version) {
            tracing::warn!(
                shard_id = bundle.0,
                stored_version = version,
                local_version = own_data_version().0,
                "shard lease requires a newer data version"
            );
        }
    }

    fn first(&self, bundle: ShardId, version: i64) -> bool {
        self.0
            .lock()
            .expect("lease warning set poisoned")
            .insert((bundle.0, version))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn warnings_are_distinct_by_shard_and_version() {
        let warnings = LeaseWarnings::default();
        assert!(warnings.first(ShardId(0), 2));
        assert!(!warnings.first(ShardId(0), 2));
        assert!(warnings.first(ShardId(0), 3));
        assert!(warnings.first(ShardId(1), 2));
        assert!(!warnings.first(ShardId(0), 2));
    }
}
