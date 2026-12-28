//! The lease that lets one node at a time work on a stored record.
//!
//! A record carries its lease in its own row, so a claim, a renewal and every
//! write of the record's owner are conditional writes of one row. Nothing here
//! knows what the record is. The rules are plain functions of a row and the
//! store's time, and every backend applies the same ones.
//!
//! - **One clock.** A lease begins and ends by the store's clock alone. Nodes
//!   whose clocks disagree still agree on who holds it.
//! - **Epoch.** Each claim raises the epoch by one, a release leaves it alone,
//!   and it never falls. A write names the epoch it was claimed with, so a
//!   node that was paused past its lease is refused, even if it is the node
//!   that holds the next one.
//! - **Owner.** A node may claim its own unexpired lease again. It does so when
//!   it restarts: the lease is that of a process that has gone, and the new
//!   epoch shuts out anything that process still had in flight.
//!
//! The holder also has to stop acting *before* its lease ends, by a clock of
//! its own that keeps running when the store can't be reached. That half lives
//! with the holder, in `tokeira-runtime`.

use time::{Duration, OffsetDateTime};

/// How long a claim or a renewal lasts. It is the lease a workflow's shard has
/// (`default_lease_duration`), so that a record moves to another node as fast
/// as a workflow does.
pub const RECORD_LEASE: Duration = Duration::seconds(30);

/// How often a holder renews.
pub const RECORD_LEASE_RENEWAL: Duration = Duration::seconds(10);

/// How long before its lease ends a holder stops sending. What it has already
/// sent then has this long to arrive while the lease still stands.
pub const RECORD_LEASE_MARGIN: Duration = Duration::seconds(10);

/// One successful claim. Every write under the lease names it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LeaseClaim {
    /// The node that claimed the lease.
    pub owner: String,
    /// The epoch the claim raised the record to.
    pub epoch: u64,
}

/// Who holds a record, and until when.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LeaseHolder {
    /// The node that claimed the lease last.
    pub owner: String,
    /// When the lease lapses, by the store's clock.
    pub expires_at: OffsetDateTime,
}

/// The lease a record's row holds.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecordLease {
    /// `None` until the first claim and after a release.
    pub holder: Option<LeaseHolder>,
    /// How many times the record has been claimed.
    pub epoch: u64,
}

/// What a write does to the lease it was made under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LeaseAfterWrite {
    /// Extend it, as a renewal does.
    Keep,
    /// Give it up in the same write, so that any node may claim the record at
    /// once.
    Release,
}

/// The answer to a conditional write.
///
/// These are outcomes and not errors. An error leaves open whether the write
/// was made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordWrite<T> {
    /// The write was made. The value is the record after it.
    Applied(T),
    /// The write was not made, because the record isn't as the caller last read
    /// it: another write or another holder came first.
    Conflict,
    /// The write was not made, because the record is gone.
    NotFound,
}

impl<T> RecordWrite<T> {
    /// The record, if the write was made.
    pub fn applied(self) -> Option<T> {
        match self {
            Self::Applied(value) => Some(value),
            Self::Conflict | Self::NotFound => None,
        }
    }
}

impl RecordLease {
    /// Whether someone holds the lease at `now`. It has lapsed at the instant
    /// it expires.
    pub fn is_held(&self, now: OffsetDateTime) -> bool {
        self.holder
            .as_ref()
            .is_some_and(|holder| holder.expires_at > now)
    }

    /// Whether `claim` still holds the lease at `now`.
    pub fn is_held_by(&self, claim: &LeaseClaim, now: OffsetDateTime) -> bool {
        self.epoch == claim.epoch
            && self
                .holder
                .as_ref()
                .is_some_and(|holder| holder.owner == claim.owner)
            && self.is_held(now)
    }

    /// Take the lease for `owner` if it is free, has lapsed or is `owner`'s
    /// already.
    pub fn claim(&mut self, owner: &str, now: OffsetDateTime) -> Option<LeaseClaim> {
        let others = self
            .holder
            .as_ref()
            .is_some_and(|holder| holder.owner != owner);
        if others && self.is_held(now) {
            return None;
        }
        self.epoch += 1;
        self.hold(owner, now);
        Some(LeaseClaim {
            owner: owner.to_owned(),
            epoch: self.epoch,
        })
    }

    /// Extend the lease from `now`, if `claim` still holds it. A lapsed lease
    /// can't be renewed even if no one has taken it, because its holder may
    /// have been paused and must look at the record again before it acts.
    pub fn renew(&mut self, claim: &LeaseClaim, now: OffsetDateTime) -> bool {
        let held = self.is_held_by(claim, now);
        if held {
            self.hold(&claim.owner, now);
        }
        held
    }

    /// Give the lease up. The epoch stays, so that the next claim still raises
    /// it.
    pub fn release(&mut self) {
        self.holder = None;
    }

    fn hold(&mut self, owner: &str, now: OffsetDateTime) {
        self.holder = Some(LeaseHolder {
            owner: owner.to_owned(),
            expires_at: now + RECORD_LEASE,
        });
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    const NOW: OffsetDateTime = OffsetDateTime::UNIX_EPOCH;

    #[test]
    fn a_lease_passes_to_another_node_only_when_it_lapses() {
        let mut lease = RecordLease::default();
        let first = lease.claim("a", NOW).unwrap();
        assert_eq!(first.epoch, 1);
        let last = NOW + RECORD_LEASE - Duration::MICROSECOND;
        assert!(lease.is_held_by(&first, last));
        assert_eq!(lease.claim("b", last), None);

        let lapsed = NOW + RECORD_LEASE;
        assert!(!lease.is_held_by(&first, lapsed));
        assert!(!lease.renew(&first, lapsed));
        let second = lease.claim("b", lapsed).unwrap();
        assert_eq!(second.epoch, 2);
        assert!(!lease.renew(&first, lapsed));
    }

    #[test]
    fn a_renewal_extends_the_lease_from_its_own_time() {
        let mut lease = RecordLease::default();
        let claim = lease.claim("a", NOW).unwrap();
        let later = NOW + RECORD_LEASE_RENEWAL;
        assert!(lease.renew(&claim, later));
        assert_eq!(lease.epoch, claim.epoch);
        assert!(lease.is_held_by(&claim, NOW + RECORD_LEASE));
        assert!(!lease.is_held(later + RECORD_LEASE));
    }

    #[test]
    fn a_restarted_node_shuts_out_its_earlier_process() {
        let mut lease = RecordLease::default();
        let earlier = lease.claim("a", NOW).unwrap();
        let later = lease.claim("a", NOW).unwrap();
        assert_eq!(later.epoch, earlier.epoch + 1);
        assert!(!lease.is_held_by(&earlier, NOW));
        assert!(lease.is_held_by(&later, NOW));
    }

    #[test]
    fn a_released_lease_is_free_and_keeps_its_epoch() {
        let mut lease = RecordLease::default();
        let claim = lease.claim("a", NOW).unwrap();
        lease.release();
        assert!(!lease.is_held(NOW));
        assert!(!lease.renew(&claim, NOW));
        assert_eq!(lease.claim("b", NOW).unwrap().epoch, 2);
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Claim(usize),
        Renew(usize),
        Release,
        Wait(i64),
    }

    fn steps() -> impl Strategy<Value = Vec<Step>> {
        prop::collection::vec(
            prop_oneof![
                (0..3usize).prop_map(Step::Claim),
                (0..8usize).prop_map(Step::Renew),
                Just(Step::Release),
                (0..45i64).prop_map(Step::Wait),
            ],
            0..60,
        )
    }

    proptest! {
        // Feature: v132-batch-operations-and-workers, Property 5b: only the newest
        // claim ever holds the lease, whatever nodes do.
        #[test]
        fn only_the_newest_claim_ever_holds_the_lease(steps in steps()) {
            let mut lease = RecordLease::default();
            let mut claims: Vec<LeaseClaim> = Vec::new();
            let mut now = NOW;
            for step in steps {
                match step {
                    Step::Claim(node) => {
                        let owner = ["a", "b", "c"][node];
                        let free = !lease.is_held(now)
                            || lease.holder.as_ref().is_some_and(|held| held.owner == owner);
                        let claim = lease.claim(owner, now);
                        prop_assert_eq!(claim.is_some(), free);
                        claims.extend(claim);
                    }
                    Step::Renew(index) => {
                        if let Some(claim) = claims.get(index) {
                            let held = lease.is_held_by(claim, now);
                            prop_assert_eq!(lease.renew(claim, now), held);
                        }
                    }
                    Step::Release => lease.release(),
                    Step::Wait(seconds) => now += Duration::seconds(seconds),
                }
                prop_assert_eq!(lease.epoch, claims.len() as u64);
                let holders: Vec<_> = claims
                    .iter()
                    .filter(|claim| lease.is_held_by(claim, now))
                    .collect();
                prop_assert!(holders.len() <= 1);
                prop_assert!(holders.iter().all(|claim| Some(*claim) == claims.last()));
            }
        }
    }
}
