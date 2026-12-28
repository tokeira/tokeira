//! Bounded, acquisition-scoped accounting for disposable workflow offers.
//!
//! The broker serializes this index and its ready queues. A revision survives a
//! take so expiry, retargeting and late results cannot release another offer.
//! Only the execution owner's fenced transition acknowledges durable intent.

use crate::discovery::{PASS_ADMISSIONS, QueueHome};
use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};
use tokeira_storage::StoredRoutingConfig;
use tokeira_types::{LogicalTaskSeq, QueueKey, RunKey, ShardId};
use tokio::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

pub(crate) const OFFER_LEASE: Duration = Duration::from_secs(5);
pub(crate) const READY_RETENTION: Duration = Duration::from_secs(5);
pub(crate) const QUEUE_CAPACITY: usize = 256;
pub(crate) const HOME_CAPACITY: usize = 8_192;
/// Node-wide serialized-hint budget, shared by all sources and acquisition scopes.
pub(crate) const BYTE_CAPACITY: usize = 64 * 1024 * 1024;
pub(crate) type OfferKey = (RunKey, LogicalTaskSeq);
pub(crate) type OfferRevision = (OfferKey, Instant);
type Scope = (ShardId, u64, OfferKey);
/// The routing that a waiting task's queue was chosen by. Inside, `None` is a runtime
/// without worker deployments.
pub(crate) type Placement = Arc<Option<StoredRoutingConfig>>;

#[derive(Clone, Debug)]
struct RetainedOffer {
    queue: QueueKey,
    home: QueueHome,
    revision: Instant,
    expires_at: Instant,
    in_flight: bool,
    bytes: usize,
    cancel: CancellationToken,
    /// What discovery placed it by, once discovery has loaded its run.
    placed_by: Option<Placement>,
    /// Discovery has made it, from the tasks that wait in storage.
    discovered: bool,
}

/// How many offers one queue has, in all homes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct QueueOffers {
    held: usize,
    /// Of those, the ones that a poll has taken.
    taken: usize,
    /// Of the others, the ones that discovery has made.
    discovered: usize,
}

#[derive(Debug, Default)]
pub(crate) struct WorkflowOffers {
    retained: HashMap<Scope, RetainedOffer>,
    // Discovery asks for these counts before each batch of lookups, and for each queue
    // that waits. Without an index each question would go through all that is retained.
    queues: HashMap<QueueKey, QueueOffers>,
    homes: HashMap<ShardId, usize>,
    // Revisions are unique across scopes, so dequeue and late completion can
    // resolve their exact admission without scanning unrelated retained offers.
    by_revision: HashMap<OfferRevision, Scope>,
    // Legacy speculative suppression observes any retained scope for this key;
    // normal admission must still use the full acquisition scope above.
    key_counts: HashMap<OfferKey, usize>,
    reserved: HashMap<(ShardId, u64), Arc<AtomicUsize>>,
    bytes: usize,
    last_revision: Option<Instant>,
}

/// A page releases unused slots synchronously, including when storage is cancelled.
/// Retirement detaches its counter so a late drop cannot debit a new generation.
#[derive(Debug)]
pub(crate) struct OfferReservation {
    pub(crate) home: ShardId,
    pub(crate) generation: u64,
    /// The routing that the page's tasks are placed by, for the offers it makes.
    pub(crate) placed_by: Option<Placement>,
    remaining: usize,
    counter: Arc<AtomicUsize>,
}
impl OfferReservation {
    pub(crate) fn remaining(&self) -> usize {
        self.remaining
    }
    pub(crate) fn consume(&mut self) {
        assert!(self.remaining > 0, "admission requires a reserved slot");
        self.remaining -= 1;
        self.counter.fetch_sub(1, Ordering::Relaxed);
    }
    pub(crate) fn release(&mut self) {
        self.counter.fetch_sub(self.remaining, Ordering::Relaxed);
        self.remaining = 0;
    }
}
impl Drop for OfferReservation {
    fn drop(&mut self) {
        self.release();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OfferAdmission {
    Admitted,
    Known,
    Full,
    NotHome,
    Expired,
}
impl OfferAdmission {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Admitted => "admitted",
            Self::Known => "known",
            Self::Full => "full",
            Self::NotHome => "not_home",
            Self::Expired => "expired",
        }
    }
}

/// Origin is diagnostic only; it never confers ownership or routing authority.
#[derive(Clone, Copy, Debug)]
pub(crate) enum OfferSource {
    Local,
    Discovered,
    // The authenticated receiver will use this after routing validation is wired.
    #[allow(dead_code)]
    Pushed,
}
impl OfferSource {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Discovered => "discovered",
            Self::Pushed => "pushed",
        }
    }
}

/// Inputs whose checks are serialized with ready-queue mutation by the broker.
#[derive(Debug)]
pub(crate) struct OfferAdmissionInput<'a> {
    pub(crate) key: OfferKey,
    pub(crate) queue: QueueKey,
    pub(crate) home: &'a QueueHome,
    pub(crate) now: Instant,
    /// The offer takes a place that discovery has reserved for its page.
    pub(crate) reserved: bool,
    pub(crate) bytes: usize,
    pub(crate) deadline: Option<Instant>,
    /// Set only after a current routing/availability decision, never by peer arrival order.
    pub(crate) retarget: bool,
}

impl WorkflowOffers {
    // Observation only. Admission uses the complete scope below.
    pub(crate) fn contains(&self, key: OfferKey) -> bool {
        self.key_counts.contains_key(&key)
    }
    /// Offers of `queue` that no poll has taken yet.
    pub(crate) fn ready(&self, queue: &QueueKey) -> usize {
        self.queues
            .get(queue)
            .map_or(0, |offers| offers.held - offers.taken)
    }
    /// Of those, the ones that discovery has made. The rest are new tasks, pushed as they
    /// were committed.
    pub(crate) fn discovered(&self, queue: &QueueKey) -> usize {
        self.queues.get(queue).map_or(0, |offers| offers.discovered)
    }
    /// How many more offers `queue` may have.
    pub(crate) fn room(&self, queue: &QueueKey) -> usize {
        QUEUE_CAPACITY.saturating_sub(self.queues.get(queue).map_or(0, |offers| offers.held))
    }
    /// Whether a new task has to wait in storage, although `queue` may have room for it.
    ///
    /// While each of the `waiting` polls has an offer the workers are the bottleneck, and
    /// new tasks would take each place as it comes free, for as long as they arrive
    /// faster than they are done. The last page of room is left to discovery, which
    /// brings the older ones.
    pub(crate) fn last_page_is_kept(&self, queue: &QueueKey, waiting: usize) -> bool {
        let ready = self.ready(queue);
        ready > 0 && ready >= waiting && self.room(queue) <= PASS_ADMISSIONS
    }
    /// Whether one more offer on `queue` needs the place of another.
    pub(crate) fn is_full(&self, queue: &QueueKey, home: &QueueHome) -> bool {
        self.room(queue) == 0 || self.available(home.id) == 0
    }
    /// Give up an offer that no poll has taken, for one of `bytes` that goes before it.
    /// `false` if there is none of this revision, or if the other has no room even then.
    pub(crate) fn give_way(&mut self, key: OfferKey, revision: Instant, bytes: usize) -> bool {
        let Some(scope) = self.by_revision.get(&(key, revision)).copied() else {
            return false;
        };
        let offer = &self.retained[&scope];
        if offer.in_flight || (self.bytes - offer.bytes).saturating_add(bytes) > BYTE_CAPACITY {
            return false;
        }
        self.remove(&scope);
        true
    }
    /// Whether the task is offered in this acquisition where `placement` puts it, so
    /// that its run need not be loaded to say so again.
    ///
    /// Nothing else can move a waiting task: a change to the run itself, such as
    /// another pinned version, gives its task another sequence number. An offer that
    /// arrived without being discovered has no placement, and is looked up once.
    pub(crate) fn in_place(&self, home: &QueueHome, key: OfferKey, placement: &Placement) -> bool {
        self.retained
            .get(&(home.id, home.generation, key))
            .and_then(|offer| offer.placed_by.as_ref())
            .is_some_and(|by| Arc::ptr_eq(by, placement) || by == placement)
    }
    /// Remember what the offer on `queue` was placed by. A task that is offered
    /// elsewhere keeps what it has.
    pub(crate) fn placed(
        &mut self,
        home: &QueueHome,
        key: OfferKey,
        queue: &QueueKey,
        placement: Placement,
    ) {
        if let Some(offer) = self.retained.get_mut(&(home.id, home.generation, key))
            && offer.queue == *queue
        {
            offer.placed_by = Some(placement);
        }
    }
    pub(crate) fn available(&self, home: ShardId) -> usize {
        HOME_CAPACITY.saturating_sub(
            self.homes.get(&home).copied().unwrap_or(0)
                + self
                    .reserved
                    .iter()
                    .filter(|(scope, _)| scope.0 == home)
                    .map(|(_, count)| count.load(Ordering::Relaxed))
                    .sum::<usize>(),
        )
    }
    pub(crate) fn reserve(&mut self, home: &QueueHome, requested: usize) -> OfferReservation {
        let granted = if home.valid() {
            requested.min(self.available(home.id))
        } else {
            0
        };
        let counter = self
            .reserved
            .entry((home.id, home.generation))
            .or_default()
            .clone();
        counter.fetch_add(granted, Ordering::Relaxed);
        OfferReservation {
            home: home.id,
            generation: home.generation,
            placed_by: None,
            remaining: granted,
            counter,
        }
    }
    pub(crate) fn admit(
        &mut self,
        input: OfferAdmissionInput<'_>,
    ) -> (OfferAdmission, Instant, Vec<OfferRevision>) {
        let OfferAdmissionInput {
            key,
            queue,
            home,
            now,
            reserved,
            bytes,
            deadline,
            retarget,
        } = input;
        let scope = (home.id, home.generation, key);
        if !home.valid() {
            return (OfferAdmission::NotHome, now, vec![]);
        }
        if deadline.is_some_and(|at| at <= now) {
            return (OfferAdmission::Expired, now, vec![]);
        }
        let previous = self.retained.get(&scope);
        if let Some(previous) = previous {
            if previous.queue == queue {
                return (OfferAdmission::Known, previous.revision, vec![]);
            }
            if !retarget {
                return (OfferAdmission::Known, previous.revision, vec![]);
            }
        }
        let old_bytes = previous.map_or(0, |entry| entry.bytes);
        let count_full = self.room(&queue) == 0
            || (previous.is_none() && !reserved && self.available(home.id) == 0);
        let bytes_full = (self.bytes - old_bytes).saturating_add(bytes) > BYTE_CAPACITY;
        if count_full || bytes_full {
            for (full, bound) in [(count_full, "count"), (bytes_full, "bytes")] {
                if full {
                    metrics::counter!(crate::metrics::WORKFLOW_OFFER_SATURATION_TOTAL, "bound" => bound).increment(1);
                }
            }
            return (OfferAdmission::Full, now, vec![]);
        }
        let mut expires_at =
            deadline.map_or(now + READY_RETENTION, |at| at.min(now + READY_RETENTION));
        let mut removed = Vec::new();
        if let Some(previous) = self.remove(&scope) {
            expires_at = expires_at.min(previous.expires_at);
            removed.push((key, previous.revision));
        }
        // Existing broker APIs carry an Instant on completion. Make that revision
        // unique even with a paused clock or same-tick replacement; it is not a TTL.
        let revision = self
            .last_revision
            .map_or(now, |last| now.max(last + Duration::from_nanos(1)));
        self.last_revision = Some(revision);
        self.bytes += bytes;
        self.by_revision.insert((key, revision), scope);
        *self.key_counts.entry(key).or_default() += 1;
        self.join(&queue, reserved);
        *self.homes.entry(home.id).or_default() += 1;
        self.retained.insert(
            scope,
            RetainedOffer {
                queue,
                home: home.clone(),
                revision,
                expires_at,
                in_flight: false,
                bytes,
                cancel: home.cancel.child_token(),
                placed_by: None,
                discovered: reserved,
            },
        );
        (OfferAdmission::Admitted, revision, removed)
    }
    pub(crate) fn take(
        &mut self,
        key: OfferKey,
        revision: Instant,
        now: Instant,
    ) -> Option<CancellationToken> {
        let scope = self.by_revision.get(&(key, revision))?;
        let entry = self.retained.get_mut(scope).expect("revision is retained");
        if !entry.home.valid() || now >= entry.expires_at {
            return None;
        }
        if !std::mem::replace(&mut entry.in_flight, true) {
            let offers = self
                .queues
                .get_mut(&entry.queue)
                .expect("retained queue is indexed");
            offers.taken += 1;
            offers.discovered -= usize::from(entry.discovered);
        }
        // Taking and duplicate admission cannot extend retention or the absolute sticky deadline.
        entry.expires_at = entry.expires_at.min(now + OFFER_LEASE);
        Some(entry.cancel.clone())
    }
    /// Have an offer wait again whose poll went away before its start had an answer. It
    /// keeps its revision and its expiry. `false` if it has ended or was replaced meanwhile.
    pub(crate) fn put_back(&mut self, key: OfferKey, revision: Instant) -> bool {
        let Some(entry) = self
            .by_revision
            .get(&(key, revision))
            .and_then(|scope| self.retained.get_mut(scope))
        else {
            return false;
        };
        if !std::mem::replace(&mut entry.in_flight, false) {
            return false;
        }
        let offers = self
            .queues
            .get_mut(&entry.queue)
            .expect("retained queue is indexed");
        offers.taken -= 1;
        offers.discovered += usize::from(entry.discovered);
        true
    }
    /// Rekey a waiting offer to another version of its task queue. The home, the
    /// revision and the expiry stay, so nothing outlives its admission. `false`
    /// leaves it where it is: a poll has taken it, it is gone, or `queue` is full.
    pub(crate) fn reroute(&mut self, key: OfferKey, revision: Instant, queue: &QueueKey) -> bool {
        let full = self.room(queue) == 0;
        let Some(entry) = self
            .by_revision
            .get(&(key, revision))
            .and_then(|scope| self.retained.get_mut(scope))
        else {
            return false;
        };
        if full || entry.in_flight {
            return false;
        }
        let from = std::mem::replace(&mut entry.queue, queue.clone());
        // Discovery didn't put it there. If the routing is taken back, a page with the
        // former one must not find it in place, so it is looked up once more.
        entry.placed_by = None;
        let discovered = entry.discovered;
        self.join(queue, discovered);
        self.leave(&from, false, discovered);
        true
    }
    fn join(&mut self, queue: &QueueKey, discovered: bool) {
        let offers = self.queues.entry(queue.clone()).or_default();
        offers.held += 1;
        offers.discovered += usize::from(discovered);
    }
    fn leave(&mut self, queue: &QueueKey, taken: bool, discovered: bool) {
        let offers = self
            .queues
            .get_mut(queue)
            .expect("retained queue is indexed");
        offers.held -= 1;
        offers.taken -= usize::from(taken);
        offers.discovered -= usize::from(discovered && !taken);
        if offers.held == 0 {
            self.queues.remove(queue);
        }
    }
    pub(crate) fn finish(&mut self, key: OfferKey, revision: Instant) -> bool {
        let Some(scope) = self.by_revision.get(&(key, revision)).copied() else {
            return false;
        };
        if !self.retained[&scope].in_flight {
            return false;
        }
        self.remove(&scope);
        true
    }
    fn remove(&mut self, scope: &Scope) -> Option<RetainedOffer> {
        let entry = self.retained.remove(scope)?;
        let indexed = self.by_revision.remove(&(scope.2, entry.revision));
        debug_assert_eq!(indexed, Some(*scope));
        let count = self
            .key_counts
            .get_mut(&scope.2)
            .expect("retained key is indexed");
        *count -= 1;
        if *count == 0 {
            self.key_counts.remove(&scope.2);
        }
        self.leave(&entry.queue, entry.in_flight, entry.discovered);
        let count = self
            .homes
            .get_mut(&scope.0)
            .expect("retained home is indexed");
        *count -= 1;
        if *count == 0 {
            self.homes.remove(&scope.0);
        }
        self.bytes -= entry.bytes;
        entry.cancel.cancel();
        Some(entry)
    }
    fn remove_where(
        &mut self,
        predicate: impl Fn(&Scope, &RetainedOffer) -> bool,
    ) -> Vec<OfferRevision> {
        let scopes: Vec<_> = self
            .retained
            .iter()
            .filter_map(|(scope, entry)| predicate(scope, entry).then_some(*scope))
            .collect();
        let mut removed: Vec<_> = scopes
            .into_iter()
            .map(|scope| {
                let entry = self.remove(&scope).expect("selected offer is retained");
                (scope.2, entry.revision)
            })
            .collect();
        removed.sort();
        removed
    }
    pub(crate) fn expire(&mut self, now: Instant) -> Vec<OfferRevision> {
        // Acquisition watchers retire lost generations independently of expiry;
        // take checks the captured acquisition before a watcher has run.
        self.remove_where(|_, entry| now >= entry.expires_at)
    }
    pub(crate) fn retire_home(&mut self, home: &QueueHome) -> Vec<OfferRevision> {
        self.reserved.remove(&(home.id, home.generation));
        self.remove_where(|scope, _| scope.0 == home.id && scope.1 == home.generation)
    }
    pub(crate) fn retire_ready_queue(
        &mut self,
        home: &QueueHome,
        queue: &QueueKey,
    ) -> Vec<OfferRevision> {
        self.remove_where(|scope, entry| {
            scope.0 == home.id
                && scope.1 == home.generation
                && &entry.queue == queue
                && !entry.in_flight
        })
    }
    pub(crate) fn remove_run(&mut self, run_key: RunKey) {
        self.remove_where(|scope, _| scope.2.0 == run_key);
    }
}

/// Count retained envelope bytes consistently for sender and admission budgets.
pub(crate) fn serialized_hint_bytes(value: &impl serde::Serialize, limit: usize) -> usize {
    struct ByteCount(usize, usize);
    impl std::io::Write for ByteCount {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(bytes.len());
            if self.0 > self.1 {
                return Err(std::io::Error::other("offer byte budget exceeded"));
            }
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    // Count the complete serialized envelope without allocating another copy of
    // an oversized local hint. The aggregate budget covers ready and in-flight hints.
    let mut count = ByteCount(0, limit);
    if serde_json::to_writer(&mut count, value).is_err() {
        return usize::MAX;
    }
    count.0
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use tokeira_types::{NamespaceId, TaskKind, TaskQueueName};

    fn queue(index: u16) -> QueueKey {
        QueueKey {
            namespace_id: NamespaceId(uuid::Uuid::nil()),
            task_queue: TaskQueueName(format!("q-{index}")),
            task_kind: TaskKind::Workflow,
            deployment: None,
            build_id: None,
        }
    }
    fn home(index: u32) -> QueueHome {
        QueueHome {
            id: ShardId(index),
            generation: 1,
            cancel: CancellationToken::new(),
            deadline: Default::default(),
        }
    }
    fn key(index: u16) -> OfferKey {
        (
            RunKey(uuid::Uuid::from_u128(u128::from(index) + 1)),
            LogicalTaskSeq(1),
        )
    }
    /// Discovery makes the offers with an odd id. The others are pushed.
    fn admit(
        offers: &mut WorkflowOffers,
        id: u16,
        home: &QueueHome,
        now: Instant,
        bytes: usize,
        deadline: Option<Instant>,
    ) -> (OfferAdmission, Instant, Vec<OfferRevision>) {
        offers.admit(OfferAdmissionInput {
            key: key(id),
            queue: queue(id / 256),
            home,
            now,
            reserved: id % 2 == 1,
            bytes,
            deadline,
            retarget: true,
        })
    }

    #[test]
    fn contains_survives_scope_removal_and_retargeting() {
        for final_removal in 0..3 {
            let mut offers = WorkflowOffers::default();
            let now = Instant::now();
            let first = home(0);
            let replacement = QueueHome {
                generation: 2,
                ..home(0)
            };
            let other = home(1);
            let old = admit(&mut offers, 7, &first, now, 1, None).1;
            let newer = admit(&mut offers, 7, &replacement, now, 1, None).1;
            let remote = admit(&mut offers, 7, &other, now, 1, None).1;
            assert_eq!(
                admit(&mut offers, 7, &first, now, 1, None).0,
                OfferAdmission::Known
            );
            let retargeted = offers.admit(OfferAdmissionInput {
                key: key(7),
                queue: queue(99),
                home: &first,
                now,
                reserved: false,
                bytes: 1,
                deadline: None,
                retarget: true,
            });
            assert_eq!(retargeted.0, OfferAdmission::Admitted);
            assert_eq!(
                offers.retire_ready_queue(&replacement, &queue(0)),
                vec![(key(7), newer)]
            );
            assert!(offers.contains(key(7)));
            assert!(offers.take(key(7), remote, now).is_some());
            assert!(offers.finish(key(7), remote));
            assert!(!offers.finish(key(7), old));
            assert!(offers.contains(key(7)));
            match final_removal {
                0 => {
                    offers.expire(now + READY_RETENTION);
                }
                1 => {
                    offers.retire_home(&first);
                }
                _ => offers.remove_run(key(7).0),
            }
            assert!(!offers.contains(key(7)));
        }
    }

    #[test]
    fn a_rerouted_offer_keeps_its_revision_expiry_and_queue_limit() {
        let mut offers = WorkflowOffers::default();
        let (now, home) = (Instant::now(), home(0));
        let last = QUEUE_CAPACITY as u16;
        let revisions: Vec<_> = (0..=last)
            .map(|id| admit(&mut offers, id, &home, now, 1, None).1)
            .collect();
        let revision = |id: u16| revisions[usize::from(id)];
        // Queue 0 holds its limit, and queue 1 the last offer.
        assert!(!offers.reroute(key(last), revision(last), &queue(0)));
        assert!(offers.reroute(key(0), revision(0), &queue(1)));
        assert!(offers.reroute(key(last), revision(last), &queue(0)));
        assert!(
            !offers.reroute(key(0), revision(1), &queue(1)),
            "no such revision"
        );
        assert_eq!((offers.ready(&queue(0)), offers.room(&queue(0))), (256, 0));
        assert_eq!(
            (offers.ready(&queue(1)), offers.room(&queue(1))),
            (1, QUEUE_CAPACITY - 1)
        );
        assert!(offers.reroute(key(3), revision(3), &queue(1)));
        assert_eq!([0, 1].map(|at| offers.discovered(&queue(at))), [127, 1]);
        assert!(offers.reroute(key(3), revision(3), &queue(0)));

        offers.take(key(1), revision(1), now).unwrap();
        assert_eq!((offers.ready(&queue(0)), offers.room(&queue(0))), (255, 0));
        assert!(
            !offers.reroute(key(1), revision(1), &queue(1)),
            "a poll holds it"
        );
        assert_eq!(
            offers.retire_ready_queue(&home, &queue(1)),
            vec![(key(0), revision(0))]
        );
        assert_eq!(offers.expire(now + READY_RETENTION).len(), QUEUE_CAPACITY);
        assert_eq!(offers.bytes, 0);
        assert!(offers.queues.is_empty() && offers.homes.is_empty());
    }

    // An offer that is said to be in place is not looked up again until it expires.
    #[test]
    fn an_offer_is_in_place_only_under_the_routing_that_placed_it() {
        let mut offers = WorkflowOffers::default();
        let (now, home) = (Instant::now(), home(0));
        let next = QueueHome {
            generation: 2,
            ..home.clone()
        };
        let routing = |revision_number| -> Placement {
            Arc::new(Some(StoredRoutingConfig {
                revision_number,
                ..Default::default()
            }))
        };
        let revision = admit(&mut offers, 1, &home, now, 1, None).1;
        assert!(
            !offers.in_place(&home, key(1), &routing(1)),
            "a pushed offer has yet to be looked up"
        );
        offers.placed(&home, key(1), &queue(1), routing(1));
        assert!(
            !offers.in_place(&home, key(1), &routing(1)),
            "the lookup said queue 1, and the offer is on queue 0"
        );
        offers.placed(&home, key(1), &queue(0), routing(1));
        assert!(offers.in_place(&home, key(1), &routing(1)));
        assert!(!offers.in_place(&home, key(1), &routing(2)));
        assert!(!offers.in_place(&home, key(1), &Arc::new(None)));
        assert!(!offers.in_place(&next, key(1), &routing(1)));
        assert!(!offers.in_place(&home, key(2), &routing(1)));

        // A poll that has taken it changes nothing about its place.
        offers.take(key(1), revision, now).unwrap();
        assert!(offers.in_place(&home, key(1), &routing(1)));
        assert!(offers.finish(key(1), revision));
        assert!(!offers.in_place(&home, key(1), &routing(1)));

        // Newer routing has moved it, and may have been taken back since.
        let revision = admit(&mut offers, 1, &home, now, 1, None).1;
        offers.placed(&home, key(1), &queue(0), routing(1));
        assert!(offers.reroute(key(1), revision, &queue(1)));
        assert!(!offers.in_place(&home, key(1), &routing(1)));
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        // Feature: queue-home-delivery, Property 2: ready/in-flight expiry never extends on Known or late results.
        #[test]
        fn property_2_expiry_and_delayed_results(sticky_ms in 1u64..8000, take_ms in 0u64..5000, copies in 1..12usize) {
            let mut offers = WorkflowOffers::default();
            let now = Instant::now();
            let home = home(0);
            let deadline = now + Duration::from_millis(sticky_ms);
            let (result, old, _) = admit(&mut offers, 1, &home, now, 100, Some(deadline));
            prop_assert_eq!(result, OfferAdmission::Admitted);
            let expiry = deadline.min(now + READY_RETENTION);
            let taken_at = (now + Duration::from_millis(take_ms)).min(expiry - Duration::from_nanos(1));
            let token = offers.take(key(1), old, taken_at).unwrap();
            for _ in 0..copies {
                prop_assert_eq!(admit(&mut offers, 1, &home, taken_at, 100, None).0, OfferAdmission::Known);
            }
            prop_assert!(offers.expire(expiry - Duration::from_nanos(1)).is_empty());
            prop_assert_eq!(offers.expire(expiry), vec![(key(1), old)]);
            prop_assert!(token.is_cancelled());
            let (result, new, _) = admit(&mut offers, 1, &home, expiry, 100, None);
            prop_assert_eq!(result, OfferAdmission::Admitted);
            offers.take(key(1), new, expiry);
            prop_assert!(!offers.finish(key(1), old));
            prop_assert!(offers.contains(key(1)));
            prop_assert!(offers.finish(key(1), new));
            prop_assert_eq!(offers.bytes, 0);
        }

        // Feature: queue-home-delivery, Property 2: aggregate bytes and queue/home slots include in-flight work.
        #[test]
        fn property_2_count_and_byte_exhaustion(bytes_first in 1usize..BYTE_CAPACITY, inflight in any::<bool>(), reserved in 1usize..65) {
            let now = Instant::now();
            let home = home(0);
            let mut offers = WorkflowOffers::default();
            let first = admit(&mut offers, 0, &home, now, bytes_first, None);
            prop_assert_eq!(first.0, OfferAdmission::Admitted);
            if inflight { offers.take(key(0), first.1, now); }
            prop_assert_eq!(admit(&mut offers, 1, &home, now, BYTE_CAPACITY - bytes_first, None).0, OfferAdmission::Admitted);
            prop_assert_eq!(admit(&mut offers, 2, &home, now, 1, None).0, OfferAdmission::Full);
            offers.retire_home(&home);
            prop_assert_eq!(offers.bytes, 0);
            let reservation = offers.reserve(&home, HOME_CAPACITY - QUEUE_CAPACITY);
            for id in 0..QUEUE_CAPACITY {
                prop_assert_eq!(admit(&mut offers, id as u16, &home, now, 1, None).0, OfferAdmission::Admitted);
            }
            prop_assert_eq!(admit(&mut offers, 9000, &home, now, 1, None).0, OfferAdmission::Full);
            drop(reservation);
            prop_assert_eq!(offers.available(home.id), HOME_CAPACITY - QUEUE_CAPACITY);
            let reservation = offers.reserve(&home, reserved);
            prop_assert_eq!(offers.available(home.id), HOME_CAPACITY - QUEUE_CAPACITY - reserved);
            drop(reservation);
            prop_assert_eq!(admit(&mut offers, 255, &home, now, 1, None).0, OfferAdmission::Known);
            prop_assert_eq!(offers.admit(OfferAdmissionInput { key: key(10000), queue: queue(0), home: &home, now, reserved: false, bytes: 1, deadline: None, retarget: true }).0, OfferAdmission::Full);
        }
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]
        // Feature: queue-home-delivery, Property 2: independent finite traces account for every ready/in-flight lease.
        #[test]
        fn property_2_retention_traces_match_model(actions in prop::collection::vec((0u8..9, 0u16..600, 0u64..7), 1..250)) {
            let origin = Instant::now();
            let home = home(0);
            let mut tick = 0;
            let mut offers = WorkflowOffers::default();
            let mut model = std::collections::BTreeMap::<u16, (bool, u64, Instant)>::new();
            let mut late = Vec::new();
            for (action, id, advance) in actions {
                let now = origin + Duration::from_secs(tick);
                // Few of the ids are offered, so what is done to an offer picks one of those.
                let id = match model.len() {
                    offered @ 1.. if matches!(action, 2 | 3 | 6 | 7) => *model.keys().nth(usize::from(id) % offered).unwrap(),
                    _ => id,
                };
                match action {
                    0 | 1 => {
                        let known = model.contains_key(&id);
                        let (result, revision, _) = admit(&mut offers, id, &home, now, 1, None);
                        prop_assert_eq!(result, if known { OfferAdmission::Known } else { OfferAdmission::Admitted });
                        if !known { model.insert(id, (false, tick + 5, revision)); }
                    }
                    2 => {
                        if let Some((in_flight, _, revision)) = model.get_mut(&id) {
                            *in_flight = true;
                            prop_assert!(offers.take(key(id), *revision, now).is_some());
                        }
                    }
                    3 => {
                        if let Some((true, _, revision)) = model.get(&id).copied() {
                            prop_assert!(offers.finish(key(id), revision));
                            late.push((id, revision));
                            model.remove(&id);
                        }
                    }
                    4 => {
                        for (id, revision) in &late {
                            prop_assert!(!offers.finish(key(*id), *revision));
                            prop_assert!(!offers.give_way(key(*id), *revision, 1));
                            prop_assert!(!offers.put_back(key(*id), *revision));
                        }
                    }
                    5 => {
                        tick += advance;
                        offers.expire(origin + Duration::from_secs(tick));
                        model.retain(|id, (_, expires, revision)| {
                            if *expires <= tick { late.push((*id, *revision)); false } else { true }
                        });
                    }
                    6 => {
                        if let Some((in_flight, _, revision)) = model.get(&id).copied() {
                            prop_assert!(!offers.give_way(key(id), revision, BYTE_CAPACITY + 1));
                            prop_assert_eq!(offers.give_way(key(id), revision, 1), !in_flight);
                            if !in_flight {
                                late.push((id, revision));
                                model.remove(&id);
                            }
                        }
                    }
                    7 => {
                        if let Some((in_flight, _, revision)) = model.get_mut(&id) {
                            prop_assert_eq!(offers.put_back(key(id), *revision), *in_flight);
                            *in_flight = false;
                        }
                    }
                    _ => {
                        offers.retire_home(&home);
                        late.extend(model.iter().map(|(id, (_, _, revision))| (*id, *revision)));
                        model.clear();
                    }
                }
                prop_assert_eq!(offers.retained.len(), model.len());
                prop_assert_eq!(offers.by_revision.len(), model.len());
                prop_assert_eq!(offers.key_counts.len(), model.len());
                prop_assert_eq!(offers.bytes, model.len());
                let mut queues = HashMap::<_, QueueOffers>::new();
                for (id, (in_flight, ..)) in &model {
                    let counts = queues.entry(queue(id / 256)).or_default();
                    counts.held += 1;
                    counts.taken += usize::from(*in_flight);
                    counts.discovered += usize::from(id % 2 == 1 && !in_flight);
                }
                prop_assert_eq!(&offers.queues, &queues);
                prop_assert_eq!(offers.homes.values().sum::<usize>(), model.len());
                for (id, (in_flight, expires, revision)) in &model {
                    let actual = &offers.retained[&(home.id, home.generation, key(*id))];
                    prop_assert_eq!(actual.in_flight, *in_flight);
                    prop_assert_eq!(actual.expires_at, origin + Duration::from_secs(*expires));
                    prop_assert_eq!(actual.revision, *revision);
                    prop_assert_eq!(offers.by_revision[&(key(*id), *revision)], (home.id, home.generation, key(*id)));
                    prop_assert_eq!(offers.key_counts[&key(*id)], 1);
                }
            }
        }
    }
}
