//! All controllers reserve places from the same ordered list of old owners.
//! A later arrival joins at the end, so it cannot displace a request already
//! sent. Giving up a shard promotes it to the front, among the free shards.
//! Offering it removes both the shard and its place in one commit. For example,
//! with shards 3 and 5 free and one place each on N1 and N2, N1's offer of 3
//! leaves N2's place for 5 even before the lease of 3 changes hands.
//!
//! Thus the requested prefix keeps its places through ordinary releases and
//! offers. Losing a node, draining it or failing a take can reduce capacity.
//! Controllers stop requesting more releases while a shard fails or waits too
//! long. The lease statement alone decides between competing offers.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use time::{Duration, OffsetDateTime};
use tokeira_storage::{BundleLease, LastTake, MoveStage, UpgradeRows, UpgradeView};
use tokeira_types::{IncarnationId, SHARDS_RECOVERED_AT_ONCE, ShardId};
use tokio::time::Instant;
use uuid::Uuid;

// If every candidate failed, bound retries to one per normal placement interval.
const RETRY_AFTER: Duration = Duration::seconds(5);

// Give the planned controller a full live-contact window to offer a
// failed shard. Fresh capacity alone cannot prove it can read the plan.
pub(crate) const LIVE_CONTACT: Duration = Duration::seconds(30);

type FailureTimes = HashMap<IncarnationId, OffsetDateTime>;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Plan {
    pub(crate) next: BTreeMap<ShardId, IncarnationId>,
    pub(crate) asks: HashMap<IncarnationId, Vec<ShardId>>,
    pub(crate) local_retries: HashMap<ShardId, FailureTimes>,
}

type Debt = (IncarnationId, ShardId);

// An offer holds its shard back for five seconds, however long the node
// keeps trying. Its place stays charged and the lease statement decides
// between competing offers.
pub(crate) const OFFER_LIMIT: std::time::Duration = std::time::Duration::from_secs(5);

// The extended window for an open old stream is only for finishing.
// Keep ordinary placement, routing and disconnected-node retention on
// the store's five-minute transaction window.
pub(crate) fn placement_sightings(
    rows: &UpgradeRows,
) -> impl Iterator<Item = &tokeira_storage::SightingRow> {
    rows.sightings
        .iter()
        .filter(|row| row.heard_at >= rows.now - Duration::minutes(5))
}

/// A take survives reconnection. Only its node and shard identify the
/// outstanding charge, even when a later stream reports it again.
#[derive(Debug, Default)]
pub(crate) struct OfferWatch(HashMap<Debt, Instant>);

impl OfferWatch {
    pub(crate) fn observe(
        &mut self,
        rows: &UpgradeRows,
        membership: &crate::LiveMembership,
        shards: &mut Shards,
        now: Instant,
    ) {
        // Local dispatch can precede a sighting refresh outside a move.
        // Count the same debt only once, whichever source saw it first.
        let stored =
            placement_sightings(rows).flat_map(|r| r.offers.iter().map(|&s| (r.node_id, s)));
        let local = membership
            .active_nodes()
            .flat_map(|n| n.stream.outstanding().into_iter().map(|s| (n.node_id, s)));
        // A disconnect and the next registration can both publish zero
        // places without listing the take. Preserve its age across that gap
        // without counting an absent offer as pending.
        let closed: HashSet<_> = placement_sightings(rows)
            .filter(|row| row.places_free == 0 && row.offers.is_empty())
            .map(|row| row.node_id)
            .collect();
        let mut current = HashMap::new();
        for key in stored.chain(local) {
            let since = self.0.get(&key).copied().unwrap_or(now);
            current.insert(key, since);
            if now.duration_since(since) >= OFFER_LIMIT {
                shards.expired.insert(key);
            } else {
                shards.pending.insert(key.1);
            }
        }
        for (&key, &since) in &self.0 {
            if closed.contains(&key.0) {
                current.insert(key, since);
            }
        }
        self.0 = current;
    }
}

/// The first timestamp distinguishes a repeat failure from repeated reads.
/// A change to the latest timestamp restarts the wait even on a third try.
#[derive(Debug, Default)]
pub(crate) struct FailureWatch {
    seen: HashMap<Debt, (OffsetDateTime, OffsetDateTime)>,
    unoffered_since: HashMap<ShardId, Instant>,
}

impl FailureWatch {
    pub(crate) fn observe(&mut self, rows: &UpgradeRows, shards: &mut Shards, now: Instant) {
        let mut current = HashMap::new();
        let mut waiting = HashMap::new();
        for failure in &rows.failures {
            let shard = failure.shard;
            let key = (failure.node_id, shard);
            let previous = self.seen.get(&key);
            let first = previous.map_or(failure.failed_at, |&(first, _)| first);
            // The store clock need not advance between distinct writes.
            // A backwards step also proves the row was replaced.
            if failure.failed_at != first {
                shards.repeated.insert(key);
            }
            current.insert(key, (first, failure.failed_at));
            // An offer, a take or a new failure on any node breaks the
            // wait. Compare store times only to identify a new failure.
            if shards.free.contains_key(&shard) && !shards.pending.contains(&shard) {
                let since = waiting
                    .entry(shard)
                    .or_insert_with(|| self.unoffered_since.get(&shard).copied().unwrap_or(now));
                if previous.is_none_or(|&(_, last)| last != failure.failed_at) {
                    *since = now;
                }
            }
        }
        for (&shard, &since) in &waiting {
            let waited = now.duration_since(since);
            if waited >= LIVE_CONTACT.unsigned_abs() {
                shards.retry_locally.insert(shard, waited);
            }
        }
        self.seen = current;
        self.unoffered_since = waiting;
    }
}

/// A lease expiry comes from the writer's clock. Only a full interval
/// without renewal on our own clock is a reason to offer an owned shard.
pub(crate) struct Shards {
    pub(crate) free: BTreeMap<ShardId, Option<IncarnationId>>,
    expired: HashSet<Debt>,
    repeated: HashSet<Debt>,
    retry_locally: HashMap<ShardId, std::time::Duration>,
    pub(crate) pending: HashSet<ShardId>,
    owners: HashMap<ShardId, IncarnationId>,
    counts: HashMap<IncarnationId, usize>,
}

impl Shards {
    /// Every node that an unexpired lease names, once.
    pub(crate) fn owners(&self) -> impl Iterator<Item = IncarnationId> {
        self.counts.keys().copied()
    }

    /// The number of shards whose unexpired lease names the node.
    pub(crate) fn held_by(&self, id: IncarnationId) -> usize {
        self.counts.get(&id).copied().unwrap_or_default()
    }

    pub(crate) fn new(leases: &[BundleLease], count: u32, lapsed: &HashSet<ShardId>) -> Self {
        let mut free = (0..count)
            .map(|s| (ShardId(s), None))
            .collect::<BTreeMap<_, _>>();
        let mut owners = HashMap::new();
        let mut counts = HashMap::new();
        for lease in leases
            .iter()
            .filter(|l| l.bundle_id.0 < count && !l.is_free())
        {
            let shard = lease.bundle_id;
            let owner = lease.owner_node_id.as_deref().and_then(|s| s.parse().ok());
            if lapsed.contains(&shard) {
                free.insert(shard, owner);
            } else {
                free.remove(&shard);
                if let Some(id) = owner {
                    owners.insert(shard, id);
                    *counts.entry(id).or_default() += 1;
                }
            }
        }
        Self {
            free,
            expired: HashSet::new(),
            repeated: HashSet::new(),
            retry_locally: HashMap::new(),
            pending: HashSet::new(),
            owners,
            counts,
        }
    }
}

#[derive(Default)]
struct Capacity {
    load: usize,
    free: usize,
    untried: bool,
    delayed: bool,
}

/// The ranking changes after each assignment. Keeping only nodes with
/// room in the index avoids scanning a full fleet for every missing lease.
#[derive(Default)]
pub(crate) struct Candidates {
    nodes: HashMap<IncarnationId, Capacity>,
    available: BTreeSet<(bool, usize, Uuid)>,
    owed: HashSet<(ShardId, IncarnationId)>,
    pending: HashSet<ShardId>,
}

impl Candidates {
    pub(crate) fn add(
        &mut self,
        shards: &Shards,
        id: IncarnationId,
        delayed: bool,
        free: usize,
        untried: bool,
        offers: impl IntoIterator<Item = ShardId>,
    ) {
        let mut load = shards.held_by(id);
        for shard in offers {
            // A lease can commit before recovery finishes. It still costs
            // a place, but contributes only one shard to the owner's load.
            load += usize::from(shards.owners.get(&shard) != Some(&id));
            self.owed.insert((shard, id));
            if !shards.expired.contains(&(id, shard)) {
                self.pending.insert(shard);
            }
        }
        self.nodes.insert(
            id,
            Capacity {
                load,
                free,
                untried,
                delayed,
            },
        );
        if free > 0 {
            self.available.insert((delayed, load, id.0));
        }
    }

    pub(crate) fn in_flight(&self, shard: ShardId) -> bool {
        self.pending.contains(&shard)
    }

    fn alternatives(
        &self,
        shard: ShardId,
        lapsed: Option<IncarnationId>,
    ) -> impl Iterator<Item = (usize, IncarnationId)> {
        self.available.iter().filter_map(move |&(_, load, uuid)| {
            let id = IncarnationId(uuid);
            (Some(id) != lapsed && !self.owed.contains(&(shard, id))).then_some((load, id))
        })
    }

    fn fallback(&self, shard: ShardId, lapsed: Option<IncarnationId>) -> Option<IncarnationId> {
        let id = lapsed?;
        let node = self.nodes.get(&id)?;
        (self.available.contains(&(node.delayed, node.load, id.0))
            && !self.owed.contains(&(shard, id)))
        .then_some(id)
    }

    pub(crate) fn first(
        &self,
        shard: ShardId,
        lapsed: Option<IncarnationId>,
    ) -> Option<IncarnationId> {
        self.alternatives(shard, lapsed)
            .next()
            .map(|(_, id)| id)
            .or_else(|| self.fallback(shard, lapsed))
    }

    pub(crate) fn take(&mut self, id: IncarnationId) -> bool {
        let Some(node) = self.nodes.get_mut(&id) else {
            return false;
        };
        if !self.available.remove(&(node.delayed, node.load, id.0)) {
            return false;
        }
        node.free -= 1;
        node.load += 1;
        if node.free > 0 {
            self.available.insert((node.delayed, node.load, id.0));
        }
        true
    }

    /// Rank the available nodes alike for the shared plan and a local retry.
    /// Local candidates need to give untried nodes on other controllers a turn.
    pub(crate) fn retry(
        &self,
        shard: ShardId,
        lapsed: Option<IncarnationId>,
        failed_at: &FailureTimes,
        shards: &Shards,
    ) -> Option<IncarnationId> {
        // Once the lapsed owner also fails it competes in the same queue.
        let lapsed = lapsed.filter(|id| !failed_at.contains_key(id));
        let mut oldest: Option<(OffsetDateTime, usize, Uuid)> = None;
        let fallback = self.fallback(shard, lapsed);
        for (load, id) in self.alternatives(shard, lapsed) {
            // One failed take earns a retry. A second must not keep a
            // recovered owner out forever.
            if fallback.is_some() && shards.repeated.contains(&(id, shard)) {
                continue;
            }
            let Some(&at) = failed_at.get(&id) else {
                return Some(id);
            };
            let key = (at, load, id.0);
            oldest = Some(oldest.map_or(key, |before| before.min(key)));
        }
        // After the shared plan times out, another controller may have an
        // untried node. Give it the ordinary retry interval before racing
        // it with a failed node and restarting the full wait on failure.
        if oldest.is_some()
            && shards
                .retry_locally
                .get(&shard)
                .is_some_and(|&waited| waited < (LIVE_CONTACT + RETRY_AFTER).unsigned_abs())
        {
            return None;
        }
        oldest.map(|(_, _, uuid)| IncarnationId(uuid)).or(fallback)
    }
}

/// The last failure of a shard starts its retry delay. Wake for the
/// first such delay to end, even if a regular tick misses it by a millisecond.
pub(crate) fn next_retry(
    view: &UpgradeView,
    shards: &Shards,
    now: OffsetDateTime,
) -> Option<std::time::Duration> {
    view.failing
        .iter()
        .filter(|f| shards.free.contains_key(&f.shard))
        .filter_map(|f| f.failures.iter().map(|failure| failure.failed_at).max())
        .map(|at| RETRY_AFTER - (now - at))
        .filter(|remaining| remaining.is_positive())
        .min()
        .and_then(|remaining| remaining.try_into().ok())
}

pub(crate) fn compute(
    rows: &UpgradeRows,
    view: &UpgradeView,
    stage: MoveStage,
    shards: &Shards,
    overdue: bool,
) -> Plan {
    let mut plan = Plan::default();
    if !crate::placement::places_on_current_nodes(stage) {
        return plan;
    }
    let mut places = Candidates::default();
    for row in placement_sightings(rows) {
        // UpgradeView applies the same ten-second cutoff to places and
        // outstanding offers, including a node with no places left.
        if let Some(&free) = view.places_free.get(&row.node_id.0) {
            places.add(
                shards,
                row.node_id,
                false,
                free as usize,
                row.last_take == LastTake::None,
                row.offers.iter().copied(),
            );
        }
    }
    for (&shard, &lapsed) in &shards.free {
        if view
            .failing
            .binary_search_by_key(&shard, |f| f.shard)
            .is_ok()
            || places.in_flight(shard)
        {
            continue;
        }
        if let Some(id) = places.first(shard, lapsed) {
            places.take(id);
            plan.next.insert(shard, id);
        }
    }
    for failure in &view.failing {
        let shard = failure.shard;
        let Some(&lapsed) = shards.free.get(&shard) else {
            continue;
        };
        if places.in_flight(shard) {
            continue;
        }
        // Keep every failure until service clears it. Two lightly loaded
        // nodes can each take long enough to fail that the other's failure
        // ages out, leaving a busier, untried node waiting forever.
        let times: FailureTimes = failure
            .failures
            .iter()
            .map(|f| (f.node_id, f.failed_at))
            .collect();
        if shards.retry_locally.contains_key(&shard) {
            plan.local_retries.insert(shard, times);
            continue;
        }
        // A failure on a node that has since left still starts the delay
        // for previously failed candidates. An untried one can start now.
        if let Some(id) = places.retry(shard, lapsed, &times, shards)
            && (!times.contains_key(&id) || times.values().all(|&at| at <= rows.now - RETRY_AFTER))
        {
            places.take(id);
            plan.next.insert(shard, id);
        }
    }
    if stage != MoveStage::Moving || overdue || !view.failing.is_empty() {
        return plan;
    }
    // Free shards were silent already. Only voluntary releases must wait
    // for a first recovery to prove the node can serve this store.
    places.available.retain(|&(_, _, uuid)| {
        let node = &places.nodes[&IncarnationId(uuid)];
        !node.untried || node.free == SHARDS_RECOVERED_AT_ONCE.get()
    });
    for waiting in &view.waiting {
        let shard = waiting.shard;
        if !waiting.heard || shards.free.contains_key(&shard) || places.in_flight(shard) {
            continue;
        }
        let Ok(owner) = waiting.owner.parse() else {
            continue;
        };
        let Some(id) = places.first(shard, None) else {
            break;
        };
        places.take(id);
        let node = &places.nodes[&id];
        if node.untried {
            places.available.remove(&(node.delayed, node.load, id.0));
        }
        plan.next.insert(shard, id);
        plan.asks.entry(owner).or_default().push(shard);
    }
    plan
}

#[cfg(test)]
mod tests;
