//! A pass publishes one immutable routing table for all subscribers. A
//! destination can precede its take, so a route never confers ownership.
//! The lease alone fences writes. Generations belong to individual streams.

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use time::Duration;
use tokeira_storage::{BundleLease, UpgradeRows};
use tokeira_types::{
    BundleOwner, IncarnationId, NodeEndpoint, ShardEpoch, ShardId, data_version::own_data_version,
};
use tokio::{sync::watch, time::Instant};

use super::{PlacementControllerState, PlacementMemory, STORE_TIMEOUT};
use crate::{
    LiveMembership, metrics,
    placement::{Directives, lease_route, places_on_current_nodes},
    plan::LIVE_CONTACT,
};

// Match UpgradeView's contact windows. An offer needs a recent capacity
// report, but a node without capacity can still receive a redirected call
// until it ceases to count as live.
const OFFER_CONTACT: Duration = Duration::seconds(10);

/// Keep the local observation time and the routes under one watch lock.
/// A new timestamp must never vouch for a different pass's table.
#[derive(Clone, Debug)]
pub(crate) struct Publication {
    pub(crate) accepted: Instant,
    pub(crate) table: Arc<Table>,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Table {
    pub(crate) bundles: HashMap<ShardId, BundleOwner>,
    pub(crate) nodes: HashMap<IncarnationId, NodeEndpoint>,
}

impl Table {
    fn insert(&mut self, shard: ShardId, owner: BundleOwner, endpoint: NodeEndpoint) {
        self.bundles.insert(shard, owner);
        self.nodes.insert(owner.node_id, endpoint);
    }
}

/// Refresh can see a release before the next pass. Keep the candidates
/// even for shards that still had an owner when the pass ran.
#[derive(Debug, Default)]
pub(super) struct NextOwners {
    targets: HashMap<ShardId, IncarnationId>,
    addresses: HashMap<IncarnationId, NodeEndpoint>,
    live: HashSet<IncarnationId>,
    least_loaded: Option<IncarnationId>,
    lapsed: HashMap<ShardId, BundleLease>,
}

impl NextOwners {
    fn from_pass(
        memory: &PlacementMemory,
        rows: &UpgradeRows,
        membership: &LiveMembership,
        directives: &Directives,
        table: &Table,
    ) -> Self {
        let mut next = Self::default();
        let mut loads = HashMap::<_, usize>::new();
        for owner in table.bundles.values() {
            *loads.entry(owner.node_id).or_default() += 1;
        }
        let current = places_on_current_nodes(memory.seen.stage);
        for row in crate::plan::placement_sightings(rows) {
            let Ok(endpoint) = row.endpoint.parse() else {
                continue;
            };
            let id = row.node_id;
            next.addresses.insert(id, endpoint);
            if row.heard_at >= rows.now - OFFER_CONTACT {
                for &s in &row.offers {
                    // Concurrent controllers can both offer an overdue shard.
                    // Break ties independently of the store's scan order.
                    let target = next.targets.entry(s).or_insert(id);
                    if id.0 < target.0 {
                        *target = id;
                    }
                }
            }
            if current
                && row.data_version >= own_data_version()
                && row.heard_at >= rows.now - LIVE_CONTACT
            {
                next.live.insert(id);
            }
        }
        if !current {
            // Older nodes take the free shards one at a time. Until its turn
            // a shard needs a route all the same. An older client takes a
            // shard without one for its own.
            next.live.extend(
                membership
                    .active_nodes()
                    .filter(|n| n.registration.data_version < own_data_version())
                    .map(|n| n.node_id),
            );
        }
        next.least_loaded = next
            .live
            .iter()
            .copied()
            .min_by_key(|id| (loads.get(id).copied().unwrap_or_default(), id.0));
        for (&s, &id) in &memory.last_plan.next {
            next.targets.entry(s).or_insert(id);
        }
        // Before recording, and during a local retry, a directive can
        // precede the first sighting. Only this controller can name its
        // destination from the live registration in that interval.
        for id in membership.active_node_ids_sorted() {
            let node = membership.get(id).expect("active node is registered");
            next.addresses.entry(id).or_insert_with(|| NodeEndpoint {
                host: node.registration.host.clone(),
                port: node.registration.port,
            });
            for s in node.stream.outstanding() {
                next.targets.entry(s).or_insert(id);
            }
            if !current && let (Some(s), _) = node.stream.older_offer() {
                next.targets.entry(s).or_insert(id);
            }
            if let Some(directive) = directives.directives.get(&id) {
                for &s in &directive.acquire_bundles {
                    next.targets.entry(s).or_insert(id);
                }
            }
        }
        next
    }

    fn route(
        &self,
        shard: ShardId,
        epoch: ShardEpoch,
        previous: Option<&Table>,
    ) -> Option<(BundleOwner, NodeEndpoint)> {
        // A change of load alone must not move a waiting route every pass.
        let prior = previous.and_then(|t| t.bundles.get(&shard));
        let node_id = self
            .targets
            .get(&shard)
            .copied()
            .filter(|id| self.addresses.contains_key(id))
            .or_else(|| prior.map(|o| o.node_id).filter(|id| self.live.contains(id)))
            .or(self.least_loaded)?;
        Some((
            BundleOwner { node_id, epoch },
            self.addresses[&node_id].clone(),
        ))
    }
}

impl PlacementControllerState {
    /// After two missed passes the third starts three intervals after
    /// the last good read. Give it a full store timeout to return, even
    /// when fast placement ticks are shorter than a blocked read.
    pub(crate) fn route_max_age(&self) -> std::time::Duration {
        self.normal
            .max(STORE_TIMEOUT)
            .saturating_mul(3)
            .saturating_add(STORE_TIMEOUT)
    }

    pub(super) fn publish_routes(
        &self,
        memory: &mut PlacementMemory,
        rows: &UpgradeRows,
        membership: &LiveMembership,
        directives: &Directives,
    ) {
        let previous = self.routes.borrow().as_ref().map(|p| p.table.clone());
        let prior = previous.as_deref();
        let mut table = Table::default();
        let mut free = HashMap::new();
        for row in &rows.leases {
            let s = row.bundle_id;
            if s.0 >= self.config.bundle_count {
                continue;
            }
            // free_since includes refused shards even on passes where
            // they are withheld from the allocator until the next tick.
            if memory.free_since.contains_key(&s) {
                free.insert(s, row);
            } else if let Some((owner, endpoint)) = lease_route(row) {
                table.insert(s, owner, endpoint);
            }
        }
        let mut next = NextOwners::from_pass(memory, rows, membership, directives, &table);
        for &s in memory.free_since.keys() {
            let row = free.get(&s).copied();
            if let Some(lease) = row.filter(|l| !l.is_free()) {
                next.lapsed.insert(s, lease.clone());
            }
            let epoch = row.map_or(ShardEpoch::ZERO, |l| l.epoch);
            if let Some((owner, endpoint)) = next.route(s, epoch, prior) {
                table.bundles.insert(s, owner);
                // A held lease supplies the authoritative address when
                // its node also has a pending take.
                table.nodes.entry(owner.node_id).or_insert(endpoint);
            }
        }
        memory.next_routes = next;
        if let Some(previous) = prior {
            // An older client treats a missing route as local. If there is
            // nobody to name, keep the entire last entry, including epoch.
            for (&s, &owner) in &previous.bundles {
                if let std::collections::hash_map::Entry::Vacant(entry) = table.bundles.entry(s) {
                    entry.insert(owner);
                    table
                        .nodes
                        .entry(owner.node_id)
                        .or_insert_with(|| previous.nodes[&owner.node_id].clone());
                }
            }
            if previous == &table {
                // A quiet fleet refreshes the deadline without waking every
                // reader on every pass. Only a subscriber waiting for an
                // expired table to recover needs a wake on identical routes.
                self.routes.send_if_modified(|slot| {
                    let publication = slot.as_mut().expect("previous table under placement lock");
                    let expired = publication.accepted.elapsed() >= self.route_max_age();
                    publication.accepted = Instant::now();
                    expired
                });
                return;
            }
        }
        metrics::set_routing_snapshot_size(table.bundles.len());
        metrics::record_bundle_ownership_churn(
            table
                .bundles
                .iter()
                .filter(|(s, o)| prior.and_then(|p| p.bundles.get(s)) != Some(*o))
                .count(),
        );
        self.routes.send_replace(Some(Publication {
            accepted: Instant::now(),
            table: Arc::new(table),
        }));
    }

    /// Subscribe before the wake so that even an immediate pass is visible.
    pub(crate) fn watch_routes(&self) -> watch::Receiver<Option<Publication>> {
        let rx = self.routes.subscribe();
        self.returned.notify_one();
        rx
    }

    /// The live read wins over an earlier lapse observation on any change
    /// to the row, including renewal at the same epoch.
    pub(crate) fn refresh_route(
        &self,
        shard: ShardId,
        lease: Option<&BundleLease>,
    ) -> Option<(BundleOwner, NodeEndpoint)> {
        let memory = self.memory.lock().expect("placement lock poisoned");
        let next = &memory.next_routes;
        if let Some(row) = lease
            && !row.is_free()
            && next.lapsed.get(&shard) != Some(row)
        {
            return lease_route(row);
        }
        let published = self.routes.borrow();
        let previous = published.as_ref().map(|p| p.table.as_ref());
        let epoch = lease.map_or(ShardEpoch::ZERO, |l| l.epoch);
        next.route(shard, epoch, previous).or_else(|| {
            let table = previous?;
            let node_id = table.bundles.get(&shard)?.node_id;
            Some((
                BundleOwner { node_id, epoch },
                table.nodes[&node_id].clone(),
            ))
        })
    }
}
