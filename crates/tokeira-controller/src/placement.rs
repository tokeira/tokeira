//! Placement offers a bundle when nobody owns it or its lease has lapsed.
//! The routing table uses the same lapse decision as the offers. A
//! route can anticipate a takeover, but only a lease authorizes writes.

use std::{
    collections::{BTreeSet, HashMap, HashSet},
    time::Duration as StdDuration,
};

use time::OffsetDateTime;
use tokeira_storage::{BundleLease, MoveStage};
use tokeira_types::{
    BundleOwner, IncarnationId, NodeEndpoint, ShardEpoch, ShardId, data_version::own_data_version,
};
use tokio::time::Instant;
use uuid::Uuid;

use crate::{
    membership::LiveMembership,
    plan::{self, Candidates, Shards},
};

/// Runtime placement directive for one membership stream.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DesiredPlacementDirective {
    pub(crate) acquire_bundles: Vec<ShardId>,
    pub(crate) relinquish_bundles: Vec<ShardId>,
}

/// A released row may retain a placeholder owner and no address. Only
/// interpret those columns together on a held lease.
pub(crate) fn lease_route(lease: &BundleLease) -> Option<(BundleOwner, NodeEndpoint)> {
    if lease.is_free() {
        return None;
    }
    let owner = lease.owner_node_id.as_deref()?;
    let Ok(node_id) = owner.parse() else {
        tracing::warn!(owner, "skipping lease with malformed owner incarnation id");
        return None;
    };
    let Some(endpoint) = lease.node_endpoint.as_deref().and_then(|e| e.parse().ok()) else {
        tracing::warn!(
            bundle = lease.bundle_id.0,
            "skipping lease with missing or malformed endpoint"
        );
        return None;
    };
    Some((
        BundleOwner {
            node_id,
            epoch: lease.epoch,
        },
        endpoint,
    ))
}

/// Which owned bundles' leases have lapsed, as one controller sees them.
///
/// The controller judges a lapse by watching, not by reading a clock: a lease
/// row it has listed unchanged, with an owner, for a whole lease duration has
/// gone unrenewed that long, so it has lapsed. The row was written before the
/// controller first listed it, so the lease's expiry has passed by then. This
/// never compares the controller's clock with the clock of the node that wrote
/// the expiry, so skew between hosts can't make the controller offer a lease
/// early; the price is up to one placement interval after the real lapse. A
/// live owner renews every second, so each listing finds its row changed.
///
/// A listing shows the rows as they stood when its query read them, and the
/// watch dates it by when it returned, so a slow listing can make the
/// controller offer a lease up to that listing's duration early. That costs a
/// retry, not safety: the takeover statement itself requires the lease to
/// have expired, so it is refused and the bundle is offered again at a later
/// step.
///
/// Watching is on tokio's clock, which a simulation drives. A controller that
/// restarts watches afresh, so it offers a lease that lapsed before it started
/// a lease duration after its first listing.
#[derive(Debug, Default)]
pub(crate) struct LapseWatch {
    /// Each owned bundle's row as last listed, and when the controller first
    /// listed that row unchanged.
    seen: HashMap<ShardId, (BundleLease, Instant)>,
}

impl LapseWatch {
    /// Record `leases`, listed before `now`, and return the bundles whose row
    /// has stood unchanged for `lease_duration`. A repository whose leases
    /// don't expire (`None`) lapses nothing.
    pub(crate) fn observe(
        &mut self,
        leases: &[BundleLease],
        now: Instant,
        lease_duration: Option<StdDuration>,
    ) -> HashSet<ShardId> {
        let mut seen = HashMap::with_capacity(leases.len());
        let mut lapsed = HashSet::new();
        // A released row names an owner that no node has. It is free already,
        // so there is no lapse to wait for.
        for lease in leases.iter().filter(|lease| !lease.is_free()) {
            // Any change to the row (a renewal's expiry, a new owner or epoch)
            // starts the watch again; only the row seen whole and unchanged
            // keeps the time it was first seen.
            let since = match self.seen.remove(&lease.bundle_id) {
                Some((previous, since)) if previous == *lease => since,
                _ => now,
            };
            if lease_duration
                .is_some_and(|duration| now.saturating_duration_since(since) >= duration)
            {
                lapsed.insert(lease.bundle_id);
            }
            seen.insert(lease.bundle_id, (lease.clone(), since));
        }
        self.seen = seen;
        lapsed
    }
}

#[derive(Debug, Default)]
pub(crate) struct Directives {
    pub(crate) directives: HashMap<IncarnationId, DesiredPlacementDirective>,
    pub(crate) unplaced: bool,
}

pub(crate) fn places_on_current_nodes(stage: MoveStage) -> bool {
    matches!(
        stage,
        MoveStage::Moving | MoveStage::AllMoved | MoveStage::Finished
    )
}

/// Only the two ends of a handover need a local stream. No local
/// connection can change which old owners the shared plan selects.
pub(crate) fn compute_desired_placement(
    membership: &LiveMembership,
    shards: &Shards,
    stage: MoveStage,
    failing: &BTreeSet<ShardId>,
    shared: &plan::Plan,
    overdue: &BTreeSet<ShardId>,
    reservations: &crate::service::Reservations,
) -> Directives {
    let mut plan = Directives::default();
    let mut places = Candidates::default();
    let mut old = Vec::new();
    let mut ready = Vec::new();
    let mut on_offer = BTreeSet::new();
    let mut unpublished = BTreeSet::new();
    for id in membership.active_node_ids_sorted() {
        let node = membership.get(id).expect("active node is registered");
        let desired = plan.directives.entry(id).or_default();
        if node.registration.data_version < own_data_version() {
            old.push(id);
            let (offered, unanswered) = node.stream.older_offer();
            on_offer.extend(offered);
            if let Some(misses) = unanswered
                && node
                    .directive_tx
                    .as_ref()
                    .is_none_or(|tx| tx.capacity() > 0 && !tx.is_closed())
            {
                ready.push((misses, id));
            }
            if let Some(asks) = shared.asks.get(&id) {
                desired.relinquish_bundles.clone_from(asks);
            }
        } else {
            let mut offers = Vec::new();
            let free = node.stream.capacity(stage, &mut offers, &mut unpublished);
            // A busy stream cannot send a second batch. Still count
            // earlier offers that did reach the node, even when it is
            // waiting to reserve a different shard.
            let free = if reservations.busy(id) { 0 } else { free };
            places.add(shards, id, reservations.delayed(id), free, false, offers);
        }
    }
    if !places_on_current_nodes(stage) {
        if old.is_empty() {
            plan.unplaced = !shards.free.is_empty();
            return plan;
        }
        // Counts can fall again before the first mark. A pending
        // new-node take keeps its original answer deadline even
        // while this pass is placing on older nodes.
        let mut free = shards.free.clone();
        free.retain(|shard, _| !shards.pending.contains(shard) && !on_offer.contains(shard));
        // A controller sees only its own nodes' offers, and two controllers
        // that offer the same shard cost one of the nodes its stream. Deal the
        // shards by number, as 0.9.1 does (crates/tokeira-controller/src/placement.rs:156
        // @ v0.9.1), but among all the nodes that the leases show.
        let mut fleet = shards
            .owners()
            .chain(old.iter().copied())
            .collect::<Vec<_>>();
        fleet.sort_by_key(|id| id.0);
        fleet.dedup();
        let dealt_to = |shard: ShardId| fleet[shard.0 as usize % fleet.len()];
        // Each node that can take a shard comes for one. When none of its own
        // is left it helps out, so a node that is busy for long leaves the
        // others more. Another controller's node gets its chance first. Then
        // take the last shard, because that node begins with the first.
        // The least loaded node can stay least loaded precisely because it
        // never takes the shard. Give its peers a turn after an unanswered
        // offer, but keep retrying even if every stream has missed one.
        ready.sort_by_key(|&(misses, id)| (misses, shards.held_by(id), id.0));
        for (_, id) in ready {
            let mut may_take = free
                .iter()
                .filter(|&(_, &lapsed)| old.len() == 1 || lapsed != Some(id))
                .map(|(&shard, _)| shard);
            let Some(shard) = may_take
                .clone()
                .find(|&shard| dealt_to(shard) == id)
                .or_else(|| {
                    may_take
                        .rfind(|shard| old.contains(&dealt_to(*shard)) || overdue.contains(shard))
                })
            else {
                continue;
            };
            free.remove(&shard);
            plan.directives
                .get_mut(&id)
                .expect("active owner")
                .acquire_bundles
                .push(shard);
        }
        return plan;
    }

    // An overdue shard may race a remote offer. Only a local offer
    // actually sent and still within its answer deadline blocks it.
    let healthy = shards.free.keys().filter(|s| !failing.contains(s));
    for &shard in healthy.chain(failing) {
        let Some(&lapsed) = shards.free.get(&shard) else {
            continue;
        };
        if unpublished.contains(&shard) || places.in_flight(shard) {
            continue;
        }
        let local =
            !failing.contains(&shard) && (stage != MoveStage::Moving || overdue.contains(&shard));
        let target = if let Some(times) = shared.local_retries.get(&shard) {
            // A full contact window without an offer also covers the
            // shorter retry delay. Only the lease decides competing takes.
            places.retry(shard, lapsed, times, shards)
        } else if local {
            places.first(shard, lapsed)
        } else {
            shared.next.get(&shard).copied()
        };
        if let Some(id) = target
            && places.take(id)
        {
            plan.directives
                .get_mut(&id)
                .expect("active candidate")
                .acquire_bundles
                .push(shard);
        } else if !failing.contains(&shard) {
            plan.unplaced = true;
        }
    }
    plan
}

pub fn lease_for_test(bundle_id: ShardId, node_id: IncarnationId, endpoint: &str) -> BundleLease {
    BundleLease {
        bundle_id,
        owner_node_id: Some(node_id.to_string()),
        epoch: ShardEpoch(1),
        lease_until: OffsetDateTime::now_utc(),
        data_version: Default::default(),
        node_endpoint: Some(endpoint.to_owned()),
    }
}

pub fn allocator_id_for_node(node_id: IncarnationId) -> Uuid {
    node_id.0
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use tokeira_types::data_version::DATA_VERSION;
    use tracing::{
        Event, Level, Metadata, Subscriber,
        span::{Attributes, Id, Record},
    };

    use super::*;
    use crate::membership::{RuntimeHeartbeat, RuntimeRegistration};

    #[test]
    fn snapshot_uses_parseable_dsql_lease_rows() {
        let node_id = IncarnationId::new();
        let lease = lease_for_test(ShardId(1), node_id, "127.0.0.1:7233");
        let (owner, endpoint) = lease_route(&lease).unwrap();
        assert_eq!(
            owner,
            BundleOwner {
                node_id,
                epoch: lease.epoch
            }
        );
        assert_eq!(endpoint.as_authority(), "127.0.0.1:7233");
    }

    #[test]
    fn malformed_lease_rows_are_skipped() {
        let mut lease = lease_for_test(ShardId(1), IncarnationId::new(), "127.0.0.1:7233");
        lease.owner_node_id = Some("not-a-uuid".into());
        assert!(lease_route(&lease).is_none());
    }

    struct DenyWarnings;

    impl Subscriber for DenyWarnings {
        fn enabled(&self, metadata: &Metadata<'_>) -> bool {
            *metadata.level() == Level::WARN
        }
        fn new_span(&self, _: &Attributes<'_>) -> Id {
            Id::from_u64(1)
        }
        fn record(&self, _: &Id, _: &Record<'_>) {}
        fn record_follows_from(&self, _: &Id, _: &Id) {}
        fn event(&self, event: &Event<'_>) {
            panic!("unexpected placement warning: {event:?}");
        }
        fn enter(&self, _: &Id) {}
        fn exit(&self, _: &Id) {}
    }

    fn released_lease() -> BundleLease {
        let mut lease = lease_for_test(ShardId(1), IncarnationId(Uuid::nil()), "127.0.0.1:7233");
        lease.lease_until = tokeira_storage::lease::FREE_SINCE;
        lease.data_version = tokeira_types::data_version::DATA_VERSION;
        lease.node_endpoint = None;
        lease
    }

    #[test]
    fn released_leases_produce_neither_a_route_nor_a_missing_endpoint_warning() {
        let mut retained_endpoint = released_lease();
        retained_endpoint.node_endpoint = Some("127.0.0.1:7233".into());
        tracing::subscriber::with_default(DenyWarnings, || {
            for lease in [released_lease(), retained_endpoint] {
                assert!(lease_route(&lease).is_none());
            }
        });
    }

    #[test]
    fn desired_placement_assigns_unowned_bundles_to_active_nodes() {
        let mut membership = LiveMembership::default();
        let node_id = IncarnationId::new();
        membership.register_node(
            RuntimeRegistration {
                node_id,
                host: "127.0.0.1".to_owned(),
                port: 7233,
                zone: None,
                version: "test".to_owned(),
                build_id: "test".to_owned(),
                data_version: DATA_VERSION,
                stream: 1,
            },
            Instant::now(),
            None,
        );
        hear(&mut membership, node_id);
        let directives = compute_desired_placement(
            &membership,
            &Shards::new(&[released_lease()], 2, &HashSet::new()),
            MoveStage::Finished,
            &BTreeSet::new(),
            &plan::Plan::default(),
            &BTreeSet::new(),
            &Default::default(),
        )
        .directives;
        assert_eq!(
            directives.get(&node_id).map(|d| d.acquire_bundles.clone()),
            Some(vec![ShardId(0), ShardId(1)])
        );
    }

    /// What each of `nodes`, all of an older release, is offered before the move.
    fn for_older_nodes(
        nodes: &[IncarnationId],
        shards: &Shards,
        overdue: &[ShardId],
    ) -> Vec<Vec<ShardId>> {
        let mut membership = LiveMembership::default();
        for &id in nodes {
            let older = RuntimeRegistration {
                data_version: Default::default(),
                stream: 0,
                ..registration(id)
            };
            membership.register_node(older, Instant::now(), None);
        }
        let mut directives = compute_desired_placement(
            &membership,
            shards,
            MoveStage::Waiting,
            &BTreeSet::new(),
            &plan::Plan::default(),
            &overdue.iter().copied().collect(),
            &Default::default(),
        )
        .directives;
        nodes
            .iter()
            .map(|id| directives.remove(id).unwrap().acquire_bundles)
            .collect()
    }

    #[test]
    fn a_lapsed_shard_goes_to_another_older_node_if_there_is_one() {
        let nodes = [1, 2].map(|n| IncarnationId(Uuid::from_u128(n)));
        for owner in nodes {
            let lease = lease_for_test(ShardId(0), owner, "127.0.0.1:7233");
            let shards = Shards::new(&[lease], 1, &HashSet::from([ShardId(0)]));
            let offers = for_older_nodes(&nodes, &shards, &[]);
            let expected = nodes.map(|id| {
                if id == owner {
                    vec![]
                } else {
                    vec![ShardId(0)]
                }
            });
            assert_eq!(offers, expected);
            assert_eq!(for_older_nodes(&[owner], &shards, &[]), [[ShardId(0)]]);
        }
    }

    #[test]
    fn the_older_node_with_fewer_shards_gets_the_only_free_one() {
        let nodes = [1, 2].map(|n| IncarnationId(Uuid::from_u128(n)));
        for (busy, other) in [(0, 1), (1, 0)] {
            let held = lease_for_test(ShardId(1), nodes[busy], "127.0.0.1:7233");
            let shards = Shards::new(&[held], 2, &HashSet::new());
            let offers = for_older_nodes(&nodes, &shards, &[]);
            assert_eq!(offers[busy], []);
            assert_eq!(offers[other], [ShardId(0)]);
        }
    }

    #[test]
    fn only_an_overdue_shard_of_another_controllers_older_node_is_taken() {
        let [here, there] = [1, 2].map(|n| IncarnationId(Uuid::from_u128(n)));
        let leases = [1, 2, 4].map(|s| lease_for_test(ShardId(s), there, "127.0.0.1:7233"));
        let mut shards = Shards::new(&leases, 6, &HashSet::new());
        for expected in [Some(0), None] {
            let offers = for_older_nodes(&[here], &shards, &[]);
            assert_eq!(offers, [Vec::from_iter(expected.map(ShardId))]);
            shards.free.remove(&ShardId(0));
        }
        let overdue = [3, 5].map(ShardId);
        assert_eq!(for_older_nodes(&[here], &shards, &overdue), [[ShardId(5)]]);
    }

    fn hear(membership: &mut LiveMembership, node_id: IncarnationId) {
        membership.update_heartbeat(
            node_id,
            RuntimeHeartbeat::empty(),
            MoveStage::Finished,
            &BTreeSet::new(),
        );
    }

    fn registration(node_id: IncarnationId) -> RuntimeRegistration {
        RuntimeRegistration {
            node_id,
            host: "127.0.0.1".to_owned(),
            port: 7233,
            zone: None,
            version: "test".to_owned(),
            build_id: "test".to_owned(),
            data_version: DATA_VERSION,
            stream: 1,
        }
    }

    /// One listed state of a bundle's lease row. A small alphabet, so that a
    /// sequence repeats a row often and changes it often.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Row {
        Absent,
        Unowned,
        Released,
        OwnedA,
        OwnedARenewed,
        OwnedBTakenOver,
    }

    fn lease_row(bundle: ShardId, row: Row) -> Option<BundleLease> {
        if row == Row::Released {
            return Some(BundleLease {
                bundle_id: bundle,
                ..released_lease()
            });
        }
        let base = OffsetDateTime::UNIX_EPOCH;
        let (owner, epoch, lease_until) = match row {
            Row::Absent | Row::Released => return None,
            Row::Unowned => (None, 2, base),
            Row::OwnedA => (Some("a"), 1, base + time::Duration::seconds(30)),
            Row::OwnedARenewed => (Some("a"), 1, base + time::Duration::seconds(31)),
            Row::OwnedBTakenOver => (Some("b"), 2, base + time::Duration::seconds(30)),
        };
        Some(BundleLease {
            bundle_id: bundle,
            owner_node_id: owner.map(str::to_owned),
            epoch: ShardEpoch(epoch),
            lease_until,
            data_version: Default::default(),
            node_endpoint: owner.map(|_| "127.0.0.1:7233".to_owned()),
        })
    }

    fn row() -> impl Strategy<Value = Row> {
        prop_oneof![
            Just(Row::Absent),
            Just(Row::Unowned),
            Just(Row::Released),
            Just(Row::OwnedA),
            Just(Row::OwnedARenewed),
            Just(Row::OwnedBTakenOver),
        ]
    }

    const WATCHED_BUNDLES: u32 = 3;

    proptest! {
        // Feature: controller-silent-node, Property 2: a bundle is lapsed exactly when its row has been listed, owned and unchanged, for at least a lease duration.
        #[test]
        fn a_bundle_is_lapsed_exactly_when_its_owned_row_stood_unchanged_for_a_lease_duration(
            lease_secs in proptest::option::of(1u64..=60),
            steps in proptest::collection::vec(
                (0u64..=20, proptest::collection::vec(row(), WATCHED_BUNDLES as usize)),
                1..30,
            ),
        ) {
            let lease_duration = lease_secs.map(StdDuration::from_secs);
            let start = Instant::now();
            let mut watch = LapseWatch::default();
            let mut elapsed = 0;
            let mut times = Vec::new();
            for (index, (advance, rows)) in steps.iter().enumerate() {
                elapsed += advance;
                times.push(elapsed);
                let leases = (0..WATCHED_BUNDLES)
                    .filter_map(|bundle| lease_row(ShardId(bundle), rows[bundle as usize]))
                    .collect::<Vec<_>>();
                let lapsed = watch.observe(
                    &leases,
                    start + StdDuration::from_secs(elapsed),
                    lease_duration,
                );
                for bundle in 0..WATCHED_BUNDLES {
                    let current = rows[bundle as usize];
                    let owned = matches!(
                        current,
                        Row::OwnedA | Row::OwnedARenewed | Row::OwnedBTakenOver
                    );
                    // The earliest listing of the unbroken run of identical
                    // listings that ends at this one.
                    let run_start = (0..=index)
                        .rev()
                        .take_while(|earlier| steps[*earlier].1[bundle as usize] == current)
                        .last()
                        .unwrap_or(index);
                    let stood_for = elapsed - times[run_start];
                    let expected = owned
                        && lease_secs.is_some_and(|duration| stood_for >= duration);
                    prop_assert_eq!(
                        lapsed.contains(&ShardId(bundle)),
                        expected,
                        "bundle {} at step {}",
                        bundle,
                        index
                    );
                }
            }
        }

        // Only unowned and lapsed bundles go to the least loaded eligible node.
        #[test]
        fn placement_offers_unowned_and_lapsed_bundles_to_the_least_loaded_nodes(
            node_states in proptest::collection::vec(0u8..4, 0..6),
            bundles in proptest::collection::vec((0u8..4, any::<prop::sample::Index>(), any::<bool>()), 0..64),
        ) {
            let mut membership = LiveMembership::default();
            let mut registered = Vec::new();
            let mut active = Vec::new();
            for state in &node_states {
                let node_id = IncarnationId::new();
                registered.push(node_id);
                membership.register_node(registration(node_id), Instant::now(), None);
                hear(&mut membership, node_id);
                match state {
                    0 => active.push(node_id),
                    1 => membership.mark_grace_period(node_id),
                    2 => membership.mark_unavailable(node_id),
                    _ => {
                        membership.mark_draining(node_id);
                    }
                }
            }
            active.sort_by_key(|id| id.0);
            // Owners are the registered nodes, in any state, or a node this
            // controller has never seen.
            let stranger = IncarnationId::new();
            let owner_of = |index: &prop::sample::Index| {
                if registered.is_empty() {
                    stranger
                } else {
                    let pick = index.index(registered.len() + 1);
                    registered.get(pick).copied().unwrap_or(stranger)
                }
            };
            let bundle_count = u32::try_from(bundles.len()).expect("few bundles");
            let mut leases = Vec::new();
            let mut lapsed = HashSet::new();
            let mut owners = HashMap::new();
            for (bundle, (kind, owner, is_lapsed)) in bundles.iter().enumerate() {
                let bundle = ShardId(u32::try_from(bundle).expect("few bundles"));
                match kind {
                    0 => {}
                    1 => leases.push(BundleLease {
                        bundle_id: bundle,
                        owner_node_id: None,
                        epoch: ShardEpoch(2),
                        lease_until: OffsetDateTime::UNIX_EPOCH,
                        data_version: Default::default(),
                        node_endpoint: None,
                    }),
                    2 => leases.push(BundleLease {
                        bundle_id: bundle,
                        ..released_lease()
                    }),
                    _ => {
                        let owner = owner_of(owner);
                        owners.insert(bundle, owner);
                        leases.push(lease_for_test(bundle, owner, "127.0.0.1:7233"));
                        if *is_lapsed {
                            lapsed.insert(bundle);
                        }
                    }
                }
            }

            let directives = compute_desired_placement(
                &membership,
                &Shards::new(&leases, bundle_count, &lapsed),
                MoveStage::Finished,
                &BTreeSet::new(),
                &plan::Plan::default(),
                &BTreeSet::new(),
                &Default::default(),
            ).directives;

            if active.is_empty() {
                prop_assert!(directives.is_empty());
                return Ok(());
            }
            prop_assert_eq!(
                directives.keys().copied().collect::<HashSet<_>>(),
                active.iter().copied().collect::<HashSet<_>>()
            );
            let mut expected = active
                .iter()
                .map(|node_id| (*node_id, Vec::new()))
                .collect::<HashMap<_, _>>();
            for bundle in (0..bundle_count).map(ShardId) {
                let owner = owners.get(&bundle);
                if owner.is_some() && !lapsed.contains(&bundle) {
                    continue;
                }
                let candidate = active.iter()
                    .filter(|&id| expected[id].len() < tokeira_types::SHARDS_RECOVERED_AT_ONCE.get())
                    .min_by_key(|&id| {
                        let held = owners.iter()
                            .filter(|(shard, node)| *node == id && !lapsed.contains(shard))
                            .count();
                        (Some(id) == owner, held + expected[id].len(), id.0)
                    });
                if let Some(id) = candidate {
                    expected.get_mut(id).expect("an active node").push(bundle);
                }
            }
            for (node_id, directive) in &directives {
                prop_assert_eq!(&directive.acquire_bundles, &expected[node_id]);
                prop_assert!(directive.relinquish_bundles.is_empty());
                if directive.acquire_bundles.iter().any(|bundle| owners.get(bundle) == Some(node_id)) {
                    prop_assert!(active.iter().all(|id| id == node_id
                        || expected[id].len() == tokeira_types::SHARDS_RECOVERED_AT_ONCE.get()));
                }
            }
        }

        // Feature: controller-silent-node, Property 4: with no lapsed lease, placement offers only the bundles nobody owns, as it did before lapses were watched.
        #[test]
        fn without_a_lapse_no_owned_bundle_is_offered(
            active_nodes in 1usize..5,
            rows in proptest::collection::vec(row(), 0..64),
        ) {
            let mut membership = LiveMembership::default();
            for _ in 0..active_nodes {
                let id = IncarnationId::new();
                membership.register_node(
                    registration(id),
                    Instant::now(),
                    None,
                );
                hear(&mut membership, id);
            }
            let bundle_count = u32::try_from(rows.len()).expect("few bundles");
            let leases = rows
                .iter()
                .enumerate()
                .filter_map(|(bundle, row)| {
                    lease_row(ShardId(u32::try_from(bundle).expect("few bundles")), *row)
                })
                .collect::<Vec<_>>();
            let owned = leases
                .iter()
                .filter(|lease| !lease.is_free())
                .map(|lease| lease.bundle_id)
                .collect::<HashSet<_>>();

            let offered = compute_desired_placement(
                &membership,
                &Shards::new(&leases,bundle_count,&HashSet::new()),
                MoveStage::Finished,
                &BTreeSet::new(),
                &plan::Plan::default(),
                &BTreeSet::new(),
                &Default::default(),
            )
            .directives.into_values()
            .flat_map(|directive| directive.acquire_bundles)
            .collect::<Vec<_>>();

            let mut sorted = offered.clone();
            sorted.sort_by_key(|bundle| bundle.0);
            sorted.dedup();
            prop_assert_eq!(sorted.len(), offered.len(), "a bundle offered twice");
            prop_assert_eq!(
                sorted,
                (0..bundle_count)
                    .map(ShardId)
                    .filter(|bundle| !owned.contains(bundle))
                    .take(active_nodes * tokeira_types::SHARDS_RECOVERED_AT_ONCE.get())
                    .collect::<Vec<_>>()
            );
        }
    }
}
