//! The same snapshot must reserve the same places on every controller.

use std::collections::{BTreeMap, HashMap, HashSet};

use proptest::prelude::*;
use time::{Duration, OffsetDateTime};
use tokeira_storage::{LastTake, MoveStage, SightingRow, TakeFailure, UpgradeRows};
use tokeira_types::{IncarnationId, ShardId, data_version::DATA_VERSION};
use tokio::time::Instant;
use uuid::Uuid;

use super::{Plan, Shards, UpgradeView};
use crate::{
    LiveMembership, RuntimeHeartbeat, RuntimeRegistration,
    placement::{LapseWatch, compute_desired_placement, lease_for_test},
};

const NOW: OffsetDateTime = OffsetDateTime::UNIX_EPOCH.saturating_add(Duration::DAY);

fn id(n: u128) -> IncarnationId {
    IncarnationId(Uuid::from_u128(n))
}

fn new(n: u128, places: u32) -> SightingRow {
    SightingRow {
        stream_open: true,
        node_id: id(n),
        data_version: DATA_VERSION,
        places_free: places,
        offers: vec![],
        stream: 1,
        last_take: LastTake::Served,
        endpoint: "node:1".into(),
        heard_at: NOW,
        heard_since: NOW,
    }
}

fn old(n: u128) -> SightingRow {
    SightingRow {
        data_version: Default::default(),
        stream: 0,
        ..new(n, 0)
    }
}

fn rows(nodes: Vec<SightingRow>) -> UpgradeRows {
    UpgradeRows {
        now: NOW,
        prepared: true,
        recorded: true,
        finished: false,
        claim: None,
        leases: vec![],
        sightings: nodes,
        failures: vec![],
    }
}

fn held(rows: &mut UpgradeRows, shard: u32, owner: u128) {
    let mut lease = lease_for_test(ShardId(shard), id(owner), "node:1");
    lease.lease_until = NOW + Duration::MINUTE;
    rows.leases.push(lease);
}

fn failed(rows: &mut UpgradeRows, shard: u32, node: u128, ago: i64) {
    rows.failures.push(TakeFailure {
        shard: ShardId(shard),
        node_id: id(node),
        failed_at: NOW - Duration::seconds(ago),
        error: "disk".into(),
    });
}

fn compute(rows: &UpgradeRows, count: u32, lapsed: &HashSet<ShardId>) -> Plan {
    super::compute(
        rows,
        &UpgradeView::new(rows, count),
        MoveStage::Moving,
        &Shards::new(&rows.leases, count, lapsed),
        false,
    )
}

fn plan(rows: &UpgradeRows, count: u32) -> Plan {
    compute(rows, count, &HashSet::new())
}

fn connections(rows: &UpgradeRows, keys: &[u32], side: u32) -> LiveMembership {
    let mut membership = LiveMembership::default();
    for row in &rows.sightings {
        let id = row.node_id;
        if keys[id.0.as_u128() as usize] % 2 != side {
            continue;
        }
        membership.register_node(
            RuntimeRegistration {
                node_id: id,
                host: "node".into(),
                port: 1,
                version: String::new(),
                build_id: String::new(),
                zone: None,
                data_version: row.data_version,
                stream: row.stream,
            },
            Instant::now(),
            None,
        );
        let mut beat = RuntimeHeartbeat::empty();
        beat.taking_bundles.clone_from(&row.offers);
        beat.last_take = row.last_take;
        membership.update_heartbeat(id, beat, MoveStage::Moving, &Default::default());
    }
    membership
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    // Splitting the ordered plan between controllers preserves every local action.
    #[test]
    fn two_controllers_get_one_plan(
        keys in prop::collection::vec(any::<u32>(), 32),
        places in 1..=10u32,
        lapse in any::<bool>(),
        open in any::<bool>(),
        untried in any::<bool>(),
    ) {
        let mut a = rows(vec![new(1, places), new(2, places), old(3), old(4)]);
        for s in 0..12 {
            held(&mut a, s, 3 + u128::from(s % 2));
        }
        let mut lapsed = HashSet::new();
        if lapse {
            lapsed.insert(ShardId(0));
            a.leases[0].owner_node_id = Some(id(1).to_string());
        }
        if open {
            let mut node = new(5, 0);
            node.last_take = LastTake::Failed;
            node.offers.push(ShardId(13));
            a.sightings.push(node);
        }
        if untried {
            let mut node = new(6, 10);
            node.last_take = LastTake::None;
            a.sightings.push(node);
        }
        let count = 13 + u32::from(open);
        let mut b = a.clone();
        b.sightings.sort_by_key(|r| keys[r.node_id.0.as_u128() as usize]);
        b.leases.sort_by_key(|l| keys[5 + l.bundle_id.0 as usize]);
        let first = compute(&a, count, &lapsed);
        let second = compute(&b, count, &lapsed);
        prop_assert_eq!(first.next.len(), (places as usize * 2 + usize::from(untried)).min(13));
        prop_assert!(!first.next.contains_key(&ShardId(13)));
        if lapse {
            prop_assert_ne!(first.next[&ShardId(0)], id(1));
        }
        prop_assert!(first.next.values().filter(|&&n| n == id(6)).count() <= 1);
        prop_assert_eq!(&first, &second);
        let mut asks = HashMap::new();
        let mut offers = BTreeMap::new();
        for (side, snapshot, shared) in [(0, &a, &first), (1, &b, &second)] {
            let local = compute_desired_placement(
                &connections(snapshot, &keys, side),
                &Shards::new(&snapshot.leases, count, &lapsed),
                MoveStage::Moving,
                &Default::default(),
                shared,
                &Default::default(),
                &Default::default(),
            );
            for (node, directive) in local.directives {
                if !directive.relinquish_bundles.is_empty() {
                    asks.insert(node, directive.relinquish_bundles);
                }
                for shard in directive.acquire_bundles {
                    prop_assert!(offers.insert(shard, node).is_none());
                }
            }
        }
        prop_assert_eq!(asks, first.asks);
        let mut free = BTreeMap::from([(ShardId(12), first.next[&ShardId(12)])]);
        if lapse {
            free.insert(ShardId(0), first.next[&ShardId(0)]);
        }
        prop_assert_eq!(offers, free);
        failed(&mut a, 12, 1, 1);
        failed(&mut a, 12, 2, 8);
        b.failures = a.failures.iter().rev().cloned().collect();
        prop_assert_eq!(compute(&a, count, &lapsed), compute(&b, count, &lapsed));
    }
}

#[test]
fn a_shard_on_its_way_takes_no_second_place() {
    let mut a = rows(vec![new(1, 0), new(2, 1)]);
    a.sightings[0].offers.push(ShardId(3));
    for s in [0, 1, 2, 4] {
        held(&mut a, s, 3);
    }
    assert_eq!(plan(&a, 6).next, BTreeMap::from([(ShardId(5), id(2))]));
    held(&mut a, 3, 1);
    // A lapse can predate the first observation of the debt, for
    // example just after a restart. Only the debt's own age counts.
    let mut shards = Shards::new(&a.leases, 6, &HashSet::from([ShardId(3)]));
    let shared = |shards: &Shards| {
        super::compute(
            &a,
            &UpgradeView::new(&a, 6),
            MoveStage::Moving,
            shards,
            false,
        )
    };
    assert!(!shared(&shards).next.contains_key(&ShardId(3)));
    shards.expired.insert((id(1), ShardId(3)));
    assert_eq!(shared(&shards).next, BTreeMap::from([(ShardId(3), id(2))]));
    a.sightings[1].offers.push(ShardId(3));
    assert!(
        !compute(&a, 6, &HashSet::from([ShardId(3)]))
            .next
            .contains_key(&ShardId(3))
    );
}

#[test]
fn a_lapsed_owner_can_take_a_shard_every_other_node_owes() {
    let shard = ShardId(0);
    let mut a = rows(vec![new(1, 1), new(2, 1)]);
    held(&mut a, 0, 1);
    a.leases[0].data_version = DATA_VERSION;
    a.sightings[1].offers.push(shard);
    let mut shards = Shards::new(&a.leases, 1, &HashSet::from([shard]));
    shards.expired.insert((id(2), shard));
    for failing in [false, true] {
        if failing {
            failed(&mut a, 0, 2, 8);
        }
        let plan = super::compute(
            &a,
            &UpgradeView::new(&a, 1),
            MoveStage::Moving,
            &shards,
            false,
        );
        assert_eq!(plan.next.get(&shard), Some(&id(1)));
    }
    a.sightings[0].offers.push(shard);
    shards.expired.insert((id(1), shard));
    let plan = super::compute(
        &a,
        &UpgradeView::new(&a, 1),
        MoveStage::Moving,
        &shards,
        false,
    );
    assert!(plan.next.is_empty());
}

#[test]
fn a_lapsed_owner_can_retry_when_every_other_node_is_full_or_draining() {
    let mut a = rows(vec![new(1, 1), new(2, 0)]);
    held(&mut a, 0, 1);
    a.leases[0].data_version = DATA_VERSION;
    let lapsed = HashSet::from([ShardId(0)]);
    for failing in [false, true] {
        if failing {
            failed(&mut a, 0, 2, 8);
        }
        assert_eq!(compute(&a, 1, &lapsed).next[&ShardId(0)], id(1));
        a.sightings[1].places_free = 1;
        assert_eq!(compute(&a, 1, &lapsed).next[&ShardId(0)], id(2));
        a.sightings[1].places_free = 0;
    }
}

#[test]
fn a_late_old_node_displaces_nobody() {
    let mut a = rows(vec![new(1, 1), old(3)]);
    a.sightings[1].heard_since -= Duration::SECOND;
    for s in 0..10 {
        held(&mut a, s, if s == 9 { 3 } else { 2 });
    }
    let first = plan(&a, 10);
    assert_eq!(first.asks, HashMap::from([(id(3), vec![ShardId(9)])]));
    a.sightings.push(old(2));
    assert_eq!(plan(&a, 10), first);
}

#[test]
fn an_unheard_owner_holds_no_place() {
    let mut a = rows(vec![old(3), new(1, 1), new(4, 10)]);
    a.sightings[2].heard_at -= Duration::seconds(11);
    held(&mut a, 0, 2);
    held(&mut a, 1, 3);
    held(&mut a, 2, 3);
    assert_eq!(plan(&a, 3).next, BTreeMap::from([(ShardId(1), id(1))]));
}

#[test]
fn failing_shards_come_after_free_ones() {
    let mut a = rows(vec![new(1, 1), old(3)]);
    failed(&mut a, 0, 2, 1);
    held(&mut a, 2, 3);
    assert_eq!(plan(&a, 3).next, BTreeMap::from([(ShardId(1), id(1))]));
    a.sightings[0].places_free = 10;
    assert!(plan(&a, 3).asks.is_empty());
}

#[test]
fn a_node_that_failed_a_shard_gets_it_last() {
    let mut a = rows(vec![new(1, 1), new(2, 1)]);
    failed(&mut a, 0, 1, 29);
    failed(&mut a, 0, 2, 31);
    assert_eq!(plan(&a, 1).next[&ShardId(0)], id(2));
    a.failures[1].failed_at = NOW - Duration::seconds(4);
    assert!(plan(&a, 1).next.is_empty());
    a.now += Duration::SECOND;
    a.failures[0].failed_at = NOW - Duration::seconds(20);
    assert_eq!(plan(&a, 1).next[&ShardId(0)], id(1));
}

#[test]
fn slow_failures_on_a_free_shard_leave_the_untried_node_first() {
    let mut a = rows(vec![new(1, 1), new(2, 1), new(3, 1)]);
    held(&mut a, 1, 3);
    assert_eq!(plan(&a, 2).next[&ShardId(0)], id(1));
    failed(&mut a, 0, 1, 0);
    assert_eq!(plan(&a, 2).next[&ShardId(0)], id(2));
    a.failures[0].failed_at -= Duration::seconds(31);
    failed(&mut a, 0, 2, 0);
    assert_eq!(plan(&a, 2).next[&ShardId(0)], id(3));
}

#[test]
fn a_node_without_a_take_is_asked_for_one_shard() {
    let mut a = rows(vec![new(1, 10), old(2)]);
    a.sightings[0].last_take = LastTake::None;
    for s in 0..3 {
        held(&mut a, s, 2);
    }
    assert_eq!(plan(&a, 3).asks[&id(2)], [ShardId(0)]);
    a.sightings[0].places_free = 9;
    assert!(plan(&a, 3).asks.is_empty());
    a.sightings[0].places_free = 10;
    a.leases.clear();
    assert_eq!(plan(&a, 12).next.len(), 10);
}

#[tokio::test(start_paused = true)]
async fn a_slow_clock_frees_nothing() {
    let mut a = rows(vec![new(1, 10), new(2, 10)]);
    held(&mut a, 0, 1);
    let mut watch = LapseWatch::default();
    for _ in 0..60 {
        a.now += Duration::SECOND;
        a.leases[0].lease_until = a.now - Duration::seconds(40);
        for row in &mut a.sightings {
            row.heard_at = a.now;
        }
        let lapsed = watch.observe(
            &a.leases,
            Instant::now(),
            Some(std::time::Duration::from_secs(10)),
        );
        assert!(compute(&a, 1, &lapsed).next.is_empty());
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
    }
}

#[test]
fn the_plan_names_no_new_owner_during_recording() {
    let a = rows(vec![old(3), new(1, 10)]);
    let shared = super::compute(
        &a,
        &UpgradeView::new(&a, 1),
        MoveStage::Recording,
        &Shards::new(&[], 1, &HashSet::new()),
        false,
    );
    assert!(shared.next.is_empty());
}

#[test]
fn a_changed_failure_time_counts_even_if_the_clock_went_back() {
    let mut watch = super::FailureWatch::default();
    let mut a = rows(vec![new(1, 1)]);
    failed(&mut a, 0, 1, 0);
    for ago in [0, 0, 5] {
        a.failures[0].failed_at = NOW - Duration::seconds(ago);
        let mut shards = Shards::new(&[], 1, &HashSet::new());
        watch.observe(&a, &mut shards, Instant::now());
        assert_eq!(shards.repeated.contains(&(id(1), ShardId(0))), ago != 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_local_retry_waits_from_the_last_failure_or_offer_and_keeps_failure_order() {
    let mut a = rows(vec![new(1, 1), new(2, 1), new(3, 1)]);
    failed(&mut a, 0, 1, 60);
    failed(&mut a, 0, 2, 10);
    let mut offers = super::OfferWatch::default();
    let mut failures = super::FailureWatch::default();
    let mut local_offer = |rows: &UpgradeRows, side| {
        let local = connections(rows, &[0, 0, 0, 1], side);
        let mut shards = Shards::new(&[], 1, &HashSet::new());
        let now = Instant::now();
        offers.observe(rows, &local, &mut shards, now);
        failures.observe(rows, &mut shards, now);
        let stage = MoveStage::Finished;
        let view = UpgradeView::new(rows, 1);
        let shared = super::compute(rows, &view, stage, &shards, false);
        compute_desired_placement(
            &local,
            &shards,
            stage,
            &[ShardId(0)].into(),
            &shared,
            &Default::default(),
            &Default::default(),
        )
        .directives
        .into_iter()
        .find_map(|(id, d)| (!d.acquire_bundles.is_empty()).then_some(id))
    };
    let advance = |seconds| tokio::time::advance(std::time::Duration::from_secs(seconds));
    assert_eq!(local_offer(&a, 0), None);
    advance(29).await;
    a.failures[0].failed_at = NOW;
    assert_eq!(local_offer(&a, 0), None);
    advance(29).await;
    assert_eq!(local_offer(&a, 0), None);
    a.sightings[2].offers.push(ShardId(0));
    assert_eq!(local_offer(&a, 0), None);
    a.sightings[2].offers.clear();
    assert_eq!(local_offer(&a, 0), None);
    advance(29).await;
    assert_eq!(local_offer(&a, 0), None);
    advance(1).await;
    assert_eq!(local_offer(&a, 0), None);
    assert_eq!(local_offer(&a, 1), Some(id(3)));
    advance(4).await;
    assert_eq!(local_offer(&a, 0), None);
    advance(1).await;
    assert_eq!(local_offer(&a, 0), Some(id(2)));
}

#[test]
fn once_the_owner_fails_each_candidate_gets_another_turn() {
    let shard = ShardId(0);
    for nodes in [2, 3] {
        let mut a = rows((1..=nodes).map(|n| new(n, 1)).collect());
        held(&mut a, 0, 1);
        a.leases[0].data_version = DATA_VERSION;
        let mut shards = Shards::new(&a.leases, 1, &HashSet::from([shard]));
        for n in 2..=nodes {
            failed(&mut a, 0, n, 40);
            shards.repeated.insert((id(n), shard));
        }
        for n in [1, 2, 3, 1, 2, 3, 1].into_iter().filter(|&n| n <= nodes) {
            let plan = super::compute(
                &a,
                &UpgradeView::new(&a, 1),
                MoveStage::Moving,
                &shards,
                false,
            );
            assert_eq!(plan.next.get(&shard), Some(&id(n)));
            a.failures.retain(|f| f.node_id != id(n));
            failed(&mut a, 0, n, 0);
            a.now += Duration::seconds(5);
            for r in &mut a.sightings {
                r.heard_at = a.now;
            }
            a.failures.last_mut().unwrap().failed_at = a.now - Duration::seconds(5);
        }
    }
}
