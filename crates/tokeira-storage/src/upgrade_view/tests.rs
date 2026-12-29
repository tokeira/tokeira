//! Placement depends only on the database snapshot and the controller's last observation.

use proptest::prelude::*;
use tokeira_types::{ShardEpoch, data_version::DATA_VERSION};

use super::*;
use crate::{
    ControlRepository, InMemoryStore,
    lease::{FAR_EXPIRY, FREE_SINCE},
};

const NOW: OffsetDateTime = time::macros::datetime!(2026-01-01 00:00 UTC);

#[test]
fn controller_windows_use_the_same_clock_as_the_store() {
    for (actual, seconds) in [
        (LIVE_FOR, 30),
        (CAPACITY_FOR, 10),
        (SETTLE_FOR, 30),
        (SIGHTING_WINDOW, 300),
        (OPEN_WINDOW, 1200),
        (CLOSED_WINDOW, 120),
    ] {
        assert_eq!(actual, Duration::seconds(seconds));
    }
    assert_eq!(CONTACT_MARGIN_MS, 500);
    assert_eq!(ERROR_CHARACTERS, 200);
    assert_eq!(crate::lease::RENEWAL_ANSWER.as_secs(), 4);
}

#[test]
fn failure_text_skips_nuls_before_counting_characters() {
    let failure = FailedTake {
        shard: ShardId(0),
        error: format!("\0{}\0éx", "a".repeat(199)),
    };
    assert_eq!(failure.stored_error(), format!("{}é", "a".repeat(199)));
}

fn node(n: u128) -> IncarnationId {
    IncarnationId(Uuid::from_u128(n))
}

fn lease(id: u32, owner: u128, marked: bool) -> BundleLease {
    BundleLease {
        bundle_id: ShardId(id),
        owner_node_id: Some(node(owner).to_string()),
        epoch: ShardEpoch(1),
        lease_until: FAR_EXPIRY,
        node_endpoint: None,
        data_version: if marked { DATA_VERSION } else { DataVersion(0) },
    }
}

fn sighting(id: u128, new: bool, age: i64) -> SightingRow {
    SightingRow {
        node_id: node(id),
        data_version: if new { DATA_VERSION } else { DataVersion(0) },
        stream: 0,
        stream_open: false,
        endpoint: String::new(),
        places_free: 3,
        offers: vec![],
        last_take: LastTake::None,
        heard_at: NOW - Duration::seconds(age),
        heard_since: NOW - Duration::minutes(1),
    }
}

fn rows() -> UpgradeRows {
    UpgradeRows {
        prepared: true,
        ..UpgradeRows::unprepared(NOW, vec![])
    }
}

fn view(old: u32, new: u32) -> UpgradeView {
    let mut view = UpgradeView::new(&rows(), 2);
    view.old_nodes = old;
    view.new_nodes = new;
    view
}

#[test]
fn hearing_and_capacity_use_different_inclusive_windows() {
    for age in [9, 10, 11, 29, 30, 31] {
        let mut rows = rows();
        rows.sightings = vec![sighting(1, false, age), sighting(2, true, age)];
        rows.sightings[1].data_version = DataVersion(DATA_VERSION.0 + 1);
        let v = UpgradeView::new(&rows, 1);
        assert_eq!(
            (v.old_nodes, v.new_nodes),
            (u32::from(age <= 30), u32::from(age <= 30))
        );
        assert_eq!(
            v.places_free.get(&node(2).0).copied(),
            (age <= 10).then_some(3)
        );
        assert!(!v.places_free.contains_key(&node(1).0));
        assert_eq!(v.old_node_heard, Some(NOW - Duration::seconds(age)));
        rows.leases.push(lease(0, 1, false));
        let v = UpgradeView::new(&rows, 1);
        assert_eq!(v.old_nodes, 1);
        assert_eq!(v.waiting[0].heard, age <= 30);
    }
}

#[test]
fn waiting_follows_continuous_contact_then_node_then_shard() {
    let mut rows = rows();
    rows.leases = vec![
        lease(4, 2, false),
        lease(3, 3, false),
        lease(1, 2, false),
        lease(0, 4, false),
        lease(2, 1, false),
    ];
    rows.sightings = vec![
        sighting(3, false, 15),
        sighting(1, false, 1),
        sighting(2, false, 5),
    ];
    rows.sightings[0].heard_since -= Duration::MINUTE;
    let v = UpgradeView::new(&rows, 5);
    assert_eq!(
        v.waiting
            .iter()
            .map(|w| (w.shard.0, w.heard))
            .collect::<Vec<_>>(),
        [(3, true), (2, true), (1, true), (4, true), (0, false)]
    );
    assert_eq!(v.old_nodes, 4);
    assert_eq!(v.old_node_heard, Some(NOW - Duration::SECOND));
}

#[test]
fn a_mark_survives_release_and_expiry_and_leadership_is_separate() {
    let mut rows = rows();
    rows.leases = vec![
        lease(0, 1, true),
        lease(2, 1, true),
        lease(3, 2, false),
        lease(4, 1, true),
        lease(5, 3, false),
    ];
    rows.leases[0].lease_until = FREE_SINCE;
    rows.leases[1].lease_until = NOW;
    rows.leases[2].lease_until = NOW - Duration::SECOND;
    rows.leases[3].data_version = DataVersion(DATA_VERSION.0 + 1);
    rows.leases[4].owner_node_id = None;
    let v = UpgradeView::new(&rows, 6);
    assert_eq!(v.moved, 3);
    assert_eq!(v.free, [0, 1, 2, 3, 5].map(ShardId));
    assert!(v.waiting.is_empty());
    assert_eq!(v.old_nodes, 0);
    rows.leases.push(lease(AUTOSCALER_LEASE_BUNDLE.0, 8, true));
    assert_eq!(v, UpgradeView::new(&rows, 6));
}

#[test]
fn both_pairs_require_capacity_settling_service_and_old_node_silence() {
    for old in [DataVersion(0), DATA_VERSION] {
        let new = DataVersion(old.0 + 1);
        let mut rows = rows();
        let mut lease = lease(0, 1, false);
        lease.data_version = old;
        rows.leases.push(lease);
        let mut previous = sighting(1, false, 0);
        previous.data_version = old;
        rows.sightings.push(previous);
        let observe = |rows: &UpgradeRows| UpgradeView::for_version(rows, 1, new);
        let mut seen = StageSeen {
            stage: MoveStage::Waiting,
            old_nodes: 1,
        };
        assert_eq!(stage(&observe(&rows), &seen, NOW), MoveStage::Waiting);
        let mut candidate = sighting(2, true, 0);
        candidate.data_version = new;
        rows.sightings.push(candidate);
        seen.stage = stage(&observe(&rows), &seen, NOW);
        assert_eq!(seen.stage, MoveStage::Settling { since: NOW });
        for seconds in [29, 30] {
            let expected = if seconds == 30 {
                MoveStage::Recording
            } else {
                seen.stage
            };
            assert_eq!(
                stage(&observe(&rows), &seen, NOW + Duration::seconds(seconds)),
                expected
            );
        }
        rows.recorded = true;
        assert_eq!(stage(&observe(&rows), &seen, NOW), MoveStage::Moving);
        assert_eq!(finish_wait(&observe(&rows), NOW), Some(FinishWait::Shards));
        rows.leases[0].data_version = new;
        rows.leases[0].owner_node_id = Some(node(2).to_string());
        let moved = observe(&rows);
        assert_eq!(stage(&moved, &seen, NOW), MoveStage::AllMoved);
        assert_eq!(
            finish_wait(&moved, NOW + Duration::seconds(119)),
            Some(FinishWait::OldNode { heard: NOW })
        );
        assert_eq!(finish_wait(&moved, NOW + Duration::seconds(120)), None);
        rows.finished = true;
        assert_eq!(stage(&observe(&rows), &seen, NOW), MoveStage::Finished);
    }
}

#[test]
fn earlier_marks_still_count_as_old_owners() {
    let mut rows = rows();
    rows.leases = vec![lease(0, 1, true), lease(1, 2, true), lease(2, 3, true)];
    let next = DataVersion(DATA_VERSION.0 + 1);
    rows.leases[1].data_version = next;
    rows.leases[2].data_version = DataVersion(next.0 + 1);
    for lease in &rows.leases {
        rows.failures.push(TakeFailure {
            shard: lease.bundle_id,
            node_id: node(4),
            failed_at: NOW,
            error: "failed".into(),
        });
    }
    let v = UpgradeView::for_version(&rows, 3, next);
    assert_eq!((v.moved, v.old_nodes), (2, 1));
    assert_eq!(v.waiting.len(), 1);
    assert_eq!(v.waiting[0].shard, ShardId(0));
    assert_eq!(
        v.failing.iter().map(|f| f.shard.0).collect::<Vec<_>>(),
        [1, 2]
    );

    rows.leases[0].lease_until = NOW;
    let v = UpgradeView::for_version(&rows, 3, next);
    assert_eq!((v.moved, v.old_nodes), (2, 0));
    assert!(v.waiting.is_empty());
    assert_eq!(v.free, [ShardId(0)]);
    assert_eq!(v.failing.len(), 3);
}

#[test]
fn only_an_unexpired_old_holder_hides_failures() {
    let mut rows = rows();
    rows.leases = vec![lease(0, 3, false), lease(1, 4, true), lease(2, 3, false)];
    rows.leases[2].lease_until = NOW;
    for (id, owner) in [(2, 9), (1, 8), (0, 7), (1, 6), (3, 5)] {
        rows.failures.push(TakeFailure {
            shard: ShardId(id),
            node_id: node(owner),
            failed_at: NOW,
            error: "failure".into(),
        });
    }
    let v = UpgradeView::new(&rows, 4);
    assert_eq!(
        v.failing.iter().map(|f| f.shard.0).collect::<Vec<_>>(),
        [1, 2, 3]
    );
    assert_eq!(
        v.failing[0]
            .failures
            .iter()
            .map(|f| f.node_id)
            .collect::<Vec<_>>(),
        [node(6), node(8)]
    );
}

#[tokio::test]
async fn a_store_this_release_created_is_finished() {
    let store = InMemoryStore::default();
    let rows = store.upgrade_rows().await.unwrap();
    assert!(rows.recorded);
    assert_eq!(
        stage(&UpgradeView::new(&rows, 2), &StageSeen::default(), rows.now),
        MoveStage::Finished
    );
}

#[test]
fn a_store_without_the_tables_waits() {
    let rows = UpgradeRows::unprepared(NOW, vec![lease(0, 1, false)]);
    assert!(!rows.recorded);
    assert_eq!(
        stage(&UpgradeView::new(&rows, 1), &StageSeen::default(), NOW),
        MoveStage::Waiting
    );
}

#[test]
fn nobody_alive_waits() {
    assert_eq!(
        stage(&view(0, 0), &StageSeen::default(), NOW),
        MoveStage::Waiting
    );
}

#[test]
fn without_an_old_node_nothing_waits_for_the_recording() {
    assert_eq!(
        stage(&view(0, 1), &StageSeen::default(), NOW),
        MoveStage::Moving
    );
}

#[test]
fn an_old_node_that_comes_back_settles_again() {
    let before = StageSeen {
        stage: stage(&view(0, 1), &StageSeen::default(), NOW),
        old_nodes: 0,
    };
    assert_eq!(
        stage(&view(1, 1), &before, NOW),
        MoveStage::Settling { since: NOW }
    );
}

#[test]
fn settling_ends_in_recording_while_nothing_is_recorded() {
    let start = stage(&view(2, 2), &StageSeen::default(), NOW);
    assert_eq!(start, MoveStage::Settling { since: NOW });
    let before = StageSeen {
        stage: start,
        old_nodes: 2,
    };
    assert_eq!(stage(&view(1, 2), &before, NOW), MoveStage::Recording);
    for age in [29, 30, 31] {
        assert_eq!(
            stage(&view(2, 2), &before, NOW + Duration::seconds(age)),
            if age < 30 {
                start
            } else {
                MoveStage::Recording
            }
        );
    }
    let recording = StageSeen {
        stage: MoveStage::Recording,
        old_nodes: 2,
    };
    assert_eq!(stage(&view(2, 2), &recording, NOW), MoveStage::Recording);
    assert_eq!(stage(&view(2, 1), &recording, NOW), MoveStage::Waiting);
}

#[test]
fn a_recorded_store_moves_without_settling() {
    let mut rows = rows();
    rows.recorded = true;
    rows.sightings = vec![sighting(1, false, 0), sighting(2, true, 0)];
    let v = UpgradeView::new(&rows, 2);
    assert!(v.recorded);
    assert_eq!(stage(&v, &StageSeen::default(), NOW), MoveStage::Moving);
}

#[cfg(feature = "dsql")]
#[test]
fn each_data_version_has_its_own_first_migration() {
    // Each entry is the last migration of the preceding data version.
    let previous_targets = [crate::dsql::MINIMUM_SERVED_VERSION, 155];
    let target = crate::dsql::MigrationRunner::compatibility_contract().target_version;
    assert_eq!(previous_targets.len(), DATA_VERSION.0 as usize);
    assert!(previous_targets.is_sorted_by(|a, b| a < b));
    assert!(target > *previous_targets.last().unwrap());
    // A store that records this data version never records a later migration of
    // the same one. So once a release has this data version, a new migration
    // needs the next: add this number to the list above and raise the version.
    assert_eq!(target, 165);
}

fn holder() -> ClaimHolder {
    ClaimHolder {
        claim_name: "owner",
        owner_id: "process".into(),
        expires_at: NOW,
        wait_until: NOW + Duration::MINUTE,
    }
}

#[test]
fn a_held_claim_does_not_undo_a_mark_or_the_finish() {
    let mut v = view(0, 1);
    v.claim = Some(holder());
    assert_eq!(stage(&v, &StageSeen::default(), NOW), MoveStage::Waiting);
    v.moved = 1;
    assert_eq!(stage(&v, &StageSeen::default(), NOW), MoveStage::Moving);
    v.moved = 2;
    assert_eq!(stage(&v, &StageSeen::default(), NOW), MoveStage::AllMoved);
    v.finished = true;
    assert_eq!(stage(&v, &StageSeen::default(), NOW), MoveStage::Finished);
}

#[test]
fn after_the_recording_the_counts_and_a_claim_still_wait() {
    let before = StageSeen {
        stage: MoveStage::Moving,
        old_nodes: 2,
    };
    for (old, new, claim) in [(2, 1, false), (0, 0, false), (2, 2, true)] {
        let mut v = view(old, new);
        v.recorded = true;
        v.claim = claim.then(holder);
        assert_eq!(stage(&v, &before, NOW), MoveStage::Waiting);
        v.moved = 1;
        assert_eq!(stage(&v, &before, NOW), MoveStage::Moving);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    // With old nodes present, recording must precede movement and a mark makes it irreversible.
    #[test]
    fn marks_only_move_forward(
        record_at in 0usize..40,
        steps in prop::collection::vec(
            (0u32..5, 0u32..5, any::<bool>(), any::<bool>(), any::<bool>()), 1..80
        )
    ) {
        let mut before = StageSeen::default();
        let mut moved = 0;
        let mut now = NOW;
        for (index, (old, new, mark, claimed, finished)) in steps.into_iter().enumerate() {
            let mut v = view(old, new);
            v.recorded = index >= record_at;
            moved = (moved + u32::from(v.recorded && mark)).min(v.shards);
            v.moved = moved;
            v.claim = claimed.then(holder);
            v.finished = moved == v.shards && finished;
            let next = stage(&v, &before, now);
            if moved > 0 {
                prop_assert!(matches!(next, MoveStage::Moving | MoveStage::AllMoved | MoveStage::Finished));
            } else if old > 0 && !v.recorded {
                prop_assert_ne!(next, MoveStage::Moving);
            }
            before = StageSeen { stage: next, old_nodes: old };
            now += SETTLE_FOR;
        }
    }
}

#[test]
fn a_newer_closed_contact_cannot_hide_an_open_old_node() {
    let mut rows = rows();
    rows.leases.push(lease(0, 1, true));
    for age in [119, 120, 301, 1199, 1200] {
        let mut open = sighting(2, false, age);
        open.stream_open = true;
        let closed = sighting(3, false, 120);
        rows.sightings = vec![open.clone(), closed.clone()];
        for _ in 0..2 {
            let view = UpgradeView::new(&rows, 1);
            assert_eq!(view.old_nodes, 0);
            assert_eq!(
                view.old_node_heard,
                Some(closed.heard_at.max(open.heard_at))
            );
            assert_eq!(
                stage(&view, &StageSeen::default(), NOW),
                MoveStage::AllMoved
            );
            assert_eq!(
                finish_wait(&view, NOW),
                (age < 1200).then_some(FinishWait::OldNode {
                    heard: open.heard_at
                })
            );
            rows.sightings.reverse();
        }
    }
}

#[test]
fn a_closed_old_node_holds_the_finish_back_for_two_minutes() {
    let mut rows = rows();
    rows.leases.push(lease(0, 1, true));
    for age in [119, 120] {
        rows.sightings = vec![sighting(2, false, age)];
        assert_eq!(
            finish_wait(&UpgradeView::new(&rows, 1), NOW),
            (age < 120).then_some(FinishWait::OldNode {
                heard: rows.sightings[0].heard_at
            })
        );
    }
}

#[test]
fn a_failing_shard_a_free_shard_and_a_claim_hold_it_back() {
    let mut rows = rows();
    let wait = |rows: &UpgradeRows| finish_wait(&UpgradeView::new(rows, 1), NOW);
    rows.leases.push(lease(0, 1, false));
    assert_eq!(wait(&rows), Some(FinishWait::Shards));
    rows.leases[0].data_version = DATA_VERSION;
    rows.leases[0].lease_until = FREE_SINCE;
    assert_eq!(wait(&rows), Some(FinishWait::Shards));
    rows.leases[0].lease_until = FAR_EXPIRY;
    rows.failures.push(TakeFailure {
        shard: ShardId(0),
        node_id: node(2),
        error: "disk".into(),
        failed_at: NOW,
    });
    assert_eq!(wait(&rows), Some(FinishWait::Shards));
    rows.failures.clear();
    rows.claim = Some(ClaimHolder {
        claim_name: "standalone",
        owner_id: "writer".into(),
        expires_at: NOW,
        wait_until: NOW + Duration::minutes(5),
    });
    assert_eq!(wait(&rows), rows.claim.clone().map(FinishWait::Claim));
}

#[test]
fn only_the_live_owners_open_offer_delays_the_finish() {
    let mut rows = rows();
    rows.leases.push(lease(0, 1, true));
    for (owner, age, wait) in [(1, 30, true), (1, 31, false), (2, 0, false)] {
        let mut row = sighting(owner, true, age);
        row.offers.push(ShardId(0));
        rows.sightings = vec![row];
        let view = UpgradeView::new(&rows, 1);
        assert_eq!(
            finish_wait(&view, NOW),
            wait.then_some(FinishWait::Recovering)
        );
        assert_eq!(
            view.recovering.get(&ShardId(0)).copied(),
            wait.then_some(node(1))
        );
    }
}
