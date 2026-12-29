//! Restore the physical section written by Tokeira 0.9.1 without running a conversion.

use time::{Duration, OffsetDateTime};
use tokeira_kernel::{TimerOp, TimerState};
use tokeira_types::{RunKey, ShardId};
use uuid::Uuid;

use super::{projection_accumulator_tests::fresh_transition, *};
use crate::PlacementPhase;

async fn seed(
    store: &InMemoryStore,
    index: u32,
    hot_misplaced: bool,
    timer_misplaced: bool,
) -> RunKey {
    let mut transition = fresh_transition(RunKey::new());
    transition.next_state.workflow_id.0 = format!("placement-{index}");
    let home = tokeira_types::execution_home_bundle(
        transition.next_state.namespace_id.0.as_bytes(),
        transition.next_state.workflow_id.0.as_bytes(),
        8,
    );
    let key = RunKey(Uuid::from_u128(
        u128::from(index) * 8 + u128::from((home.0 + 1) % 8),
    ));
    transition.next_state.run_key = key;
    let timer = TimerState {
        started_event_id: 1,
        timer_id: "kept-timer".into(),
        fire_at: OffsetDateTime::UNIX_EPOCH + Duration::days(10),
    };
    transition
        .next_state
        .timers
        .insert(timer.timer_id.clone(), timer.clone());
    transition.timer_ops.push(TimerOp::Upsert(timer.clone()));
    store
        .commit_transition(key, transition, WriteFence::Unfenced)
        .await
        .unwrap();
    let mut inner = store.inner.lock().await;
    let legacy = ShardId((key.0.as_u128() as u32) % 8);
    if hot_misplaced {
        inner.run_shard_map.insert(key, legacy);
    }
    if timer_misplaced {
        let value = inner
            .timer_bucket
            .remove(&timer_position(key, home, &timer))
            .unwrap();
        inner
            .timer_bucket
            .insert(timer_position(key, legacy, &timer), value);
    }
    inner.workflow_dispatch.remove(&key);
    key
}

async fn snapshot(store: &InMemoryStore, phase: Option<PlacementPhase>) -> Vec<u8> {
    let state = store.inner.lock().await;
    let doc = SnapshotDocV8Write::capture(&state);
    let mut bytes = postcard::to_allocvec(&(SNAPSHOT_V8, doc)).unwrap();
    let section = PlacementSnapshot {
        progress: phase.map(|phase| PlacementProgress {
            phase,
            ..Default::default()
        }),
        columns: Default::default(),
        timers: state
            .timer_bucket
            .iter()
            .map(|(key, timer)| (key.clone(), timer.clone()))
            .collect(),
    };
    let prior = snapshot_extension(&state, SNAPSHOT_V8).unwrap();
    let mut sections = if prior.is_empty() {
        vec![]
    } else {
        decode_extension(SNAPSHOT_EXTENSION_MAGIC, &prior).unwrap()
    };
    sections.push(ExtensionSection {
        tag: PLACEMENT_SECTION,
        payload: postcard::to_allocvec(&section).unwrap(),
    });
    bytes.extend(encode_extension(SNAPSHOT_EXTENSION_MAGIC, &sections).unwrap());
    bytes
}

#[tokio::test]
async fn snapshot_accepts_only_finished_placement_and_omits_the_section_on_write() {
    let store = InMemoryStore::with_shard_count(8);
    seed(&store, 1, false, false).await;
    let bytes = snapshot(&store, Some(PlacementPhase::Complete)).await;
    let restored = InMemoryStore::from_snapshot(&bytes).unwrap();
    assert_eq!(
        restored.snapshot().await.unwrap(),
        store.snapshot().await.unwrap()
    );
    for phase in [PlacementPhase::Hot(None), PlacementPhase::Timers(None)] {
        assert!(matches!(
            InMemoryStore::from_snapshot(&snapshot(&store, Some(phase)).await),
            Err(SnapshotError::UnfinishedConversion)
        ));
    }
}

#[tokio::test]
async fn snapshot_refuses_misplaced_runs_and_timers() {
    for (run, timer) in [(true, false), (false, true)] {
        let store = InMemoryStore::with_shard_count(8);
        seed(&store, 1, run, timer).await;
        let bytes = snapshot(&store, Some(PlacementPhase::Complete)).await;
        let error = InMemoryStore::from_snapshot(&bytes).unwrap_err();
        assert!(matches!(error, SnapshotError::UnfinishedConversion));
        assert!(error.to_string().contains("0.9.1"));
    }
}

#[tokio::test]
async fn snapshot_refuses_legacy_runs() {
    let store = InMemoryStore::with_shard_count(8);
    let key = seed(&store, 1, false, false).await;
    let mut doc = SnapshotDocV8Write::capture(&*store.inner.lock().await);
    doc.legacy_runs = vec![key];
    let bytes = postcard::to_allocvec(&(SNAPSHOT_V8, doc)).unwrap();
    assert!(matches!(
        InMemoryStore::from_snapshot(&bytes),
        Err(SnapshotError::UnfinishedConversion)
    ));
}

#[tokio::test]
async fn snapshot_accepts_reset_timers_without_placement_progress() {
    let store = InMemoryStore::with_shard_count(8);
    let key = RunKey::new();
    let home = ShardId(4);
    let timer = TimerState {
        started_event_id: 1,
        timer_id: "successor".into(),
        fire_at: OffsetDateTime::UNIX_EPOCH,
    };
    {
        let mut state = store.inner.lock().await;
        state.bulk_writes.insert(
            key,
            RunBulkWrite {
                run_key: key,
                shard_id: home,
                phase: BulkWritePhase::Materializing,
            },
        );
        state
            .timer_bucket
            .insert(timer_position(key, home, &timer), timer.clone());
    }
    let restored = InMemoryStore::from_snapshot(&snapshot(&store, None).await).unwrap();
    let due = restored
        .list_due_timers_for_shard(home, timer.fire_at, None, 1)
        .await
        .unwrap()
        .found;
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].run_key, key);
    assert!(
        !restored
            .delete_due_timer_if_matches(&due[0], StaleTimer::RunMissing)
            .await
            .unwrap()
    );
    restored
        .abandon_materialization(key, WriteFence::Unfenced)
        .await
        .unwrap();
    restored.purge_run(key).await.unwrap();
    assert!(
        restored
            .list_due_timers_for_shard(home, timer.fire_at, None, 1)
            .await
            .unwrap()
            .found
            .is_empty()
    );
}

#[tokio::test]
async fn snapshot_refuses_unfinished_outbound_recovery() {
    let store = InMemoryStore::with_shard_count(8);
    let mut doc = SnapshotDocV8Write::capture(&*store.inner.lock().await);
    doc.outbound_upgrade = Some(crate::outbound_upgrade::OutboundUpgradeProgress {
        revision: 1,
        complete: false,
        ..Default::default()
    });
    let bytes = postcard::to_allocvec(&(SNAPSHOT_V8, doc)).unwrap();
    assert!(matches!(
        InMemoryStore::from_snapshot(&bytes),
        Err(SnapshotError::UnfinishedConversion)
    ));
}
