//! Run identical recording, stream, capacity and failure cases against both repositories.
//! Backends can date the previous contact without waiting in real time.

use std::time::Duration;

use anyhow::Result;
use async_trait::async_trait;
use tokeira_types::{
    IncarnationId, ShardId,
    data_version::{DATA_VERSION, DataVersion},
};
use tokio::time::Instant;

use crate::{
    BundleLease, ControlRepository, FailedTake, FinishWrite, InMemoryStore, LastTake, LeaseOutcome,
    LeaseRepository, NodeSighting, SightingRow, SightingWrite, UpgradeView,
    lease::{AUTOSCALER_LEASE_BUNDLE, FREE_SINCE},
    tokio_store_clock,
};

#[async_trait]
pub(crate) trait Contacts: Sync {
    type Repo: ControlRepository + LeaseRepository;
    fn repo(&self) -> &Self::Repo;
    async fn gap(&self, node: IncarnationId, seconds: u64) -> Result<()>;
}

pub(crate) fn report(node_id: IncarnationId, stream: u64) -> NodeSighting {
    NodeSighting {
        node_id,
        stream,
        stream_open: true,
        data_version: DATA_VERSION,
        endpoint: "new:9000".into(),
        places_free: 12,
        offers: vec![],
        last_take: LastTake::None,
        heartbeat_age: Duration::ZERO,
    }
}

pub(crate) fn old_report(node: IncarnationId) -> NodeSighting {
    NodeSighting {
        data_version: Default::default(),
        places_free: 0,
        ..report(node, 0)
    }
}

async fn read(repo: &impl ControlRepository, node: IncarnationId) -> Result<SightingRow> {
    Ok(repo
        .upgrade_rows()
        .await?
        .sightings
        .into_iter()
        .find(|s| s.node_id == node)
        .unwrap())
}

pub(crate) async fn statements(backend: &impl Contacts, shard: ShardId) -> Result<()> {
    let repo = backend.repo();
    for first in [1, 2] {
        let node = IncarnationId::new();
        let mut sighting = report(node, first);
        assert_eq!(
            repo.record_sighting(&sighting, &[]).await?,
            SightingWrite::Written
        );
        sighting.stream = 2;
        for count in [0, 1, 12] {
            sighting.offers = (0..count).map(ShardId).collect();
            sighting.places_free = 12 - count;
            sighting.last_take = LastTake::Served;
            assert_eq!(
                repo.record_sighting(&sighting, &[]).await?,
                SightingWrite::Written
            );
            let row = read(repo, node).await?;
            assert_eq!(row.offers, sighting.offers);
            assert_eq!(row.places_free, sighting.places_free);
            assert_eq!(row.last_take, LastTake::Served);
            assert_eq!(row.endpoint, sighting.endpoint);
        }
        let current = read(repo, node).await?;
        let old = report(node, 1);
        assert_eq!(
            repo.record_sighting(&old, &[]).await?,
            SightingWrite::LaterStream
        );
        assert_eq!(read(repo, node).await?, current);
        assert_eq!(current.stream, 2);
    }

    for stream in [0, 1] {
        let node = IncarnationId::new();
        let mut sighting = report(node, stream);
        if stream == 0 {
            sighting.data_version = Default::default();
        }
        repo.record_sighting(&sighting, &[]).await?;
        let first = read(repo, node).await?;
        sighting.heartbeat_age = Duration::from_secs(60);
        repo.record_sighting(&sighting, &[]).await?;
        assert_eq!(read(repo, node).await?.heard_at, first.heard_at);
        sighting.heartbeat_age = Duration::ZERO;
        backend.gap(node, 29).await?;
        repo.record_sighting(&sighting, &[]).await?;
        let second = read(repo, node).await?;
        assert_eq!(second.heard_since, first.heard_since);
        backend.gap(node, 31).await?;
        let started = Instant::now();
        repo.record_sighting(&sighting, &[]).await?;
        let elapsed = started.elapsed();
        let third = read(repo, node).await?;
        assert!(third.heard_since > second.heard_since);
        let age = third.heard_since - third.heard_at;
        assert!(age >= Duration::ZERO && age <= elapsed);
    }

    let node = IncarnationId::new();
    let mut older = old_report(node);
    repo.record_sighting(&older, &[]).await?;
    let open = read(repo, node).await?;
    assert!(open.stream_open);
    older.stream_open = false;
    older.heartbeat_age = Duration::from_secs(65);
    repo.record_sighting(&older, &[]).await?;
    assert_eq!(read(repo, node).await?, open);
    backend.gap(node, 1140).await?;
    let mut rows = repo.upgrade_rows().await?;
    // The view asks about every older node. In a database the gap ages only
    // this one, and the one before it was heard a moment ago.
    rows.sightings.retain(|r| r.node_id == node);
    assert!(rows.sightings.iter().any(|r| r.stream_open));
    assert_eq!(UpgradeView::new(&rows, 0).old_node_heard, None);
    backend.gap(node, 1201).await?;
    assert!(
        repo.upgrade_rows()
            .await?
            .sightings
            .iter()
            .all(|r| r.node_id != node)
    );
    older.heartbeat_age = Duration::ZERO;
    repo.record_sighting(&older, &[]).await?;
    assert!(!read(repo, node).await?.stream_open);
    backend.gap(node, 301).await?;
    assert!(
        repo.upgrade_rows()
            .await?
            .sightings
            .iter()
            .all(|r| r.node_id != node)
    );

    let node = IncarnationId::new();
    let heard = Instant::now();
    let mut contact = old_report(node);
    repo.record_sighting(&contact, &[]).await?;
    let open = read(repo, node).await?;
    contact.stream_open = false;
    contact.heartbeat_age = heard.elapsed() + Duration::from_secs(2);
    assert_eq!(
        repo.record_sighting(&contact, &[]).await?,
        SightingWrite::LaterStream
    );
    assert_eq!(read(repo, node).await?, open);
    contact.heartbeat_age = heard.elapsed() + Duration::from_millis(5);
    assert_eq!(
        repo.record_sighting(&contact, &[]).await?,
        SightingWrite::Written
    );
    let closed = read(repo, node).await?;
    assert!(!closed.stream_open);
    assert!(closed.heard_at >= open.heard_at);
    contact.stream_open = true;
    contact.heartbeat_age = heard.elapsed() + Duration::from_secs(2);
    assert_eq!(
        repo.record_sighting(&contact, &[]).await?,
        SightingWrite::Written
    );
    assert_eq!(read(repo, node).await?, closed);

    let owner = IncarnationId::new();
    let other = IncarnationId::new();
    repo.try_acquire_bundle(shard, owner.to_string(), "owner".into())
        .await?;
    repo.record_sighting(&report(other, 2), &[]).await?;
    let error = format!("{}é{}", "a".repeat(199), "b".repeat(100));
    let failure = FailedTake { shard, error };
    assert_eq!(
        repo.record_sighting(&report(other, 1), &[failure]).await?,
        SightingWrite::LaterStream
    );
    repo.clear_take_failures(shard, other).await?;
    let rows = repo.upgrade_rows().await?;
    let failed = rows
        .failures
        .iter()
        .find(|f| f.shard == shard && f.node_id == other)
        .unwrap();
    assert_eq!(failed.error, format!("{}é", "a".repeat(199)));
    let mut latest = report(owner, 1);
    latest.last_take = LastTake::Failed;
    repo.record_sighting(
        &latest,
        &[FailedTake {
            shard,
            error: "new".into(),
        }],
    )
    .await?;
    assert_eq!(
        repo.upgrade_rows()
            .await?
            .failures
            .iter()
            .filter(|f| f.shard == shard)
            .count(),
        2
    );
    repo.clear_take_failures(shard, owner).await?;
    assert!(
        !repo
            .upgrade_rows()
            .await?
            .failures
            .iter()
            .any(|f| f.shard == shard)
    );
    Ok(())
}

#[async_trait]
impl Contacts for InMemoryStore {
    type Repo = Self;
    fn repo(&self) -> &Self {
        self
    }
    async fn gap(&self, _: IncarnationId, seconds: u64) -> Result<()> {
        tokio::time::advance(Duration::from_secs(seconds)).await;
        Ok(())
    }
}

/// Both stores must reject an early take and leave ownership alone across repeated recording.
pub(crate) async fn recording(repo: &(impl ControlRepository + LeaseRepository)) -> Result<()> {
    let before = repo.upgrade_rows().await?;
    assert!(before.prepared && !before.recorded && !before.finished);
    let shard = ShardId(0);
    let take = || repo.try_acquire_bundle(shard, "new".into(), "ep".into());
    let error = take().await.unwrap_err();
    let message = error.to_string();
    assert!(
        message.contains("prepare_to_take") || message.contains("schema migration required"),
        "{message}"
    );
    assert!(!repo.upgrade_rows().await?.recorded);
    for _ in 0..2 {
        repo.prepare_to_take().await?;
        let after = repo.upgrade_rows().await?;
        assert!(after.recorded && !after.finished);
        assert_eq!(after.leases, before.leases);
        assert_eq!(after.claim, before.claim);
    }
    assert!(matches!(take().await?, LeaseOutcome::Acquired { .. }));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn memory_recording_before_the_first_mark() -> Result<()> {
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    store.make_previous_store().await;
    store.previous_lease_repository().prepare_to_take().await?;
    let outcome = store
        .try_acquire_bundle(AUTOSCALER_LEASE_BUNDLE, "leader".into(), "ep".into())
        .await?;
    assert!(matches!(outcome, LeaseOutcome::Acquired { .. }));
    recording(&store).await
}

#[tokio::test(start_paused = true)]
async fn a_release_cannot_mark_an_unrecorded_store() -> Result<()> {
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    store.make_previous_store().await;
    let previous = store.previous_lease_repository();
    let shard = ShardId(0);
    let LeaseOutcome::Acquired { epoch } = previous
        .try_acquire_bundle(shard, "old".into(), "ep".into())
        .await?
    else {
        panic!()
    };
    let before = store.upgrade_rows().await?;
    assert!(
        store
            .relinquish_bundle(shard, "old".into(), epoch)
            .await
            .is_err()
    );
    assert_eq!(before, store.upgrade_rows().await?);
    previous
        .relinquish_bundle(shard, "old".into(), epoch)
        .await?;
    assert!(!store.upgrade_rows().await?.leases[0].is_marked());
    Ok(())
}

/// The lease has a mark, and the release still raises it.
#[tokio::test(start_paused = true)]
async fn a_release_raises_a_mark_only_in_a_recorded_store() -> Result<()> {
    let before = DataVersion(DATA_VERSION.0 - 1);
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    store.make_store_of(before).await;
    let shard = ShardId(0);
    let epoch = tokeira_types::ShardEpoch(1);
    store
        .seed_lease(BundleLease {
            bundle_id: shard,
            owner_node_id: Some("old".into()),
            epoch,
            node_endpoint: None,
            data_version: before,
            lease_until: FREE_SINCE + time::Duration::days(1),
        })
        .await;
    let release = || store.relinquish_bundle(shard, "old".into(), epoch);
    assert!(release().await.is_err());
    assert_eq!(store.upgrade_rows().await?.leases[0].data_version, before);

    store.prepare_to_take().await?;
    assert!(matches!(release().await?, LeaseOutcome::Acquired { .. }));
    let lease = store.upgrade_rows().await?.leases.remove(0);
    assert_eq!((lease.data_version, lease.is_free()), (DATA_VERSION, true));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_seeded_mark_implies_recording() -> Result<()> {
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    store.make_previous_store().await;
    store
        .seed_lease(BundleLease {
            bundle_id: ShardId(0),
            owner_node_id: None,
            epoch: tokeira_types::ShardEpoch(1),
            node_endpoint: None,
            data_version: DATA_VERSION,
            lease_until: FREE_SINCE,
        })
        .await;
    assert!(store.upgrade_rows().await?.recorded);
    let outcome = store
        .try_acquire_bundle(ShardId(1), "new".into(), "ep".into())
        .await?;
    assert!(matches!(outcome, LeaseOutcome::Acquired { .. }));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn memory_upgrade_statements() -> Result<()> {
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    statements(&store, ShardId(1)).await
}

#[tokio::test(start_paused = true)]
async fn an_older_nodes_contact_margin_includes_half_a_second() -> Result<()> {
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    let node = IncarnationId::new();
    let mut contact = old_report(node);
    store.record_sighting(&contact, &[]).await?;
    let open = read(&store, node).await?;
    for (age, closed) in [(501, false), (500, true)] {
        contact.stream_open = false;
        contact.heartbeat_age = Duration::from_millis(age);
        store.record_sighting(&contact, &[]).await?;
        let row = read(&store, node).await?;
        assert_eq!(row.stream_open, !closed);
        assert_eq!(row.heard_at, open.heard_at);
    }
    contact.stream_open = true;
    store.record_sighting(&contact, &[]).await?;
    assert_eq!(read(&store, node).await?, open);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn brief_contact_history_and_day_old_stream_fence_have_separate_lifetimes() -> Result<()> {
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    let node = IncarnationId::new();
    store.record_sighting(&report(node, 2), &[]).await?;
    store.gap(node, 300).await?;
    assert_eq!(store.upgrade_rows().await?.sightings.len(), 1);
    store.gap(node, 1).await?;
    assert!(store.upgrade_rows().await?.sightings.is_empty());
    store.forget_old_sightings().await?;
    assert_eq!(
        store.record_sighting(&report(node, 1), &[]).await?,
        SightingWrite::LaterStream
    );
    store.gap(node, 86400).await?;
    store.forget_old_sightings().await?;
    assert_eq!(
        store.record_sighting(&report(node, 1), &[]).await?,
        SightingWrite::Written
    );
    Ok(())
}

#[tokio::test]
async fn upgrade_state_is_local_to_the_running_memory_store() -> Result<()> {
    let store = InMemoryStore::default();
    let bytes = store.snapshot().await?;
    store.make_previous_store().await;
    let node = IncarnationId::new();
    store
        .record_sighting(
            &report(node, 1),
            &[FailedTake {
                shard: ShardId(0),
                error: "failed".into(),
            }],
        )
        .await?;
    assert!(!store.upgrade_rows().await?.finished);
    assert_eq!(store.snapshot().await?, bytes);
    let restored = InMemoryStore::from_snapshot(&bytes)?.upgrade_rows().await?;
    assert!(
        restored.finished
            && restored.recorded
            && restored.sightings.is_empty()
            && restored.failures.is_empty()
    );
    store.previous_lease_repository().prepare_to_take().await?;
    let error = store
        .try_acquire_bundle(ShardId(0), node.to_string(), "ep".into())
        .await
        .unwrap_err();
    assert!(error.to_string().contains("prepare_to_take"));
    store.prepare_to_take().await?;
    assert_eq!(store.snapshot().await?, bytes);
    store
        .try_acquire_bundle(ShardId(0), node.to_string(), "ep".into())
        .await?;
    assert!(
        UpgradeView::new(&store.upgrade_rows().await?, 1)
            .free
            .is_empty()
    );
    Ok(())
}

pub(crate) async fn finish_once(repo: &impl ControlRepository) -> Result<()> {
    assert!(!repo.upgrade_rows().await?.finished);
    assert!(!repo.upgrade_finished().await?);
    assert_eq!(repo.record_upgrade_finished().await?, FinishWrite::Recorded);
    assert!(repo.upgrade_rows().await?.finished);
    assert!(repo.upgrade_finished().await?);
    Ok(())
}

pub(crate) async fn repeat_finish(repo: &impl ControlRepository) -> Result<()> {
    assert_eq!(
        repo.record_upgrade_finished().await?,
        FinishWrite::AlreadyFinished
    );
    assert!(repo.upgrade_rows().await?.finished);
    Ok(())
}

pub(crate) async fn concurrent_finish(repo: &impl ControlRepository) -> Result<()> {
    let (a, b) = tokio::try_join!(
        repo.record_upgrade_finished(),
        repo.record_upgrade_finished()
    )?;
    assert_ne!(a, b);
    repeat_finish(repo).await
}

async fn previous() -> Result<InMemoryStore> {
    let store = InMemoryStore::default().with_clock(tokio_store_clock());
    store.make_previous_store().await;
    store.prepare_to_take().await?;
    Ok(store)
}

#[tokio::test(start_paused = true)]
async fn the_finish_is_recorded_once_and_keeps_its_time() -> Result<()> {
    let store = previous().await?;
    finish_once(&store).await?;
    let first = store.upgrade_time(DATA_VERSION).await.unwrap();
    tokio::time::advance(Duration::from_secs(1)).await;
    repeat_finish(&store).await?;
    assert_eq!(store.upgrade_time(DATA_VERSION).await, Some(first));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn two_callers_at_once_record_it_once() -> Result<()> {
    concurrent_finish(&previous().await?).await
}

#[tokio::test(start_paused = true)]
async fn an_open_row_is_closed() -> Result<()> {
    let store = previous().await?;
    store.open_upgrade(DATA_VERSION).await;
    finish_once(&store).await
}

#[tokio::test(start_paused = true)]
async fn a_later_releases_open_row_stays_open() -> Result<()> {
    let store = previous().await?;
    let later = DataVersion(DATA_VERSION.0 + 1);
    store.open_upgrade(later).await;
    finish_once(&store).await?;
    assert_eq!(store.upgrade_time(later).await, None);
    Ok(())
}
