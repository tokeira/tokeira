//! Upgrade observations share the lease mutex. They are local to a running
//! store so restoring a snapshot starts with a finished upgrade and no reports.

use super::*;
use crate::{
    SightingRow, TakeFailure,
    lease::FAR_EXPIRY,
    upgrade_view::{CONTACT_MARGIN_MS, LIVE_FOR, OPEN_WINDOW, SIGHTING_WINDOW},
};
use uuid::Uuid;

#[derive(Default)]
pub(super) struct UpgradeState {
    pub(super) sightings: BTreeMap<Uuid, SightingRow>,
    pub(super) failures: BTreeMap<(ShardId, Uuid), TakeFailure>,
    /// The highest data version whose migrations are recorded. A fresh store
    /// (or a restored snapshot) has none, and is ready for every version.
    recorded: Option<DataVersion>,
    // Fresh stores (including restored snapshots) are already finished.
    // Only a simulated previous store needs to distinguish an absent row,
    // an open row and the original time for each version.
    finishes: Option<BTreeMap<DataVersion, Option<OffsetDateTime>>>,
}

impl StoreState {
    pub(super) fn upgrade_rows(&self, now: OffsetDateTime) -> UpgradeRows {
        let mut leases: Vec<_> = self
            .bundle_leases
            .iter()
            .filter(|(id, _)| **id != AUTOSCALER_LEASE_BUNDLE)
            // The ordinary listing uses 'now' for a durationless owner.
            // Placement treats equality as expiry, so supply a real horizon.
            .map(|(id, row)| self.bundle_lease(*id, row, FAR_EXPIRY))
            .collect();
        leases.sort_by_key(|l| l.bundle_id);
        UpgradeRows {
            prepared: true,
            recorded: self.upgrade.is_recorded(),
            finished: self
                .upgrade
                .finishes
                .as_ref()
                .is_none_or(|rows| rows.range(own_data_version()..).any(|(_, at)| at.is_some())),
            sightings: self
                .upgrade
                .sightings
                .values()
                .filter(|row| {
                    row.heard_at >= now - SIGHTING_WINDOW
                        || (row.stream_open
                            && row.data_version < own_data_version()
                            && row.heard_at >= now - OPEN_WINDOW)
                })
                .cloned()
                .collect(),
            failures: self.upgrade.failures.values().cloned().collect(),
            ..UpgradeRows::unprepared(now, leases)
        }
    }
}

impl UpgradeState {
    /// Whether the caller's release has its migrations in the store.
    pub(super) fn is_recorded(&self) -> bool {
        self.recorded
            .is_none_or(|recorded| recorded >= own_data_version())
    }

    /// The migrations up to `version` are in the store. A lower version than
    /// before changes nothing, as migrations are never taken back.
    pub(super) fn record_migrations(&mut self, version: DataVersion) {
        if let Some(recorded) = &mut self.recorded {
            *recorded = version.max(*recorded);
        }
    }

    pub(super) fn finish(&mut self, now: OffsetDateTime) -> FinishWrite {
        let Some(rows) = &mut self.finishes else {
            return FinishWrite::AlreadyFinished;
        };
        let at = rows.entry(own_data_version()).or_default();
        if at.is_some() {
            return FinishWrite::AlreadyFinished;
        }
        *at = Some(now);
        FinishWrite::Recorded
    }

    /// When the first recorded upgrade ended. A fresh store is older than all that
    /// it holds.
    pub(super) fn first_finish(&self) -> Option<OffsetDateTime> {
        match &self.finishes {
            None => Some(OffsetDateTime::UNIX_EPOCH),
            Some(rows) => rows.values().flatten().min().copied(),
        }
    }

    pub(super) fn record(
        &mut self,
        now: OffsetDateTime,
        report: &NodeSighting,
        failures: &[FailedTake],
        entered: tokio::time::Instant,
    ) -> Result<SightingWrite> {
        let id = report.node_id;
        let before = self.sightings.get(&id.0);
        let age = time::Duration::milliseconds(report.age_millis(entered)?);
        let contact = now
            .checked_sub(age)
            .ok_or_else(|| anyhow::anyhow!("heartbeat predates the store clock range"))?;
        // The mutex spans both the comparison and replacement, just as
        // the upsert does for a late close of an unnumbered connection.
        let later_contact = before.filter(|row| {
            report.data_version < own_data_version()
                && row.heard_at - contact > time::Duration::milliseconds(CONTACT_MARGIN_MS)
        });
        let result = if before.is_some_and(|row| row.stream > report.stream)
            || (!report.stream_open && later_contact.is_some())
        {
            SightingWrite::LaterStream
        } else {
            let heard_since = before
                .filter(|r| r.heard_at >= now - LIVE_FOR)
                .map_or(now, |r| r.heard_since);
            let heard_at = before.map_or(contact, |r| r.heard_at.max(contact));
            self.sightings.insert(
                id.0,
                SightingRow {
                    node_id: id,
                    data_version: report.data_version,
                    stream: report.stream,
                    stream_open: later_contact.map_or(report.stream_open, |row| row.stream_open),
                    endpoint: report.endpoint.clone(),
                    places_free: report.places_free,
                    offers: report.offers.clone(),
                    last_take: report.last_take,
                    heard_since,
                    heard_at,
                },
            );
            SightingWrite::Written
        };
        // A failed take is still true after the node changes controllers.
        for failure in failures {
            self.failures.insert(
                (failure.shard, id.0),
                TakeFailure {
                    shard: failure.shard,
                    node_id: id,
                    failed_at: now,
                    error: failure.stored_error(),
                },
            );
        }
        Ok(result)
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Debug)]
struct TokioClock(tokio::time::Instant);

#[cfg(any(test, feature = "test-support"))]
impl Clock for TokioClock {
    fn now(&self) -> OffsetDateTime {
        // Keep the epoch between the release sentinel and the far expiry.
        time::macros::datetime!(2026-01-01 00:00 UTC) + self.0.elapsed()
    }
}

/// Share one instance across handles to advance store time and controller
/// silence together under a paused Tokio runtime.
#[cfg(any(test, feature = "test-support"))]
pub fn tokio_store_clock() -> Arc<dyn Clock> {
    Arc::new(TokioClock(tokio::time::Instant::now()))
}

#[cfg(any(test, feature = "test-support"))]
impl InMemoryStore {
    /// Model a served 0.9.1 store after preparation, before recording or completion.
    pub async fn make_previous_store(&self) {
        self.make_store_of(DataVersion::default()).await;
    }

    /// Model a store that a release with data version `version` has served, as
    /// the release after it finds it: that release's upgrade is finished, and the
    /// next one is prepared and not recorded.
    pub async fn make_store_of(&self, version: DataVersion) {
        let mut store = self.inner.lock().await;
        // 0.9.1 has no version, so it left no record of an upgrade.
        let finish = (version != DataVersion::default()).then(|| (version, Some(self.clock.now())));
        store.upgrade.finishes = Some(finish.into_iter().collect());
        store.upgrade.recorded = Some(version);
    }

    /// The highest data version whose migrations are recorded, if the store
    /// models an upgrade. A process of a lower version can't start on it.
    pub async fn recorded_version(&self) -> Option<DataVersion> {
        self.inner.lock().await.upgrade.recorded
    }

    /// Run the earlier lease protocol against the same rows as current nodes.
    pub fn previous_lease_repository(
        &self,
    ) -> impl LeaseRepository + Clone + std::fmt::Debug + use<> {
        PreviousLeases(self.clone())
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Debug)]
struct PreviousLeases(InMemoryStore);

#[cfg(any(test, feature = "test-support"))]
#[async_trait]
impl LeaseRepository for PreviousLeases {
    async fn prepare_to_take(&self) -> Result<()> {
        Ok(())
    }

    fn bundle_lease_duration(&self) -> Option<time::Duration> {
        self.0.bundle_lease_duration()
    }

    async fn try_acquire_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        node_endpoint: String,
    ) -> Result<LeaseOutcome> {
        self.0
            .try_acquire_lease(bundle, owner, node_endpoint, true)
            .await
    }

    async fn renew_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
        node_endpoint: String,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<LeaseOutcome> {
        // Both releases fence renewal with exactly the owner and epoch.
        self.0
            .renew_bundle(bundle, owner, epoch, node_endpoint, deadline)
            .await
    }

    async fn list_bundle_leases(&self) -> Result<Vec<BundleLease>> {
        let mut leases = self.0.list_bundle_leases().await?;
        for row in &mut leases {
            if row.is_marked() {
                row.lease_until = FAR_EXPIRY;
                row.data_version = DataVersion::default();
            }
        }
        Ok(leases)
    }

    async fn relinquish_bundle(
        &self,
        bundle: ShardId,
        owner: String,
        epoch: ShardEpoch,
    ) -> Result<LeaseOutcome> {
        self.0.relinquish_lease(bundle, owner, epoch, true).await
    }
}

#[cfg(any(test, feature = "test-support"))]
impl InMemoryStore {
    /// Give a simulated older store the row of an upgrade to `version` that hasn't
    /// finished.
    ///
    /// # Panics
    ///
    /// Unless [`Self::make_store_of`] has made the store one of an older release.
    pub async fn open_upgrade(&self, version: DataVersion) {
        self.inner
            .lock()
            .await
            .upgrade
            .finishes
            .as_mut()
            .expect("the store is one of an older release")
            .insert(version, None);
    }
}

#[cfg(any(test, feature = "test-support"))]
impl InMemoryStore {
    /// The first finish time on a simulated older store. Both an open row
    /// and a store without a simulated upgrade return `None`.
    pub async fn upgrade_time(&self, version: DataVersion) -> Option<OffsetDateTime> {
        self.inner
            .lock()
            .await
            .upgrade
            .finishes
            .as_ref()?
            .get(&version)
            .copied()
            .flatten()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{UpgradeView, contract_tests::upgrade::report};

    #[tokio::test(start_paused = true)]
    async fn a_heartbeat_ages_while_waiting_for_the_store() -> Result<()> {
        let store = InMemoryStore::default().with_clock(tokio_store_clock());
        let mut node = report(IncarnationId::new(), 1);
        node.heartbeat_age = std::time::Duration::from_secs(3);
        let held = store.inner.lock().await;
        let write = store.record_sighting(&node, &[]);
        tokio::pin!(write);
        tokio::select! {
            biased;
            result = &mut write => panic!("wrote while locked: {result:?}"),
            () = std::future::ready(()) => {}
        }
        tokio::time::advance(std::time::Duration::from_secs(8)).await;
        drop(held);
        write.await?;
        let rows = store.upgrade_rows().await?;
        assert_eq!(
            rows.now - rows.sightings[0].heard_at,
            time::Duration::seconds(11)
        );
        assert!(UpgradeView::new(&rows, 1).places_free.is_empty());
        Ok(())
    }

    thread_local! {
        static CALLER: std::cell::Cell<Option<DataVersion>> = const { std::cell::Cell::new(None) };
    }

    /// Call the store as a process with data version `version` from here on.
    fn act_as(version: DataVersion) {
        tokeira_types::data_version::of_simulated_processes(|| CALLER.get());
        CALLER.set(Some(version));
    }

    #[tokio::test]
    async fn a_patch_can_be_withdrawn_but_a_mark_cannot_go_back() -> Result<()> {
        let current = tokeira_types::data_version::DATA_VERSION;
        for candidate in [current, DataVersion(current.0 + 1)] {
            let store = InMemoryStore::default();
            store.make_store_of(current).await;
            let shard = ShardId(0);
            let take = |who: &str| store.try_acquire_bundle(shard, who.into(), "ep".into());
            act_as(current);
            let LeaseOutcome::Acquired { epoch } = take("original").await? else {
                panic!()
            };
            act_as(candidate);
            let same = candidate == current;
            let rows = store.upgrade_rows().await?;
            assert_eq!((rows.recorded, rows.finished), (same, same));
            let view = UpgradeView::new(&rows, 1);
            assert_eq!(view.moved, u32::from(same));
            store.prepare_to_take().await?;
            assert_eq!(store.recorded_version().await, Some(candidate));
            act_as(current);
            assert_eq!(
                store
                    .renew_bundle(shard, "original".into(), epoch, "ep".into(), None)
                    .await?,
                LeaseOutcome::Renewed { epoch }
            );
            store
                .relinquish_bundle(shard, "original".into(), epoch)
                .await?;
            act_as(candidate);
            let LeaseOutcome::Acquired { epoch: next } = take("replacement").await? else {
                panic!()
            };
            assert!(next.0 > epoch.0);
            let rows = store.upgrade_rows().await?;
            assert_eq!(rows.leases[0].data_version, candidate);
            assert_eq!(rows.finished, same);
            assert_eq!(UpgradeView::new(&rows, 1).moved, 1);
            store
                .relinquish_bundle(shard, "replacement".into(), next)
                .await?;
            act_as(current);
            let rollback = take("returning").await?;
            if same {
                assert!(matches!(rollback, LeaseOutcome::Acquired { epoch } if epoch.0 > next.0));
            } else {
                assert!(matches!(rollback, LeaseOutcome::Rejected { .. }));
                act_as(candidate);
                assert!(matches!(
                    take("successor").await?,
                    LeaseOutcome::Acquired { .. }
                ));
                assert_eq!(
                    store.record_upgrade_finished().await?,
                    FinishWrite::Recorded
                );
            }
            assert!(store.upgrade_rows().await?.finished);
            assert_eq!(store.recorded_version().await, Some(candidate));
        }
        CALLER.set(None);
        Ok(())
    }

    // Each release reads and writes the store by its own data version, so the one
    // before keeps what it holds until it gives it up, and gets nothing back.
    #[tokio::test]
    async fn two_data_versions_share_one_store() -> Result<()> {
        let (old, new) = (DataVersion(1), DataVersion(2));
        let shard = ShardId(1);
        let store = InMemoryStore::default();
        store.make_store_of(old).await;
        let take = |owner: &str| store.try_acquire_bundle(shard, owner.into(), "ep".into());

        act_as(old);
        let rows = store.upgrade_rows().await?;
        assert!(rows.recorded && rows.finished);
        let LeaseOutcome::Acquired { epoch } = take("old").await? else {
            panic!()
        };

        act_as(new);
        let rows = store.upgrade_rows().await?;
        assert!(!rows.recorded && !rows.finished);
        assert_eq!(rows.leases[0].data_version, old);
        assert!(take("new").await.is_err());
        store.prepare_to_take().await?;
        assert_eq!(store.recorded_version().await, Some(new));
        assert!(matches!(take("new").await?, LeaseOutcome::Rejected { .. }));

        act_as(old);
        store.relinquish_bundle(shard, "old".into(), epoch).await?;
        let rows = store.upgrade_rows().await?;
        assert!(rows.recorded && rows.finished);
        assert!(rows.leases[0].is_free());
        assert_eq!(rows.leases[0].data_version, old);

        act_as(new);
        let LeaseOutcome::Acquired { epoch } = take("new").await? else {
            panic!()
        };
        store.relinquish_bundle(shard, "new".into(), epoch).await?;

        act_as(old);
        assert!(matches!(take("old").await?, LeaseOutcome::Rejected { .. }));
        store.prepare_to_take().await?;
        assert_eq!(store.recorded_version().await, Some(new));
        assert_eq!(
            store.record_upgrade_finished().await?,
            FinishWrite::AlreadyFinished
        );

        act_as(new);
        assert_eq!(store.upgrade_rows().await?.leases[0].data_version, new);
        assert_eq!(
            store.record_upgrade_finished().await?,
            FinishWrite::Recorded
        );
        assert!(store.upgrade_rows().await?.finished);
        Ok(())
    }

    #[tokio::test]
    async fn previous_nodes_can_renew_and_release_but_never_take_a_mark() -> Result<()> {
        let store = InMemoryStore::default();
        let old = store.previous_lease_repository();
        let shard = ShardId(1);
        let take = || old.try_acquire_bundle(shard, "old".into(), "ep".into());
        let LeaseOutcome::Acquired { epoch } = take().await? else {
            panic!()
        };
        assert_eq!(take().await?, LeaseOutcome::Acquired { epoch });
        assert_eq!(
            old.renew_bundle(shard, "old".into(), epoch, "ep".into(), None)
                .await?,
            LeaseOutcome::Renewed { epoch }
        );
        old.relinquish_bundle(shard, "old".into(), epoch).await?;
        let row = &store.upgrade_rows().await?.leases[0];
        assert!(row.is_free() && !row.is_marked());
        store
            .seed_lease(BundleLease {
                owner_node_id: Some("expired".into()),
                lease_until: store.clock.now() - time::Duration::SECOND,
                ..row.clone()
            })
            .await;
        let LeaseOutcome::Acquired { epoch } = take().await? else {
            panic!()
        };
        assert_eq!(
            store.upgrade_rows().await?.leases[0].lease_until,
            FAR_EXPIRY
        );
        old.relinquish_bundle(shard, "old".into(), epoch).await?;
        let LeaseOutcome::Acquired { epoch } = store
            .try_acquire_bundle(shard, "new".into(), "ep".into())
            .await?
        else {
            panic!()
        };
        assert!(matches!(take().await?, LeaseOutcome::Rejected { .. }));
        store.relinquish_bundle(shard, "new".into(), epoch).await?;
        assert!(matches!(take().await?, LeaseOutcome::Rejected { .. }));
        assert!(!old.list_bundle_leases().await?[0].is_free());
        Ok(())
    }
}
