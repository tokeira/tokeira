//! Admission before schema preparation or ownership. The shard rows and four
//! conversion records must describe the same snapshot. An empty store can
//! still be partway through creation and have none of the records.

use sqlx::{Connection, PgConnection};
use tokeira_types::data_version::{DATA_VERSION, DataVersion};

use super::{
    MINIMUM_SERVED_VERSION, SchemaCompatibilityError, VISIBILITY_ATTR_COPY,
    run_repository::DsqlRunRepository,
};
use crate::{
    CHASM_CURRENT_EXECUTION_BACKFILL_MARKER, PLACEMENT_UPGRADE, PlacementProgress,
    lease::AUTOSCALER_LEASE_BUNDLE, outbound_upgrade::OUTBOUND_UPGRADE,
};

/// The end of each advice to serve a store with 0.9.1. This release asks for the finish of
/// the data version before its own, and only the release that has that version records it.
pub const THEN_THE_RELEASE_BEFORE: &str = "then serve it with Tokeira 0.10.0 until that upgrade is finished, and only then start this release";

/// A store that cannot safely be served. Only fixed names and counts reach
/// an operator, never bytes read from the store.
#[derive(Clone, Copy, Debug, thiserror::Error, PartialEq, Eq)]
pub enum StoreUpgradeRefusal {
    /// An embedded host supplied a snapshot with unfinished work.
    #[error("{}", crate::SnapshotError::UnfinishedConversion)]
    Snapshot,
    /// A served store predates the first release that can upgrade online.
    #[error(
        "the store is older than V{MINIMUM_SERVED_VERSION}; serve the store once with Tokeira 0.9.1 first, {THEN_THE_RELEASE_BEFORE}"
    )]
    OlderSchema,
    /// The named conversion has no valid completion record.
    #[error(
        "the store has an unfinished conversion from before 0.7.0 ({0}). {advice}, {THEN_THE_RELEASE_BEFORE}.", advice = conversion_advice(.0)
    )]
    Conversion(&'static str),
    /// The preceding release still has work to do, or never served the store.
    #[error(
        "the upgrade of the store to data version {0} isn't finished; serve the store with Tokeira 0.10.0 until it is, and only then start this release"
    )]
    Unfinished(u32),
    /// Routing with another count could send a run to the wrong owner.
    #[error(
        "the store was created with {recorded} shards and this process is configured for {configured}; set infrastructure.placement.shard_count to {recorded}"
    )]
    ShardCount {
        /// Count stored when placement completed.
        recorded: i64,
        /// Count the process would route by.
        configured: u32,
    },
}

fn conversion_advice(name: &str) -> &'static str {
    // With runs but no marker, 0.9.1 itself refuses until the reviewed plan has run
    // (crates/tokeira-storage/src/dsql/run_repository/outbound_upgrade.rs:255-268 @ v0.9.1).
    if name == "outbound recovery" {
        "With Tokeira 0.9.1, stop all writers, run tokeirad storage outbound-recovery plan and review it, then run or resume tokeirad storage outbound-recovery apply. Serve the store once with Tokeira 0.9.1 after that"
    } else {
        // Only a server of 0.9.1 converts, while it starts (for the visibility copy,
        // crates/tokeira-engine/src/lib.rs:3491 @ v0.9.1). Its `tkr schema setup` doesn't.
        "Serve the store once with Tokeira 0.9.1 first"
    }
}

#[derive(Default)]
struct Observation {
    served: bool,
    placed_for: Option<i64>,
    outbound: bool,
    chasm: bool,
    copied: bool,
}

fn decide(
    schema: u32,
    observed: Observation,
    configured: u32,
    data: DataVersion,
    finished: bool,
) -> Result<(), StoreUpgradeRefusal> {
    if observed.served {
        if schema < MINIMUM_SERVED_VERSION {
            return Err(StoreUpgradeRefusal::OlderSchema);
        }
        for (complete, name) in [
            // 0.9.1 cannot start to finish placement until outbound recovery
            // is prepared (run_repository/outbound_upgrade.rs:255-268 @ v0.9.1).
            (observed.outbound, "outbound recovery"),
            (observed.placed_for.is_some(), "placement"),
            (observed.chasm, "CHASM backfill"),
            (observed.copied, "visibility copy"),
        ] {
            if !complete {
                return Err(StoreUpgradeRefusal::Conversion(name));
            }
        }
        if data.0 > 1 && !finished {
            return Err(StoreUpgradeRefusal::Unfinished(data.0 - 1));
        }
    }
    // Even a store with no shard rows may already have its routing fixed.
    if let Some(recorded) = observed.placed_for
        && recorded != i64::from(configured)
    {
        return Err(StoreUpgradeRefusal::ShardCount {
            recorded,
            configured,
        });
    }
    Ok(())
}

/// Creation, assessment and admission must agree on which rows prove service.
pub(super) trait ReadStore {
    // The autoscaler can elect a leader as soon as V002 exists. Only a shard
    // row proves an engine served, even if the lease has expired or was released.
    async fn served(&mut self) -> sqlx::Result<bool> {
        self.lease_except(DsqlRunRepository::shard_id_to_uuid(AUTOSCALER_LEASE_BUNDLE))
            .await
    }
    async fn lease_except(&mut self, excluded: uuid::Uuid) -> sqlx::Result<bool>;
    async fn placement(&mut self) -> sqlx::Result<Option<(i64, Vec<u8>)>>;
    async fn outbound(&mut self) -> sqlx::Result<Option<(i32, i16)>>;
    async fn chasm(&mut self) -> sqlx::Result<bool>;
    async fn copied(&mut self) -> sqlx::Result<bool>;
    /// The newest data version whose upgrade is finished, or zero.
    ///
    /// A release that creates a store records only its own data version. So the version
    /// before it can have no row although nothing of it is left to do.
    async fn finished(&mut self) -> sqlx::Result<u32>;
}

impl ReadStore for PgConnection {
    async fn lease_except(&mut self, excluded: uuid::Uuid) -> sqlx::Result<bool> {
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shard_lease WHERE shard_id <> $1)")
            .bind(excluded)
            .fetch_one(self)
            .await
    }
    async fn placement(&mut self) -> sqlx::Result<Option<(i64, Vec<u8>)>> {
        sqlx::query_as(
            "SELECT shard_count, progress_data FROM workflow_placement_upgrade WHERE name = $1",
        )
        .bind(PLACEMENT_UPGRADE)
        .fetch_optional(self)
        .await
    }
    async fn outbound(&mut self) -> sqlx::Result<Option<(i32, i16)>> {
        sqlx::query_as(
            "SELECT algorithm_version, phase FROM outbound_recovery_upgrade WHERE name = $1",
        )
        .bind(OUTBOUND_UPGRADE)
        .fetch_optional(self)
        .await
    }
    async fn chasm(&mut self) -> sqlx::Result<bool> {
        sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM chasm_backfill_marker WHERE marker_name = $1)",
        )
        .bind(CHASM_CURRENT_EXECUTION_BACKFILL_MARKER)
        .fetch_one(self)
        .await
    }
    async fn copied(&mut self) -> sqlx::Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT completed_at IS NOT NULL FROM execution_visibility_attr_copy WHERE name = $1",
        )
        .bind(VISIBILITY_ATTR_COPY)
        .fetch_optional(self)
        .await?
        .unwrap_or(false))
    }
    async fn finished(&mut self) -> sqlx::Result<u32> {
        let newest: sqlx::Result<Option<i32>> = sqlx::query_scalar(
            "SELECT max(data_version) FROM store_upgrade WHERE finished_at IS NOT NULL",
        )
        .fetch_one(self)
        .await;
        // A V136 store may have prepared V144 without recording it. This
        // is the last read and the transaction always rolls back.
        match newest {
            Err(sqlx::Error::Database(e)) if e.code().as_deref() == Some("42P01") => Ok(0),
            newest => Ok(newest?
                .and_then(|version| u32::try_from(version).ok())
                .unwrap_or_default()),
        }
    }
}

async fn check(
    store: &mut impl ReadStore,
    schema: u32,
    configured: u32,
    data: DataVersion,
) -> Result<Result<(), StoreUpgradeRefusal>, SchemaCompatibilityError> {
    // V002 creates shard_lease. Earlier prefixes cannot have been served.
    let mut observed = Observation {
        served: schema >= 2 && store.served().await?,
        ..Observation::default()
    };
    if schema >= MINIMUM_SERVED_VERSION {
        // Do not short circuit: even an empty store needs the count, and a
        // refusal should cost the same number of reads as a successful start.
        observed.placed_for = store.placement().await?.and_then(|(count, bytes)| {
            crate::codec::decode_exact::<PlacementProgress>(&bytes)
                .filter(PlacementProgress::complete)
                .map(|_| count)
        });
        observed.outbound = store.outbound().await? == Some((1, 1));
        observed.chasm = store.chasm().await?;
        observed.copied = store.copied().await?;
    }
    // V144 creates store_upgrade. A store without that table cannot have
    // finished a numbered upgrade. Data version zero needs no record.
    let finished =
        data.0 <= 1 || (schema >= MINIMUM_SERVED_VERSION && store.finished().await? >= data.0 - 1);
    Ok(decide(schema, observed, configured, data, finished))
}

/// Check an assessed schema before any preparation, claim or lease. The
/// outer error is a database failure (subject to schema retries), the
/// inner error a definitive refusal of this start.
#[allow(clippy::disallowed_methods)] // Both openers hold a control permit for this assessment.
pub async fn check_store_upgrade(
    connection: &mut PgConnection,
    schema: u32,
    shard_count: u32,
) -> Result<Result<(), StoreUpgradeRefusal>, SchemaCompatibilityError> {
    let mut tx = connection
        .begin_with("BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .await?;
    let result = check(&mut *tx, schema, shard_count, DATA_VERSION).await?;
    tx.rollback().await?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;
    use tokeira_types::ShardId;

    use super::*;

    // crates/tokeira-storage/src/dsql/run_repository/placement.rs:369-370 @ v0.9.1
    const COMPLETE: &[u8] = &[2, 0, 0, 0, 0];

    #[test]
    fn previous_release_placement_bytes_still_decode() {
        let progress: PlacementProgress = postcard::from_bytes(COMPLETE).unwrap();
        assert!(progress.complete());
        assert_eq!(postcard::to_allocvec(&progress).unwrap(), COMPLETE);
    }

    struct Model {
        reads: usize,
        leases: Vec<uuid::Uuid>,
        markers: [u8; 4],
        recorded: i64,
        /// The rows of `store_upgrade`: the data version, and whether it is finished.
        upgrades: Vec<(u32, bool)>,
    }

    impl ReadStore for Model {
        async fn lease_except(&mut self, excluded: uuid::Uuid) -> sqlx::Result<bool> {
            self.reads += 1;
            Ok(self.leases.iter().any(|id| *id != excluded))
        }
        async fn placement(&mut self) -> sqlx::Result<Option<(i64, Vec<u8>)>> {
            self.reads += 1;
            Ok(match self.markers[0] {
                0 => None,
                1 => Some((self.recorded, vec![0, 0, 0, 0, 0, 0])),
                2 => Some((self.recorded, vec![2])),
                _ => Some((self.recorded, COMPLETE.to_vec())),
            })
        }
        async fn outbound(&mut self) -> sqlx::Result<Option<(i32, i16)>> {
            self.reads += 1;
            Ok([None, Some((1, 0)), Some((2, 1)), Some((1, 1))][usize::from(self.markers[1])])
        }
        async fn chasm(&mut self) -> sqlx::Result<bool> {
            self.reads += 1;
            Ok(self.markers[2] == 3)
        }
        async fn copied(&mut self) -> sqlx::Result<bool> {
            self.reads += 1;
            Ok(self.markers[3] == 3)
        }
        async fn finished(&mut self) -> sqlx::Result<u32> {
            self.reads += 1;
            let finished = self.upgrades.iter().filter(|(_, finished)| *finished);
            Ok(finished
                .map(|(version, _)| *version)
                .max()
                .unwrap_or_default())
        }
    }

    #[tokio::test]
    async fn only_shard_rows_require_completed_conversions() {
        let leader = DsqlRunRepository::shard_id_to_uuid(AUTOSCALER_LEASE_BUNDLE);
        let shard = DsqlRunRepository::shard_id_to_uuid(ShardId(0));
        for (leases, served) in [
            (vec![], false),
            (vec![leader], false),
            (vec![leader, shard], true),
            (vec![shard], true),
        ] {
            let mut store = Model {
                reads: 0,
                leases,
                markers: [0; 4],
                recorded: 8,
                upgrades: Vec::new(),
            };
            for schema in [135, 136, 155, 165] {
                let result = check(&mut store, schema, 8, DATA_VERSION).await.unwrap();
                let refusal = if schema < 136 {
                    StoreUpgradeRefusal::OlderSchema
                } else {
                    StoreUpgradeRefusal::Conversion("outbound recovery")
                };
                assert_eq!(result, if served { Err(refusal) } else { Ok(()) });
            }
        }
    }

    // A release that creates a store writes one row, for its own data version. Its next
    // start must not take the missing row of the version before for unfinished work.
    #[tokio::test]
    async fn a_served_store_needs_the_upgrade_before_this_one_and_no_row_of_its_own() {
        let refused = Err(StoreUpgradeRefusal::Unfinished(1));
        let own = DATA_VERSION.0;
        assert_eq!(own, 2);
        for (upgrades, expected) in [
            // 0.9.1 left it, or 0.10.0 died before it was done.
            (vec![], refused),
            (vec![(1, false)], refused),
            // 0.10.0 created it or finished it.
            (vec![(1, true)], Ok(())),
            // This release is on its way, finished it, or created it.
            (vec![(1, true), (own, false)], Ok(())),
            (vec![(1, true), (own, true)], Ok(())),
            (vec![(own, true)], Ok(())),
        ] {
            let mut store = Model {
                reads: 0,
                leases: vec![DsqlRunRepository::shard_id_to_uuid(ShardId(0))],
                markers: [3; 4],
                recorded: 8,
                upgrades: upgrades.clone(),
            };
            let result = check(&mut store, 165, 8, DATA_VERSION).await.unwrap();
            assert_eq!(result, expected, "{upgrades:?}");
        }
    }

    #[test]
    fn an_older_store_is_served_by_each_release_in_turn() {
        assert_eq!(DATA_VERSION, DataVersion(2), "0.10.0 has version 1");
        for refusal in [
            StoreUpgradeRefusal::OlderSchema,
            StoreUpgradeRefusal::Conversion("outbound recovery"),
            StoreUpgradeRefusal::Conversion("placement"),
            StoreUpgradeRefusal::Conversion("CHASM backfill"),
            StoreUpgradeRefusal::Conversion("visibility copy"),
        ] {
            let message = refusal.to_string();
            let (before, after) = message
                .split_once("erve the store once with Tokeira 0.9.1 ")
                .expect(&message);
            assert!(!before.contains("0.10.0"), "{message}");
            assert!(
                after.contains(
                    ", then serve it with Tokeira 0.10.0 until that upgrade is finished, \
                     and only then start this release"
                ),
                "{message}"
            );
        }
        // 0.9.1 left the store, or 0.10.0 isn't done.
        assert_eq!(
            StoreUpgradeRefusal::Unfinished(1).to_string(),
            "the upgrade of the store to data version 1 isn't finished; serve the store with \
             Tokeira 0.10.0 until it is, and only then start this release"
        );
    }

    #[test]
    fn only_outbound_recovery_requires_the_stopped_writer_command() {
        for name in [
            "outbound recovery",
            "placement",
            "visibility copy",
            "CHASM backfill",
        ] {
            let message = StoreUpgradeRefusal::Conversion(name).to_string();
            assert!(message.contains("0.9.1"));
            for step in [
                "stop all writers",
                "tokeirad storage outbound-recovery plan",
                "apply",
            ] {
                assert_eq!(
                    message.contains(step),
                    name == "outbound recovery",
                    "{message}"
                );
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(512))]
        // Feature: online-upgrades, Property 16: A store that can't be upgraded is refused without a write
        #[test]
        fn start_checks_every_record_without_writing(
            schema in prop_oneof![0u32..=135, 136u32..=165], lease in any::<bool>(), leader in any::<bool>(),
            markers in prop_oneof![Just([3u8;4]), prop::array::uniform4(0u8..4)],
            recorded in 1u32..=64, different in any::<bool>(),
            version in 1u32..=2, previous in prop::option::of(any::<bool>()),
        ) {
            let configured = recorded + u32::from(different);
            let mut leases = Vec::new();
            if schema >= 2 && lease {
                leases.push(DsqlRunRepository::shard_id_to_uuid(ShardId(0)));
            }
            if schema >= 2 && leader {
                leases.push(DsqlRunRepository::shard_id_to_uuid(AUTOSCALER_LEASE_BUNDLE));
            }
            let upgrades = previous.map(|finished| (1, finished)).into_iter().collect();
            let mut store = Model { reads: 0, leases, markers, recorded: recorded.into(), upgrades };
            let result = tokio::runtime::Builder::new_current_thread().build().unwrap()
                .block_on(check(&mut store,schema,configured,DataVersion(version))).unwrap();
            let ready = schema >= 136 && markers == [3;4] && (version == 1 || previous == Some(true));
            let wrong_count = schema >= 136 && markers[0] == 3 && different;
            prop_assert_eq!(result.is_ok(), (schema < 2 || !lease || ready) && !wrong_count);
            prop_assert_eq!(store.reads, if schema >= 136 {5 + usize::from(version == 2)} else {usize::from(schema >= 2)});
            if matches!(result, Err(StoreUpgradeRefusal::Unfinished(_))) {
                prop_assert_eq!(result, Err(StoreUpgradeRefusal::Unfinished(1)));
            }
        }
    }
}
