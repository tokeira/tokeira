//! The last step of creating a store.
//!
//! It publishes the release target together with everything that a new store has
//! already finished, because it has no earlier data to convert. A crash can then never
//! leave a new store that looks like an unfinished upgrade. Creation can finish on
//! an empty store that an earlier release set up. The autoscaler's lease covers no
//! runs. A single shard row, even a released one, rules out completing markers here.

use sqlx::{Connection, PgConnection, Postgres, Transaction};
use tokeira_types::data_version::DATA_VERSION;

use super::{MigrationFile, SchemaCompatibilityError as Error, record_applied_migration};
use crate::{
    CHASM_CURRENT_EXECUTION_BACKFILL_MARKER, PLACEMENT_UPGRADE, PlacementPhase, PlacementProgress,
    dsql::store_upgrade::ReadStore as _,
    outbound_upgrade::{OUTBOUND_UPGRADE, OutboundUpgradeProgress},
};

/// The row of `execution_visibility_attr_copy` for the copy of the earlier attribute
/// index into versioned cells.
pub const VISIBILITY_ATTR_COPY: &str = "visibility_attr_cell_copy";

/// The row of `execution_visibility_attr_copy` that says every run has its ordered
/// words. Text matches in order only once it is complete.
pub const VISIBILITY_ORDERED_WORDS: &str = "visibility_text_unicode61_d2_v1";

/// Publish `migration`, the release target, and complete every marker of a store that
/// no node has served. `shard_count` must be the count the server routes by, because
/// the store keeps it and refuses a start with another.
///
/// Returns `false`, having written nothing, when a shard row shows that a node served the
/// store after all. Such a store must be prepared like any other served one.
///
/// DSQL doesn't validate reads at commit. A node that takes its first lease between
/// this transaction's snapshot and its commit is missed, and it could then publish a
/// run without ordered words behind the completed marker. Nothing here can close that
/// gap of one transaction, since an absent row can't be locked.
pub(super) async fn finish_creation(
    session: &mut impl CreationSession,
    migration: &MigrationFile,
    shard_count: u32,
) -> Result<bool, Error> {
    // The session has just changed the catalog, so its first transaction can be refused
    // for that alone. Repeating it is safe: it replaces whole rows.
    retry_schema!(session.attempt(migration, shard_count))
}

/// One transaction of [`finish_creation`].
pub(super) trait CreationSession {
    async fn attempt(&mut self, migration: &MigrationFile, shard_count: u32)
    -> Result<bool, Error>;
}

impl CreationSession for PgConnection {
    #[allow(clippy::disallowed_methods)] // The migration caller owns this connection across all OCC retries.
    async fn attempt(
        &mut self,
        migration: &MigrationFile,
        shard_count: u32,
    ) -> Result<bool, Error> {
        let mut tx = self.begin().await?;
        match record(&mut tx, migration, shard_count).await {
            Ok(true) => {
                tx.commit().await?;
                Ok(true)
            }
            unrecorded => {
                let _ = tx.rollback().await;
                unrecorded
            }
        }
    }
}

async fn record(
    tx: &mut Transaction<'_, Postgres>,
    migration: &MigrationFile,
    shard_count: u32,
) -> Result<bool, Error> {
    // An earlier release can start as soon as the schema reaches its own version, while
    // the later migrations are still being applied. It then takes shards at once.
    if tx.served().await? {
        return Ok(false);
    }
    record_applied_migration(&mut *tx, migration).await?;
    sqlx::query(
        "INSERT INTO store_upgrade (data_version, finished_at) VALUES ($1, now())
         ON CONFLICT (data_version) DO NOTHING",
    )
    .bind(i32::try_from(DATA_VERSION.0).expect("data version fits a DSQL integer"))
    .execute(&mut **tx)
    .await?;
    complete_markers(tx, shard_count).await?;
    complete_visibility_step(tx, VISIBILITY_ORDERED_WORDS).await?;
    Ok(true)
}

/// Complete the marker of every conversion that starts still ask for.
///
/// Each write replaces what is there. A first start of an earlier release that died can
/// leave an unfinished marker, or a finished one for a different shard count, on a
/// store that it never served. This release would serve that store once and refuse it
/// at the next start, when the earlier release can no longer open it.
pub(crate) async fn complete_markers(
    tx: &mut Transaction<'_, Postgres>,
    shard_count: u32,
) -> Result<(), Error> {
    // The revision moves on, so that a page which such a start still has in flight
    // can't replace the completed marker.
    sqlx::query(
        "INSERT INTO workflow_placement_upgrade (name, shard_count, revision, progress_data)
         VALUES ($1, $2, 1, $3)
         ON CONFLICT (name) DO UPDATE SET shard_count = EXCLUDED.shard_count,
             revision = workflow_placement_upgrade.revision + 1,
             progress_data = EXCLUDED.progress_data",
    )
    .bind(PLACEMENT_UPGRADE)
    .bind(i64::from(shard_count))
    .bind(encode(&nothing_to_place())?)
    .execute(&mut **tx)
    .await?;

    // Its record repeats the row's revision, and the two must agree.
    let found: Option<i64> =
        sqlx::query_scalar("SELECT revision FROM outbound_recovery_upgrade WHERE name = $1")
            .bind(OUTBOUND_UPGRADE)
            .fetch_optional(&mut **tx)
            .await?;
    let revision = found.unwrap_or(0) + 1;
    let progress = OutboundUpgradeProgress::of_empty_store(
        u64::try_from(revision).map_err(|error| Error::InvalidMetadata(error.to_string()))?,
    );
    sqlx::query(
        "INSERT INTO outbound_recovery_upgrade
             (name, algorithm_version, revision, phase, progress_data)
         VALUES ($1, 1, $2, 1, $3)
         ON CONFLICT (name) DO UPDATE SET algorithm_version = 1,
             revision = EXCLUDED.revision, phase = 1, progress_data = EXCLUDED.progress_data",
    )
    .bind(OUTBOUND_UPGRADE)
    .bind(revision)
    .bind(encode(&progress)?)
    .execute(&mut **tx)
    .await?;

    // The row itself is the completed marker.
    sqlx::query(
        "INSERT INTO chasm_backfill_marker (marker_name) VALUES ($1) ON CONFLICT DO NOTHING",
    )
    .bind(CHASM_CURRENT_EXECUTION_BACKFILL_MARKER)
    .execute(&mut **tx)
    .await?;

    complete_visibility_step(tx, VISIBILITY_ATTR_COPY).await
}

async fn complete_visibility_step(
    tx: &mut Transaction<'_, Postgres>,
    name: &str,
) -> Result<(), Error> {
    sqlx::query(
        "INSERT INTO execution_visibility_attr_copy (name, completed_at) VALUES ($1, now())
             ON CONFLICT (name) DO UPDATE SET completed_at =
                 COALESCE(execution_visibility_attr_copy.completed_at, now())",
    )
    .bind(name)
    .execute(&mut **tx)
    .await?;
    Ok(())
}

fn nothing_to_place() -> PlacementProgress {
    PlacementProgress {
        phase: PlacementPhase::Complete,
        ..PlacementProgress::default()
    }
}

fn encode(progress: &impl serde::Serialize) -> Result<Vec<u8>, Error> {
    postcard::to_allocvec(progress).map_err(|error| Error::InvalidMetadata(error.to_string()))
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, io};

    use super::{super::DEFAULT_MIGRATION_OCC_RETRIES, *};

    /// Answers each attempt from a script, and records what it was asked.
    struct Scripted {
        answers: VecDeque<Result<bool, Error>>,
        shard_counts: Vec<u32>,
    }

    impl CreationSession for Scripted {
        async fn attempt(
            &mut self,
            _migration: &MigrationFile,
            shard_count: u32,
        ) -> Result<bool, Error> {
            self.shard_counts.push(shard_count);
            self.answers.pop_front().expect("an attempt too many")
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("change conflicts with another transaction")]
    struct Conflict;

    impl sqlx::error::DatabaseError for Conflict {
        fn message(&self) -> &str {
            "change conflicts with another transaction"
        }

        fn code(&self) -> Option<std::borrow::Cow<'_, str>> {
            Some("40001".into())
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            sqlx::error::ErrorKind::Other
        }
    }

    fn conflict() -> Result<bool, Error> {
        Err(Error::Database(sqlx::Error::Database(Box::new(Conflict))))
    }

    async fn finish(answers: Vec<Result<bool, Error>>) -> (Result<bool, Error>, Vec<u32>) {
        let mut session = Scripted {
            answers: answers.into(),
            shard_counts: Vec::new(),
        };
        let migration = super::super::MigrationRunner::embedded()
            .discover()
            .unwrap()
            .pop()
            .unwrap();
        let result = finish_creation(&mut session, &migration, 8).await;
        (result, session.shard_counts)
    }

    #[tokio::test(start_paused = true)]
    async fn a_conflict_repeats_the_whole_transaction_with_the_same_count() {
        for answer in [true, false] {
            let (recorded, counts) = finish(vec![conflict(), conflict(), Ok(answer)]).await;
            assert_eq!(recorded.unwrap(), answer);
            assert_eq!(counts, [8, 8, 8]);
        }

        let attempts = DEFAULT_MIGRATION_OCC_RETRIES as usize + 1;
        let (refused, counts) = finish((0..attempts).map(|_| conflict()).collect()).await;
        assert!(refused.unwrap_err().is_schema_conflict());
        assert_eq!(counts.len(), attempts);
    }

    #[tokio::test]
    async fn a_served_store_and_a_failure_end_it_at_once() {
        let (recorded, counts) = finish(vec![Ok(false)]).await;
        assert!(!recorded.unwrap());
        assert_eq!(counts.len(), 1);

        let lost = io::Error::from(io::ErrorKind::ConnectionReset);
        let (failed, counts) = finish(vec![Err(Error::Database(lost.into()))]).await;
        assert!(!failed.unwrap_err().is_schema_conflict());
        assert_eq!(counts.len(), 1);
    }

    // The names and the decoded forms are what earlier releases wrote. A later start
    // reads both.
    #[test]
    fn the_completed_markers_are_those_a_start_accepts() {
        let placement: PlacementProgress =
            postcard::from_bytes(&encode(&nothing_to_place()).unwrap()).unwrap();
        assert!(placement.complete());
        assert_eq!(
            (placement.hot_examined, placement.hot_moved),
            (0, 0),
            "nothing was examined"
        );
        let outbound: OutboundUpgradeProgress =
            postcard::from_bytes(&encode(&OutboundUpgradeProgress::of_empty_store(3)).unwrap())
                .unwrap();
        assert!(outbound.complete);
        assert_eq!(outbound.revision, 3);
        assert_eq!(
            [
                PLACEMENT_UPGRADE,
                OUTBOUND_UPGRADE,
                CHASM_CURRENT_EXECUTION_BACKFILL_MARKER,
                VISIBILITY_ATTR_COPY,
                VISIBILITY_ORDERED_WORDS,
            ],
            [
                "execution-home-placement-v1",
                "outbound-recovery-v1",
                "chasm_current_execution_backfill",
                "visibility_attr_cell_copy",
                "visibility_text_unicode61_d2_v1",
            ]
        );
    }
}
