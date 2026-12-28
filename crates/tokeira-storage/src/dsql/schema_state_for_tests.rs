//! Schema-ledger operations for live suites outside this crate.
//!
//! A node's schema check at distributed startup is tested live by putting the
//! ledger in the states the check must refuse, one migration behind the
//! release's target and one version past what the release reads, and by
//! showing that a refused start changed nothing. These functions do exactly
//! that and nothing in a release calls them: the module compiles only for
//! tests and with `dsql-integration`.

use anyhow::Context as _;
use sqlx::{Connection, PgConnection, PgPool};
use time::OffsetDateTime;
use tokeira_types::data_version::DATA_VERSION;
use uuid::Uuid;

use super::{
    MigrationRunner, SchemaCompatibilityError, SchemaObservation,
    migration::{read_schema_observation, retry_schema},
};
use crate::{
    CHASM_CURRENT_EXECUTION_BACKFILL_MARKER, PLACEMENT_UPGRADE, PlacementProgress,
    outbound_upgrade::{OUTBOUND_UPGRADE, OutboundUpgradeProgress},
};

/// One `shard_lease` row: shard, owner, epoch and expiry.
pub type ShardLeaseRow = (Uuid, Option<String>, i64, OffsetDateTime);

/// What a refused start must leave as it found: the ledger, the newest
/// compatibility record and every shard lease.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaState {
    /// The ledger and the newest compatibility record.
    pub observation: SchemaObservation,
    /// Every shard lease, in shard order.
    pub shard_leases: Vec<ShardLeaseRow>,
}

/// Run one standalone fixture statement on the same session after a catalog
/// conflict. A different pooled connection may still have the old catalog.
/// Keep the operation being tested outside this retry and label fixture errors
/// so a refusal from the product remains visible.
pub async fn fixture_statement<T>(
    pool: &PgPool,
    mut statement: impl AsyncFnMut(&mut PgConnection) -> sqlx::Result<T>,
) -> anyhow::Result<T> {
    let mut db = pool.acquire().await?;
    retry_schema!(statement(&mut db)).context("a statement of the test itself")
}

/// The fixture preopens several sessions for a race, then migrates on one.
/// Refresh each catalog before the race starts. Retaining each checkout until
/// the last one prevents testing the same session twice. A refusal *in* the
/// race must remain observable, so none of its transactions can be repeated.
#[cfg(all(test, feature = "dsql-integration"))]
pub(crate) async fn refresh_fixture_sessions(pool: &PgPool) -> anyhow::Result<()> {
    let mut checked = Vec::new();
    for _ in 0..pool.size() {
        let mut db = pool.acquire().await?;
        retry_schema!(
            sqlx::query("SELECT version FROM schema_version LIMIT 1").fetch_optional(&mut *db)
        )
        .context("refresh the catalog of a test connection")?;
        checked.push(db);
    }
    Ok(())
}

/// Read the [`SchemaState`] without writing.
pub async fn state(connection: &mut PgConnection) -> Result<SchemaState, SchemaCompatibilityError> {
    Ok(SchemaState {
        observation: observe(connection).await?,
        shard_leases: shard_leases(connection).await?,
    })
}

/// Bring the schema to this release's target, whatever an earlier run left:
/// apply the release's migrations, which records any version an earlier run
/// forgot, then forget every version past what the release reads. A store that a
/// node has served is recorded as its next start would do. `shard_count` is the
/// count the test's nodes route by.
pub async fn bring_to_target(
    connection: &mut PgConnection,
    shard_count: u32,
) -> anyhow::Result<()> {
    let runner = MigrationRunner::embedded();
    let report = runner.apply_connection(connection, shard_count).await?;
    if report.prepared_at.is_some() {
        runner.record_prepared(connection, None).await?;
    }
    let contract = MigrationRunner::compatibility_contract();
    forget_versions_from(connection, contract.maximum_readable_version + 1).await?;
    reset_markers(connection, shard_count).await
}

/// Reset a shared live fixture for the shard count of the next suite.
/// Only use this while all servers on the test cluster are stopped.
#[allow(clippy::disallowed_methods)] // The suite owns its fixture connection.
pub async fn reset_markers(connection: &mut PgConnection, shard_count: u32) -> anyhow::Result<()> {
    let mut tx = connection.begin().await?;
    super::migration::complete_markers(&mut tx, shard_count).await?;
    tx.commit().await?;
    Ok(())
}

/// Each missing record should refuse an otherwise ready live store.
pub const CONVERSIONS: [&str; 4] = [
    "placement",
    "outbound recovery",
    "CHASM backfill",
    "visibility copy",
];

/// Leave exactly the named conversion unfinished on a prepared test fixture.
pub async fn interrupt_conversion(connection: &mut PgConnection, name: &str) -> anyhow::Result<()> {
    let (sql, key) = match name {
        "placement" => (
            "DELETE FROM workflow_placement_upgrade WHERE name = $1",
            PLACEMENT_UPGRADE,
        ),
        "outbound recovery" => (
            "DELETE FROM outbound_recovery_upgrade WHERE name = $1",
            OUTBOUND_UPGRADE,
        ),
        "CHASM backfill" => (
            "DELETE FROM chasm_backfill_marker WHERE marker_name = $1",
            CHASM_CURRENT_EXECUTION_BACKFILL_MARKER,
        ),
        "visibility copy" => (
            "UPDATE execution_visibility_attr_copy SET completed_at = NULL WHERE name = $1",
            super::VISIBILITY_ATTR_COPY,
        ),
        _ => anyhow::bail!("unknown conversion {name}"),
    };
    retry_schema!(sqlx::query(sql).bind(key).execute(&mut *connection))?;
    Ok(())
}

/// The ledger and the newest compatibility record, read as a schema
/// assessment reads them, without writing.
pub async fn observe(
    connection: &mut PgConnection,
) -> Result<SchemaObservation, SchemaCompatibilityError> {
    retry_schema!(read_schema_observation(
        connection,
        MigrationRunner::compatibility_contract().target_version,
    ))
}

/// Every shard lease, in shard order. A start that takes a lease, renews one
/// or releases one changes this.
pub async fn shard_leases(
    connection: &mut PgConnection,
) -> Result<Vec<ShardLeaseRow>, SchemaCompatibilityError> {
    let prepared = super::run_repository::has_lease_columns(connection).await?;
    let mut rows = super::run_repository::read_leases(connection, prepared)
        .await?
        .into_iter()
        .map(|(id, owner, epoch, expiry, _, _)| (id, owner, epoch, expiry))
        .collect::<Vec<_>>();
    rows.sort_unstable_by_key(|row| row.0);
    Ok(rows)
}

/// Which conversions a store records as finished.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Markers {
    /// The shard count that runs were placed for, and whether all of them were.
    pub placement: Option<(i64, bool)>,
    /// Whether outbound recovery was prepared.
    pub outbound: Option<bool>,
    /// Whether every CHASM execution has its current row.
    pub chasm: bool,
    /// The finished steps of the visibility upgrade, by name.
    pub visibility: Vec<String>,
}

/// Read the [`Markers`] without writing.
pub async fn markers(connection: &mut PgConnection) -> anyhow::Result<Markers> {
    let placement: Option<(i64, Vec<u8>)> = sqlx::query_as(
        "SELECT shard_count, progress_data FROM workflow_placement_upgrade WHERE name = $1",
    )
    .bind(PLACEMENT_UPGRADE)
    .fetch_optional(&mut *connection)
    .await?;
    let outbound: Option<Vec<u8>> =
        sqlx::query_scalar("SELECT progress_data FROM outbound_recovery_upgrade WHERE name = $1")
            .bind(OUTBOUND_UPGRADE)
            .fetch_optional(&mut *connection)
            .await?;
    Ok(Markers {
        placement: placement
            .map(|(count, progress)| {
                postcard::from_bytes::<PlacementProgress>(&progress)
                    .map(|progress| (count, progress.complete()))
            })
            .transpose()?,
        outbound: outbound
            .map(|progress| {
                postcard::from_bytes::<OutboundUpgradeProgress>(&progress)
                    .map(|progress| progress.complete)
            })
            .transpose()?,
        chasm: sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM chasm_backfill_marker WHERE marker_name = $1)",
        )
        .bind(CHASM_CURRENT_EXECUTION_BACKFILL_MARKER)
        .fetch_one(&mut *connection)
        .await?,
        visibility: sqlx::query_scalar(
            "SELECT name FROM execution_visibility_attr_copy
             WHERE completed_at IS NOT NULL ORDER BY name",
        )
        .fetch_all(&mut *connection)
        .await?,
    })
}

/// Leave the markers as a first start of an earlier release leaves them when it dies
/// between two pages: begun for `shard_count` and unfinished.
pub async fn leave_markers_unfinished(
    connection: &mut PgConnection,
    shard_count: u32,
) -> anyhow::Result<()> {
    sqlx::query("UPDATE workflow_placement_upgrade SET shard_count = $2, progress_data = $3 WHERE name = $1")
        .bind(PLACEMENT_UPGRADE)
        .bind(i64::from(shard_count))
        .bind(postcard::to_allocvec(&PlacementProgress::default())?)
        .execute(&mut *connection)
        .await?;
    let revision: i64 =
        sqlx::query_scalar("SELECT revision FROM outbound_recovery_upgrade WHERE name = $1")
            .bind(OUTBOUND_UPGRADE)
            .fetch_one(&mut *connection)
            .await?;
    let progress = OutboundUpgradeProgress {
        revision: u64::try_from(revision)?,
        ..OutboundUpgradeProgress::default()
    };
    sqlx::query(
        "UPDATE outbound_recovery_upgrade SET phase = 0, progress_data = $2 WHERE name = $1",
    )
    .bind(OUTBOUND_UPGRADE)
    .bind(postcard::to_allocvec(&progress)?)
    .execute(&mut *connection)
    .await?;
    sqlx::query("DELETE FROM chasm_backfill_marker WHERE marker_name = $1")
        .bind(CHASM_CURRENT_EXECUTION_BACKFILL_MARKER)
        .execute(&mut *connection)
        .await?;
    sqlx::query("UPDATE execution_visibility_attr_copy SET completed_at = NULL")
        .execute(&mut *connection)
        .await?;
    Ok(())
}

/// Leave the visibility pass at its head, as in a store that an earlier release
/// created: Text matches one word at a time.
///
/// A visibility store keeps what it read of the marker for a while, so make a new one
/// after this and after [`finish_visibility_pass`].
pub async fn leave_visibility_pass_unfinished(connection: &mut PgConnection) -> anyhow::Result<()> {
    retry_schema!(
        sqlx::query("DELETE FROM execution_visibility_attr_copy WHERE name = $1")
            .bind(super::VISIBILITY_ORDERED_WORDS)
            .execute(&mut *connection)
    )?;
    Ok(())
}

/// Mark the visibility pass complete, as creation does: Text matches words in order.
/// This completes no row, so every run must have been published by this release.
pub async fn finish_visibility_pass(connection: &mut PgConnection) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO execution_visibility_attr_copy (name, completed_at) VALUES ($1, now())
         ON CONFLICT (name) DO UPDATE SET completed_at = EXCLUDED.completed_at",
    )
    .bind(super::VISIBILITY_ORDERED_WORDS)
    .execute(connection)
    .await?;
    Ok(())
}

/// Record that the upgrade to this release's data is `finished`, or open it again, as in
/// a store that a node of the release before may still use.
pub async fn record_upgrade_finished(
    connection: &mut PgConnection,
    finished: bool,
) -> anyhow::Result<()> {
    sqlx::query(
        "INSERT INTO store_upgrade (data_version, finished_at)
         VALUES ($1, CASE WHEN $2 THEN now() END)
         ON CONFLICT (data_version) DO UPDATE SET finished_at = EXCLUDED.finished_at",
    )
    .bind(i32::try_from(DATA_VERSION.0)?)
    .bind(finished)
    .execute(connection)
    .await?;
    Ok(())
}

/// Simulate a never-served store on a disposable cluster with no running nodes.
pub async fn make_empty(connection: &mut PgConnection) -> Result<(), SchemaCompatibilityError> {
    sqlx::query("DELETE FROM shard_lease")
        .execute(connection)
        .await?;
    Ok(())
}

/// Forget `version` and every later version: their ledger rows and
/// compatibility records go, while the tables and indexes they built stay.
/// Applying the release's migrations again records them anew.
///
/// Each statement is tried again after a conflict, because a node may have
/// changed the schema on another connection just before.
pub async fn forget_versions_from(
    connection: &mut PgConnection,
    version: u32,
) -> Result<(), SchemaCompatibilityError> {
    let version = ledger_version(version)?;
    let forgotten = retry_schema!(
        sqlx::query("DELETE FROM prepared_migration WHERE version >= $1")
            .bind(version)
            .execute(&mut *connection)
    );
    match forgotten {
        Err(error) if !error.database_error().is_some_and(is_missing_table) => return Err(error),
        _ => {}
    }
    retry_schema!(
        sqlx::query("DELETE FROM schema_version WHERE version >= $1")
            .bind(version)
            .execute(&mut *connection)
    )?;
    retry_schema!(
        sqlx::query("DELETE FROM schema_compatibility WHERE schema_version >= $1")
            .bind(version)
            .execute(&mut *connection)
    )?;
    Ok(())
}

fn is_missing_table(error: &sqlx::Error) -> bool {
    let sqlx::Error::Database(error) = error else {
        return false;
    };
    error.code().as_deref() == Some("42P01")
}

/// Record `version` as applied under a name and checksum no release has, as
/// a later release's migration appears to an earlier one.
pub async fn record_unknown_version(
    connection: &mut PgConnection,
    version: u32,
) -> Result<(), SchemaCompatibilityError> {
    sqlx::query(
        "INSERT INTO schema_version (version, name, checksum, applied_at) \
         VALUES ($1, 'later_release', 'later-release-checksum', now())",
    )
    .bind(ledger_version(version)?)
    .execute(&mut *connection)
    .await?;
    Ok(())
}

fn ledger_version(version: u32) -> Result<i32, SchemaCompatibilityError> {
    i32::try_from(version).map_err(|error| {
        SchemaCompatibilityError::InvalidMetadata(format!(
            "schema version {version} is past the ledger's range: {error}"
        ))
    })
}
