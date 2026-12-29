//! Forward-only DSQL migration discovery, validation, and application.
//!
//! Aurora DSQL has schema-change constraints that matter for correctness and
//! operational safety: secondary indexes must be asynchronous, migrations are
//! one SQL statement per file, and version gaps must be rejected so every
//! environment converges through the same ordered schema path.

use std::{
    fs,
    path::PathBuf,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, anyhow, bail};
use sqlx::{AssertSqlSafe, Connection, PgConnection, PgPool};
use time::OffsetDateTime;
use tokeira_observability::{ErrorBiasedSamplingReason, OutcomeLabel, mark_error_biased_sample};

// Recreate the future on the same session after a catalog change.
// Never retry a statement inside an aborted transaction. The caller must
// pass a standalone read or the entire idempotent metadata operation.
macro_rules! retry_schema {
    ($operation:expr) => {{
        let mut remaining = $crate::dsql::migration::DEFAULT_MIGRATION_OCC_RETRIES;
        retry_schema!(remaining, $operation)
    }};
    ($remaining:expr, $operation:expr) => {{
        loop {
            let result = $operation
                .await
                .map_err($crate::dsql::migration::SchemaCompatibilityError::from);
            if let Err(error) = &result
                && let Some(source) = error.database_error()
                && $crate::dsql::migration::wait_for_schema_retry(source, &mut $remaining).await
            {
                continue;
            }
            break result;
        }
    }};
}
#[cfg(any(test, feature = "dsql-integration"))]
pub(in crate::dsql) use retry_schema;

mod creation;
#[cfg(test)]
mod index_wait_tests;

mod builds;
use builds::{BuildLease, IndexBuilds, plain_batches};
mod online;
#[cfg(test)]
mod online_ddl_tests;
#[cfg(any(test, feature = "dsql-integration"))]
pub(super) use creation::complete_markers;
use creation::{CreationSession, record_built, waits_for_the_last};
pub use creation::{VISIBILITY_ATTR_COPY, VISIBILITY_ORDERED_WORDS};
pub use online::{Prepared, PreparedStatement, Recorded};

use super::{
    ConnectionControlLeaseRepository, ControlLeaseError, ControlLeaseGuard, MigrationConfig,
    OwnershipAdmissionGate, SCHEMA_MIGRATION_ADMISSION_MARGIN, SCHEMA_MIGRATION_LEASE_DURATION,
    schema_compatibility::{
        AppliedMigration, SchemaCompatibilityContract, SchemaCompatibilityRecord, SchemaDecision,
        SchemaIncompatibility, SchemaMigrationPolicy, SchemaObservation,
        assess_schema_compatibility,
    },
    store_upgrade::ReadStore as _,
    validation::DdlValidator,
};
use crate::{
    metrics as storage_metrics,
    outage::ends_session,
    schema_contract::{MigrationIdentity, SchemaContract, migration_set_digest, sha256_hex},
};

const SCHEMA_VERSION_BOOTSTRAP_SQL: &str =
    include_str!("../../migrations/V001__schema_version.sql");
const SCHEMA_COMPATIBILITY_BOOTSTRAP_SQL: &str =
    include_str!("../../migrations/V066__schema_compatibility.sql");
const CONTROL_LEASE_BOOTSTRAP_SQL: &str =
    include_str!("../../migrations/V067__tokeira_control_lease.sql");

/// Return the baseline-locked control-lease bootstrap statement.
///
/// First-run migration coordination needs this table before the migration that
/// records it can run. Reusing the migration bytes prevents the bootstrap path
/// from silently defining a different schema.
pub const fn control_lease_bootstrap_sql() -> &'static str {
    CONTROL_LEASE_BOOTSTRAP_SQL
}

/// Return the baseline-locked schema-compatibility bootstrap statement.
pub const fn schema_compatibility_bootstrap_sql() -> &'static str {
    SCHEMA_COMPATIBILITY_BOOTSTRAP_SQL
}

/// Forward-only schema migration runner for DSQL.
#[derive(Clone, Debug)]
pub struct MigrationRunner {
    /// Source of migration files. The runner is intentionally stateless; the
    /// authoritative applied state lives in the database `schema_version` table.
    source: MigrationSource,
}

/// Summary returned after applying pending migrations.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MigrationReport {
    /// Number of migration files applied during this invocation.
    pub applied: usize,
    /// The version the store stays at because a node began to serve it before its
    /// creation had finished. The rest is prepared, and the first shard to move records
    /// it. `None` when the creation finished.
    pub prepared_at: Option<u32>,
}

/// Failures while observing or changing the versioned DSQL schema.
#[derive(Debug, thiserror::Error)]
pub enum SchemaCompatibilityError {
    /// A database query failed.
    #[error("schema compatibility database operation failed (SQLSTATE {})", sqlstate(.0).as_deref().unwrap_or("unknown"))]
    Database(#[from] sqlx::Error),
    /// A creation decision must never publish versions on a served store.
    #[error("schema preparation requires a served store, creation requires an empty store")]
    WrongStoreKind,
    /// Local migration discovery or contract data is invalid.
    #[error("schema compatibility metadata is invalid: {0}")]
    InvalidMetadata(String),
    /// Validate-only policy requires an explicit migration.
    #[error("schema migration required: current V{current}, target V{target}")]
    MigrationRequired {
        /// Current version, with zero representing an uninitialized schema.
        current: u32,
        /// Required target version.
        target: u32,
    },
    /// The schema failed checksum, digest, or readable-version validation.
    #[error("schema is incompatible: {0:?}")]
    Incompatible(SchemaIncompatibility),
    /// A live or recently expired writer can still commit unfenced work.
    #[error(
        "ownership claim {claim_name} (owner {owner_id}, expiry {expires_at}) prevents recording migrations until {wait_until}"
    )]
    ClaimHeld {
        /// Which of the two standalone owners prevents the move.
        claim_name: &'static str,
        /// Process incarnation holding the claim at its last renewal.
        owner_id: String,
        /// Real database expiry, even on a marked row.
        expires_at: OffsetDateTime,
        /// Earliest retry after expiry, or the next expiry of a live claim.
        wait_until: OffsetDateTime,
        /// Use this clock for retry delays to avoid local clock skew.
        database_now: OffsetDateTime,
    },
    /// The supplied guard no longer owns its migration, preparation or ownership lease.
    #[error("schema migration ownership fence was lost")]
    Fenced,
    /// The schema-migration claim could not be renewed safely.
    #[error("schema migration control lease failed")]
    ControlLease(#[source] ControlLeaseError),
    /// An asynchronous index job failed.
    #[error("asynchronous index {index_name} failed: {details}")]
    IndexFailed {
        /// Named index from the migration statement.
        index_name: String,
        /// Redacted DSQL job detail.
        details: String,
    },
    /// The named asynchronous index is absent, invalid, or structurally unexpected.
    #[error("asynchronous index {index_name} is not valid: {reason}")]
    IndexInvalid {
        /// Named index from the migration statement.
        index_name: String,
        /// Catalog validation reason.
        reason: String,
    },
    /// Automatic replay encountered a statement not proven idempotent.
    #[error("migration V{version} is not proven idempotent")]
    NonIdempotentMigration {
        /// Unsafe migration version.
        version: u32,
    },
    /// V068 would run against hot state this release cannot read.
    #[error("{PRE_ENVELOPE_HOT_STATE_MESSAGE}")]
    PreEnvelopeHotState,
}

impl SchemaCompatibilityError {
    /// Check both SQLSTATE 40001 and the conflict text fallback for
    /// schema operations, including lease renewal.
    pub fn is_schema_conflict(&self) -> bool {
        self.database_error().is_some_and(schema_conflict)
    }

    /// Whether the connection that this error came from is gone, or can't be
    /// used any more.
    ///
    /// What ran on it may have taken effect all the same. Only another look at
    /// the schema, on another connection, tells.
    pub fn lost_connection(&self) -> bool {
        self.database_error().is_some_and(ends_session)
    }

    /// This error and its causes in one line, for a log. The error by itself
    /// names only a SQLSTATE, and a lost connection has none.
    pub fn with_causes(&self) -> String {
        std::iter::successors(Some(self as &dyn std::error::Error), |&error| {
            error.source()
        })
        .map(|error| error.to_string())
        .collect::<Vec<_>>()
        .join(": ")
    }

    pub(super) fn database_error(&self) -> Option<&sqlx::Error> {
        match self {
            Self::Database(error) | Self::ControlLease(ControlLeaseError::Database(error)) => {
                Some(error)
            }
            _ => None,
        }
    }
}

/// The migration that introduced the hot-state and history-batch envelopes.
///
/// Rows written before it are positional postcard without a version prefix and
/// cannot be decoded by this release, so applying it to a populated table is
/// refused before the schema changes (continue-as-new-advice, Requirement 10.4).
pub const ENVELOPE_MIGRATION_VERSION: u32 = 68;

const PRE_ENVELOPE_HOT_STATE_MESSAGE: &str = "migration V068 cannot be applied: workflow_hot \
     already holds rows written before Tokeira 0.1.3, and pre-0.1.3 hot state cannot be read by \
     this release; recreate the cluster";

/// Refuse to move a populated `workflow_hot` table across the envelope boundary.
///
/// Called only when V068 is not yet applied: a fresh cluster passes because the
/// table is empty, and a cluster already at or beyond V068 never reaches here.
async fn ensure_no_pre_envelope_hot_state(
    connection: &mut PgConnection,
) -> Result<(), SchemaCompatibilityError> {
    let populated = sqlx::query_scalar::<_, i32>("SELECT 1 FROM workflow_hot LIMIT 1")
        .fetch_optional(&mut *connection)
        .await?;
    if populated.is_some() {
        return Err(SchemaCompatibilityError::PreEnvelopeHotState);
    }
    Ok(())
}

/// One migration statement that would be applied.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationPlan {
    /// Numeric migration version parsed from the filename.
    pub version: u32,
    /// Snake-case migration name parsed from the filename.
    pub name: String,
    /// SHA-256 checksum of the SQL file contents.
    pub checksum: String,
    /// Full SQL statement. DSQL migrations are constrained to exactly one
    /// statement per file.
    pub sql: String,
}

/// Current migration state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaStatus {
    /// Highest applied version known to the target database.
    pub current_version: Option<u32>,
    /// Prepared versions above the ledger that this release recognizes.
    pub prepared: usize,
    /// Wall-clock time at which the status query completed.
    pub checked_at: OffsetDateTime,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct MigrationFile {
    version: u32,
    name: String,
    path: PathBuf,
    sql: String,
    checksum: String,
}

#[derive(Clone, Debug)]
enum MigrationSource {
    Directory(MigrationConfig),
    Embedded(&'static [EmbeddedMigration]),
}

impl MigrationFile {
    fn identity(&self) -> MigrationIdentity {
        MigrationIdentity {
            version: self.version,
            name: self.name.clone(),
            checksum: self.checksum.clone(),
        }
    }
}

/// Compile-time embedded migration statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EmbeddedMigration {
    /// Numeric migration version.
    pub version: u32,
    /// Filename-derived migration name.
    pub name: &'static str,
    /// Workspace-relative source path used in diagnostics.
    pub path: &'static str,
    /// Lowercase SHA-256 checksum of the SQL bytes.
    pub checksum: &'static str,
    /// One DSQL-safe statement.
    pub sql: &'static str,
}

/// Compile-time schema compatibility contract validated by the storage build script.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EmbeddedSchemaContract {
    /// Checked-in contract format version.
    pub format_version: u32,
    /// Tokeira release owning the contract.
    pub tokeira_release: &'static str,
    /// Oldest readable schema version.
    pub minimum_supported_version: u32,
    /// Migration target for this release.
    pub target_version: u32,
    /// Newest readable schema version.
    pub maximum_readable_version: u32,
    /// Canonical digest through the maximum readable version.
    pub migration_set_digest: &'static str,
    /// Highest migration locked against modification.
    pub immutable_through_version: u32,
}

impl EmbeddedSchemaContract {
    /// Convert the zero-allocation embedded view into the storage-owned contract type.
    pub fn to_owned(self) -> SchemaContract {
        SchemaContract {
            format_version: self.format_version,
            tokeira_release: self.tokeira_release.to_owned(),
            minimum_supported_version: self.minimum_supported_version,
            target_version: self.target_version,
            maximum_readable_version: self.maximum_readable_version,
            migration_set_digest: self.migration_set_digest.to_owned(),
            immutable_through_version: self.immutable_through_version,
        }
    }
}

/// Compile-time canonical digest for one recognized migration prefix.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EmbeddedMigrationPrefixDigest {
    /// Highest migration version included in this prefix.
    pub version: u32,
    /// Canonical SHA-256 digest for the prefix.
    pub digest: &'static str,
}

include!(concat!(env!("OUT_DIR"), "/migrations_embedded.rs"));

impl MigrationRunner {
    pub fn new(config: MigrationConfig) -> Self {
        Self {
            source: MigrationSource::Directory(config),
        }
    }

    /// Construct a runner over migrations embedded at compile time.
    ///
    /// Production CLI/server paths use this to avoid depending on the process
    /// working directory or re-hashing migration files at runtime.
    pub fn embedded() -> Self {
        Self {
            source: MigrationSource::Embedded(EMBEDDED_MIGRATIONS),
        }
    }

    /// Return the release-pinned schema compatibility contract.
    pub fn embedded_schema_contract() -> SchemaContract {
        EMBEDDED_SCHEMA_CONTRACT.to_owned()
    }

    /// Return the compatibility view of the release-pinned embedded contract.
    pub fn compatibility_contract() -> SchemaCompatibilityContract {
        let contract = Self::embedded_schema_contract();
        SchemaCompatibilityContract {
            tokeira_release: contract.tokeira_release,
            minimum_supported_version: contract.minimum_supported_version,
            target_version: contract.target_version,
            maximum_readable_version: contract.maximum_readable_version,
            migration_set_digest: contract.migration_set_digest,
        }
    }

    /// Return canonical digests for every recognized migration prefix.
    pub const fn embedded_prefix_digests() -> &'static [EmbeddedMigrationPrefixDigest] {
        EMBEDDED_MIGRATION_PREFIX_DIGESTS
    }

    /// Assess catalog and ledger state without issuing DDL or DML.
    pub async fn assess_connection(
        &self,
        connection: &mut PgConnection,
        contract: &SchemaCompatibilityContract,
        policy: SchemaMigrationPolicy,
    ) -> Result<SchemaDecision, SchemaCompatibilityError> {
        let observation =
            retry_schema!(read_schema_observation(connection, contract.target_version))?;
        let recognized = self
            .recognized_identities()
            .map_err(|error| SchemaCompatibilityError::InvalidMetadata(error.to_string()))?;
        Ok(assess_schema_compatibility(
            contract,
            &recognized,
            &observation,
            policy,
        ))
    }

    /// Install only the metadata needed to acquire the schema-migration claim.
    ///
    /// A new database cannot acquire a claim from a table that does not yet
    /// exist. The engine calls this after an automatic initialize/migrate
    /// decision and before claim acquisition. Validate-only and already
    /// compatible decisions issue no writes.
    pub async fn bootstrap_migration_coordination(
        &self,
        connection: &mut PgConnection,
        decision: &SchemaDecision,
    ) -> Result<(), SchemaCompatibilityError> {
        for statement in bootstrap_statements_for_decision(decision)?.iter().copied() {
            execute_bootstrap(connection, statement, DEFAULT_MIGRATION_OCC_RETRIES).await?;
        }
        Ok(())
    }

    /// Create an empty store, resuming from any verified prefix. Never use
    /// this on a served store because each recorded version can prevent
    /// the older release from restarting. Use [`Self::prepare`] there.
    ///
    /// The store keeps `shard_count` and refuses a start with another. Pass the
    /// count that its servers route by, after their storage defaults.
    pub async fn apply(&self, pool: &PgPool, shard_count: u32) -> Result<MigrationReport> {
        self.ensure_schema_version(pool).await?;
        let mut report = MigrationReport::default();
        let migrations = self.discover()?;
        let mut built = Vec::new();
        for batch in plain_batches(&migrations) {
            // A batch needs only one connection, even while several jobs run.
            let mut connection = pool.acquire().await?;
            self.apply_batch(
                &mut *connection,
                batch,
                shard_count,
                &mut built,
                &mut report,
            )
            .await?;
        }
        let mut connection = pool.acquire().await?;
        self.record_batch(&mut *connection, &built, shard_count, &mut report)
            .await?;
        Ok(report)
    }

    /// Create an empty store on one caller-owned connection. Never run
    /// this on a served store because it publishes the new version to
    /// older readers. Use [`Self::prepare`] there. `shard_count` is as for
    /// [`Self::apply`].
    pub async fn apply_connection(
        &self,
        connection: &mut PgConnection,
        shard_count: u32,
    ) -> Result<MigrationReport> {
        self.ensure_schema_version_connection(connection).await?;
        self.create(connection, shard_count).await
    }

    async fn create(
        &self,
        connection: &mut impl BatchSession,
        shard_count: u32,
    ) -> Result<MigrationReport> {
        let mut report = MigrationReport::default();
        let migrations = self.discover()?;
        let mut built = Vec::new();
        for batch in plain_batches(&migrations) {
            self.apply_batch(connection, batch, shard_count, &mut built, &mut report)
                .await?;
        }
        self.record_batch(connection, &built, shard_count, &mut report)
            .await?;
        Ok(report)
    }

    /// Build a batch and record it, except for what [`waits_for_the_last`]. That
    /// joins `built`.
    async fn apply_batch<'a>(
        &self,
        connection: &mut impl BatchSession,
        batch: &'a [MigrationFile],
        shard_count: u32,
        built: &mut Vec<BuiltMigration<'a>>,
        report: &mut MigrationReport,
    ) -> Result<()> {
        let mut builds = IndexBuilds::default();
        let mut pending = Vec::new();
        for migration in batch {
            if connection.applied(migration).await? {
                continue;
            }
            let started_at = Instant::now();
            if let Err(error) = builds.submit(connection, migration, &mut ()).await {
                if let Some(source) = error.database_error() {
                    record_migration_failure(migration, started_at.elapsed(), source);
                }
                return Err(error).with_context(|| {
                    format!(
                        "failed to apply migration V{:03}__{}",
                        migration.version, migration.name
                    )
                });
            }
            pending.push((migration, started_at));
        }
        // A reader can start on any prefix. Neither the version of a
        // building index nor a higher one may appear before validation.
        builds.finish(connection).await?;
        for (migration, started_at) in pending {
            let one = (migration, started_at.elapsed());
            if waits_for_the_last(migration) {
                built.push(one);
            } else {
                self.record_batch(connection, &[one], shard_count, report)
                    .await?;
            }
        }
        Ok(())
    }

    /// Record what is built. The release target takes effect together with all that
    /// waited for it, or not at all.
    async fn record_batch(
        &self,
        connection: &mut impl BatchSession,
        built: &[BuiltMigration<'_>],
        shard_count: u32,
        report: &mut MigrationReport,
    ) -> Result<()> {
        let Some(&(last, took)) = built.last() else {
            return Ok(());
        };
        let migrations: Vec<_> = built.iter().map(|(migration, _)| *migration).collect();
        match record_built(connection, &migrations, shard_count).await {
            Ok(true) => {
                for (migration, took) in built {
                    record_migration_success(migration, *took);
                }
                report.applied += built.len();
            }
            Ok(false) => report.prepared_at = connection.prepare_remaining(self).await?,
            Err(error) => {
                if let SchemaCompatibilityError::Database(source) = &error {
                    record_migration_failure(last, took, source);
                }
                return Err(error).with_context(|| {
                    format!(
                        "failed to record migration V{:03}__{}",
                        last.version, last.name
                    )
                });
            }
        }
        Ok(())
    }

    /// Take the served store's path from here on. A node took a shard while the store
    /// was still being created, so recording the target could strand it. `None` when
    /// another process has recorded the target in the meantime.
    async fn prepare_after_all(
        &self,
        connection: &mut PgConnection,
    ) -> Result<Option<u32>, SchemaCompatibilityError> {
        tracing::warn!(
            "a node began to serve this store before its creation had finished, so the rest is prepared for the first shard to move"
        );
        let current = self.prepare(connection).await?.current;
        Ok((current < EMBEDDED_SCHEMA_CONTRACT.target_version).then_some(current))
    }

    /// Apply an approved automatic decision under the schema-migration fence.
    ///
    /// Every migration statement, ledger record, and compatibility record uses
    /// a separate transaction. Only the versions above [`MINIMUM_SERVED_VERSION`]
    /// are recorded in one, at the end. The fence and complete applied ledger are
    /// revalidated before each new migration statement, so a crash or takeover
    /// can replay only idempotent work and never advance metadata speculatively.
    ///
    /// [`MINIMUM_SERVED_VERSION`]: super::MINIMUM_SERVED_VERSION
    /// `shard_count` is as for [`Self::apply`].
    pub async fn apply_decision(
        &self,
        connection: &mut PgConnection,
        decision: &SchemaDecision,
        shard_count: u32,
        leases: &ConnectionControlLeaseRepository,
        migration_lease: &mut ControlLeaseGuard,
        migration_gate: &OwnershipAdmissionGate,
    ) -> Result<MigrationReport, SchemaCompatibilityError> {
        if migration_lease.claim_name() != "schema-migration" {
            return Err(SchemaCompatibilityError::Fenced);
        }
        let target = match decision {
            SchemaDecision::Initialize { target } | SchemaDecision::Migrate { to: target, .. } => {
                *target
            }
            SchemaDecision::Compatible {
                current,
                legacy_backfill: true,
            } => {
                renew_migration_lease(connection, leases, migration_lease, migration_gate).await?;
                retry_schema!(ensure_migration_fence(connection, migration_lease))?;
                let recognized = self.recognized_identities().map_err(|error| {
                    SchemaCompatibilityError::InvalidMetadata(error.to_string())
                })?;
                let observed = retry_schema!(read_applied_migrations(connection))?;
                validate_applied_prefix(&recognized, &observed)?;
                execute_bootstrap(
                    connection,
                    schema_compatibility_bootstrap_sql(),
                    DEFAULT_MIGRATION_OCC_RETRIES,
                )
                .await?;
                retry_schema!(ensure_migration_fence(connection, migration_lease))?;
                self.persist_compatibility(connection, *current, migration_lease)
                    .await?;
                return Ok(MigrationReport::default());
            }
            SchemaDecision::Compatible { .. } | SchemaDecision::Prepared { .. } => {
                return Ok(MigrationReport::default());
            }
            SchemaDecision::Prepare { .. } => return Err(SchemaCompatibilityError::WrongStoreKind),
            SchemaDecision::MigrationRequired { current, target } => {
                return Err(SchemaCompatibilityError::MigrationRequired {
                    current: *current,
                    target: *target,
                });
            }
            SchemaDecision::Reject(incompatibility) => {
                return Err(SchemaCompatibilityError::Incompatible(
                    incompatibility.clone(),
                ));
            }
        };

        let contract = Self::compatibility_contract();
        if target != contract.target_version {
            return Err(SchemaCompatibilityError::InvalidMetadata(format!(
                "decision target V{target} differs from embedded target V{}",
                contract.target_version
            )));
        }
        // Claim-protected recovery metadata must exist before the first
        // per-version compatibility write. The ordinary migration loop still
        // records all three exact migration identities in version order.
        for statement in post_claim_bootstrap_statements().iter().copied() {
            renew_migration_lease(connection, leases, migration_lease, migration_gate).await?;
            execute_bootstrap(connection, statement, DEFAULT_MIGRATION_OCC_RETRIES).await?;
        }
        // Fence the interval after the final bootstrap; otherwise takeover
        // could occur after V066 and before the migration loop's first read.
        retry_schema!(ensure_migration_fence(connection, migration_lease))?;

        let migrations = self
            .discover()
            .map_err(|error| SchemaCompatibilityError::InvalidMetadata(error.to_string()))?;
        let recognized = migrations
            .iter()
            .map(MigrationFile::identity)
            .collect::<Vec<_>>();
        let mut built = Vec::new();
        let mut applied = 0;
        for migration in migrations
            .iter()
            .filter(|migration| migration.version <= target)
        {
            // The one connection this operation was admitted for renews the lease
            // and migrates in turn. A second one, taken while it holds the first,
            // could wait forever on itself. Each DSQL async-index wait, which may
            // block for long, begins with a fresh schema lease.
            renew_migration_lease(connection, leases, migration_lease, migration_gate).await?;
            retry_schema!(ensure_migration_fence(connection, migration_lease))?;
            let observed = retry_schema!(read_applied_migrations(connection))?;
            validate_applied_prefix(&recognized, &observed)?;
            if observed
                .iter()
                .any(|applied| applied.version == migration.version)
            {
                continue;
            }
            if migration.version == ENVELOPE_MIGRATION_VERSION {
                retry_schema!(ensure_no_pre_envelope_hot_state(connection))?;
            }
            // This path checks its fence before each statement, so no build may
            // still run when the next one begins.
            let mut builds = IndexBuilds::default();
            execute_migration_step(connection, migration, &mut builds, &mut ()).await?;
            if builds.pending() {
                renew_migration_lease(connection, leases, migration_lease, migration_gate).await?;
            }
            builds.finish(connection).await?;

            built.push(migration);
            if waits_for_the_last(migration) && migration.version < target {
                continue;
            }
            renew_migration_lease(connection, leases, migration_lease, migration_gate).await?;
            if !record_built(connection, &built, shard_count).await? {
                return Ok(MigrationReport {
                    applied,
                    prepared_at: self.prepare_after_all(connection).await?,
                });
            }
            retry_schema!(ensure_migration_fence(connection, migration_lease))?;
            self.persist_compatibility(connection, migration.version, migration_lease)
                .await?;
            applied += built.len();
            for migration in built.drain(..) {
                record_migration_success(migration, Duration::ZERO);
            }
        }
        Ok(MigrationReport {
            applied,
            prepared_at: None,
        })
    }

    async fn persist_compatibility(
        &self,
        connection: &mut PgConnection,
        version: u32,
        migration_lease: &ControlLeaseGuard,
    ) -> Result<(), SchemaCompatibilityError> {
        retry_schema!(ensure_migration_fence(connection, migration_lease))?;
        let recognized = self
            .recognized_identities()
            .map_err(|error| SchemaCompatibilityError::InvalidMetadata(error.to_string()))?;
        let digest = migration_set_digest(&recognized, version)
            .map_err(SchemaCompatibilityError::InvalidMetadata)?;
        let contract = Self::compatibility_contract();
        retry_schema!(write_compatibility(connection, version, &contract, &digest))
    }

    /// Return the ordered migration plan without touching the database.
    pub fn dry_run(&self) -> Result<Vec<MigrationPlan>> {
        self.discover()?
            .into_iter()
            .map(|migration| {
                Ok(MigrationPlan {
                    version: migration.version,
                    name: migration.name,
                    checksum: migration.checksum,
                    sql: migration.sql,
                })
            })
            .collect()
    }

    /// Validate migration files against Tokeira's DSQL-safe subset.
    ///
    /// This is intentionally local/static: it catches schema mistakes before a
    /// migration ever reaches a DSQL cluster.
    pub fn validate(&self) -> Result<Vec<super::ValidationIssue>> {
        let mut issues = Vec::new();
        for migration in self.discover()? {
            issues.extend(DdlValidator::validate(
                &migration.sql,
                &migration.path.display().to_string(),
            ));
            if count_statements(&migration.sql) != 1 {
                issues.push(super::ValidationIssue {
                    file: migration.path.display().to_string(),
                    line: 1,
                    kind: super::ValidationKind::PlPgsql,
                    message: "migration files must contain exactly one SQL statement".to_owned(),
                });
            }
        }
        Ok(issues)
    }

    /// Read the highest applied schema version from the target database.
    pub async fn status(&self, pool: &PgPool) -> Result<SchemaStatus> {
        let mut connection = pool.acquire().await?;
        self.status_connection(&mut connection).await
    }

    /// Report prepared work separately, so operators can see what older releases read.
    pub async fn status_connection(&self, connection: &mut PgConnection) -> Result<SchemaStatus> {
        // Mirrors `status(&PgPool)` for administrative commands that open a
        // single raw DSQL connection through the IAM connector.
        let current_version =
            match sqlx::query_scalar::<_, Option<i32>>("SELECT max(version) FROM schema_version")
                .fetch_optional(&mut *connection)
                .await
            {
                Ok(version) => version.flatten().map(u32::try_from).transpose()?,
                Err(error) if is_missing_schema_version(&error) => None,
                Err(error) => return Err(error.into()),
            };
        let prepared = read_prepared_migrations(
            connection,
            current_version.unwrap_or(0),
            EMBEDDED_SCHEMA_CONTRACT.target_version,
        )
        .await?
        .len();
        Ok(SchemaStatus {
            current_version,
            prepared,
            checked_at: OffsetDateTime::now_utc(),
        })
    }

    /// Discover and validate migration filenames, ordering, and contiguity.
    fn discover(&self) -> Result<Vec<MigrationFile>> {
        match &self.source {
            MigrationSource::Directory(config) => discover_directory_migrations(config),
            MigrationSource::Embedded(migrations) => Ok(migrations
                .iter()
                .map(|migration| MigrationFile {
                    version: migration.version,
                    name: migration.name.to_owned(),
                    path: PathBuf::from(migration.path),
                    sql: migration.sql.to_owned(),
                    checksum: migration.checksum.to_owned(),
                })
                .collect()),
        }
    }

    fn recognized_identities(&self) -> Result<Vec<MigrationIdentity>> {
        Ok(self
            .discover()?
            .iter()
            .map(MigrationFile::identity)
            .collect())
    }

    /// Bootstrap the migration metadata table.
    ///
    /// This statement is intentionally embedded instead of represented as a
    /// normal migration so a brand-new database can record V001 immediately.
    async fn ensure_schema_version(&self, pool: &PgPool) -> Result<()> {
        self.ensure_schema_version_connection(&mut *pool.acquire().await?)
            .await
    }

    async fn ensure_schema_version_connection(&self, connection: &mut PgConnection) -> Result<()> {
        execute_bootstrap(
            connection,
            SCHEMA_VERSION_BOOTSTRAP_SQL,
            DEFAULT_MIGRATION_OCC_RETRIES,
        )
        .await
        .map_err(SchemaCompatibilityError::from)?;
        Ok(())
    }
}

// Keep the real batch ordering testable without a database. The connection
// that submits the builds also checks the prefix and records validated work.
trait BatchSession: MigrationSession<Error = sqlx::Error> + IndexSession + CreationSession {
    async fn applied(&mut self, migration: &MigrationFile) -> Result<bool>;
    async fn prepare_remaining(
        &mut self,
        runner: &MigrationRunner,
    ) -> Result<Option<u32>, SchemaCompatibilityError>;
}

/// A migration whose index, if it is one, is valid, and how long that took.
type BuiltMigration<'a> = (&'a MigrationFile, Duration);

impl BatchSession for PgConnection {
    async fn prepare_remaining(
        &mut self,
        runner: &MigrationRunner,
    ) -> Result<Option<u32>, SchemaCompatibilityError> {
        runner.prepare_after_all(self).await
    }

    async fn applied(&mut self, migration: &MigrationFile) -> Result<bool> {
        let version = i32::try_from(migration.version)?;
        let row = retry_schema!(
            sqlx::query_as::<_, (String,)>(
                "SELECT checksum FROM schema_version WHERE version = $1",
            )
            .bind(version)
            .fetch_optional(&mut *self)
        )?;
        match row {
            Some((stored,)) => verify_checksum(migration.version, &stored, &migration.checksum),
            None => {
                if migration.version == ENVELOPE_MIGRATION_VERSION {
                    retry_schema!(ensure_no_pre_envelope_hot_state(self))?;
                }
                Ok(false)
            }
        }
    }
}

/// Repeat only this standalone `CREATE TABLE IF NOT EXISTS` on the session
/// whose catalog DSQL refreshed. Each table has its own retry budget.
pub(super) async fn execute_bootstrap(
    connection: &mut PgConnection,
    statement: &'static str,
    mut remaining: u32,
) -> Result<(), sqlx::Error> {
    loop {
        match sqlx::query(statement).execute(&mut *connection).await {
            Err(ref error) if wait_for_schema_retry(error, &mut remaining).await => {}
            result => return result.map(|_| ()),
        }
    }
}

fn bootstrap_statements_for_decision(
    decision: &SchemaDecision,
) -> Result<&'static [&'static str], SchemaCompatibilityError> {
    const COORDINATION_BOOTSTRAP: &[&str] =
        &[SCHEMA_VERSION_BOOTSTRAP_SQL, CONTROL_LEASE_BOOTSTRAP_SQL];
    match decision {
        SchemaDecision::Initialize { .. } | SchemaDecision::Migrate { .. } => {
            Ok(COORDINATION_BOOTSTRAP)
        }
        SchemaDecision::Compatible { .. }
        | SchemaDecision::Prepared { .. }
        | SchemaDecision::Prepare { .. } => Ok(&[]),
        SchemaDecision::MigrationRequired { current, target } => {
            Err(SchemaCompatibilityError::MigrationRequired {
                current: *current,
                target: *target,
            })
        }
        SchemaDecision::Reject(incompatibility) => Err(SchemaCompatibilityError::Incompatible(
            incompatibility.clone(),
        )),
    }
}

fn post_claim_bootstrap_statements() -> &'static [&'static str] {
    const APPLICATION_BOOTSTRAP: &[&str] = &[
        SCHEMA_VERSION_BOOTSTRAP_SQL,
        CONTROL_LEASE_BOOTSTRAP_SQL,
        SCHEMA_COMPATIBILITY_BOOTSTRAP_SQL,
    ];
    APPLICATION_BOOTSTRAP
}

pub(crate) async fn read_schema_observation(
    connection: &mut PgConnection,
    target: u32,
) -> Result<SchemaObservation, SchemaCompatibilityError> {
    // Read the digest first. A concurrent recorder can advance both tables
    // between reads. Lagging metadata is valid, metadata ahead of the ledger
    // would look like corruption.

    let compatibility = match sqlx::query_as::<_, (i32, String, String)>(
        "SELECT schema_version, tokeira_release, migration_set_digest \
         FROM schema_compatibility ORDER BY schema_version DESC LIMIT 1",
    )
    .fetch_optional(&mut *connection)
    .await
    {
        Ok(row) => row
            .map(
                |(version, release, digest)| -> Result<_, SchemaCompatibilityError> {
                    Ok(SchemaCompatibilityRecord {
                        schema_version: u32::try_from(version).map_err(|error| {
                            SchemaCompatibilityError::InvalidMetadata(format!(
                                "negative compatibility version: {error}"
                            ))
                        })?,
                        tokeira_release: release,
                        migration_set_digest: digest,
                    })
                },
            )
            .transpose()?,
        Err(error) if is_missing_schema_version(&error) => None,
        Err(error) => return Err(error.into()),
    };
    let applied_migrations = read_applied_migrations(connection).await?;
    let current = applied_migrations.last().map_or(0, |row| row.version);
    let mut observed = SchemaObservation {
        applied_migrations,
        compatibility,
        ..Default::default()
    };
    if current < target {
        observed.served = match connection.served().await {
            Ok(served) => served,
            Err(error) if is_missing_schema_version(&error) => false,
            Err(error) => return Err(error.into()),
        };
        if observed.served {
            observed.prepared_migrations =
                read_prepared_migrations(connection, current, target).await?;
        }
    }
    Ok(observed)
}

async fn read_prepared_migrations(
    connection: &mut PgConnection,
    current: u32,
    target: u32,
) -> Result<Vec<AppliedMigration>, SchemaCompatibilityError> {
    if current >= target {
        return Ok(Vec::new());
    }
    let rows = match sqlx::query_as::<_, (i32, String, String)>(
        "SELECT version, name, checksum FROM prepared_migration WHERE version > $1 AND version <= $2 ORDER BY version",
    )
    .bind(i64::from(current))
    .bind(i64::from(target))
    .fetch_all(&mut *connection).await {
        Ok(rows) => rows,
        Err(error) if is_missing_schema_version(&error) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    Ok(rows
        .into_iter()
        .map(|(version, name, checksum)| AppliedMigration {
            version: version as u32,
            name,
            checksum,
        })
        .collect())
}

async fn read_applied_migrations(
    connection: &mut PgConnection,
) -> Result<Vec<AppliedMigration>, SchemaCompatibilityError> {
    let rows = match sqlx::query_as::<_, (i32, String, String)>(
        "SELECT version, name, checksum FROM schema_version ORDER BY version",
    )
    .fetch_all(&mut *connection)
    .await
    {
        Ok(rows) => rows,
        Err(error) if is_missing_schema_version(&error) => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    rows.into_iter()
        .map(|(version, name, checksum)| {
            Ok(AppliedMigration {
                version: u32::try_from(version).map_err(|error| {
                    SchemaCompatibilityError::InvalidMetadata(format!(
                        "negative applied migration version: {error}"
                    ))
                })?,
                name,
                checksum,
            })
        })
        .collect()
}

fn validate_applied_prefix(
    recognized: &[MigrationIdentity],
    applied: &[AppliedMigration],
) -> Result<(), SchemaCompatibilityError> {
    let contract = MigrationRunner::compatibility_contract();
    let observed_version = applied.last().map(|migration| migration.version);
    for (index, observed) in applied.iter().enumerate() {
        let expected_version = u32::try_from(index + 1).map_err(|error| {
            SchemaCompatibilityError::InvalidMetadata(format!(
                "migration ledger length exceeds u32: {error}"
            ))
        })?;
        if observed.version != expected_version {
            return Err(incompatible(
                &contract,
                observed_version,
                super::SchemaIncompatibilityCategory::LedgerOrdering {
                    expected: expected_version,
                    observed: observed.version,
                },
            ));
        }
        let Some(expected) = recognized.get(index) else {
            return Err(incompatible(
                &contract,
                observed_version,
                super::SchemaIncompatibilityCategory::UnknownMigration {
                    version: observed.version,
                },
            ));
        };
        if observed.name != expected.name {
            return Err(incompatible(
                &contract,
                observed_version,
                super::SchemaIncompatibilityCategory::MigrationNameMismatch {
                    version: observed.version,
                    expected: expected.name.clone(),
                    observed: observed.name.clone(),
                },
            ));
        }
        if observed.checksum != expected.checksum {
            return Err(incompatible(
                &contract,
                observed_version,
                super::SchemaIncompatibilityCategory::ChecksumMismatch {
                    version: observed.version,
                    expected: expected.checksum.clone(),
                    observed: observed.checksum.clone(),
                },
            ));
        }
    }
    Ok(())
}

fn incompatible(
    contract: &SchemaCompatibilityContract,
    observed_version: Option<u32>,
    category: super::SchemaIncompatibilityCategory,
) -> SchemaCompatibilityError {
    SchemaCompatibilityError::Incompatible(SchemaIncompatibility {
        observed_version,
        minimum_supported_version: contract.minimum_supported_version,
        target_version: contract.target_version,
        maximum_readable_version: contract.maximum_readable_version,
        category,
    })
}

async fn renew_migration_lease(
    connection: &mut PgConnection,
    leases: &ConnectionControlLeaseRepository,
    guard: &mut ControlLeaseGuard,
    gate: &OwnershipAdmissionGate,
) -> Result<(), SchemaCompatibilityError> {
    retry_schema!(renew_migration_lease_once(connection, leases, guard, gate))
}

// A note also uses this renewal, but must restart its enclosing transaction.
async fn renew_migration_lease_once(
    connection: &mut PgConnection,
    leases: &ConnectionControlLeaseRepository,
    guard: &mut ControlLeaseGuard,
    gate: &OwnershipAdmissionGate,
) -> Result<(), SchemaCompatibilityError> {
    match leases
        .renew(
            connection,
            guard,
            SCHEMA_MIGRATION_LEASE_DURATION,
            SCHEMA_MIGRATION_ADMISSION_MARGIN,
            gate,
        )
        .await
    {
        Ok(_) => Ok(()),
        Err(ControlLeaseError::Fenced) => Err(SchemaCompatibilityError::Fenced),
        Err(error) => Err(SchemaCompatibilityError::ControlLease(error)),
    }
}

async fn ensure_migration_fence(
    connection: &mut PgConnection,
    guard: &ControlLeaseGuard,
) -> Result<(), SchemaCompatibilityError> {
    let owned = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM tokeira_control_lease WHERE claim_name = $1 \
         AND cluster_id = $2 AND cluster_arn = $3 AND owner_id = $4 \
         AND fence_token = $5 AND expires_at > now())",
    )
    .bind(guard.claim_name())
    .bind(&guard.cluster().cluster_id)
    .bind(&guard.cluster().cluster_arn)
    .bind(guard.owner_id())
    .bind(guard.fence_token())
    .fetch_one(&mut *connection)
    .await?;
    if !owned {
        return Err(SchemaCompatibilityError::Fenced);
    }
    Ok(())
}

async fn write_compatibility(
    connection: &mut PgConnection,
    version: u32,
    contract: &SchemaCompatibilityContract,
    digest: &str,
) -> Result<(), SchemaCompatibilityError> {
    sqlx::query(
        "INSERT INTO schema_compatibility \
             (schema_version, tokeira_release, migration_set_digest, recorded_at) \
             VALUES ($1, $2, $3, now()) ON CONFLICT (schema_version) DO NOTHING",
    )
    .bind(i32::try_from(version).map_err(|error| {
        SchemaCompatibilityError::InvalidMetadata(format!(
            "schema version does not fit DSQL integer: {error}"
        ))
    })?)
    .bind(&contract.tokeira_release)
    .bind(digest)
    .execute(&mut *connection)
    .await?;
    let stored = sqlx::query_as::<_, (String,)>(
        "SELECT migration_set_digest FROM schema_compatibility WHERE schema_version = $1",
    )
    .bind(i32::try_from(version).map_err(|error| {
        SchemaCompatibilityError::InvalidMetadata(format!(
            "schema version does not fit DSQL integer: {error}"
        ))
    })?)
    .fetch_one(&mut *connection)
    .await?;
    if stored.0 != digest {
        return Err(SchemaCompatibilityError::Incompatible(
            SchemaIncompatibility {
                observed_version: Some(version),
                minimum_supported_version: contract.minimum_supported_version,
                target_version: contract.target_version,
                maximum_readable_version: contract.maximum_readable_version,
                category: super::SchemaIncompatibilityCategory::DigestMismatch {
                    version,
                    expected: digest.to_owned(),
                    observed: stored.0,
                },
            },
        ));
    }
    Ok(())
}

async fn record_applied_migration(
    connection: &mut PgConnection,
    migration: &MigrationFile,
) -> Result<(), SchemaCompatibilityError> {
    let version = i32::try_from(migration.version).map_err(|error| {
        SchemaCompatibilityError::InvalidMetadata(format!(
            "migration version does not fit DSQL integer: {error}"
        ))
    })?;
    sqlx::query(
        "INSERT INTO schema_version (version, name, checksum, applied_at) \
         VALUES ($1, $2, $3, now()) ON CONFLICT (version) DO NOTHING",
    )
    .bind(version)
    .bind(&migration.name)
    .bind(&migration.checksum)
    .execute(&mut *connection)
    .await?;
    let stored = sqlx::query_as::<_, (String, String)>(
        "SELECT name, checksum FROM schema_version WHERE version = $1",
    )
    .bind(version)
    .fetch_one(&mut *connection)
    .await?;
    verify_stored_identity(migration, stored)
}

fn verify_stored_identity(
    migration: &MigrationFile,
    stored: (String, String),
) -> Result<(), SchemaCompatibilityError> {
    let contract = MigrationRunner::compatibility_contract();
    if stored.0 != migration.name {
        return Err(incompatible(
            &contract,
            Some(migration.version),
            super::SchemaIncompatibilityCategory::MigrationNameMismatch {
                version: migration.version,
                expected: migration.name.clone(),
                observed: stored.0,
            },
        ));
    }
    if stored.1 != migration.checksum {
        return Err(incompatible(
            &contract,
            Some(migration.version),
            super::SchemaIncompatibilityCategory::ChecksumMismatch {
                version: migration.version,
                expected: migration.checksum.clone(),
                observed: stored.1,
            },
        ));
    }
    Ok(())
}

async fn execute_migration_step(
    connection: &mut PgConnection,
    migration: &MigrationFile,
    builds: &mut IndexBuilds,
    lease: &mut impl BuildLease<PgConnection>,
) -> Result<(), SchemaCompatibilityError> {
    if !migration_is_idempotent(&migration.sql) {
        return Err(SchemaCompatibilityError::NonIdempotentMigration {
            version: migration.version,
        });
    }
    builds.submit(connection, migration, lease).await
}

/// Where one transactional attempt at a migration failed, so each caller keeps
/// its own error context.
#[derive(Debug)]
enum MigrationAttemptError<E> {
    /// Opening the transaction failed. Never retried.
    Begin(E),
    /// The migration's statement failed.
    Statement(E),
    /// The commit failed.
    Commit(E),
}

impl<E> MigrationAttemptError<E> {
    fn into_inner(self) -> E {
        match self {
            Self::Begin(error) | Self::Statement(error) | Self::Commit(error) => error,
        }
    }
}

/// One transactional attempt at a migration: begin, run its statement, commit.
#[async_trait::async_trait]
trait MigrationSession: Send {
    type Error: Send;

    /// Run `migration` in a new transaction and commit it. With `captures_job`,
    /// the statement's single text result, an `ASYNC` index build's job id, is
    /// returned.
    async fn attempt(
        &mut self,
        migration: &MigrationFile,
        captures_job: bool,
    ) -> Result<Option<String>, MigrationAttemptError<Self::Error>>;

    /// Whether a failed attempt may be retried in a new transaction.
    fn is_retryable(error: &Self::Error) -> bool;
}

#[async_trait::async_trait]
impl MigrationSession for PgConnection {
    type Error = sqlx::Error;

    // Caller-owned migration connection; cancelled startup stops its director.
    #[allow(clippy::disallowed_methods)]
    async fn attempt(
        &mut self,
        migration: &MigrationFile,
        captures_job: bool,
    ) -> Result<Option<String>, MigrationAttemptError<sqlx::Error>> {
        let mut transaction = self.begin().await.map_err(MigrationAttemptError::Begin)?;
        let job_id = if captures_job {
            // SQL safety: migration text comes from the embedded corpus or the trusted
            // operator-selected migration directory; applied checksums are verified
            // against the ledger. Request values are never interpolated into these bytes.
            sqlx::query_scalar::<_, String>(AssertSqlSafe(migration.sql.as_str()))
                .fetch_optional(&mut *transaction)
                .await
        } else {
            // SQL safety: as above.
            sqlx::query(AssertSqlSafe(migration.sql.as_str()))
                .execute(&mut *transaction)
                .await
                .map(|_| None)
        }
        .map_err(MigrationAttemptError::Statement)?;
        transaction
            .commit()
            .await
            .map_err(MigrationAttemptError::Commit)?;
        Ok(job_id)
    }

    fn is_retryable(error: &sqlx::Error) -> bool {
        schema_conflict(error)
    }
}

/// Retry a statement or commit reporting a DSQL conflict up to
/// [`DEFAULT_MIGRATION_OCC_RETRIES`] times. Retrying from the same session
/// refreshes its cached catalog after an OC001
/// (<https://docs.aws.amazon.com/aurora-dsql/latest/userguide/troubleshooting.html#troubleshooting-occ>).
async fn attempt_migration_with_retries<S>(
    session: &mut S,
    migration: &MigrationFile,
    captures_job: bool,
) -> Result<Option<String>, MigrationAttemptError<S::Error>>
where
    S: MigrationSession + ?Sized,
{
    let mut conflicts = 0_u32;
    loop {
        match session.attempt(migration, captures_job).await {
            Ok(job_id) => return Ok(job_id),
            Err(MigrationAttemptError::Statement(error) | MigrationAttemptError::Commit(error))
                if S::is_retryable(&error) && conflicts < DEFAULT_MIGRATION_OCC_RETRIES =>
            {
                conflicts += 1;
            }
            Err(error) => return Err(error),
        }
    }
}

pub(super) const DEFAULT_MIGRATION_OCC_RETRIES: u32 = 5;
const SCHEMA_RETRY_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

/// Keep the caller's budget across attempts, including when a lease
/// operation reports the catalog change on behalf of a migration.
pub(super) async fn wait_for_schema_retry(error: &sqlx::Error, remaining: &mut u32) -> bool {
    if *remaining == 0 || !schema_conflict(error) {
        return false;
    }
    *remaining -= 1;
    tracing::info!(
        sqlstate = sqlstate(error).as_deref().unwrap_or("unknown"),
        retries_left = *remaining,
        "retrying DSQL schema operation after a conflict"
    );
    tokio::time::sleep(SCHEMA_RETRY_INTERVAL).await;
    true
}

fn migration_is_idempotent(sql: &str) -> bool {
    let normalized = sql.to_ascii_uppercase();
    (normalized.contains("CREATE TABLE IF NOT EXISTS"))
        || (normalized.contains("CREATE INDEX ASYNC IF NOT EXISTS"))
        || (normalized.contains("CREATE UNIQUE INDEX ASYNC IF NOT EXISTS"))
        || (normalized.contains("ALTER TABLE") && normalized.contains("ADD COLUMN IF NOT EXISTS"))
        || (normalized.contains("INSERT INTO")
            && normalized.contains("ON CONFLICT")
            && normalized.contains("DO NOTHING"))
        || is_whole_drop(&normalized, "DROP TABLE IF EXISTS ")
        || is_whole_drop(&normalized, "DROP INDEX IF EXISTS ")
}

/// Whether a migration's whole statement is the permitted drop and one
/// object name. A drop that finds no object does nothing, so replaying one after
/// a crash between it and its ledger row is safe; a file with another statement
/// beside the drop would not replay as nothing, so it doesn't count.
fn is_whole_drop(normalized: &str, prefix: &str) -> bool {
    normalized
        .trim()
        .trim_end_matches(';')
        .trim_end()
        .strip_prefix(prefix)
        .map(str::trim)
        .is_some_and(|table| {
            !table.is_empty()
                && table
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric() || character == '_')
        })
}

fn is_occ_error(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database) if is_occ_sqlstate(database.code().as_deref())
    )
}

/// A conflict such as OC002 with SQLSTATE 40001 already matches by code.
/// The text check is a second guard for schema work safe to repeat.
/// Never infer a conflict from a transport error or a failed job's details.
pub(super) fn schema_conflict(error: &sqlx::Error) -> bool {
    let sqlx::Error::Database(db) = error else {
        return false;
    };
    // Syntax errors can quote the offending input. A connection
    // exception cannot be recovered by repeating a read on this session.
    if db
        .code()
        .is_some_and(|code| code == "42601" || code.starts_with("08"))
    {
        return false;
    }
    if is_occ_error(error) {
        return true;
    }
    let conflict = db.message().as_bytes().windows(7).any(|part| {
        part.starts_with(b"(OC") && part[3..6].iter().all(u8::is_ascii_digit) && part[6] == b')'
    });
    if conflict {
        static REPORTED: std::sync::Once = std::sync::Once::new();
        REPORTED.call_once(|| {
            tracing::warn!(
                sqlstate = db.code().as_deref().unwrap_or("unknown"),
                "DSQL reported a schema conflict outside SQLSTATE 40001"
            )
        });
    }
    conflict
}

fn is_occ_sqlstate(code: Option<&str>) -> bool {
    code == Some("40001")
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct AsyncIndexSpec {
    name: String,
    table: String,
    columns: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum AsyncIndexRecoveryAction {
    WaitForJob(String),
    ValidateCatalog,
}

fn parse_async_index_spec(sql: &str) -> Option<AsyncIndexSpec> {
    let flattened = sql.split_ascii_whitespace().collect::<Vec<_>>().join(" ");
    let tokens = flattened.split_ascii_whitespace().collect::<Vec<_>>();
    let async_position = tokens
        .iter()
        .position(|token| token.eq_ignore_ascii_case("ASYNC"))?;
    let mut name_position = async_position + 1;
    if tokens
        .get(name_position)
        .is_some_and(|token| token.eq_ignore_ascii_case("IF"))
    {
        name_position += 3;
    }
    let name = tokens.get(name_position)?.trim_matches('"').to_owned();
    let on_position = tokens
        .iter()
        .skip(name_position + 1)
        .position(|token| token.eq_ignore_ascii_case("ON"))?
        + name_position
        + 1;
    let table = tokens.get(on_position + 1)?.trim_matches('"').to_owned();
    let columns_start = flattened.find('(')? + 1;
    let columns_end = flattened[columns_start..].find(')')? + columns_start;
    let columns = flattened[columns_start..columns_end]
        .split(',')
        .filter_map(|column| column.split_ascii_whitespace().next())
        .map(|column| column.trim_matches('"').to_owned())
        .collect::<Vec<_>>();
    (!columns.is_empty()).then_some(AsyncIndexSpec {
        name,
        table,
        columns,
    })
}

async fn wait_for_async_index(
    connection: &mut impl IndexSession,
    spec: &AsyncIndexSpec,
    submitted_job_id: Option<&str>,
) -> Result<(), SchemaCompatibilityError> {
    tokio::time::timeout(
        builds::INDEX_WAIT,
        check_async_index(connection, spec, submitted_job_id),
    )
    .await
    .map_err(|_| index_timeout(spec))?
}

fn index_timeout(spec: &AsyncIndexSpec) -> SchemaCompatibilityError {
    SchemaCompatibilityError::IndexInvalid {
        index_name: spec.name.clone(),
        reason: "index validation timed out; retry to check the existing build".to_owned(),
    }
}

async fn check_async_index(
    connection: &mut impl IndexSession,
    spec: &AsyncIndexSpec,
    submitted_job_id: Option<&str>,
) -> Result<(), SchemaCompatibilityError> {
    // Job waits, recovery lookups and both catalog checks share one
    // retry budget. Repeating a read must never resubmit the DDL.
    let mut remaining = DEFAULT_MIGRATION_OCC_RETRIES;
    if let Some(job_id) = submitted_job_id {
        wait_for_job(connection, spec, job_id, &mut remaining).await?;
    }
    if retry_schema!(remaining, connection.index_is_valid(spec))? {
        return Ok(());
    }

    // `IF NOT EXISTS` returns no new job after a crash. Recover the recent
    // named build from `sys.jobs`; completed/failed jobs are retained only
    // briefly, so the catalog remains the final authority.
    let job = retry_schema!(remaining, connection.latest_job(spec))?;
    if let AsyncIndexRecoveryAction::WaitForJob(job_id) = classify_async_index_job(spec, job)? {
        wait_for_job(connection, spec, &job_id, &mut remaining).await?;
    }
    if retry_schema!(remaining, connection.index_is_valid(spec))? {
        Ok(())
    } else {
        Err(SchemaCompatibilityError::IndexInvalid {
            index_name: spec.name.clone(),
            reason: "catalog reports the named index absent, invalid, or structurally different"
                .to_owned(),
        })
    }
}

fn classify_async_index_job(
    spec: &AsyncIndexSpec,
    job: Option<IndexJob>,
) -> Result<AsyncIndexRecoveryAction, SchemaCompatibilityError> {
    match job {
        Some((job_id, status, _)) if status == "submitted" || status == "processing" => {
            Ok(AsyncIndexRecoveryAction::WaitForJob(job_id))
        }
        Some((_, status, details)) if status == "failed" => {
            Err(SchemaCompatibilityError::IndexFailed {
                index_name: spec.name.clone(),
                details: details.unwrap_or_else(|| "DSQL reported a failed index job".to_owned()),
            })
        }
        Some((_, status, _)) if status != "completed" => {
            Err(SchemaCompatibilityError::IndexInvalid {
                index_name: spec.name.clone(),
                reason: format!("unexpected DSQL job status {status}"),
            })
        }
        _ => Ok(AsyncIndexRecoveryAction::ValidateCatalog),
    }
}

async fn wait_for_job(
    connection: &mut impl IndexSession,
    spec: &AsyncIndexSpec,
    job_id: &str,
    remaining: &mut u32,
) -> Result<(), SchemaCompatibilityError> {
    if retry_schema!(*remaining, connection.completed(job_id))? {
        return Ok(());
    }
    let details = retry_schema!(*remaining, connection.failure_details(job_id))?;
    Err(SchemaCompatibilityError::IndexFailed {
        index_name: spec.name.clone(),
        details,
    })
}

type IndexJob = (String, String, Option<String>);

trait IndexSession {
    async fn completed(&mut self, job_id: &str) -> Result<bool, sqlx::Error>;
    async fn failure_details(&mut self, job_id: &str) -> Result<String, sqlx::Error>;
    async fn latest_job(&mut self, spec: &AsyncIndexSpec) -> Result<Option<IndexJob>, sqlx::Error>;
    async fn index_is_valid(&mut self, spec: &AsyncIndexSpec) -> Result<bool, sqlx::Error>;
}

impl IndexSession for PgConnection {
    async fn completed(&mut self, job_id: &str) -> Result<bool, sqlx::Error> {
        // sys.wait_for_job returns its Boolean output as the CALL result row.
        // Invoking it as a function fails with SQLSTATE 42809.
        sqlx::query_scalar("CALL sys.wait_for_job($1)")
            .bind(job_id)
            .fetch_one(self)
            .await
    }

    async fn failure_details(&mut self, job_id: &str) -> Result<String, sqlx::Error> {
        Ok(sqlx::query_as::<_, (String, Option<String>)>(
            "SELECT status, details FROM sys.jobs WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_optional(self)
        .await?
        .map(|(status, details)| {
            details.unwrap_or_else(|| format!("DSQL job ended with status {status}"))
        })
        .unwrap_or_else(|| "DSQL job disappeared before catalog validation".to_owned()))
    }

    async fn latest_job(&mut self, spec: &AsyncIndexSpec) -> Result<Option<IndexJob>, sqlx::Error> {
        sqlx::query_as(
            "SELECT job_id, status, details FROM sys.jobs WHERE job_type = 'INDEX_BUILD' \
             AND (object_name = $1 OR object_name = $2) ORDER BY update_time DESC LIMIT 1",
        )
        .bind(&spec.name)
        .bind(format!("public.{}", spec.name))
        .fetch_optional(self)
        .await
    }

    async fn index_is_valid(&mut self, spec: &AsyncIndexSpec) -> Result<bool, sqlx::Error> {
        let catalog = sqlx::query_as::<_, (bool, String)>(
            "SELECT i.indisvalid, pg_get_indexdef(i.indexrelid) FROM pg_index i \
         JOIN pg_class c ON c.oid = i.indexrelid \
         JOIN pg_namespace n ON n.oid = c.relnamespace \
         WHERE c.relname = $1 AND n.nspname = current_schema()",
        )
        .bind(&spec.name)
        .fetch_optional(self)
        .await?;
        let Some((valid, definition)) = catalog else {
            return Ok(false);
        };
        if !valid {
            return Ok(false);
        }
        Ok(index_definition_matches(spec, valid, &definition))
    }
}

fn index_definition_matches(spec: &AsyncIndexSpec, valid: bool, definition: &str) -> bool {
    let definition = definition.to_ascii_lowercase();
    let expected_table = spec.table.to_ascii_lowercase();
    valid
        && definition.contains(&expected_table)
        && spec
            .columns
            .iter()
            .all(|column| definition.contains(&column.to_ascii_lowercase()))
}

fn discover_directory_migrations(config: &MigrationConfig) -> Result<Vec<MigrationFile>> {
    let mut migrations = Vec::new();
    for entry in fs::read_dir(&config.migrations_dir).with_context(|| {
        format!(
            "failed to read migration directory {}",
            config.migrations_dir.display()
        )
    })? {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("sql") {
            continue;
        }
        let filename = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| anyhow!("invalid migration filename {}", path.display()))?;
        let (version, name) = parse_migration_filename(filename)?;
        let sql = fs::read_to_string(&path)
            .with_context(|| format!("failed to read migration {}", path.display()))?;
        let checksum = checksum(&sql);
        migrations.push(MigrationFile {
            version,
            name,
            path,
            sql,
            checksum,
        });
    }
    migrations.sort_by_key(|migration| migration.version);
    // Gaps are rejected even when missing migrations would not be immediately
    // needed. A gap means two environments could reach different schemas while
    // claiming the same highest version.
    for pair in migrations.windows(2) {
        if pair[0].version == pair[1].version {
            bail!("duplicate migration version {}", pair[0].version);
        }
        if pair[0].version + 1 != pair[1].version {
            bail!(
                "migration version gap between {} and {}",
                pair[0].version,
                pair[1].version
            );
        }
    }
    Ok(migrations)
}

fn verify_checksum(version: u32, stored: &str, file: &str) -> Result<bool> {
    if stored == file {
        return Ok(true);
    }
    bail!("checksum mismatch for migration {version}: stored={stored}, file={file}")
}

fn record_migration_success(migration: &MigrationFile, duration: std::time::Duration) {
    storage_metrics::record_migration_applied(OutcomeLabel::Success);
    storage_metrics::record_migration_duration(OutcomeLabel::Success, duration);
    tracing::info!(
        migration_file = %migration.path.display(),
        migration_version = migration.version,
        migration_name = %migration.name,
        duration_ms = duration.as_millis() as u64,
        schema_version = migration.version,
        "applied DSQL migration"
    );
}

fn record_migration_failure(
    migration: &MigrationFile,
    duration: std::time::Duration,
    error: &sqlx::Error,
) {
    storage_metrics::record_migration_applied(OutcomeLabel::Failure);
    storage_metrics::record_migration_duration(OutcomeLabel::Failure, duration);
    mark_error_biased_sample(ErrorBiasedSamplingReason::MigrationFailure);
    tracing::error!(
        migration_file = %migration.path.display(),
        migration_version = migration.version,
        migration_name = %migration.name,
        duration_ms = duration.as_millis() as u64,
        error_class = migration_error_class(error),
        sqlstate = sqlstate(error).as_deref().unwrap_or("unknown"),
        "failed to apply DSQL migration"
    );
}

fn migration_error_class(error: &sqlx::Error) -> &'static str {
    match error {
        sqlx::Error::Database(_) => "database",
        sqlx::Error::Io(_) => "io",
        sqlx::Error::Tls(_) => "tls",
        sqlx::Error::PoolTimedOut => "pool_timeout",
        sqlx::Error::PoolClosed => "pool_closed",
        sqlx::Error::WorkerCrashed => "worker_crashed",
        _ => "sqlx",
    }
}

pub(super) fn sqlstate(error: &sqlx::Error) -> Option<String> {
    match error {
        sqlx::Error::Database(database) => database.code().map(|code| code.into_owned()),
        _ => None,
    }
}

fn is_missing_schema_version(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(database_error)
            if database_error.code().as_deref() == Some("42P01")
    )
}

/// Parse `VNNN__snake_case_name.sql`.
///
/// The zero-padded format keeps filesystem order readable, while the numeric
/// version is still parsed as an integer for gap detection.
pub fn parse_migration_filename(filename: &str) -> Result<(u32, String)> {
    let Some(rest) = filename.strip_prefix('V') else {
        bail!("migration filename must start with V");
    };
    let Some((version, description)) = rest.split_once("__") else {
        bail!("migration filename must contain __ separator");
    };
    let Some(description) = description.strip_suffix(".sql") else {
        bail!("migration filename must end with .sql");
    };
    if version.is_empty() || !version.chars().all(|ch| ch.is_ascii_digit()) {
        bail!("migration version must be a zero-padded integer");
    }
    if description.is_empty()
        || !description
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
    {
        bail!("migration description must be snake_case");
    }
    Ok((version.parse()?, description.to_owned()))
}

fn checksum(sql: &str) -> String {
    sha256_hex(sql.as_bytes())
}

/// Approximate statement count for the one-DDL-per-file safety check.
///
/// This is a heuristic — it splits on `;` and filters empty/comment lines.
/// It will miscount if a string literal contains a semicolon. Since we
/// require one DDL per migration file, this is a safety net, not a parser.
fn count_statements(sql: &str) -> usize {
    sql.split(';')
        .map(str::trim)
        .filter(|statement| !statement.is_empty() && !statement.starts_with("--"))
        .count()
}

#[cfg(test)]
#[path = "migration/schema_bootstrap_property_tests.rs"]
mod schema_bootstrap_property_tests;

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        fs,
        path::{Path, PathBuf},
    };

    use metrics::with_local_recorder;
    use metrics_util::debugging::DebuggingRecorder;
    use proptest::prelude::*;

    use super::{
        AsyncIndexRecoveryAction, MigrationFile, MigrationRunner, SchemaCompatibilityError,
        checksum, classify_async_index_job, index_definition_matches, migration_is_idempotent,
        parse_async_index_spec, parse_migration_filename,
    };
    use crate::{
        dsql::{MigrationConfig, SchemaDecision},
        metrics::{MIGRATION_APPLIED_TOTAL, MIGRATION_DURATION_SECONDS},
    };

    #[test]
    fn parses_valid_filename() {
        let (version, name) = parse_migration_filename("V001__schema_version.sql").unwrap();
        assert_eq!(version, 1);
        assert_eq!(name, "schema_version");
    }

    #[test]
    fn rejects_invalid_filename() {
        assert!(parse_migration_filename("001_schema_version.sql").is_err());
    }

    #[tokio::test]
    async fn dry_run_returns_sorted_migrations() {
        let dir = temp_migration_dir("dry_run_returns_sorted_migrations");
        write_migration(
            &dir,
            "V002__second.sql",
            "CREATE TABLE IF NOT EXISTS second (id UUID);",
        );
        write_migration(
            &dir,
            "V001__first.sql",
            "CREATE TABLE IF NOT EXISTS first (id UUID);",
        );

        let runner = MigrationRunner::new(MigrationConfig {
            migrations_dir: dir.clone(),
        });
        let plans = runner.dry_run().unwrap();

        assert_eq!(plans[0].version, 1);
        assert_eq!(plans[1].version, 2);
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn detects_version_gaps() {
        let dir = temp_migration_dir("detects_version_gaps");
        write_migration(
            &dir,
            "V001__first.sql",
            "CREATE TABLE IF NOT EXISTS first (id UUID);",
        );
        write_migration(
            &dir,
            "V003__third.sql",
            "CREATE TABLE IF NOT EXISTS third (id UUID);",
        );

        let runner = MigrationRunner::new(MigrationConfig {
            migrations_dir: dir.clone(),
        });

        assert!(runner.validate().is_err());
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn detects_checksum_mismatch() {
        assert!(super::verify_checksum(7, "stored", "file").is_err());
        assert!(super::verify_checksum(7, "same", "same").unwrap());
    }

    #[test]
    fn migration_success_and_failure_record_metrics_without_filename_labels() {
        let recorder = DebuggingRecorder::new();
        let migration = MigrationFile {
            version: 7,
            name: "add_visibility_index".to_string(),
            path: PathBuf::from("V007__add_visibility_index.sql"),
            sql: "CREATE TABLE example (id UUID);".to_string(),
            checksum: "checksum".to_string(),
        };

        with_local_recorder(&recorder, || {
            super::record_migration_success(&migration, std::time::Duration::from_millis(12));
            super::record_migration_failure(
                &migration,
                std::time::Duration::from_millis(34),
                &sqlx::Error::RowNotFound,
            );
        });

        let entries = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .map(|(key, _, _, _)| {
                let labels = key
                    .key()
                    .labels()
                    .map(|label| (label.key().to_string(), label.value().to_string()))
                    .collect::<HashMap<_, _>>();
                (key.key().name().to_string(), labels)
            })
            .collect::<Vec<_>>();
        assert_metric_with_status(&entries, MIGRATION_APPLIED_TOTAL, "success");
        assert_metric_with_status(&entries, MIGRATION_APPLIED_TOTAL, "failure");
        assert_metric_with_status(&entries, MIGRATION_DURATION_SECONDS, "success");
        assert_metric_with_status(&entries, MIGRATION_DURATION_SECONDS, "failure");

        for (_, labels) in entries {
            assert!(!labels.contains_key("migration_file"));
            assert!(!labels.contains_key("migration_name"));
        }
    }

    #[test]
    fn non_database_migration_errors_have_no_sqlstate() {
        assert_eq!(
            super::migration_error_class(&sqlx::Error::RowNotFound),
            "sqlx"
        );
        assert!(super::sqlstate(&sqlx::Error::RowNotFound).is_none());
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        #[test]
        fn filename_parser_accepts_expected_pattern(version in 1u32..999, name in "[a-z][a-z0-9_]{0,20}") {
            let filename = format!("V{version:03}__{name}.sql");
            let (parsed_version, parsed_name) = parse_migration_filename(&filename).unwrap();
            prop_assert_eq!(parsed_version, version);
            prop_assert_eq!(parsed_name, name);
        }

        #[test]
        fn migration_versions_sort_strictly(mut versions in proptest::collection::vec(1u32..1000, 1..64)) {
            versions.sort_unstable();
            versions.dedup();
            let sorted = versions.clone();
            prop_assert!(sorted.windows(2).all(|pair| pair[0] < pair[1]));
        }

        #[test]
        fn checksum_is_deterministic(bytes in proptest::collection::vec(any::<u8>(), 0..512)) {
            let sql = String::from_utf8_lossy(&bytes);
            prop_assert_eq!(checksum(&sql), checksum(&sql));
        }

        // Feature: managed-embedded-dsql, Property 8: migration replay is serialized, fenced, and idempotent
        #[test]
        fn migration_replay_model_is_serialized_fenced_and_idempotent(
            target in 1_usize..40,
            events in proptest::collection::vec(
                (any::<bool>(), any::<bool>(), 0_u8..8, any::<bool>(), any::<bool>()),
                1..200,
            ),
        ) {
            let mut physical = vec![false; target];
            let mut ledger = vec![false; target];
            let mut fenced = false;
            let mut explicit_failure = false;
            for (crash_after_operation, competing_owner, occ_conflicts, async_index_failed, checksum_drift) in events {
                if fenced || explicit_failure {
                    break;
                }
                if competing_owner {
                    fenced = true;
                    continue;
                }
                let Some(version) = ledger.iter().position(|recorded| !recorded) else {
                    break;
                };
                if checksum_drift && version > 0 {
                    explicit_failure = true;
                    continue;
                }
                if occ_conflicts > super::DEFAULT_MIGRATION_OCC_RETRIES as u8 {
                    explicit_failure = true;
                    continue;
                }
                // Re-execution after a crash is a logical no-op because every
                // migration admitted to this path is proven idempotent.
                physical[version] = true;
                if async_index_failed {
                    explicit_failure = true;
                    continue;
                }
                if !crash_after_operation {
                    ledger[version] = true;
                }
                prop_assert!(ledger
                    .iter()
                    .zip(&physical)
                    .all(|(recorded, completed)| !recorded || *completed));
                let prefix = ledger.iter().take_while(|recorded| **recorded).count();
                prop_assert!(ledger[prefix..].iter().all(|recorded| !recorded));
            }

            let before_recovery = physical.clone();
            if !fenced && !explicit_failure {
                for version in 0..target {
                    physical[version] = true;
                    ledger[version] = true;
                }
                prop_assert!(ledger.iter().all(|recorded| *recorded));
                prop_assert!(physical.iter().all(|completed| *completed));
                prop_assert!(before_recovery
                    .iter()
                    .enumerate()
                    .all(|(version, completed)| !completed || physical[version]));
            }
        }
    }

    #[test]
    fn every_embedded_migration_is_proven_idempotent() {
        let plans = MigrationRunner::embedded()
            .dry_run()
            .expect("embedded migrations are valid");
        assert_eq!(plans.len(), 165);
        for plan in plans {
            assert!(
                migration_is_idempotent(&plan.sql),
                "V{} must be replayable after a lost migration acknowledgment",
                plan.version
            );
        }
    }

    #[test]
    fn add_column_is_idempotent_only_with_if_not_exists() {
        assert!(migration_is_idempotent(
            "ALTER TABLE workflow_hot ADD COLUMN IF NOT EXISTS history_size_bytes BIGINT;"
        ));
        assert!(!migration_is_idempotent(
            "ALTER TABLE workflow_hot ADD COLUMN history_size_bytes BIGINT;"
        ));
        assert!(!migration_is_idempotent(
            "ALTER TABLE workflow_hot DROP COLUMN IF EXISTS history_size_bytes;"
        ));
    }

    #[test]
    fn an_index_drop_is_idempotent_only_with_if_exists_and_alone() {
        assert!(migration_is_idempotent(
            "DROP INDEX IF EXISTS idx_activity_dispatch_queue;"
        ));
        assert!(!migration_is_idempotent(
            "DROP INDEX idx_activity_dispatch_queue;"
        ));
        assert!(!migration_is_idempotent(
            "DROP INDEX IF EXISTS a; DROP INDEX b;"
        ));
        assert!(!migration_is_idempotent("DROP INDEX IF EXISTS a CASCADE;"));
    }

    #[test]
    fn a_table_drop_is_idempotent_only_with_if_exists_and_alone() {
        assert!(migration_is_idempotent(
            "DROP TABLE IF EXISTS activity_state;\n"
        ));
        assert!(migration_is_idempotent(
            "drop table if exists activity_state"
        ));
        assert!(!migration_is_idempotent("DROP TABLE activity_state;"));
        assert!(!migration_is_idempotent(
            "DROP TABLE IF EXISTS activity_state; DELETE FROM workflow_hot;"
        ));
    }

    /// A release migrates to the newest migration it embeds and reads no
    /// further, so a contract left behind its migrations fails here rather
    /// than on a cluster. A release that embeds a migration it only reads,
    /// past its target, relaxes this to target <= maximum readable <= newest.
    #[test]
    fn the_contract_reaches_the_newest_embedded_migration() {
        let newest = MigrationRunner::embedded()
            .dry_run()
            .expect("embedded migrations are valid")
            .last()
            .expect("the release embeds migrations")
            .version;
        let contract = MigrationRunner::compatibility_contract();
        assert_eq!(
            (contract.target_version, contract.maximum_readable_version),
            (newest, newest)
        );
    }

    #[test]
    fn async_index_parser_extracts_named_catalog_identity() {
        let spec = parse_async_index_spec(
            "CREATE UNIQUE INDEX ASYNC IF NOT EXISTS idx_example ON records (namespace_id, run_id);",
        )
        .expect("valid async index is recognized");
        assert_eq!(spec.name, "idx_example");
        assert_eq!(spec.table, "records");
        assert_eq!(spec.columns, ["namespace_id", "run_id"]);
    }

    #[test]
    fn bootstrap_statements_are_exact_migration_bytes() {
        assert_eq!(
            super::SCHEMA_VERSION_BOOTSTRAP_SQL,
            include_str!("../../migrations/V001__schema_version.sql")
        );
        assert_eq!(
            super::schema_compatibility_bootstrap_sql(),
            include_str!("../../migrations/V066__schema_compatibility.sql")
        );
        assert_eq!(
            super::control_lease_bootstrap_sql(),
            include_str!("../../migrations/V067__tokeira_control_lease.sql")
        );
        assert_eq!(
            super::post_claim_bootstrap_statements(),
            &[
                include_str!("../../migrations/V001__schema_version.sql"),
                include_str!("../../migrations/V067__tokeira_control_lease.sql"),
                include_str!("../../migrations/V066__schema_compatibility.sql"),
            ]
        );

        let migration = MigrationRunner::embedded()
            .dry_run()
            .expect("embedded migrations are valid")
            .into_iter()
            .find(|migration| migration.version == 66)
            .expect("V066 remains an ordinary migration");
        assert_eq!(migration.name, "schema_compatibility");
        assert_eq!(migration.sql, super::schema_compatibility_bootstrap_sql());
    }

    #[test]
    fn bootstrap_writes_only_for_automatic_schema_changes() {
        assert_eq!(
            super::bootstrap_statements_for_decision(&SchemaDecision::Initialize { target: 67 })
                .expect("initialize bootstrap")
                .len(),
            2
        );
        assert_eq!(
            super::bootstrap_statements_for_decision(&SchemaDecision::Migrate { from: 66, to: 67 })
                .expect("migration bootstrap")
                .len(),
            2
        );
        assert!(
            super::bootstrap_statements_for_decision(&SchemaDecision::Compatible {
                current: 67,
                legacy_backfill: false,
            })
            .expect("compatible schema")
            .is_empty()
        );
        assert!(matches!(
            super::bootstrap_statements_for_decision(&SchemaDecision::MigrationRequired {
                current: 0,
                target: 67,
            }),
            Err(SchemaCompatibilityError::MigrationRequired { .. })
        ));
    }

    #[test]
    fn migration_required_error_is_actionable() {
        let error = SchemaCompatibilityError::MigrationRequired {
            current: 12,
            target: 67,
        };
        assert_eq!(
            error.to_string(),
            "schema migration required: current V12, target V67"
        );
    }

    #[test]
    fn only_serialization_failure_sqlstate_is_retryable() {
        assert!(super::is_occ_sqlstate(Some("40001")));
        assert!(!super::is_occ_sqlstate(Some("40P01")));
        assert!(!super::is_occ_sqlstate(Some("23505")));
        assert!(!super::is_occ_sqlstate(None));
    }

    #[test]
    fn lost_async_index_jobs_fall_back_to_catalog_validation() {
        let spec = parse_async_index_spec(
            "CREATE INDEX ASYNC IF NOT EXISTS idx_example ON records (namespace_id, run_id);",
        )
        .expect("valid index fixture");
        assert_eq!(
            classify_async_index_job(&spec, None).expect("lost job is recoverable"),
            AsyncIndexRecoveryAction::ValidateCatalog
        );
        assert_eq!(
            classify_async_index_job(
                &spec,
                Some(("job-1".to_owned(), "processing".to_owned(), None)),
            )
            .expect("active job is recoverable"),
            AsyncIndexRecoveryAction::WaitForJob("job-1".to_owned())
        );
        assert!(matches!(
            classify_async_index_job(
                &spec,
                Some((
                    "job-2".to_owned(),
                    "failed".to_owned(),
                    Some("build failed".to_owned()),
                )),
            ),
            Err(SchemaCompatibilityError::IndexFailed { .. })
        ));
        assert!(matches!(
            classify_async_index_job(
                &spec,
                Some(("job-3".to_owned(), "unknown".to_owned(), None)),
            ),
            Err(SchemaCompatibilityError::IndexInvalid { .. })
        ));
    }

    #[test]
    fn invalid_or_structurally_different_indexes_are_rejected() {
        let spec = parse_async_index_spec(
            "CREATE INDEX ASYNC IF NOT EXISTS idx_example ON records (namespace_id, run_id);",
        )
        .expect("valid index fixture");
        let matching =
            "CREATE INDEX idx_example ON public.records USING btree (namespace_id, run_id)";
        assert!(index_definition_matches(&spec, true, matching));
        assert!(!index_definition_matches(&spec, false, matching));
        assert!(!index_definition_matches(
            &spec,
            true,
            "CREATE INDEX idx_example ON public.other USING btree (namespace_id)"
        ));
    }

    fn temp_migration_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "tokeira_dsql_migration_{name}_{}",
            std::process::id()
        ));
        if dir.exists() {
            fs::remove_dir_all(&dir).unwrap();
        }
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_migration(dir: &Path, filename: &str, sql: &str) {
        fs::write(dir.join(filename), sql).unwrap();
    }

    fn assert_metric_with_status(
        entries: &[(String, HashMap<String, String>)],
        metric: &str,
        status: &str,
    ) {
        assert!(entries.iter().any(|(name, labels)| {
            name == metric && labels.get("status").is_some_and(|value| value == status)
        }));
    }

    // Feature: migration-runner-occ-retry. The retry loop the guarded step and
    // the plain runner paths share, over a scripted session.

    /// A [`super::MigrationSession`] that answers each attempt from a script.
    struct ScriptedSession {
        outcomes: std::collections::VecDeque<
            Result<Option<String>, super::MigrationAttemptError<ScriptedError>>,
        >,
        attempts: usize,
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    struct ScriptedError {
        retryable: bool,
    }

    #[async_trait::async_trait]
    impl super::MigrationSession for ScriptedSession {
        type Error = ScriptedError;

        async fn attempt(
            &mut self,
            _migration: &MigrationFile,
            _captures_job: bool,
        ) -> Result<Option<String>, super::MigrationAttemptError<ScriptedError>> {
            self.attempts += 1;
            self.outcomes
                .pop_front()
                .expect("the session was attempted more often than the script allows")
        }

        fn is_retryable(error: &ScriptedError) -> bool {
            error.retryable
        }
    }

    /// A migration the guarded step would refuse as not idempotent, so the
    /// tests below show that the retry doesn't depend on idempotency.
    fn scripted_migration() -> MigrationFile {
        MigrationFile {
            version: 47,
            name: "scripted".to_string(),
            path: PathBuf::from("V047__scripted.sql"),
            sql: "CREATE TABLE scripted (id UUID PRIMARY KEY);".to_string(),
            checksum: "checksum".to_string(),
        }
    }

    /// A failed attempt: on the statement when `on_statement`, else on the commit.
    fn failure(
        on_statement: bool,
        retryable: bool,
    ) -> Result<Option<String>, super::MigrationAttemptError<ScriptedError>> {
        let error = ScriptedError { retryable };
        Err(if on_statement {
            super::MigrationAttemptError::Statement(error)
        } else {
            super::MigrationAttemptError::Commit(error)
        })
    }

    fn run_script(
        outcomes: Vec<Result<Option<String>, super::MigrationAttemptError<ScriptedError>>>,
    ) -> (
        Result<Option<String>, super::MigrationAttemptError<ScriptedError>>,
        usize,
    ) {
        let mut session = ScriptedSession {
            outcomes: outcomes.into(),
            attempts: 0,
        };
        let migration = scripted_migration();
        let result = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(super::attempt_migration_with_retries(
                &mut session,
                &migration,
                false,
            ));
        (result, session.attempts)
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(100))]

        // Property 1: a conflict is retried and the migration is recorded once.
        // Below the limit, every conflict on the statement or the commit is
        // retried, and the migration succeeds on the attempt after the last one.
        #[test]
        fn conflicts_below_the_limit_are_retried(
            conflicts in prop::collection::vec(any::<bool>(), 0..=super::DEFAULT_MIGRATION_OCC_RETRIES as usize),
        ) {
            let mut outcomes = conflicts
                .iter()
                .map(|on_statement| failure(*on_statement, true))
                .collect::<Vec<_>>();
            outcomes.push(Ok(Some("job".to_string())));
            let (result, attempts) = run_script(outcomes);
            prop_assert_eq!(result.ok(), Some(Some("job".to_string())));
            prop_assert_eq!(attempts, conflicts.len() + 1);
        }

        // Property 1, at the limit: one conflict more than the retries allow
        // ends the migration with the last conflict, where it happened.
        #[test]
        fn conflicts_past_the_limit_stop_with_the_last(
            conflicts in prop::collection::vec(
                any::<bool>(),
                super::DEFAULT_MIGRATION_OCC_RETRIES as usize + 1..=super::DEFAULT_MIGRATION_OCC_RETRIES as usize + 1,
            ),
        ) {
            let outcomes = conflicts
                .iter()
                .map(|on_statement| failure(*on_statement, true))
                .collect::<Vec<_>>();
            let (result, attempts) = run_script(outcomes);
            let last_on_statement = *conflicts.last().expect("at least one conflict");
            match result {
                Err(super::MigrationAttemptError::Statement(_)) => prop_assert!(last_on_statement),
                Err(super::MigrationAttemptError::Commit(_)) => prop_assert!(!last_on_statement),
                other => prop_assert!(false, "unexpected result {other:?}"),
            }
            prop_assert_eq!(attempts, super::DEFAULT_MIGRATION_OCC_RETRIES as usize + 1);
        }
    }

    // Property 2: other failures stop the run, on the statement or the commit.
    #[test]
    fn a_failure_that_is_not_a_conflict_is_not_retried() {
        for on_statement in [true, false] {
            let (result, attempts) = run_script(vec![failure(on_statement, false)]);
            assert!(result.is_err());
            assert_eq!(attempts, 1);
        }
    }

    // A failure to open the transaction is never retried, as before.
    #[test]
    fn a_failure_to_begin_is_not_retried() {
        let (result, attempts) = run_script(vec![Err(super::MigrationAttemptError::Begin(
            ScriptedError { retryable: true },
        ))]);
        assert!(matches!(
            result,
            Err(super::MigrationAttemptError::Begin(_))
        ));
        assert_eq!(attempts, 1);
    }

    // The retry tests run a migration that the guarded step's idempotency
    // check refuses; the shared loop retries it all the same.
    #[test]
    fn the_retried_migration_is_one_the_guarded_step_refuses() {
        assert!(!super::migration_is_idempotent(&scripted_migration().sql));
    }
}
