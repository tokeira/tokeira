//! Prepare additive DDL while older processes serve. The separate record
//! transaction is the first operation visible to their startup check.

use std::time::{Duration, Instant};

use sqlx::{Connection, PgConnection, Postgres, Transaction};
use tokeira_types::IncarnationId;

use super::{
    BuildLease, ConnectionControlLeaseRepository, ControlLeaseGuard, DEFAULT_MIGRATION_OCC_RETRIES,
    IndexBuilds, MigrationFile, MigrationRunner, OwnershipAdmissionGate,
    SCHEMA_MIGRATION_ADMISSION_MARGIN, SCHEMA_MIGRATION_LEASE_DURATION,
    SchemaCompatibilityContract, SchemaCompatibilityError as Error, SchemaDecision,
    SchemaMigrationPolicy, SchemaObservation, assess_schema_compatibility, ensure_migration_fence,
    execute_bootstrap, execute_migration_step, migration_set_digest, read_schema_observation,
    record_applied_migration, renew_migration_lease, renew_migration_lease_once,
    verify_stored_identity, write_compatibility,
};
use crate::dsql::{
    ControlLeaseAcquireRequest, ControlLeaseClusterIdentity, DsqlPermit, OwnershipClaim,
    control_lease::ownership,
};

#[cfg(test)]
mod tests;

// The row is local to this database. Neither the CLI nor a listener knows
// the cluster ARN. Sharing schema-migration would also strand older embedded
// engines that need that row with the actual cluster identity for backfill.
const PREPARE_IDENTITY: &str = "schema-prepare";

// No numbered step can record its completion before this table exists.
const PREPARED_MIGRATION_SQL: &str = "CREATE TABLE IF NOT EXISTS prepared_migration (
    version integer PRIMARY KEY,
    name text NOT NULL,
    checksum text NOT NULL,
    prepared_at timestamptz NOT NULL
);";

/// One newly prepared migration, including the wait for any async index build.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PreparedStatement {
    /// Number from the release's migration set.
    pub version: u32,
    /// Canonical migration name.
    pub name: String,
    /// For an index this spans submission to validation of the submitted
    /// set. Builds overlap, so these durations must not be added together.
    pub elapsed: Duration,
}

/// Preparation leaves the version visible to previous releases unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Prepared {
    /// Ledger head at the assessment that selected the work.
    pub current: u32,
    /// Statements completed by this invocation, in migration order.
    pub added: Vec<PreparedStatement>,
}

/// Result of publishing the prepared prefix in a single transaction.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Recorded {
    /// Zero if this or another recorder had already published the target.
    pub added: usize,
}

impl MigrationRunner {
    /// Prepare missing objects on a served store. A contender receives
    /// [`crate::dsql::ControlLeaseError::Busy`] inside [`Error::ControlLease`]. A repeat
    /// after preparation or recording performs no writes.
    ///
    /// The work may be complete although this fails. A failed release of the
    /// lease is an error too, because it can mean that the connection is gone
    /// ([`Error::lost_connection`]). Assess the schema again on another one.
    pub async fn prepare(&self, connection: &mut PgConnection) -> Result<Prepared, Error> {
        self.prepare_until(connection, IncarnationId::new(), || false)
            .await
    }

    /// [`Self::prepare`], for a process that tries again after a failure and
    /// that can be told to stop.
    ///
    /// `owner` holds the lease, and gets it back at once if its last call left
    /// it held, which a call does that loses its connection. With another owner
    /// it would wait up to [`SCHEMA_MIGRATION_LEASE_DURATION`] for its own
    /// lease. Give one owner to all the calls of one start, and make them one
    /// after the other: the lease doesn't keep two calls of one owner apart.
    /// What the last call may still be doing in the database can't harm. It
    /// can't note a step any more, every step is idempotent, and a conflict
    /// between a step and its repetition is tried again.
    ///
    /// Once `stopping` returns true this begins no further step and releases the
    /// lease once the submitted work is checked and noted. Dropping the future
    /// instead would leave the lease held. The result then
    /// lists only the steps that were done. It doesn't say that the schema is
    /// ready, which takes another assessment.
    pub async fn prepare_until(
        &self,
        connection: &mut PgConnection,
        owner: IncarnationId,
        stopping: impl Fn() -> bool,
    ) -> Result<Prepared, Error> {
        self.prepare_with(connection, owner, stopping).await
    }

    async fn prepare_with(
        &self,
        session: &mut impl PreparationSession,
        owner: IncarnationId,
        stopping: impl Fn() -> bool,
    ) -> Result<Prepared, Error> {
        let migrations = self
            .discover()
            .map_err(|e| Error::InvalidMetadata(e.to_string()))?;
        let contract = Self::compatibility_contract();
        let recognized = migrations
            .iter()
            .map(MigrationFile::identity)
            .collect::<Vec<_>>();
        let assess = |observed: &SchemaObservation| {
            assess_schema_compatibility(
                &contract,
                &recognized,
                observed,
                SchemaMigrationPolicy::Automatic,
            )
        };
        // Refuse an unsupported prefix before even initializing a lease row.
        let first = session.observe(contract.target_version).await?;
        if let Some(done) = preparation_complete(assess(&first))? {
            return Ok(done);
        }
        let mut lease = session.acquire(owner).await?;
        let result: Result<Prepared, Error> = async {
            // A previous holder may have finished between observation and
            // acquisition. Never reapply a step it already noted.
            let observed = session.observe(contract.target_version).await?;
            if let Some(done) = preparation_complete(assess(&observed))? {
                return Ok(done);
            }
            let current = observed
                .applied_migrations
                .last()
                .expect("verified served prefix")
                .version;
            session.renew(&mut lease).await?;
            session.bootstrap().await?;
            let missing = migrations.iter().filter(|migration| {
                migration.version > current
                    && migration.version <= contract.target_version
                    && !observed
                        .prepared_migrations
                        .iter()
                        .any(|row| row.version == migration.version)
            });
            let (added, stopped) = prepare_steps(session, &mut lease, missing, stopping).await?;
            if stopped {
                return Ok(Prepared { current, added });
            }
            // A node that finds the work done has nothing to tell. Whether the
            // lease can be released makes no difference to what ran.
            if !added.is_empty() {
                tracing::info!(
                    statements = added.len(),
                    "the DSQL schema is prepared for this release"
                );
            }
            Ok(Prepared { current, added })
        }
        .await;
        let release = session.release(&lease).await;
        if let Err(error) = &release {
            // Said before the work's own error is returned, which would hide
            // why the next process has to wait.
            tracing::warn!(
                claim = PREPARE_IDENTITY,
                max_hold_seconds = SCHEMA_MIGRATION_LEASE_DURATION.whole_seconds(),
                error = %error.with_causes(),
                "failed to release the lease on the DSQL schema's preparation; it may stay held \
                 until it expires"
            );
        }
        let prepared = result?;
        release?;
        Ok(prepared)
    }

    /// Atomically publish the prepared prefix and both ownership marks.
    /// Standalone callers must supply the claim their renewal task holds.
    /// A completed prefix never rewrites the claims, even on a fresh store.
    /// No preparation lease is needed. A transaction that loses a race
    /// re-reads the winner's prefix in a fresh snapshot.
    pub async fn record_prepared(
        &self,
        connection: &mut PgConnection,
        own: Option<&OwnershipClaim>,
    ) -> Result<Recorded, Error> {
        self.record_with(connection, own).await
    }

    /// Keep the warning and retry budget across attempts on the same session.
    pub(in crate::dsql) async fn record_with(
        &self,
        session: &mut impl RecordingSession,
        own: Option<&OwnershipClaim>,
    ) -> Result<Recorded, Error> {
        let warning = std::sync::Once::new();
        for retry in 0..=DEFAULT_MIGRATION_OCC_RETRIES {
            match session.attempt_record(self, own, &warning).await {
                Err(error)
                    if error.is_schema_conflict() && retry < DEFAULT_MIGRATION_OCC_RETRIES => {}
                result => return result,
            }
        }
        unreachable!("the last attempt returns its error")
    }

    // This body owns no transaction boundary. Ownership marks must be able
    // to participate in the very same commit as this prefix.
    async fn record_in(
        &self,
        tx: &mut impl RecordingTransaction,
        own: Option<&OwnershipClaim>,
        warning: &std::sync::Once,
    ) -> Result<Recorded, Error> {
        let migrations = self
            .discover()
            .map_err(|e| Error::InvalidMetadata(e.to_string()))?;
        let contract = Self::compatibility_contract();
        let recognized = migrations
            .iter()
            .map(MigrationFile::identity)
            .collect::<Vec<_>>();
        let target = contract.target_version;
        let observed = tx.observe(target).await?;
        let current = match assess_schema_compatibility(
            &contract,
            &recognized,
            &observed,
            SchemaMigrationPolicy::ValidateOnly,
        ) {
            SchemaDecision::Compatible { .. } => return Ok(Recorded { added: 0 }),
            SchemaDecision::Prepared { current } => current,
            SchemaDecision::Reject(reason) => return Err(Error::Incompatible(reason)),
            SchemaDecision::MigrationRequired { current, target } => {
                return Err(Error::MigrationRequired { current, target });
            }
            _ => unreachable!("validate-only cannot request writes"),
        };
        // Assessment verified every prepared identity before the first
        // write. Use the equivalent canonical bytes even for unordered rows.
        let digest = migration_set_digest(&recognized, target).map_err(Error::InvalidMetadata)?;
        tx.mark_claims(own).await?;
        warning.call_once(|| tracing::warn!(target_version = target,
            "About to record this release's DSQL migrations. Older releases cannot start on this store after commit. Going back requires restoring a backup."));
        for migration in &migrations[current as usize..target as usize] {
            tx.record(migration).await?;
        }
        tx.compatibility(&contract, &digest).await?;
        Ok(Recorded {
            added: (target - current) as usize,
        })
    }
}

// DSQL owns the builds after commit. Until all are valid a crash leaves
// only repeatable DDL. No other process can observe a complete prepared
// prefix, even if the last statement itself finished immediately.
async fn prepare_steps<'a, S: PreparationSession>(
    session: &mut S,
    lease: &mut S::Lease,
    migrations: impl Iterator<Item = &'a MigrationFile>,
    stopping: impl Fn() -> bool,
) -> Result<(Vec<PreparedStatement>, bool), Error> {
    let mut builds = IndexBuilds::default();
    let mut submitted = Vec::new();
    let mut stopped = false;
    for migration in migrations {
        if stopping() {
            tracing::info!(
                next_version = migration.version,
                "stopped before the DSQL schema was prepared; the next process goes on with the rest"
            );
            stopped = true;
            break;
        }
        if builds.pending() && !super::builds::independent_addition(&migration.sql) {
            session.renew(lease).await?;
            session.finish_indexes(&mut builds).await?;
        }
        session.renew(lease).await?;
        let start = Instant::now();
        session.execute(migration, &mut builds, lease).await?;
        let elapsed = super::parse_async_index_spec(&migration.sql)
            .is_none()
            .then(|| start.elapsed());
        submitted.push((migration, start, elapsed));
    }
    if builds.pending() {
        session.renew(lease).await?;
        session.finish_indexes(&mut builds).await?;
    }
    let finished = Instant::now();
    let mut added = Vec::with_capacity(submitted.len());
    for (migration, start, elapsed) in submitted {
        // A takeover during a long build fences the previous holder out of
        // the note transaction, even if that holder saw a valid catalog.
        session.note(lease, migration).await?;
        added.push(PreparedStatement {
            version: migration.version,
            name: migration.name.clone(),
            elapsed: elapsed.unwrap_or_else(|| finished.duration_since(start)),
        });
    }
    Ok((added, stopped))
}

fn preparation_complete(decision: SchemaDecision) -> Result<Option<Prepared>, Error> {
    match decision {
        SchemaDecision::Prepare { .. } => Ok(None),
        SchemaDecision::Prepared { current } | SchemaDecision::Compatible { current, .. } => {
            Ok(Some(Prepared {
                current,
                added: Vec::new(),
            }))
        }
        SchemaDecision::Reject(reason) => Err(Error::Incompatible(reason)),
        _ => Err(Error::WrongStoreKind),
    }
}

trait PreparationSession {
    type Lease;
    type Note<'a>: NoteTransaction<Self::Lease>
    where
        Self: 'a;
    async fn observe(&mut self, target: u32) -> Result<SchemaObservation, Error>;
    /// Take the lease, also from an earlier call of the same `owner`.
    async fn acquire(&mut self, owner: IncarnationId) -> Result<Self::Lease, Error>;
    async fn renew(&mut self, lease: &mut Self::Lease) -> Result<(), Error>;
    async fn bootstrap(&mut self) -> Result<(), Error>;
    async fn execute(
        &mut self,
        migration: &MigrationFile,
        builds: &mut IndexBuilds,
        lease: &mut Self::Lease,
    ) -> Result<(), Error>;
    async fn finish_indexes(&mut self, builds: &mut IndexBuilds) -> Result<(), Error>;
    async fn begin_note(&mut self) -> Result<Self::Note<'_>, Error>;
    async fn note(
        &mut self,
        lease: &mut Self::Lease,
        migration: &MigrationFile,
    ) -> Result<(), Error> {
        // A fresh transaction on the same session sees the catalog after DDL.
        for retry in 0..=DEFAULT_MIGRATION_OCC_RETRIES {
            let result = async {
                let mut tx = self.begin_note().await?;
                // A failed commit can leave the guard with times from a rolled
                // back renewal. Only this transaction's conditional write and
                // fence check can authorize its note.
                tx.renew_and_check(lease).await?;
                tx.commit_note(migration).await
            }
            .await;
            match result {
                Err(error)
                    if error.is_schema_conflict() && retry < DEFAULT_MIGRATION_OCC_RETRIES => {}
                result => return result,
            }
        }
        unreachable!("the last attempt returns its error")
    }
    async fn release(&mut self, lease: &Self::Lease) -> Result<(), Error>;
}

struct Lease {
    repository: ConnectionControlLeaseRepository,
    guard: ControlLeaseGuard,
    gate: OwnershipAdmissionGate,
}

impl BuildLease<PgConnection> for Lease {
    async fn renew_for_build(&mut self, connection: &mut PgConnection) -> Result<(), Error> {
        connection.renew(self).await
    }
}

impl PreparationSession for PgConnection {
    type Lease = Lease;
    type Note<'a> = Transaction<'a, Postgres>;

    async fn observe(&mut self, target: u32) -> Result<SchemaObservation, Error> {
        retry_schema!(read_schema_observation(self, target))
    }

    async fn acquire(&mut self, owner: IncarnationId) -> Result<Lease, Error> {
        let repository = ConnectionControlLeaseRepository::new();
        let request = ControlLeaseAcquireRequest {
            claim_name: PREPARE_IDENTITY.to_owned(),
            holder_release: None,
            cluster: ControlLeaseClusterIdentity {
                cluster_id: PREPARE_IDENTITY.to_owned(),
                cluster_arn: PREPARE_IDENTITY.to_owned(),
            },
            owner_id: format!("schema-prepare-{owner}"),
            lease_duration: SCHEMA_MIGRATION_LEASE_DURATION,
            admission_margin: SCHEMA_MIGRATION_ADMISSION_MARGIN,
            // A single acquisition attempt need never outlive a full hold.
            acquire_deadline: Instant::now() + SCHEMA_MIGRATION_LEASE_DURATION.unsigned_abs(),
        };
        let guard = repository
            .acquire(self, &request)
            .await
            .map_err(Error::ControlLease)?;
        let gate = OwnershipAdmissionGate::for_guard(&guard);
        Ok(Lease {
            repository,
            guard,
            gate,
        })
    }

    async fn renew(&mut self, lease: &mut Lease) -> Result<(), Error> {
        renew_migration_lease(self, &lease.repository, &mut lease.guard, &lease.gate).await?;
        retry_schema!(ensure_migration_fence(self, &lease.guard))
    }

    async fn bootstrap(&mut self) -> Result<(), Error> {
        execute_bootstrap(self, PREPARED_MIGRATION_SQL, DEFAULT_MIGRATION_OCC_RETRIES).await?;
        Ok(())
    }

    async fn execute(
        &mut self,
        migration: &MigrationFile,
        builds: &mut IndexBuilds,
        lease: &mut Self::Lease,
    ) -> Result<(), Error> {
        execute_migration_step(self, migration, builds, lease).await
    }

    async fn finish_indexes(&mut self, builds: &mut IndexBuilds) -> Result<(), Error> {
        builds.finish(self).await
    }

    #[allow(clippy::disallowed_methods)] // Startup owns this connection until release, including rollback on error.
    async fn begin_note(&mut self) -> Result<Self::Note<'_>, Error> {
        Ok(self.begin().await?)
    }

    async fn release(&mut self, lease: &Lease) -> Result<(), Error> {
        lease
            .repository
            .release(self, &lease.guard, &lease.gate)
            .await
            .map_err(Error::ControlLease)
    }
}

trait NoteTransaction<L> {
    async fn renew_and_check(&mut self, lease: &mut L) -> Result<(), Error>;
    async fn commit_note(self, migration: &MigrationFile) -> Result<(), Error>;
}

impl NoteTransaction<Lease> for Transaction<'_, Postgres> {
    async fn renew_and_check(&mut self, lease: &mut Lease) -> Result<(), Error> {
        // The lease write must conflict with takeover in the same snapshot
        // as the note. A read alone would let both transactions commit.
        // The note loop must retry the entire transaction on conflict.
        renew_migration_lease_once(self, &lease.repository, &mut lease.guard, &lease.gate).await?;
        ensure_migration_fence(self, &lease.guard).await
    }

    async fn commit_note(mut self, migration: &MigrationFile) -> Result<(), Error> {
        let version =
            i32::try_from(migration.version).expect("migration version fits a DSQL integer");
        sqlx::query("INSERT INTO prepared_migration (version, name, checksum, prepared_at) VALUES ($1, $2, $3, now()) ON CONFLICT (version) DO NOTHING")
            .bind(version).bind(&migration.name).bind(&migration.checksum)
            .execute(&mut *self).await?;
        let stored =
            sqlx::query_as("SELECT name, checksum FROM prepared_migration WHERE version = $1")
                .bind(version)
                .fetch_one(&mut *self)
                .await?;
        verify_stored_identity(migration, stored)?;
        self.commit().await?;
        Ok(())
    }
}

/// Each attempt owns its transaction boundary. A conflict requires a fresh
/// snapshot even if another recorder has already published the same prefix.
pub(in crate::dsql) trait RecordingSession {
    async fn attempt_record(
        &mut self,
        runner: &MigrationRunner,
        own: Option<&OwnershipClaim>,
        warning: &std::sync::Once,
    ) -> Result<Recorded, Error>;
}

impl RecordingSession for PgConnection {
    #[allow(clippy::disallowed_methods)] // The migration caller owns this connection across all OCC retries.
    async fn attempt_record(
        &mut self,
        runner: &MigrationRunner,
        own: Option<&OwnershipClaim>,
        warning: &std::sync::Once,
    ) -> Result<Recorded, Error> {
        runner
            .record_transaction(self.begin().await?, own, warning)
            .await
    }
}

impl RecordingSession for DsqlPermit {
    async fn attempt_record(
        &mut self,
        runner: &MigrationRunner,
        own: Option<&OwnershipClaim>,
        warning: &std::sync::Once,
    ) -> Result<Recorded, Error> {
        // Draining a node can cancel an unanswered BEGIN. The permit must
        // keep that connection out of circulation until settlement.
        let tx = self.begin_write().await?;
        runner.record_transaction(tx, own, warning).await
    }
}

impl MigrationRunner {
    async fn record_transaction(
        &self,
        mut tx: Transaction<'_, Postgres>,
        own: Option<&OwnershipClaim>,
        warning: &std::sync::Once,
    ) -> Result<Recorded, Error> {
        match self.record_in(&mut tx, own, warning).await {
            Ok(recorded) => {
                tx.commit().await?;
                if own.is_some() && recorded.added > 0 {
                    tracing::info!(
                        migrations = recorded.added,
                        "Recorded this release's DSQL migrations."
                    );
                }
                Ok(recorded)
            }
            Err(error) => {
                tx.rollback().await?;
                Err(error)
            }
        }
    }
}

trait RecordingTransaction {
    async fn mark_claims(&mut self, own: Option<&OwnershipClaim>) -> Result<(), Error>;
    async fn observe(&mut self, target: u32) -> Result<SchemaObservation, Error>;
    async fn record(&mut self, migration: &MigrationFile) -> Result<(), Error>;
    async fn compatibility(
        &mut self,
        contract: &SchemaCompatibilityContract,
        digest: &str,
    ) -> Result<(), Error>;
}

impl RecordingTransaction for Transaction<'_, Postgres> {
    async fn mark_claims(&mut self, own: Option<&OwnershipClaim>) -> Result<(), Error> {
        ownership::mark(self, own).await
    }

    async fn observe(&mut self, target: u32) -> Result<SchemaObservation, Error> {
        read_schema_observation(self, target).await
    }

    async fn record(&mut self, migration: &MigrationFile) -> Result<(), Error> {
        record_applied_migration(self, migration).await
    }

    async fn compatibility(
        &mut self,
        contract: &SchemaCompatibilityContract,
        digest: &str,
    ) -> Result<(), Error> {
        write_compatibility(self, contract.target_version, contract, digest).await
    }
}
