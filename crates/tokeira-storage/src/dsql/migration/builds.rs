//! An index job belongs to DSQL, not to the submitting connection. Submit
//! statements in order, then check their jobs on the same connection before
//! publishing any version that depends on them.

use std::{collections::VecDeque, time::Duration};

use super::{
    AsyncIndexSpec, DEFAULT_MIGRATION_OCC_RETRIES, EMBEDDED_MIGRATIONS, ENVELOPE_MIGRATION_VERSION,
    IndexSession, MigrationFile, MigrationSession, SchemaCompatibilityError as Error,
    attempt_migration_with_retries, parse_async_index_spec, wait_for_async_index,
};

// A wait must fit inside one schema lease with its admission margin intact.
// This is also the longest DSQL transaction that takeover has to outlive.
pub(super) const INDEX_WAIT: Duration = crate::dsql::EXPIRED_TAKEOVER_QUIESCENCE.unsigned_abs();

// Allow one quota retry per outstanding build within the existing migration
// retry budget. This is a local ceiling, not an assumption about the cluster's
// available job slots, which other schema work can be using.
const MAX_BUILDS: usize = DEFAULT_MIGRATION_OCC_RETRIES as usize;

#[derive(Default)]
pub(super) struct IndexBuilds(VecDeque<(AsyncIndexSpec, Option<String>)>);

// A concrete method keeps the borrow of the connection local to each
// renewal. Engine startup has to be Send across all three awaits.
pub(super) trait BuildLease<S> {
    async fn renew_for_build(&mut self, connection: &mut S) -> Result<(), Error>;
}

// Plain creation has no lease. Fenced creation submits just one statement
// at a time and renews at its own fence before waiting for that build.
impl<S> BuildLease<S> for () {
    async fn renew_for_build(&mut self, _: &mut S) -> Result<(), Error> {
        Ok(())
    }
}

impl IndexBuilds {
    pub(super) fn pending(&self) -> bool {
        !self.0.is_empty()
    }

    pub(super) async fn submit<S: MigrationSession<Error = sqlx::Error> + IndexSession>(
        &mut self,
        connection: &mut S,
        migration: &MigrationFile,
        lease: &mut impl BuildLease<S>,
    ) -> Result<(), Error> {
        let Some(spec) = parse_async_index_spec(&migration.sql) else {
            attempt_migration_with_retries(connection, migration, false)
                .await
                .map_err(|error| error.into_inner())?;
            return Ok(());
        };
        if self.0.len() == MAX_BUILDS {
            self.make_room(connection, lease).await?;
        }
        loop {
            match attempt_migration_with_retries(connection, migration, true).await {
                Ok(job) => {
                    // Even without a job id the catalog needs checking. Another
                    // start may have submitted this build and lost the reply.
                    self.0.push_back((spec, job));
                    return Ok(());
                }
                // A refusal need not identify a quota. Each repeat consumes
                // one of our own jobs, so even permanent errors terminate.
                Err(super::MigrationAttemptError::Statement(sqlx::Error::Database(error)))
                    if self.pending() =>
                {
                    tracing::info!(index = %spec.name, %error, "DSQL refused an index. Waiting for one outstanding build before retrying this statement.");
                    self.make_room(connection, lease).await?;
                }
                Err(error) => {
                    let error = error.into_inner();
                    tracing::warn!(index = %spec.name, %error, "Could not submit the DSQL index. Check the statement and available job slots before retrying.");
                    return Err(error.into());
                }
            }
        }
    }

    async fn make_room<S: IndexSession>(
        &mut self,
        connection: &mut S,
        lease: &mut impl BuildLease<S>,
    ) -> Result<(), Error> {
        lease.renew_for_build(connection).await?;
        self.wait_one(connection).await?;
        // A wait can use up the admission margin for the next statement.
        lease.renew_for_build(connection).await
    }

    async fn wait_one(&mut self, connection: &mut impl IndexSession) -> Result<(), Error> {
        let (spec, job) = self.0.pop_front().expect("a build is outstanding");
        wait_for_async_index(connection, &spec, job.as_deref()).await
    }

    pub(super) async fn finish(&mut self, connection: &mut impl IndexSession) -> Result<(), Error> {
        // One lease covers the set. A later build has only the remaining
        // time, so its own timer may never fire. Keep its name until the
        // deadline has been classified, or startup retries a lost connection.
        let deadline = tokio::time::Instant::now() + INDEX_WAIT;
        while let Some((spec, job)) = self.0.pop_front() {
            tokio::time::timeout_at(
                deadline,
                wait_for_async_index(connection, &spec, job.as_deref()),
            )
            .await
            .map_err(|_| super::index_timeout(&spec))??;
        }
        Ok(())
    }
}

// A table creation commits before the next statement. An index build
// continues after commit. Only independent additions can cross that wait.
// The embedded-set test checks the SQL against the names of earlier indexes.
pub(super) fn independent_addition(sql: &str) -> bool {
    let sql = sql
        .lines()
        .map(|line| line.split("--").next().unwrap_or_default())
        .collect::<Vec<_>>()
        .join(" ")
        .to_ascii_uppercase();
    let words = super::super::validation::identifier_tokens(&sql);
    !words
        .iter()
        .any(|word| matches!(*word, "REFERENCES" | "USING" | "SELECT" | "LIKE"))
        && matches!(
            words.as_slice(),
            ["CREATE", "TABLE", "IF", "NOT", "EXISTS", ..]
                | ["CREATE", "INDEX", "ASYNC", "IF", "NOT", "EXISTS", ..]
                | [
                    "CREATE",
                    "UNIQUE",
                    "INDEX",
                    "ASYNC",
                    "IF",
                    "NOT",
                    "EXISTS",
                    ..
                ]
                | [
                    "ALTER",
                    "TABLE",
                    _,
                    "ADD",
                    "COLUMN",
                    "IF",
                    "NOT",
                    "EXISTS",
                    ..
                ]
        )
}

// A directory may contain statements whose dependencies are unknown. Only
// overlap the exact embedded statements. Keep drops, data changes and the
// pre-envelope check behind a complete ledger prefix, including on replay.
pub(super) fn plain_batches(
    mut migrations: &[MigrationFile],
) -> impl Iterator<Item = &[MigrationFile]> {
    std::iter::from_fn(move || {
        let first = migrations.first()?;
        let mut length = 1;
        let known = |m: &MigrationFile| {
            EMBEDDED_MIGRATIONS
                .get(m.version.saturating_sub(1) as usize)
                .is_some_and(|embedded| embedded.sql == m.sql)
        };
        if known(first) && parse_async_index_spec(&first.sql).is_some() {
            let mut count = 1;
            for file in &migrations[1..] {
                if count == MAX_BUILDS
                    || file.version == ENVELOPE_MIGRATION_VERSION
                    || !known(file)
                    || !independent_addition(&file.sql)
                {
                    break;
                }
                count += usize::from(parse_async_index_spec(&file.sql).is_some());
                length += 1;
            }
        }
        let (batch, rest) = migrations.split_at(length);
        migrations = rest;
        Some(batch)
    })
}
