//! The few things that a run does to its database directly: the schema of
//! 0.9.1, the damage to one row, and the distance between two clocks. All else
//! goes through the servers.

use std::{fs, time::Duration};

use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sqlx::PgConnection;
use time::OffsetDateTime;
use tokeira_storage::dsql::{
    ConnectionFactory, MINIMUM_SERVED_VERSION, MigrationConfig, MigrationRunner,
};
use tokio::{sync::Mutex, time::Instant};
use uuid::Uuid;

use crate::{
    settings::{self, Dsql},
    wait::{until, within},
    watch,
};

/// The table with one row for each attribute value of a run.
pub(crate) const VALUES: &str = "execution_visibility_attr_value";
/// The number that stands for a Text value in it
/// (`crates/tokeira-projection/src/types.rs @ v0.9.1`).
const TEXT_VALUE: i16 = 6;

/// The factory has no limit of its own, and a stage that waits for ever for a
/// connection says nothing of it: the watch would have a hole that looks like
/// a quiet store.
const CONNECT: Duration = Duration::from_secs(30);
/// A new cluster takes about a quarter of an hour for the whole schema.
const SCHEMA: Duration = Duration::from_secs(40 * 60);

pub(crate) async fn connect(store: &Dsql) -> Result<PgConnection> {
    let factory = ConnectionFactory::new(&store.endpoint, &store.region)?;
    within(CONNECT, "a connection to the database", async {
        factory
            .create_connection()
            .await
            .context("connect to the database")
    })
    .await
}

/// Writes 0.9.1's schema into an empty database, and returns the version the
/// ledger then has.
///
/// A server of 0.9.1 never writes one: its nodes only check it, and `tkr
/// schema setup` writes it. This writes the same statements. They are the
/// first ones of this release too, unchanged, and the ledger holds a checksum
/// of each, by which a 0.9.1 node would refuse any other.
pub(crate) async fn write_previous_schema(connection: &mut PgConnection) -> Result<u32> {
    let tables: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()",
    )
    .fetch_one(&mut *connection)
    .await?;
    if tables > 0 {
        // A whole schema of 0.9.1 is left alone, so a script can run the stage
        // again. One that broke off isn't finished here: the store could as
        // well hold something else.
        let version = schema_version(connection).await?;
        ensure!(
            version == Some(MINIMUM_SERVED_VERSION),
            "the database isn't empty, and its schema is {version:?} and not 0.9.1's; \
             take a new database"
        );
        return Ok(MINIMUM_SERVED_VERSION);
    }
    let dir = tempfile::tempdir()?;
    for migration in MigrationRunner::embedded()
        .dry_run()?
        .into_iter()
        .filter(|migration| migration.version <= MINIMUM_SERVED_VERSION)
    {
        let name = format!("V{:03}__{}.sql", migration.version, migration.name);
        fs::write(dir.path().join(name), migration.sql)?;
    }
    let runner = MigrationRunner::new(MigrationConfig {
        migrations_dir: dir.path().to_owned(),
    });
    // The number of shards stands only in the markers of a store that is created at this
    // release's own schema. This one stops before it and has no markers yet, as the
    // schema that 0.9.1 writes. The first node of 0.9.1 makes them.
    let written = runner.apply_connection(connection, settings::shards()?);
    within(SCHEMA, "0.9.1's schema", written).await?;
    let version = schema_version(connection).await?;
    ensure!(
        version == Some(MINIMUM_SERVED_VERSION),
        "the ledger says {version:?} and not {MINIMUM_SERVED_VERSION}"
    );
    Ok(MINIMUM_SERVED_VERSION)
}

pub(crate) async fn schema_version(connection: &mut PgConnection) -> Result<Option<u32>> {
    Ok(MigrationRunner::embedded()
        .status_connection(connection)
        .await?
        .current_version)
}

/// Takes a shard from its owner, so that the controller gives it away again.
/// The statement is 0.9.1's own release (`RELEASE_LEASE` in
/// `crates/tokeira-storage/src/dsql/run_repository/leases.rs @ v0.9.1`), which
/// a node of 0.9.1 that ends doesn't run.
pub(crate) async fn release_shard(
    connection: &mut PgConnection,
    shard: u32,
    owner: &str,
    epoch: i64,
) -> Result<()> {
    let mut key = *b"tokeira-shar\0\0\0\0";
    key[12..].copy_from_slice(&shard.to_be_bytes());
    let released = sqlx::query(
        "UPDATE shard_lease SET owner = NULL, epoch = epoch + 1, node_endpoint = NULL \
         WHERE shard_id = $1 AND owner = $2 AND epoch = $3",
    )
    // A statement that is kept fails once the table has a new column.
    .persistent(false)
    .bind(Uuid::from_bytes(key))
    .bind(owner)
    .bind(epoch)
    .execute(connection)
    .await?;
    ensure!(
        released.rows_affected() == 1,
        "shard {shard} had another owner or epoch when it was to be released"
    );
    Ok(())
}

/// How far the store's clock is ahead of this machine's, in milliseconds, and
/// the round trip to the store. The first is known to half of the second.
pub(crate) async fn clock(connection: &mut PgConnection) -> Result<(i64, Duration)> {
    let mut best: Option<(i64, Duration)> = None;
    // The shortest of a few round trips has the least chance in it.
    for _ in 0..5 {
        let before = OffsetDateTime::now_utc();
        let begun = Instant::now();
        let theirs: OffsetDateTime = sqlx::query_scalar("SELECT now()")
            .fetch_one(&mut *connection)
            .await?;
        let trip = begun.elapsed();
        let ahead = theirs - (before + trip / 2);
        let ahead = i64::try_from(ahead.whole_milliseconds())?;
        if best.is_none_or(|(_, shortest)| trip < shortest) {
            best = Some((ahead, trip));
        }
    }
    best.context("no round trip was made")
}

/// The version of a run in the read model. Each change of the run writes all
/// its values anew under the next one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Published {
    pub(crate) namespace_id: Uuid,
    pub(crate) run_key: Uuid,
    pub(crate) authority_epoch: i64,
    pub(crate) source_transition_seq: i64,
}

/// Deletes the row with the Text value of a run, and returns the version it
/// had and how many rows went. It waits until the run stands in the read
/// model, which follows the run after a moment.
pub(crate) async fn delete_text_value(
    store: &Dsql,
    namespace: Uuid,
    workflow_id: &str,
) -> Result<(Published, u64)> {
    let connection = Mutex::new(connect(store).await?);
    let limit = Duration::from_secs(120);
    let every = Duration::from_secs(1);
    let what = format!("{workflow_id} in the read model");
    let (run, epoch, transition) = until(limit, every, what, || async {
        let found: Option<(Uuid, i64, i64)> = sqlx::query_as(
            "SELECT run_key, authority_epoch, source_transition_seq \
             FROM execution_visibility_current WHERE namespace_id = $1 AND business_id = $2",
        )
        .bind(namespace)
        .bind(workflow_id)
        .fetch_optional(&mut *connection.lock().await)
        .await?;
        Ok(found.ok_or_else(|| "no row".to_owned()))
    })
    .await?;
    // A row of another version is no longer read, or not yet.
    let deleted = sqlx::query(
        "DELETE FROM execution_visibility_attr_value WHERE namespace_id = $1 AND run_key = $2 \
         AND authority_epoch = $3 AND source_transition_seq = $4 AND attr_type = $5",
    )
    .bind(namespace)
    .bind(run)
    .bind(epoch)
    .bind(transition)
    .bind(TEXT_VALUE)
    .execute(&mut *connection.lock().await)
    .await?;
    let published = Published {
        namespace_id: namespace,
        run_key: run,
        authority_epoch: epoch,
        source_transition_seq: transition,
    };
    Ok((published, deleted.rows_affected()))
}

/// What the store says of a run whose Text value was deleted.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct Healing {
    /// Whether the read model still has the version that was damaged. A later
    /// one has all its values, and says nothing of who healed this one.
    pub(crate) same_version: bool,
    /// The rows with the Text value of the damaged version.
    pub(crate) rows: i64,
    /// The run's row in the list of those that couldn't be healed.
    pub(crate) unresolved: Option<Map<String, Value>>,
}

/// Looks whether the damaged row is back. No query of a client can tell: it
/// finds a run by the words of its text, which stand in another table, and
/// this row holds the whole value (`crates/tokeira-projection/src/
/// dsql_store.rs @ v0.9.1`).
pub(crate) async fn healing(store: &Dsql, damaged: &Published) -> Result<Healing> {
    let mut connection = connect(store).await?;
    // One statement, and so one moment: a publication deletes the rows of the
    // version before it.
    let (same_version, rows): (bool, i64) = sqlx::query_as(
        "SELECT EXISTS (SELECT 1 FROM execution_visibility_current \
           WHERE namespace_id = $1 AND run_key = $2 \
           AND authority_epoch = $3 AND source_transition_seq = $4), \
         (SELECT count(*) FROM execution_visibility_attr_value \
           WHERE namespace_id = $1 AND run_key = $2 \
           AND authority_epoch = $3 AND source_transition_seq = $4 AND attr_type = $5)",
    )
    .bind(damaged.namespace_id)
    .bind(damaged.run_key)
    .bind(damaged.authority_epoch)
    .bind(damaged.source_transition_seq)
    .bind(TEXT_VALUE)
    .fetch_one(&mut connection)
    .await?;
    let run = json!(damaged.run_key.to_string());
    let unresolved = watch::read(&mut connection, "SELECT * FROM visibility_unresolved")
        .await?
        .into_iter()
        .find(|row| row.get("run_key") == Some(&run));
    Ok(Healing {
        same_version,
        rows,
        unresolved,
    })
}
