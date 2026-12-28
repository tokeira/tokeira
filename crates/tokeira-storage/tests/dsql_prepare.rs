#![cfg(feature = "dsql-integration")]
//! Online migration against an explicitly acknowledged empty database.
//! Concurrent sessions must leave the old ledger intact until publication.

use std::{fs, path::Path, time::Instant};

use anyhow::{Context, Result, ensure};
use sqlx::{Connection as _, PgConnection};
use tokeira_storage::dsql::{
    ControlLeaseError, MINIMUM_SERVED_VERSION, MigrationConfig, MigrationRunner,
    SchemaCompatibilityError, SchemaDecision, SchemaMigrationPolicy, parse_migration_filename,
    schema_state_for_tests,
};
use uuid::Uuid;

/// No node serves these stores. Creation records some count all the same.
const SHARD_COUNT: u32 = 8;

async fn create_previous_schema(connection: &mut PgConnection) -> Result<()> {
    let dir = std::env::temp_dir().join(format!("prepare-{}", Uuid::new_v4()));
    fs::create_dir(&dir)?;
    let result = async {
        for file in fs::read_dir(Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"))? {
            let file = file?;
            if parse_migration_filename(&file.file_name().to_string_lossy())?.0
                <= MINIMUM_SERVED_VERSION
            {
                fs::copy(file.path(), dir.join(file.file_name()))?;
            }
        }
        MigrationRunner::new(MigrationConfig {
            migrations_dir: dir.clone(),
        })
        .apply_connection(connection, SHARD_COUNT)
        .await
    }
    .await;
    fs::remove_dir_all(dir)?;
    ensure!(result?.applied == MINIMUM_SERVED_VERSION as usize);
    sqlx::query("INSERT INTO shard_lease (shard_id, owner, epoch, lease_expiry) VALUES ($1, 'previous', 1, now())")
        .bind(Uuid::new_v4()).execute(connection).await?;
    Ok(())
}

async fn tables(connection: &mut PgConnection) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar("SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema() ORDER BY table_name")
        .fetch_all(connection).await?)
}

fn disposable_database() -> Result<String> {
    let url = std::env::var("TOKEIRA_DSQL_PREPARE_TEST_DATABASE_URL")
        .context("set TOKEIRA_DSQL_PREPARE_TEST_DATABASE_URL to an empty database")?;
    ensure!(
        std::env::var("TOKEIRA_DSQL_PREPARE_TEST_ACK").as_deref()
            == Ok("MIGRATE_DISPOSABLE_EMPTY_DATABASE"),
        "set TOKEIRA_DSQL_PREPARE_TEST_ACK=MIGRATE_DISPOSABLE_EMPTY_DATABASE"
    );
    Ok(url)
}

#[tokio::test]
#[ignore = "measures real index jobs and requires an acknowledged disposable empty DSQL database"]
#[allow(clippy::print_stdout)] // The operator running this timing probe collects its output.
async fn time_preparation_from_the_previous_schema() -> Result<()> {
    let mut connection = PgConnection::connect(&disposable_database()?).await?;
    ensure!(
        tables(&mut connection).await?.is_empty(),
        "refusing to change a nonempty database"
    );
    let start = Instant::now();
    create_previous_schema(&mut connection).await?;
    println!(
        "Create through V{MINIMUM_SERVED_VERSION} in {:?}",
        start.elapsed()
    );
    let start = Instant::now();
    let report = MigrationRunner::embedded().prepare(&mut connection).await?;
    println!("Prepare from V{} in {:?}", report.current, start.elapsed());
    ensure!(report.current == MINIMUM_SERVED_VERSION);
    ensure!(
        report.added.len()
            == (MigrationRunner::compatibility_contract().target_version - report.current) as usize
    );
    for step in report.added {
        println!("V{} {} {:?}", step.version, step.name, step.elapsed);
    }
    Ok(())
}

#[tokio::test]
#[ignore = "needs an acknowledged disposable empty DSQL database"]
async fn two_preparers_then_two_recorders() -> Result<()> {
    let url = disposable_database()?;
    let mut first = PgConnection::connect(&url).await?;
    let mut second = PgConnection::connect(&url).await?;
    ensure!(
        tables(&mut first).await?.is_empty(),
        "refusing to change a nonempty database"
    );
    create_previous_schema(&mut first).await?;
    let runner = MigrationRunner::embedded();
    let contract = MigrationRunner::compatibility_contract();
    let expected = (contract.target_version - MINIMUM_SERVED_VERSION) as usize;
    let before = schema_state_for_tests::state(&mut first).await?;
    let original = tables(&mut first).await?;
    ensure!(
        !original
            .iter()
            .any(|t| t == "store_upgrade" || t == "prepared_migration")
    );
    let (a, b) = tokio::join!(runner.prepare(&mut first), runner.prepare(&mut second));
    let mut added = 0;
    for result in [a, b] {
        match result {
            Ok(report) => added += report.added.len(),
            Err(SchemaCompatibilityError::ControlLease(ControlLeaseError::Busy { .. })) => {}
            Err(error) => return Err(error.into()),
        }
    }
    ensure!(added == expected);
    let prepared = schema_state_for_tests::state(&mut first).await?;
    ensure!(prepared.observation.applied_migrations == before.observation.applied_migrations);
    ensure!(prepared.observation.compatibility == before.observation.compatibility);
    ensure!(prepared.shard_leases == before.shard_leases);
    ensure!(prepared.observation.prepared_migrations.len() == expected);
    let catalog = tables(&mut first).await?;
    ensure!(original.iter().all(|table| catalog.contains(table)));
    ensure!(
        catalog.iter().any(|t| t == "store_upgrade")
            && catalog.iter().any(|t| t == "prepared_migration")
    );
    ensure!(runner.prepare(&mut second).await?.added.is_empty());
    ensure!(matches!(
        runner
            .assess_connection(&mut second, &contract, SchemaMigrationPolicy::ValidateOnly)
            .await?,
        SchemaDecision::Prepared {
            current: MINIMUM_SERVED_VERSION
        }
    ));
    let (a, b) = tokio::try_join!(
        runner.record_prepared(&mut first, None),
        runner.record_prepared(&mut second, None)
    )?;
    ensure!(a.added + b.added == expected && a.added.min(b.added) == 0);
    ensure!(runner.record_prepared(&mut first, None).await?.added == 0);
    ensure!(runner.prepare(&mut second).await?.added.is_empty());
    ensure!(tables(&mut first).await? == catalog);
    let after = schema_state_for_tests::state(&mut second).await?;
    ensure!(
        after.observation.applied_migrations[MINIMUM_SERVED_VERSION as usize..]
            == prepared.observation.prepared_migrations
    );
    ensure!(
        after
            .observation
            .compatibility
            .context("missing compatibility record")?
            .migration_set_digest
            == contract.migration_set_digest
    );
    ensure!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM store_upgrade")
            .fetch_one(&mut first)
            .await?
            == 0
    );
    Ok(())
}
