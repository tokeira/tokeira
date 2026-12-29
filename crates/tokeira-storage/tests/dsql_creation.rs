#![cfg(feature = "dsql-integration")]

//! Opt-in real-DSQL run of what creating a store leaves behind.
//!
//! On a new, empty database the test creates a store. That store must serve without
//! converting anything. For each creation path the test then takes the store back twice: to
//! where an interrupted creation leaves it, with unfinished markers, and to the point
//! before its last migration, without markers. Finally it repeats the last migration
//! beside a shard that is served.

#[path = "support/creation.rs"]
mod creation;

use anyhow::{Context as _, Result, ensure};
use sqlx::{Connection as _, PgConnection, PgPool};
use std::time::Instant;
use tokeira_storage::{
    LeaseOutcome, LeaseRepository,
    dsql::{
        ConnectionControlLeaseRepository, ControlLeaseAcquireRequest, ControlLeaseClusterIdentity,
        MINIMUM_SERVED_VERSION, MigrationRunner, OwnershipAdmissionGate,
        SCHEMA_MIGRATION_ADMISSION_MARGIN, SCHEMA_MIGRATION_LEASE_DURATION, SchemaMigrationPolicy,
        check_store_upgrade, schema_state_for_tests,
    },
    lease::AUTOSCALER_LEASE_BUNDLE,
};

const DISPOSABLE_ACKNOWLEDGEMENT: &str = "MIGRATE_DISPOSABLE_EMPTY_DATABASE";
const SHARD_COUNT: u32 = 8;

#[tokio::test]
#[ignore = "mutates an explicitly acknowledged disposable DSQL database; set TOKEIRA_DSQL_CREATION_TEST_DATABASE_URL and TOKEIRA_DSQL_CREATION_TEST_ACK"]
async fn a_new_store_has_nothing_to_convert() -> Result<()> {
    let database_url = std::env::var("TOKEIRA_DSQL_CREATION_TEST_DATABASE_URL")
        .context("TOKEIRA_DSQL_CREATION_TEST_DATABASE_URL must name a disposable database")?;
    ensure!(
        std::env::var("TOKEIRA_DSQL_CREATION_TEST_ACK").as_deref()
            == Ok(DISPOSABLE_ACKNOWLEDGEMENT),
        "TOKEIRA_DSQL_CREATION_TEST_ACK must equal {DISPOSABLE_ACKNOWLEDGEMENT}"
    );
    let mut connection = PgConnection::connect(&database_url).await?;
    let relations: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM information_schema.tables WHERE table_schema = current_schema()",
    )
    .fetch_one(&mut connection)
    .await?;
    ensure!(
        relations == 0,
        "the database must be empty; it holds {relations} relations"
    );
    let pool = PgPool::connect(&database_url).await?;
    let runner = MigrationRunner::embedded();
    let created = runner
        .apply_connection(&mut connection, SHARD_COUNT)
        .await?;
    ensure!(created.prepared_at.is_none(), "{created:?}");
    creation::check(&mut connection, &database_url, SHARD_COUNT).await?;
    for interrupted in [false, true] {
        for caller in 0..3 {
            // A creation that stopped has recorded nothing above V136. Only an earlier
            // release leaves a store in between.
            let left = if interrupted {
                MINIMUM_SERVED_VERSION
            } else {
                MigrationRunner::compatibility_contract().target_version - 1
            };
            take_back_to(&mut connection, left).await?;
            schema_state_for_tests::make_empty(&mut connection).await?;
            if !interrupted {
                for table in [
                    "DELETE FROM workflow_placement_upgrade",
                    "DELETE FROM outbound_recovery_upgrade",
                    "DELETE FROM execution_visibility_attr_copy",
                ] {
                    sqlx::query(table).execute(&mut connection).await?;
                }
            }
            if caller == 2 {
                let store = creation::open(&database_url, SHARD_COUNT).await?;
                let leader = store
                    .run_repository()
                    .try_acquire_bundle(
                        AUTOSCALER_LEASE_BUNDLE,
                        "autoscaler".into(),
                        "leader".into(),
                    )
                    .await?;
                store.shutdown().await?;
                ensure!(
                    matches!(leader, LeaseOutcome::Acquired { .. }),
                    "{leader:?}"
                );
            }
            let contract = MigrationRunner::compatibility_contract();
            check_store_upgrade(&mut connection, left, SHARD_COUNT).await??;
            match caller {
                0 => {
                    runner
                        .apply_connection(&mut connection, SHARD_COUNT)
                        .await?;
                }
                1 => {
                    runner.apply(&pool, SHARD_COUNT).await?;
                }
                _ => {
                    let decision = runner
                        .assess_connection(
                            &mut connection,
                            &contract,
                            SchemaMigrationPolicy::Automatic,
                        )
                        .await?;
                    let leases = ConnectionControlLeaseRepository::new();
                    leases.bootstrap(&mut connection).await?;
                    let mut claim = leases.acquire(&mut connection, &ControlLeaseAcquireRequest {
                        claim_name: "schema-migration".into(),
                        holder_release: None,
                        cluster: ControlLeaseClusterIdentity {
                            cluster_id: "schema-creation".into(),
                            cluster_arn: "arn:aws:dsql:eu-west-2:000000000000:cluster/schema-creation".into(),
                        },
                        owner_id: uuid::Uuid::new_v4().to_string(),
                        lease_duration: SCHEMA_MIGRATION_LEASE_DURATION,
                        admission_margin: SCHEMA_MIGRATION_ADMISSION_MARGIN,
                        acquire_deadline: Instant::now() + std::time::Duration::from_secs(30),
                    }).await?;
                    let gate = OwnershipAdmissionGate::for_guard(&claim);
                    let applied = runner
                        .apply_decision(
                            &mut connection,
                            &decision,
                            SHARD_COUNT,
                            &leases,
                            &mut claim,
                            &gate,
                        )
                        .await;
                    leases.release(&mut connection, &claim, &gate).await?;
                    applied?;
                }
            }
            creation::check(&mut connection, &database_url, SHARD_COUNT).await?;
        }
    }
    a_served_store_is_prepared(&mut connection, &pool, &runner).await
}

/// `creation::check` has taken a shard, so its lease row shows a store that is served.
async fn a_served_store_is_prepared(
    connection: &mut PgConnection,
    pool: &PgPool,
    runner: &MigrationRunner,
) -> Result<()> {
    let target = MigrationRunner::compatibility_contract().target_version;
    take_back_to(connection, target - 1).await?;
    let before = (
        schema_state_for_tests::markers(connection).await?,
        schema_state_for_tests::observe(connection)
            .await?
            .applied_migrations,
    );
    for created in [
        runner.apply_connection(connection, SHARD_COUNT).await?,
        runner.apply(pool, SHARD_COUNT).await?,
    ] {
        ensure!(
            (created.applied, created.prepared_at) == (0, Some(target - 1)),
            "{created:?}"
        );
    }
    let after = schema_state_for_tests::observe(connection).await?;
    ensure!(
        (
            schema_state_for_tests::markers(connection).await?,
            after.applied_migrations
        ) == before,
        "creation wrote to a served store"
    );
    ensure!(
        after
            .prepared_migrations
            .iter()
            .map(|migration| migration.version)
            .eq([target]),
        "the last migration must be prepared"
    );
    Ok(())
}

/// Leave the store with `version` as its last recorded one and every marker unfinished.
async fn take_back_to(connection: &mut PgConnection, version: u32) -> Result<()> {
    schema_state_for_tests::leave_markers_unfinished(connection, SHARD_COUNT * 2).await?;
    schema_state_for_tests::forget_versions_from(connection, version + 1).await?;
    sqlx::query("DELETE FROM store_upgrade")
        .execute(connection)
        .await?;
    Ok(())
}
