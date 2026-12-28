//! What every way of creating a store must leave behind, checked on a live database.

use std::path::Path;

use anyhow::{Result, ensure};
use sqlx::PgConnection;
use tokeira_storage::{
    LeaseOutcome, LeaseRepository,
    dsql::{
        DsqlPoolConfig, DsqlStore, MigrationConfig, MigrationRunner, StoreUpgradeRefusal,
        VISIBILITY_ATTR_COPY, VISIBILITY_ORDERED_WORDS, check_store_upgrade,
        schema_state_for_tests::{Markers, markers},
    },
};
use tokeira_types::ShardId;

/// A server that never ran on this store finds every conversion finished, serves, and
/// starts again. One that routes by another count is refused.
pub(crate) async fn check(
    connection: &mut PgConnection,
    url: &str,
    shard_count: u32,
) -> Result<()> {
    let created = markers(connection).await?;
    ensure!(created == finished(shard_count), "{created:?}");
    for start in 1..=2 {
        let store = open(url, shard_count).await?;
        let repo = store.run_repository();
        check_store_upgrade(
            connection,
            MigrationRunner::compatibility_contract().target_version,
            shard_count,
        )
        .await??;
        let owner = format!("creation-start-{start}");
        let LeaseOutcome::Acquired { epoch } = repo
            .try_acquire_bundle(ShardId(0), owner.clone(), "creation".into())
            .await?
        else {
            anyhow::bail!("start {start} could not take shard 0");
        };
        repo.relinquish_bundle(ShardId(0), owner, epoch).await?;
        store.shutdown().await?;
    }
    ensure!(
        markers(connection).await? == created,
        "a start wrote a marker"
    );

    let refused = check_store_upgrade(
        connection,
        MigrationRunner::compatibility_contract().target_version,
        shard_count * 2,
    )
    .await?;
    ensure!(
        matches!(refused, Err(StoreUpgradeRefusal::ShardCount { .. })),
        "{refused:?}"
    );
    Ok(())
}

pub(crate) fn finished(shard_count: u32) -> Markers {
    Markers {
        placement: Some((i64::from(shard_count), true)),
        outbound: Some(true),
        chasm: true,
        visibility: vec![
            VISIBILITY_ATTR_COPY.to_owned(),
            VISIBILITY_ORDERED_WORDS.to_owned(),
        ],
    }
}

/// Open the repository without running migrations so the autoscaler can
/// take its leader lease during an interrupted creation.
pub(crate) async fn open(url: &str, shard_count: u32) -> Result<DsqlStore> {
    let config = DsqlPoolConfig {
        migration: MigrationConfig {
            migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR")).join("migrations"),
        },
        shard_count,
        ..DsqlPoolConfig::default()
    };
    DsqlStore::from_database_url_for_tests(url, config).await
}
