//! The same namespace contract runs against memory and the gated live backend.

use super::*;
use crate::InMemoryStore;

fn record(name: String) -> StoredNamespace {
    StoredNamespace {
        namespace_id: NamespaceId::new(),
        name,
        description: "description".into(),
        owner_email: "owner@example.test".into(),
        data: BTreeMap::from([("key".into(), "value".into())]),
        is_global: false,
        visibility_enabled: true,
        deleted: false,
        delete_delay: time::Duration::ZERO,
        remove_after: None,
        retention: time::Duration::hours(31) + time::Duration::nanoseconds(1),
        revision: 999,
    }
}

async fn contract(repository: &dyn NamespaceRepository) -> Result<()> {
    let prefix = uuid::Uuid::new_v4().to_string();
    let mut first = record(format!("{prefix}-first"));
    let second = record(format!("{prefix}-second"));
    let created = repository.create_namespace(first.clone()).await?;
    first.revision = 1;
    assert_eq!(created, first);
    assert_eq!(
        repository.load_namespace(&first.name).await?,
        Some(first.clone())
    );
    assert_eq!(
        repository.load_namespace_by_id(first.namespace_id).await?,
        Some(first.clone())
    );
    assert!(
        repository
            .load_namespace(&format!("{prefix}-missing"))
            .await?
            .is_none()
    );
    assert!(
        repository
            .load_namespace_by_id(NamespaceId::new())
            .await?
            .is_none()
    );
    let mut duplicate = first.clone();
    duplicate.namespace_id = NamespaceId::new();
    assert_eq!(
        repository
            .create_namespace(duplicate)
            .await
            .unwrap_err()
            .downcast_ref::<NamespaceWriteError>(),
        Some(&NamespaceWriteError::NameExists(first.name.clone()))
    );
    duplicate = first.clone();
    duplicate.name = format!("{prefix}-other");
    assert_eq!(
        repository
            .create_namespace(duplicate)
            .await
            .unwrap_err()
            .downcast_ref::<NamespaceWriteError>(),
        Some(&NamespaceWriteError::IdExists(first.namespace_id))
    );
    let second = repository.create_namespace(second).await?;
    let mut renamed = first.clone();
    renamed.name = second.name.clone();
    assert_eq!(
        repository
            .replace_namespace(renamed.clone(), 1)
            .await
            .unwrap_err()
            .downcast_ref::<NamespaceWriteError>(),
        Some(&NamespaceWriteError::NameExists(second.name.clone()))
    );
    renamed.name = format!("{prefix}-deleted");
    renamed.deleted = true;
    renamed.delete_delay = time::Duration::seconds(17);
    renamed.remove_after = Some(time::OffsetDateTime::UNIX_EPOCH);
    renamed.data.insert("winner".into(), "kept".into());
    let renamed = repository.replace_namespace(renamed, 1).await?;
    assert_eq!(renamed.revision, 2);
    assert_eq!(renamed.namespace_id, first.namespace_id);
    assert!(repository.load_namespace(&first.name).await?.is_none());
    assert_eq!(
        repository.load_namespace_by_id(first.namespace_id).await?,
        Some(renamed.clone())
    );
    assert_eq!(
        repository
            .replace_namespace(first.clone(), 1)
            .await
            .unwrap_err()
            .downcast_ref::<NamespaceWriteError>(),
        Some(&NamespaceWriteError::Conflict)
    );
    assert_eq!(
        repository.load_namespace(&renamed.name).await?,
        Some(renamed.clone())
    );
    let listed = repository.list_namespaces().await?;
    assert!(listed.windows(2).all(|pair| pair[0].name < pair[1].name));
    assert!(listed.contains(&renamed));
    assert!(listed.contains(&second));
    assert_eq!(
        repository
            .create_namespace(record(renamed.name.clone()))
            .await
            .unwrap_err()
            .downcast_ref::<NamespaceWriteError>(),
        Some(&NamespaceWriteError::NameExists(renamed.name.clone()))
    );
    // A reclaimed identity never aliases the next registration of its old name.
    let replacement = repository
        .create_namespace(record(first.name.clone()))
        .await?;
    assert_ne!(replacement.namespace_id, first.namespace_id);
    assert!(repository.delete_namespace(first.namespace_id).await?);
    assert!(!repository.delete_namespace(first.namespace_id).await?);
    assert!(repository.load_namespace(&renamed.name).await?.is_none());
    assert!(
        repository
            .load_namespace_by_id(first.namespace_id)
            .await?
            .is_none()
    );
    assert_eq!(
        repository.load_namespace(&first.name).await?,
        Some(replacement.clone())
    );
    assert!(
        repository
            .delete_namespace(replacement.namespace_id)
            .await?
    );
    assert!(repository.delete_namespace(second.namespace_id).await?);
    Ok(())
}

#[tokio::test]
async fn memory_namespace_contract() -> Result<()> {
    contract(&InMemoryStore::default()).await
}

#[tokio::test]
async fn memory_namespace_concurrent_replacements_preserve_one_winner() -> Result<()> {
    let store = InMemoryStore::default();
    let base = store.create_namespace(record("concurrent".into())).await?;
    let mut first = base.clone();
    first.data.insert("first".into(), "1".into());
    let mut second = base.clone();
    second.data.insert("second".into(), "2".into());
    let (a, b) = tokio::join!(
        store.replace_namespace(first, 1),
        store.replace_namespace(second, 1)
    );
    let (winner, loser) = if a.is_ok() {
        (a?, b.unwrap_err())
    } else {
        (b?, a.unwrap_err())
    };
    assert_eq!(
        loser.downcast_ref::<NamespaceWriteError>(),
        Some(&NamespaceWriteError::Conflict)
    );
    assert_eq!(store.load_namespace("concurrent").await?, Some(winner));
    Ok(())
}

#[cfg(feature = "dsql")]
#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn dsql_namespace_contract() -> Result<()> {
    let url = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?;
    let pool = sqlx::PgPool::connect(&url).await?;
    crate::dsql::MigrationRunner::embedded()
        .apply(&pool)
        .await?;
    pool.close().await;
    let store = crate::dsql::DsqlStore::from_database_url_for_tests(
        &url,
        crate::dsql::DsqlPoolConfig {
            reservoir: crate::dsql::ReservoirConfig {
                target_ready: 5,
                inflight_limit: 1,
                base_lifetime: time::Duration::minutes(5),
                lifetime_jitter: time::Duration::ZERO,
                guard_window: time::Duration::seconds(45),
                scan_interval: time::Duration::seconds(60),
            },
            ..crate::dsql::DsqlPoolConfig::default()
        },
    )
    .await?;
    let repository = crate::dsql::DsqlNamespaceRepository::new(store.connection_director_arc());
    contract(&repository).await?;
    store.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn memory_namespace_snapshot_preserves_complete_record() -> Result<()> {
    let store = InMemoryStore::default();
    let mut namespace = record("snapshotted".into());
    namespace.deleted = true;
    namespace.delete_delay = time::Duration::seconds(17);
    namespace.remove_after = Some(time::OffsetDateTime::UNIX_EPOCH);
    let namespace = store.create_namespace(namespace).await?;
    let bytes = store.snapshot().await?;
    let restored = InMemoryStore::from_snapshot(&bytes)?;
    assert_eq!(
        restored
            .load_namespace_by_id(namespace.namespace_id)
            .await?,
        Some(namespace)
    );
    assert_eq!(restored.snapshot().await?, bytes);
    Ok(())
}
