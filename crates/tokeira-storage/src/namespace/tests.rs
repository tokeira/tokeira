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
        state: NamespaceState::Registered,
        deletion: None,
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
    // A state alone, as an update or a deprecation stores it: no deletion.
    let mut deprecated = first.clone();
    deprecated.state = NamespaceState::Deprecated;
    let deprecated = repository.replace_namespace(deprecated, 1).await?;
    assert_eq!(deprecated.revision, 2);
    assert_eq!(
        repository.load_namespace(&first.name).await?,
        Some(deprecated.clone())
    );
    let mut marked = deprecated.clone();
    marked.state = NamespaceState::Deleted;
    let marked = repository.replace_namespace(marked, 2).await?;
    assert_eq!(marked.deletion, None);
    assert_eq!(
        repository.load_namespace_by_id(first.namespace_id).await?,
        Some(marked.clone())
    );
    // A deletion: the rename, the delay, then the deadline set after reclaim.
    let mut renamed = marked.clone();
    renamed.name = format!("{prefix}-deleted");
    renamed.deletion = Some(NamespaceDeletion {
        delay: time::Duration::seconds(17),
        remove_after: None,
    });
    renamed.data.insert("winner".into(), "kept".into());
    let renamed = repository.replace_namespace(renamed, 3).await?;
    assert_eq!(renamed.revision, 4);
    assert_eq!(renamed.namespace_id, first.namespace_id);
    assert!(repository.load_namespace(&first.name).await?.is_none());
    assert_eq!(
        repository.load_namespace_by_id(first.namespace_id).await?,
        Some(renamed.clone())
    );
    let mut reclaimed = renamed.clone();
    reclaimed.deletion = Some(NamespaceDeletion {
        delay: time::Duration::seconds(17),
        remove_after: Some(time::OffsetDateTime::UNIX_EPOCH),
    });
    let renamed = repository.replace_namespace(reclaimed, 4).await?;
    assert_eq!(renamed.revision, 5);
    assert_eq!(
        repository.load_namespace_by_id(first.namespace_id).await?,
        Some(renamed.clone())
    );
    // A repeated delete replaces the deletion, deadline included.
    let mut repeated = renamed.clone();
    repeated.deletion = Some(NamespaceDeletion {
        delay: time::Duration::ZERO,
        remove_after: None,
    });
    let renamed = repository.replace_namespace(repeated, 5).await?;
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
    earlier_documents_contract(&url, &repository).await?;
    store.shutdown().await?;
    Ok(())
}

/// Rows an earlier release wrote read as the current record, and the first
/// replacement rewrites them as the current document version.
#[cfg(feature = "dsql")]
async fn earlier_documents_contract(
    url: &str,
    repository: &crate::dsql::DsqlNamespaceRepository,
) -> Result<()> {
    let pool = sqlx::PgPool::connect(url).await?;
    let prefix = uuid::Uuid::new_v4().to_string();
    for (label, document, expected) in earlier_documents(&prefix) {
        let id = document.namespace_id;
        sqlx::query(
            "INSERT INTO namespace (namespace_id, name, revision, record_data) VALUES ($1, $2, $3, $4)",
        )
        .bind(id.0)
        .bind(&document.name)
        .bind(i64::try_from(document.revision)?)
        .bind(encode_namespace_document_v1(&document))
        .execute(&pool)
        .await?;
        assert_eq!(
            repository.load_namespace_by_id(id).await?,
            Some(expected.clone()),
            "{label}: by ID"
        );
        assert_eq!(
            repository.load_namespace(&expected.name).await?,
            Some(expected.clone()),
            "{label}: by name"
        );
        assert!(
            repository.list_namespaces().await?.contains(&expected),
            "{label}: listed"
        );
        let replaced = repository
            .replace_namespace(expected.clone(), expected.revision)
            .await?;
        let stored: Vec<u8> =
            sqlx::query_scalar("SELECT record_data FROM namespace WHERE namespace_id = $1")
                .bind(id.0)
                .fetch_one(&pool)
                .await?;
        assert_eq!(
            postcard::take_from_bytes::<u32>(&stored)?.0,
            NAMESPACE_DOCUMENT_VERSION,
            "{label}: rewritten"
        );
        assert_eq!(
            repository.load_namespace_by_id(id).await?,
            Some(replaced),
            "{label}: after replacement"
        );
        assert!(repository.delete_namespace(id).await?);
    }
    pool.close().await;
    Ok(())
}

/// Version 1 documents and the records they read as: a live namespace, one an
/// update marked deleted, and the two marks a `DeleteNamespace` leaves.
fn earlier_documents(prefix: &str) -> Vec<(&'static str, NamespaceDocumentV1, StoredNamespace)> {
    let document = |name: String, id: NamespaceId| NamespaceDocumentV1 {
        namespace_id: id,
        name,
        description: " kept verbatim ".to_owned(),
        owner_email: "not an address".to_owned(),
        data: BTreeMap::from([("k".to_owned(), String::new())]),
        is_global: false,
        visibility_enabled: true,
        deleted: false,
        delete_delay: time::Duration::ZERO,
        remove_after: None,
        retention: time::Duration::new(86_400, 5),
        revision: 3,
    };
    let expected = |document: &NamespaceDocumentV1, state, deletion| StoredNamespace {
        namespace_id: document.namespace_id,
        name: document.name.clone(),
        description: document.description.clone(),
        owner_email: document.owner_email.clone(),
        data: document.data.clone(),
        is_global: document.is_global,
        visibility_enabled: document.visibility_enabled,
        state,
        deletion,
        retention: document.retention,
        revision: document.revision,
    };
    let live = document(format!("{prefix}-live"), NamespaceId::new());
    let marked = NamespaceDocumentV1 {
        deleted: true,
        ..document(format!("{prefix}-marked"), NamespaceId::new())
    };
    let renamed_id = NamespaceId::new();
    let renamed = NamespaceDocumentV1 {
        deleted: true,
        delete_delay: time::Duration::seconds(17),
        ..document(
            format!(
                "{prefix}-renamed-deleted-{}",
                &renamed_id.0.to_string()[..5]
            ),
            renamed_id,
        )
    };
    let reclaimed = NamespaceDocumentV1 {
        deleted: true,
        remove_after: Some(time::OffsetDateTime::UNIX_EPOCH),
        ..document(format!("{prefix}-reclaimed"), NamespaceId::new())
    };
    let deletion = |document: &NamespaceDocumentV1| {
        Some(NamespaceDeletion {
            delay: document.delete_delay,
            remove_after: document.remove_after,
        })
    };
    vec![
        (
            "live",
            live.clone(),
            expected(&live, NamespaceState::Registered, None),
        ),
        (
            "marked deleted by an update",
            marked.clone(),
            expected(&marked, NamespaceState::Deleted, None),
        ),
        (
            "renamed by a delete",
            renamed.clone(),
            expected(&renamed, NamespaceState::Deleted, deletion(&renamed)),
        ),
        (
            "reclaimed by a delete",
            reclaimed.clone(),
            expected(&reclaimed, NamespaceState::Deleted, deletion(&reclaimed)),
        ),
    ]
}

#[test]
fn earlier_documents_read_as_state_and_deletion() {
    for (label, document, expected) in earlier_documents("earlier") {
        assert_eq!(
            decode_namespace_document(&encode_namespace_document_v1(&document)).unwrap(),
            expected,
            "{label}"
        );
    }
    // The earlier release could lengthen the prefix to the whole ID.
    let id = NamespaceId::new();
    for len in [5, 35, 36] {
        assert!(has_deleted_name_suffix(
            &format!("orders-deleted-{}", &id.0.to_string()[..len]),
            id
        ));
    }
    assert!(!has_deleted_name_suffix(
        &format!("orders-deleted-{}", &id.0.to_string()[..4]),
        id
    ));
    assert!(!has_deleted_name_suffix(
        &format!("orders-deleted-{}", &NamespaceId::new().0.to_string()[..5]),
        id
    ));
}

#[test]
fn namespace_document_round_trips_and_rejects_bad_version_revision_and_truncation() {
    for (state, deletion) in [
        (NamespaceState::Registered, None),
        (NamespaceState::Deprecated, None),
        (NamespaceState::Deleted, None),
        (
            NamespaceState::Deleted,
            Some(NamespaceDeletion {
                delay: time::Duration::seconds(17),
                remove_after: None,
            }),
        ),
        (
            NamespaceState::Deleted,
            Some(NamespaceDeletion {
                delay: time::Duration::ZERO,
                remove_after: Some(time::OffsetDateTime::UNIX_EPOCH),
            }),
        ),
    ] {
        let record = StoredNamespace {
            state,
            deletion,
            revision: 3,
            ..record("orders-deleted-1a2b3".to_owned())
        };
        let encoded = encode_namespace_document(&record).unwrap();
        assert_eq!(
            postcard::take_from_bytes::<u32>(&encoded).unwrap().0,
            NAMESPACE_DOCUMENT_VERSION
        );
        assert_eq!(decode_namespace_document(&encoded).unwrap(), record);
        assert!(decode_namespace_document(&encoded[..encoded.len() / 2]).is_err());
    }
    let record = StoredNamespace {
        revision: 3,
        ..record("orders".to_owned())
    };
    assert!(
        encode_namespace_document(&StoredNamespace {
            revision: 0,
            ..record.clone()
        })
        .unwrap_err()
        .to_string()
        .contains("revision must be positive")
    );
    let encoded = encode_namespace_document(&record).unwrap();
    let body = postcard::take_from_bytes::<u32>(&encoded).unwrap().1;
    let mut future = postcard::to_allocvec(&(NAMESPACE_DOCUMENT_VERSION + 1)).unwrap();
    future.extend_from_slice(body);
    assert!(
        decode_namespace_document(&future)
            .unwrap_err()
            .to_string()
            .contains("unsupported namespace document version")
    );
    let mut zero_revision = encode_namespace_document(&record).unwrap();
    // The revision is the document's last field, one varint byte here.
    *zero_revision.last_mut().unwrap() = 0;
    assert!(
        decode_namespace_document(&zero_revision)
            .unwrap_err()
            .to_string()
            .contains("revision must be positive")
    );
}

#[tokio::test]
async fn memory_namespace_snapshot_preserves_complete_record() -> Result<()> {
    let store = InMemoryStore::default();
    let mut namespace = record("snapshotted".into());
    namespace.state = NamespaceState::Deleted;
    namespace.deletion = Some(NamespaceDeletion {
        delay: time::Duration::seconds(17),
        remove_after: Some(time::OffsetDateTime::UNIX_EPOCH),
    });
    let namespace = store.create_namespace(namespace).await?;
    store
        .create_namespace(StoredNamespace {
            state: NamespaceState::Deprecated,
            ..record("deprecated".into())
        })
        .await?;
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

#[tokio::test]
async fn memory_snapshot_restores_an_earlier_namespace_section() -> Result<()> {
    let mut bytes = InMemoryStore::default().snapshot().await?;
    let mut documents: Vec<_> = earlier_documents("snapshot")
        .into_iter()
        .map(|(_, document, expected)| (document.namespace_id, document, expected))
        .collect();
    documents.sort_by_key(|(id, _, _)| *id);
    let section: Vec<_> = documents
        .iter()
        .map(|(id, document, _)| (*id, document.clone()))
        .collect();
    bytes.extend(crate::codec::encode_extension(
        crate::memory::SNAPSHOT_EXTENSION_MAGIC,
        &[crate::codec::ExtensionSection {
            tag: crate::memory::NAMESPACE_SECTION,
            payload: postcard::to_allocvec(&section)?,
        }],
    )?);
    let restored = InMemoryStore::from_snapshot(&bytes)?;
    for (id, _, expected) in &documents {
        assert_eq!(
            restored.load_namespace_by_id(*id).await?,
            Some(expected.clone())
        );
    }
    // The next snapshot holds the same records as current documents.
    let rewritten = restored.snapshot().await?;
    assert_ne!(rewritten, bytes);
    let again = InMemoryStore::from_snapshot(&rewritten)?;
    for (id, _, expected) in &documents {
        assert_eq!(
            again.load_namespace_by_id(*id).await?,
            Some(expected.clone())
        );
    }
    assert_eq!(again.snapshot().await?, rewritten);
    Ok(())
}
