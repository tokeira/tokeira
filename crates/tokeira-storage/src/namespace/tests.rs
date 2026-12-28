//! The same namespace contract runs against memory and the gated live backend.

use proptest::prelude::*;

use super::*;
use crate::{InMemoryStore, previous_release as then};

pub(crate) fn record(name: String) -> StoredNamespace {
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
    // An earlier revision, and the same revision of a namespace that has the ID later.
    let later = StoredNamespace {
        deletion: Some(NamespaceDeletion {
            delay: time::Duration::hours(1),
            remove_after: None,
        }),
        ..renamed.clone()
    };
    for other in [&first, &later] {
        assert_eq!(
            repository
                .delete_namespace(other)
                .await
                .unwrap_err()
                .downcast_ref::<NamespaceWriteError>(),
            Some(&NamespaceWriteError::Conflict)
        );
    }
    assert_eq!(
        repository.load_namespace_by_id(first.namespace_id).await?,
        Some(renamed.clone())
    );
    assert!(repository.delete_namespace(&renamed).await?);
    for gone in [&renamed, &later] {
        assert!(!repository.delete_namespace(gone).await?);
    }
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
    assert!(repository.delete_namespace(&replacement).await?);
    assert!(repository.delete_namespace(&second).await?);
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
        .apply(&pool, crate::dsql::DsqlPoolConfig::default().shard_count)
        .await?;
    pool.close().await;
    let store = crate::dsql::DsqlStore::from_database_url_for_tests(
        &url,
        crate::dsql::DsqlPoolConfig {
            reservoir: crate::dsql::ReservoirConfig {
                base_lifetime: time::Duration::minutes(5),
                guard_window: time::Duration::seconds(45),
                scan_interval: time::Duration::seconds(60),
            },
            ..crate::dsql::DsqlPoolConfig::default()
        },
    )
    .await?;
    let repository = |forms| {
        crate::dsql::DsqlNamespaceRepository::new(
            store.connection_director_arc(),
            crate::SharedFormsHandle::new(forms),
        )
    };
    let current = repository(SharedForms::Current);
    contract(&current).await?;
    earlier_documents_contract(&url, &current).await?;
    let previous = repository(SharedForms::Previous);
    let pool = sqlx::PgPool::connect(&url).await?;
    let column = async |id: NamespaceId| -> Result<Vec<u8>> {
        Ok(
            sqlx::query_scalar("SELECT record_data FROM namespace WHERE namespace_id = $1")
                .bind(id.0)
                .fetch_one(&pool)
                .await?,
        )
    };
    writes_the_previous_release_reads(&previous, &column).await?;
    changes_that_wait(&previous, &current, &column).await?;
    pool.close().await;
    store.shutdown().await?;
    Ok(())
}

/// Two handles on one store: a node that an upgrade still holds back, and one
/// that has seen its end.
fn memory_nodes() -> (InMemoryStore, InMemoryStore) {
    let store = InMemoryStore::default();
    let previous = store
        .clone()
        .with_shared_forms(crate::SharedFormsHandle::new(SharedForms::Previous));
    (previous, store)
}

async fn memory_column(store: &InMemoryStore, id: NamespaceId) -> Result<Vec<u8>> {
    for document in store.namespace_documents().await {
        if decode_namespace_document(&document)?.namespace_id == id {
            return Ok(document);
        }
    }
    anyhow::bail!("no namespace {id:?}")
}

/// The document that 0.9.1 itself would write for `record`.
fn previous_document(record: &StoredNamespace, deleted: bool) -> then::NamespaceDocument {
    let deletion = record.deletion;
    then::NamespaceDocument {
        version: 1,
        namespace_id: record.namespace_id,
        name: record.name.clone(),
        description: record.description.clone(),
        owner_email: record.owner_email.clone(),
        data: record.data.clone(),
        is_global: record.is_global,
        visibility_enabled: record.visibility_enabled,
        deleted,
        delete_delay: deletion.map_or(time::Duration::ZERO, |deletion| deletion.delay),
        remove_after: deletion.and_then(|deletion| deletion.remove_after),
        retention: record.retention,
        revision: record.revision,
    }
}

/// `record` as `DeleteNamespace` first stores it.
fn renamed_for_deletion(record: &StoredNamespace, delay: time::Duration) -> StoredNamespace {
    let id = record.namespace_id.0.to_string();
    StoredNamespace {
        name: format!("{}-deleted-{}", record.name, &id[..5]),
        state: NamespaceState::Deleted,
        deletion: Some(NamespaceDeletion {
            delay,
            remove_after: None,
        }),
        ..record.clone()
    }
}

/// Each write of a namespace's life, while an earlier node may read it.
async fn writes_the_previous_release_reads(
    previous: &dyn NamespaceRepository,
    column: &impl AsyncFn(NamespaceId) -> Result<Vec<u8>>,
) -> Result<()> {
    let prefix = uuid::Uuid::new_v4();
    for delay in [
        time::Duration::ZERO,
        time::Duration::new(17, 5),
        time::Duration::MAX,
    ] {
        let check = async |label: &str, stored: &StoredNamespace| -> Result<()> {
            let bytes = column(stored.namespace_id).await?;
            let deleted = stored.state == NamespaceState::Deleted;
            let document = previous_document(stored, deleted);
            assert_eq!(then::decode_namespace(&bytes)?, document, "{label}");
            assert_eq!(then::encode_namespace(&document)?, bytes, "{label}");
            // This release still finds the state and the deletion.
            assert_eq!(
                previous.load_namespace_by_id(stored.namespace_id).await?,
                Some(stored.clone()),
                "{label}"
            );
            Ok(())
        };
        let created = previous
            .create_namespace(record(format!("{prefix}-orders")))
            .await?;
        check("created", &created).await?;
        let updated = StoredNamespace {
            description: String::new(),
            data: BTreeMap::new(),
            retention: time::Duration::days(3),
            ..created
        };
        let updated = previous.replace_namespace(updated, 1).await?;
        check("updated", &updated).await?;
        let renamed = renamed_for_deletion(&updated, delay);
        let mut stored = previous.replace_namespace(renamed, 2).await?;
        check("deleting", &stored).await?;
        stored.deletion = Some(NamespaceDeletion {
            delay,
            remove_after: Some(time::OffsetDateTime::UNIX_EPOCH + time::Duration::new(9, 7)),
        });
        let mut stored = previous.replace_namespace(stored, 3).await?;
        check("reclaimed", &stored).await?;
        stored.deletion = Some(NamespaceDeletion {
            delay: time::Duration::ZERO,
            remove_after: None,
        });
        let stored = previous.replace_namespace(stored, 4).await?;
        check("deleted once more", &stored).await?;
        assert!(previous.delete_namespace(&stored).await?);
    }
    Ok(())
}

/// The changes without an older document, and a node that hears of the end of
/// the upgrade later than another.
async fn changes_that_wait(
    previous: &dyn NamespaceRepository,
    current: &dyn NamespaceRepository,
    column: &impl AsyncFn(NamespaceId) -> Result<Vec<u8>>,
) -> Result<()> {
    let name = format!("{}-waits", uuid::Uuid::new_v4());
    let waits = |result: Result<StoredNamespace>| {
        assert_eq!(
            result.unwrap_err().downcast_ref::<UpgradeNotFinished>(),
            Some(&UpgradeNotFinished)
        );
    };
    let live = previous.create_namespace(record(name)).await?;
    let id = live.namespace_id;
    let before = column(id).await?;
    let in_state = |state| StoredNamespace {
        state,
        ..live.clone()
    };
    for state in [NamespaceState::Deprecated, NamespaceState::Deleted] {
        waits(previous.replace_namespace(in_state(state), 1).await);
        waits(
            previous
                .create_namespace(StoredNamespace {
                    state,
                    ..record(format!("{}-new", live.name))
                })
                .await,
        );
        // A lost race keeps its own answer.
        assert_eq!(
            previous
                .replace_namespace(in_state(state), 7)
                .await
                .unwrap_err()
                .downcast_ref::<NamespaceWriteError>(),
            Some(&NamespaceWriteError::Conflict)
        );
    }
    assert_eq!(column(id).await?, before);

    // The other node has seen the end, so nobody is left who can't read this.
    let deprecated = current
        .replace_namespace(in_state(NamespaceState::Deprecated), 1)
        .await?;
    let updated = previous
        .replace_namespace(
            StoredNamespace {
                description: "still updatable".into(),
                ..deprecated.clone()
            },
            2,
        )
        .await?;
    assert_eq!(
        column(id).await?,
        encode_namespace_document(&updated)?,
        "an unchanged state keeps the version that holds it"
    );
    assert_eq!(previous.load_namespace_by_id(id).await?, Some(updated));
    waits(
        previous
            .replace_namespace(in_state(NamespaceState::Deleted), 3)
            .await,
    );
    let deleted = current
        .replace_namespace(in_state(NamespaceState::Deleted), 3)
        .await?;
    assert_eq!(
        current.load_namespace_by_id(id).await?,
        Some(deleted.clone())
    );
    assert!(current.delete_namespace(&deleted).await?);
    Ok(())
}

#[tokio::test]
async fn every_namespace_write_is_readable_by_the_previous_release() -> Result<()> {
    let (previous, store) = memory_nodes();
    writes_the_previous_release_reads(&previous, &async |id| memory_column(&store, id).await).await
}

#[tokio::test]
async fn a_change_without_an_older_document_waits() -> Result<()> {
    let (previous, current) = memory_nodes();
    changes_that_wait(&previous, &current, &async |id| {
        memory_column(&current, id).await
    })
    .await
}

#[tokio::test]
async fn a_snapshot_never_holds_the_older_document() -> Result<()> {
    let (previous, _) = memory_nodes();
    let record = record("orders".into());
    let id = record.namespace_id;
    previous.create_namespace(record.clone()).await?;
    then::decode_namespace(&memory_column(&previous, id).await?)?;
    let current = InMemoryStore::default();
    current.create_namespace(record).await?;
    assert_eq!(previous.snapshot().await?, current.snapshot().await?);
    Ok(())
}

/// 0.9.1 resumes the deletion of every namespace with the flag, so this release
/// never sets it for a namespace that nobody asked to delete. One that 0.9.1
/// itself marked stays as it is.
#[test]
fn only_a_deletion_sets_the_flag_that_the_previous_release_resumes() {
    let marked = StoredNamespace {
        state: NamespaceState::Deleted,
        revision: 2,
        ..record("orders".into())
    };
    let live = previous_document(
        &StoredNamespace {
            revision: 1,
            ..marked.clone()
        },
        false,
    );
    let live = then::encode_namespace(&live).unwrap();
    for stored in [None, Some(live.as_slice())] {
        assert!(
            encode_namespace_for(SharedForms::Previous, &marked, stored)
                .unwrap_err()
                .is::<UpgradeNotFinished>()
        );
    }
    let by_previous = then::NamespaceDocument {
        revision: 1,
        ..previous_document(&marked, true)
    };
    let stored = then::encode_namespace(&by_previous).unwrap();
    assert_eq!(
        encode_namespace_for(SharedForms::Previous, &marked, Some(&stored)).unwrap(),
        then::encode_namespace(&previous_document(&marked, true)).unwrap()
    );
}

/// Neither release could tell these from another record in version 1.
#[test]
fn a_deletion_that_the_older_document_would_lose_waits() {
    let deletion = Some(NamespaceDeletion {
        delay: time::Duration::ZERO,
        remove_after: None,
    });
    for (state, deletion) in [
        // Without the suffix or a deadline this release reads a mere mark.
        (NamespaceState::Deleted, deletion),
        (NamespaceState::Registered, deletion),
        (NamespaceState::Deprecated, deletion),
    ] {
        let record = StoredNamespace {
            state,
            deletion,
            revision: 1,
            ..record("orders".into())
        };
        assert!(
            encode_namespace_for(SharedForms::Previous, &record, None)
                .unwrap_err()
                .is::<UpgradeNotFinished>()
        );
        assert_eq!(
            encode_namespace_for(SharedForms::Current, &record, None).unwrap(),
            encode_namespace_document(&record).unwrap()
        );
    }
}

/// One step of a namespace's life across an upgrade, by either release.
#[derive(Clone, Copy, Debug)]
enum Step {
    Register,
    Describe(u8),
    Deprecate,
    MarkDeleted,
    Delete(u8),
    SetDeadline(u8),
    /// An earlier node reads the document and writes it back with a change.
    OlderWrite(u8),
}

fn arb_step() -> impl Strategy<Value = Step> {
    prop_oneof![
        2 => Just(Step::Register),
        2 => any::<u8>().prop_map(Step::Describe),
        2 => Just(Step::Deprecate),
        2 => Just(Step::MarkDeleted),
        2 => any::<u8>().prop_map(Step::Delete),
        1 => any::<u8>().prop_map(Step::SetDeadline),
        3 => any::<u8>().prop_map(Step::OlderWrite),
    ]
}

/// What the step asks of `stored`, and whether it needs a newer document.
fn requested(step: Step, stored: &StoredNamespace) -> Option<(StoredNamespace, bool)> {
    let mut next = stored.clone();
    let live = stored.state != NamespaceState::Deleted;
    match step {
        Step::Describe(value) if live => next.description = value.to_string(),
        Step::Deprecate if live => next.state = NamespaceState::Deprecated,
        Step::MarkDeleted if live => next.state = NamespaceState::Deleted,
        Step::Delete(delay) if stored.deletion.is_none() => {
            next = renamed_for_deletion(stored, time::Duration::seconds(delay.into()));
        }
        Step::SetDeadline(at) => {
            next.deletion.as_mut()?.remove_after =
                Some(time::OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(at.into()));
        }
        _ => return None,
    }
    let newer = next.state == NamespaceState::Deprecated
        || (next.state == NamespaceState::Deleted && next.deletion.is_none());
    Some((next, newer))
}

async fn check_upgrade(steps: Vec<Step>, finish_at: usize) -> Result<()> {
    let handle = crate::SharedFormsHandle::new(SharedForms::Previous);
    let store = InMemoryStore::default().with_shared_forms(handle.clone());
    let mut expected: Option<StoredNamespace> = None;
    for (at, step) in steps.into_iter().enumerate() {
        if at == finish_at {
            handle.finish();
        }
        let finished = at >= finish_at;
        match (step, &expected) {
            (Step::Register, None) => {
                expected = Some(store.create_namespace(record("orders".into())).await?);
            }
            // No earlier node is left after the end.
            (Step::OlderWrite(value), Some(_)) if !finished => {
                let stored = store.namespace_documents().await.remove(0);
                let mut document = then::decode_namespace(&stored)?;
                document.owner_email = value.to_string();
                document.revision += 1;
                store
                    .put_namespace_document(then::encode_namespace(&document)?)
                    .await?;
                let stored = expected.as_mut().expect("registered");
                stored.owner_email = value.to_string();
                stored.revision += 1;
            }
            (step, Some(stored)) => {
                let Some((next, newer)) = requested(step, stored) else {
                    continue;
                };
                let written = store.replace_namespace(next.clone(), stored.revision).await;
                if newer && !finished {
                    assert!(written.unwrap_err().is::<UpgradeNotFinished>(), "{step:?}");
                } else {
                    let written = written?;
                    assert_eq!(
                        written,
                        StoredNamespace {
                            revision: stored.revision + 1,
                            ..next
                        }
                    );
                    expected = Some(written);
                }
            }
            (_, None) => {}
        }
        for document in store.namespace_documents().await {
            if finished {
                decode_namespace_document(&document)?;
            } else {
                then::decode_namespace(&document)?;
            }
        }
        assert_eq!(
            store.list_namespaces().await?,
            expected.iter().cloned().collect::<Vec<_>>()
        );
    }
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]

    // Feature: online-upgrades, Property 6
    // Until the end 0.9.1 reads every stored namespace and no change that it
    // couldn't read is accepted. After it every change is accepted, and what
    // was stored before is still read.
    #[test]
    fn namespaces_stay_readable_until_the_upgrade_is_finished(
        steps in proptest::collection::vec(arb_step(), 1..24),
        finish_at in 0_usize..24,
    ) {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(check_upgrade(steps, finish_at))
            .unwrap();
    }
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
        .bind(encode_namespace_document_v1(&document)?)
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
            Some(replaced.clone()),
            "{label}: after replacement"
        );
        assert!(repository.delete_namespace(&replaced).await?);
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
            decode_namespace_document(&encode_namespace_document_v1(&document).unwrap()).unwrap(),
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
    let error = decode_namespace_document(&future).unwrap_err();
    assert_eq!(
        crate::codec::UnknownStoredForm::in_chain(&error).map(|form| form.found),
        Some(NAMESPACE_DOCUMENT_VERSION + 1)
    );
    let zero = [&[0][..], body].concat();
    let error = decode_namespace_document(&zero).unwrap_err();
    assert!(crate::codec::UnknownStoredForm::in_chain(&error).is_none());
    assert!(
        error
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
