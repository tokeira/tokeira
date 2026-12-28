//! The same contract of the endpoint store runs against memory and the gated
//! live backend.

use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use proptest::prelude::*;

use super::*;
use crate::{ControlRepository, InMemoryStore};

fn external(name: &str) -> NexusEndpointSpec {
    NexusEndpointSpec {
        name: name.to_owned(),
        description: Vec::new(),
        target: NexusEndpointSpecTarget::External {
            url: "https://example.test/nexus".to_owned(),
        },
    }
}

fn worker(name: &str) -> NexusEndpointSpec {
    NexusEndpointSpec {
        name: name.to_owned(),
        description: vec![0, 1, 255],
        target: NexusEndpointSpecTarget::Worker {
            namespace_name: "payments".to_owned(),
            namespace_id: Uuid::new_v4().to_string(),
            task_queue: "nexus/queue".to_owned(),
        },
    }
}

fn is_missing<T>(result: Result<T, NexusEndpointStoreError>) -> bool {
    matches!(result, Err(NexusEndpointStoreError::NotFound(_)))
}

fn is_taken<T>(result: Result<T, NexusEndpointStoreError>, name: &str) -> bool {
    matches!(result, Err(NexusEndpointStoreError::DuplicateName(taken)) if taken == name)
}

/// Two nodes with one store between them: what one writes, the other sees.
async fn contract(one: &dyn NexusEndpointStore, other: &dyn NexusEndpointStore) -> Result<()> {
    let prefix = Uuid::new_v4().to_string();
    let named = |name: &str| format!("{prefix}-{name}");

    let created = one.create(external(&named("first")), 100).await?;
    assert_eq!(created.version, 1);
    assert_eq!(created.created_time_unix_nanos, 100);
    assert_eq!(created.last_modified_time_unix_nanos, 0);
    assert_eq!(created.spec, external(&named("first")));
    assert_eq!(other.get(&created.id).await?, created);
    assert_eq!(
        other.find_by_name(&named("first")).await?,
        Some(created.clone())
    );
    assert_eq!(other.find_by_name(&named("missing")).await?, None);
    assert!(is_taken(
        other.create(worker(&named("first")), 101).await,
        &named("first")
    ));

    // An update replaces the whole specification, also the kind of its target.
    let moved = worker(&named("moved"));
    let updated = other.update(&created.id, 1, moved.clone(), 200).await?;
    assert_eq!(updated.version, 2);
    assert_eq!(updated.spec, moved);
    assert_eq!(updated.created_time_unix_nanos, 100);
    assert_eq!(updated.last_modified_time_unix_nanos, 200);
    assert_eq!(one.get(&created.id).await?, updated);
    assert_eq!(one.find_by_name(&named("first")).await?, None);

    // An old version changes nothing, and the answer names both versions.
    assert!(matches!(
        one.update(&created.id, 1, external(&named("late")), 300)
            .await,
        Err(NexusEndpointStoreError::VersionMismatch {
            received: 1,
            expected: 2
        })
    ));
    assert_eq!(one.get(&created.id).await?, updated);

    let second = one.create(external(&named("second")), 400).await?;
    assert!(is_taken(
        one.update(&second.id, 1, external(&named("moved")), 401)
            .await,
        &named("moved")
    ));
    assert_eq!(one.get(&second.id).await?, second);

    // A delete looks at the ID alone, and frees the name.
    one.delete(&created.id).await?;
    assert!(is_missing(other.get(&created.id).await));
    assert!(is_missing(other.delete(&created.id).await));
    assert!(is_missing(
        other
            .update(&created.id, 2, external(&named("moved")), 500)
            .await
    ));
    let again = other.create(external(&named("moved")), 600).await?;
    assert_ne!(again.id, created.id);

    for id in ["", "not-found", "00000000-0000-0000-0000-000000000000"] {
        assert!(is_missing(one.get(id).await), "{id}");
        assert!(is_missing(one.delete(id).await), "{id}");
        assert!(
            is_missing(one.update(id, 1, external(&named("x")), 1).await),
            "{id}"
        );
    }
    // No endpoint can have these names, and asking for them isn't a fault.
    for name in ["\0".to_owned(), "n".repeat(5000)] {
        assert_eq!(one.find_by_name(&name).await?, None);
    }

    one.delete(&second.id).await?;
    one.delete(&again.id).await?;
    pages(one).await
}

/// Each endpoint is listed once and in the order of the IDs, also when the
/// endpoint that a token names goes away between two pages.
async fn pages(store: &dyn NexusEndpointStore) -> Result<()> {
    let prefix = Uuid::new_v4().to_string();
    let mut expected = Vec::new();
    for index in 0..4 {
        let made = store.create(external(&format!("{prefix}-{index}")), 1);
        expected.push(made.await?.id);
    }
    expected.sort();
    let mut listed = Vec::new();
    let mut token = None;
    loop {
        let page = store.list(token.as_deref(), 2).await?;
        ensure!(page.entries.len() <= 2, "a page is longer than asked for");
        listed.extend(
            page.entries
                .into_iter()
                .filter(|entry| entry.spec.name.starts_with(&prefix))
                .map(|entry| entry.id),
        );
        let Some(next) = page.next_page_token else {
            break;
        };
        if expected.contains(&next) {
            store.delete(&next).await?;
        }
        token = Some(next);
    }
    assert_eq!(listed, expected);
    assert!(matches!(
        store.list(Some("not-a-token"), 2).await,
        Err(NexusEndpointStoreError::MalformedPageToken)
    ));
    for id in expected {
        if let Err(error) = store.delete(&id).await {
            ensure!(is_missing::<()>(Err(error)), "a listed endpoint stays");
        }
    }
    Ok(())
}

/// The longest values that the administration calls let through, two in one row: the
/// description beside the URL, and then beside a task queue's name. Nothing in them repeats,
/// so a store that packs its values gains little.
async fn longest_values(
    one: &dyn NexusEndpointStore,
    other: &dyn NexusEndpointStore,
) -> Result<()> {
    const LONGEST: usize = crate::value_parts::PART_BYTES;
    let text = |start: &str| {
        let mut text = start.to_owned();
        while text.len() < LONGEST {
            text.push_str(&Uuid::new_v4().to_string());
        }
        text.truncate(LONGEST);
        text
    };
    let spec = |target| NexusEndpointSpec {
        name: format!("longest-{}", Uuid::new_v4()),
        description: std::iter::repeat_with(|| Uuid::new_v4().into_bytes())
            .flatten()
            .take(LONGEST)
            .collect(),
        target,
    };
    let with_url = spec(NexusEndpointSpecTarget::External {
        url: text("https://example.test/"),
    });
    let with_queue = spec(NexusEndpointSpecTarget::Worker {
        namespace_name: "payments".to_owned(),
        namespace_id: Uuid::new_v4().to_string(),
        task_queue: text("queue-"),
    });

    let made = one.create(with_url.clone(), 1).await?;
    let ahead = Uuid::from_u128(Uuid::parse_str(&made.id)?.as_u128() - 1).to_string();
    let read = other.get(&made.id).await;
    let found = other.find_by_name(&with_url.name).await;
    let listed = other.list(Some(&ahead), 1).await;
    let changed = other.update(&made.id, 1, with_queue.clone(), 2).await;
    let read_again = one.get(&made.id).await;
    // It goes before anything is compared, so that a wrong answer leaves nothing behind.
    // A failed comparison names the call alone, for the values would fill the output.
    one.delete(&made.id).await?;
    ensure!(made.spec == with_url, "create gives other values back");
    ensure!(read? == made, "get gives other values back");
    ensure!(found?.as_ref() == Some(&made), "the name leads elsewhere");
    ensure!(listed?.entries == [made.clone()], "it is listed otherwise");
    let changed = changed?;
    ensure!(changed.spec == with_queue, "update gives other values back");
    ensure!(read_again? == changed, "the update is read otherwise");
    ensure!(is_missing(other.get(&made.id).await), "it is still there");
    Ok(())
}

/// Make one call to each store at the same time, and return the answer of the only one
/// that wins. `lost` says whether a loser hears the right thing.
async fn one_winner<F>(
    stores: &[Arc<dyn NexusEndpointStore>],
    call: impl Fn(usize, Arc<dyn NexusEndpointStore>) -> F,
    lost: impl Fn(&NexusEndpointStoreError) -> bool,
) -> Result<NexusEndpointRecord>
where
    F: Future<Output = Result<NexusEndpointRecord, NexusEndpointStoreError>> + Send + 'static,
{
    let start = Arc::new(tokio::sync::Barrier::new(stores.len()));
    let calls = stores.iter().enumerate().map(|(index, store)| {
        let (start, call) = (start.clone(), call(index, store.clone()));
        tokio::spawn(async move {
            start.wait().await;
            call.await
        })
    });
    let mut winner = None;
    for call in calls.collect::<Vec<_>>() {
        match call.await? {
            Ok(won) => ensure!(winner.replace(won).is_none(), "two calls won"),
            Err(error) => ensure!(lost(&error), "a loser got {error:?}"),
        }
    }
    winner.context("no call won")
}

/// Of several creates of one name at the same time one wins, and the others hear that the
/// name is taken. Of several updates of one version one wins, and the others hear which
/// version is there now.
async fn simultaneous_writes(stores: &[Arc<dyn NexusEndpointStore>], name: &str) -> Result<()> {
    let spec = external(name);
    let created = one_winner(
        stores,
        |_, store| {
            let spec = spec.clone();
            async move { store.create(spec, 1).await }
        },
        |error| matches!(error, NexusEndpointStoreError::DuplicateName(taken) if taken == name),
    )
    .await?;
    assert_eq!(stores[0].find_by_name(name).await?, Some(created.clone()));

    let updated = one_winner(
        stores,
        |index, store| {
            let (id, mut spec) = (created.id.clone(), spec.clone());
            spec.target = NexusEndpointSpecTarget::External {
                url: format!("https://example.test/{index}"),
            };
            async move { store.update(&id, 1, spec, 2).await }
        },
        |error| {
            matches!(
                error,
                NexusEndpointStoreError::VersionMismatch {
                    received: 1,
                    expected: 2
                }
            )
        },
    )
    .await?;
    assert_eq!(updated.version, 2);
    assert_eq!(stores[0].get(&created.id).await?, updated);
    stores[0].delete(&created.id).await?;
    Ok(())
}

#[tokio::test]
async fn memory_store_keeps_the_contract() -> Result<()> {
    let store = InMemoryStore::default();
    contract(&store, &store.clone()).await?;
    longest_values(&store, &store.clone()).await?;
    let stores: Vec<Arc<dyn NexusEndpointStore>> = (0..4)
        .map(|_| Arc::new(store.clone()) as Arc<dyn NexusEndpointStore>)
        .collect();
    simultaneous_writes(&stores, "wanted").await
}

#[tokio::test(start_paused = true)]
async fn endpoints_are_complete_from_the_end_of_the_first_upgrade() -> Result<()> {
    let clock = crate::tokio_store_clock();
    let store = InMemoryStore::default().with_clock(clock.clone());
    let began = store.complete_since().await?.context("a new store")?;
    assert!(began < clock.now());

    store.make_previous_store().await;
    assert_eq!(store.complete_since().await?, None);
    let end = clock.now();
    store.record_upgrade_finished().await?;
    assert_eq!(store.complete_since().await?, Some(end));

    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    store.record_upgrade_finished().await?;
    assert_eq!(store.complete_since().await?, Some(end));
    Ok(())
}

#[tokio::test]
async fn a_restored_snapshot_still_has_the_endpoints() -> Result<()> {
    let store = InMemoryStore::default();
    let empty = store.snapshot().await?;
    let first = store.create(external("first"), 1).await?;
    let second = store.create(worker("second"), 2).await?;
    let second = store.update(&second.id, 1, worker("third"), 3).await?;
    let restored = InMemoryStore::from_snapshot(&store.snapshot().await?)?;
    assert_eq!(restored.get(&first.id).await?, first);
    assert_eq!(restored.find_by_name("third").await?, Some(second));
    assert!(is_taken(
        restored.create(external("first"), 4).await,
        "first"
    ));
    // A snapshot of an earlier release has no such section.
    let earlier = InMemoryStore::from_snapshot(&empty)?;
    assert!(earlier.list(None, 10).await?.entries.is_empty());
    Ok(())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]

    // Feature: api-conformance-nexus-admin, Property 5: Pages cover every endpoint once
    #[test]
    fn pages_cover_every_endpoint_once(count in 0_usize..20, page_size in 1_usize..8) {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(async {
                let store = InMemoryStore::default();
                let mut expected = Vec::new();
                for index in 0..count {
                    let made = store.create(external(&format!("e-{index}")), 0);
                    expected.push(made.await.unwrap().id);
                }
                expected.sort();
                let mut listed = Vec::new();
                let mut token = None;
                loop {
                    let page = store.list(token.as_deref(), page_size).await.unwrap();
                    prop_assert_eq!(
                        page.next_page_token.is_some(),
                        page.entries.len() == page_size
                    );
                    listed.extend(page.entries.into_iter().map(|entry| entry.id));
                    token = page.next_page_token;
                    if token.is_none() {
                        break;
                    }
                }
                prop_assert_eq!(listed, expected);
                Ok(())
            })?;
    }
}

/// The statements, the constraint that keeps names unique, and what DSQL does
/// with several creates at once can be shown only on DSQL.
#[cfg(feature = "dsql")]
#[tokio::test]
#[ignore = "requires an ephemeral DSQL cluster selected by TOKEIRA_DSQL_TEST_DATABASE_URL"]
async fn dsql_nexus_endpoint_contract() -> Result<()> {
    let url = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?;
    let config = crate::dsql::DsqlPoolConfig::default;
    let pool = sqlx::PgPool::connect(&url).await?;
    let runner = crate::dsql::MigrationRunner::embedded();
    runner.apply(&pool, config().shard_count).await?;
    // A starting server accepts the table and the index that its constraint
    // made, which no migration names.
    let decision = runner
        .assess_connection(
            &mut *pool.acquire().await?,
            &crate::dsql::MigrationRunner::compatibility_contract(),
            crate::dsql::SchemaMigrationPolicy::ValidateOnly,
        )
        .await?;
    ensure!(
        matches!(decision, crate::dsql::SchemaDecision::Compatible { .. }),
        "a starting server says {decision:?}"
    );
    let indexes: Vec<String> = sqlx::query_scalar(
        "SELECT indexname FROM pg_indexes WHERE tablename = 'nexus_endpoint' ORDER BY indexname",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(indexes, ["nexus_endpoint_name_key", "nexus_endpoint_pkey"]);

    // Two nodes, each with its own pool.
    let one = crate::dsql::DsqlStore::from_database_url_for_tests(&url, config()).await?;
    let other = crate::dsql::DsqlStore::from_database_url_for_tests(&url, config()).await?;
    let endpoints = [&one, &other].map(|store| {
        Arc::new(crate::dsql::DsqlNexusEndpointStore::new(
            store.connection_director_arc(),
        )) as Arc<dyn NexusEndpointStore>
    });
    contract(endpoints[0].as_ref(), endpoints[1].as_ref()).await?;
    let callers: Vec<_> = endpoints.iter().cycle().take(8).cloned().collect();
    for round in 0..20 {
        simultaneous_writes(&callers, &format!("{}-{round}", Uuid::new_v4())).await?;
    }

    // A later release's kind of target leaves this one's columns empty. This release
    // neither uses, changes nor removes such an endpoint. The answers are looked at once
    // the row is as it was, so that a wrong one doesn't stay in the way of the next run.
    let name = format!("later-{}", Uuid::new_v4());
    let made = endpoints[0].create(external(&name), 1).await?;
    let row = Uuid::parse_str(&made.id)?;
    let set_url = "UPDATE nexus_endpoint SET target_url = $2 WHERE endpoint_id = $1";
    sqlx::query(set_url)
        .bind(row)
        .bind(None::<&str>)
        .execute(&pool)
        .await?;
    let ahead = Uuid::from_u128(row.as_u128() - 1).to_string();
    let node = &endpoints[1];
    let refused = [
        node.get(&made.id).await.map(drop),
        node.find_by_name(&name).await.map(drop),
        node.list(Some(&ahead), 1).await.map(drop),
        node.update(&made.id, 1, external(&name), 2).await.map(drop),
        node.update(&made.id, 9, external(&name), 2).await.map(drop),
        node.delete(&made.id).await,
    ];
    sqlx::query(set_url)
        .bind(row)
        .bind("https://example.test/nexus")
        .execute(&pool)
        .await?;
    for (call, refused) in refused.into_iter().enumerate() {
        let Err(NexusEndpointStoreError::Store(error)) = refused else {
            anyhow::bail!("call {call} got {refused:?}");
        };
        ensure!(
            crate::codec::UnknownStoredForm::in_chain(&error).is_some(),
            "call {call} got {error:?}"
        );
    }
    assert_eq!(node.get(&made.id).await?, made);

    // Half of another target makes the row a damaged one, which an update puts right.
    sqlx::query("UPDATE nexus_endpoint SET target_task_queue = 'queue' WHERE endpoint_id = $1")
        .bind(row)
        .execute(&pool)
        .await?;
    let damaged = node.get(&made.id).await;
    let repaired = node.update(&made.id, 1, external(&name), 2).await?;
    assert_eq!(node.get(&made.id).await?, repaired);
    node.delete(&made.id).await?;
    let Err(NexusEndpointStoreError::Store(damaged)) = damaged else {
        anyhow::bail!("a damaged endpoint is {damaged:?}");
    };
    assert!(crate::codec::UnknownStoredForm::in_chain(&damaged).is_none());

    // The index takes the longest name that the store lets through.
    let longest = "n".repeat(crate::dsql::nexus_endpoint::LONGEST_NAME);
    let made = endpoints[0].create(external(&longest), 1).await?;
    assert_eq!(
        endpoints[1].find_by_name(&longest).await?,
        Some(made.clone())
    );
    endpoints[0].delete(&made.id).await?;
    let longer = endpoints[0].create(external(&format!("{longest}n")), 1);
    assert!(matches!(
        longer.await,
        Err(NexusEndpointStoreError::NameTooLong { longest: 987 })
    ));
    longest_values(endpoints[0].as_ref(), endpoints[1].as_ref()).await?;

    // Among 500 endpoints a lookup reads one entry and one row. A run that failed can have
    // left them behind.
    let remove = "DELETE FROM nexus_endpoint WHERE name LIKE 'planned-%'";
    sqlx::query(remove).execute(&pool).await?;
    sqlx::query(
        "INSERT INTO nexus_endpoint
         (endpoint_id, name, version, description, target_url, created_time_unix_nanos,
          last_modified_time_unix_nanos)
         SELECT gen_random_uuid(), 'planned-' || n, 1, '\\x00'::bytea, 'https://a.test', 1, 0
         FROM generate_series(1, 500) AS n",
    )
    .execute(&pool)
    .await?;
    let name = || {
        let mut arguments = sqlx::postgres::PgArguments::default();
        sqlx::Arguments::add(&mut arguments, "planned-250").map_err(anyhow::Error::from_boxed)?;
        Ok(arguments)
    };
    crate::dsql::look_plan_tests::check_points(
        &pool,
        "ANALYZE nexus_endpoint",
        crate::dsql::nexus_endpoint::FIND_BY_NAME,
        &name,
        &[
            ("nexus_endpoint_name_key", "name"),
            ("nexus_endpoint_pkey", "endpoint_id"),
        ],
    )
    .await?;
    sqlx::query(remove).execute(&pool).await?;

    // This release created the store, so it has its end from the start. A later
    // upgrade has a row of its own. The answers are compared once the table is as it was,
    // so that a wrong one doesn't spoil the store for the next run.
    let created = endpoints[0].complete_since().await?;
    let created = created.context("a new store has no end")?;
    let mut answers = Vec::new();
    for finished_at in [None, Some(created + time::Duration::DAY)] {
        sqlx::query("INSERT INTO store_upgrade (data_version, finished_at) VALUES (1000000, $1)")
            .bind(finished_at)
            .execute(&pool)
            .await?;
        answers.push(endpoints[1].complete_since().await);
        sqlx::query("DELETE FROM store_upgrade WHERE data_version = 1000000")
            .execute(&pool)
            .await?;
    }
    sqlx::query("UPDATE store_upgrade SET finished_at = NULL")
        .execute(&pool)
        .await?;
    let unfinished = endpoints[1].complete_since().await;
    sqlx::query("UPDATE store_upgrade SET finished_at = $1")
        .bind(created)
        .execute(&pool)
        .await?;
    for answer in answers {
        assert_eq!(answer?, Some(created));
    }
    assert_eq!(unfinished?, None);

    pool.close().await;
    one.shutdown().await?;
    other.shutdown().await?;
    Ok(())
}
