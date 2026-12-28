#![cfg(feature = "dsql-integration")]

//! Live projection persistence checks using the storage crate's canonical migrations.

use std::{collections::BTreeMap, path::Path, sync::Arc};

use anyhow::Result;
use sqlx::{PgPool, Row, postgres::PgPoolOptions};
use time::OffsetDateTime;
use tokeira_projection::{
    ApplyOutcome, ComponentQuery, ComponentQueryError, ComponentVisibility, DsqlVisibilityStore,
    InMemoryVisibilityStore, ProjectionSink, VisibilitySink, VisibilityStore,
    seed_predefined_search_attributes, workflow_status_keyword,
};
use tokeira_storage::{
    ProjectionContext, ProjectionLog, ProjectionRecord,
    dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig, codec},
};
use tokeira_types::{
    ArchetypeId, ExecutionStatus, Memo, NamespaceId, Payload, RunId, RunKey, SearchAttrValue,
    SearchAttributes, TaskQueueName, TransitionSeq, VisibilityLifecycleState, WorkflowId,
    WorkflowType,
};
use uuid::Uuid;

const USED_VERSIONS: &str = "TemporalUsedWorkerDeploymentVersions";

#[tokio::test]
async fn component_visibility_hydrates_typed_images_and_scopes_pages() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let store = Arc::new(context.visibility_store().await?);
    let namespace = NamespaceId(Uuid::new_v4());
    let archetype = ArchetypeId(9871);
    let attributes = SearchAttributes(
        [
            ("Generation".into(), SearchAttrValue::Int(12)),
            ("Status".into(), SearchAttrValue::Keyword("Degraded".into())),
            (
                "Tags".into(),
                SearchAttrValue::KeywordList(vec!["b".into(), "a".into(), "b".into()]),
            ),
            ("EmptyList".into(), SearchAttrValue::KeywordList(vec![])),
            (
                "Description".into(),
                SearchAttrValue::Text("hello world hello".into()),
            ),
            ("Tokenless".into(), SearchAttrValue::Text("  !!! ".into())),
            ("Ready".into(), SearchAttrValue::Bool(false)),
            ("Ratio".into(), SearchAttrValue::Double(1.25)),
            (
                "At".into(),
                SearchAttrValue::Datetime(OffsetDateTime::UNIX_EPOCH),
            ),
        ]
        .into(),
    );
    let mut records = Vec::new();
    for index in 0..5 {
        let run_key = RunKey(Uuid::new_v4());
        let mut image = sample_context(run_key);
        image.namespace_id = if index == 4 {
            NamespaceId(Uuid::new_v4())
        } else {
            namespace
        };
        image.archetype_id = if index == 3 {
            ArchetypeId(9872)
        } else {
            archetype
        };
        image.status_keyword = "Degraded".into();
        image.search_attributes = attributes.clone();
        for (name, value) in &attributes.0 {
            store
                .register_attr(
                    image.namespace_id,
                    name.clone(),
                    tokeira_projection::search_attr_type_of(value),
                )
                .await?;
        }
        let record = ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key,
            transition_seq: TransitionSeq(1),
            context: image,
        };
        store.apply(&record, 0).await?;
        records.push(record);
    }
    let handle = ComponentVisibility::new(store.clone(), namespace, archetype);
    let query = "Generation = 12 AND ExecutionStatus = 'Degraded'";
    assert_eq!(handle.count(Some(query)).await?, 3);
    let mut token = None;
    let mut seen = std::collections::BTreeSet::new();
    loop {
        let page = handle
            .list(ComponentQuery {
                query: Some(query.into()),
                page_size: 1,
                next_page_token: token,
            })
            .await?;
        for row in page.executions {
            assert!(seen.insert(row.run_id.0));
            assert_eq!(row.search_attributes, attributes);
            assert_eq!(row.status_keyword, "Degraded");
            assert_eq!(row.lifecycle_state, VisibilityLifecycleState::Open);
            assert_eq!(row.namespace_id, namespace);
            assert_eq!(row.archetype_id, archetype);
            assert_eq!(row.source_transition_seq, TransitionSeq(1));
        }
        token = page.next_page_token;
        if token.is_none() {
            break;
        }
        let other = ComponentVisibility::new(store.clone(), namespace, ArchetypeId(9872));
        assert!(matches!(
            other
                .list(ComponentQuery {
                    query: Some(query.into()),
                    next_page_token: token.clone(),
                    ..Default::default()
                })
                .await,
            Err(ComponentQueryError::InvalidPageToken(_))
        ));
    }
    assert_eq!(seen.len(), 3);
    let mut updated = records[0].clone();
    updated.transition_seq = TransitionSeq(2);
    updated.context.search_attributes = SearchAttributes::default();
    store.apply(&updated, 0).await?;
    store.apply(&records[0], 0).await?;
    let page = handle.list(Default::default()).await?;
    let row = page
        .executions
        .iter()
        .find(|row| row.run_id == updated.context.run_id)
        .unwrap();
    assert_eq!(row.source_transition_seq, TransitionSeq(2));
    assert!(row.search_attributes.0.is_empty());
    assert_eq!(handle.count(Some(query)).await?, 2);
    for record in &mut records {
        record.transition_seq = TransitionSeq(3);
        record.context.lifecycle_state = VisibilityLifecycleState::Deleted;
        store.apply_deletion(record).await?;
    }
    assert_eq!(handle.count(None).await?, 0);
    Ok(())
}

// Feature: v132-visibility-query-converter, Property 8: three-valued negation
#[tokio::test]
async fn negated_comparisons_answer_as_the_in_memory_store_does() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let dsql = Arc::new(context.visibility_store().await?);
    let memory = InMemoryVisibilityStore::default();
    let memory_sink = VisibilitySink::new(memory.clone());
    let namespace = NamespaceId(Uuid::new_v4());
    let archetype = ArchetypeId(9873);
    for (name, value) in [
        ("Kw", SearchAttrValue::Keyword(String::new())),
        ("Tags", SearchAttrValue::KeywordList(vec![])),
        ("Num", SearchAttrValue::Int(0)),
    ] {
        let attr_type = tokeira_projection::search_attr_type_of(&value);
        dsql.register_attr(namespace, name.into(), attr_type)
            .await?;
        memory
            .register_attr(namespace, name.into(), attr_type)
            .await?;
    }
    let rows: [SearchAttributes; 3] = [
        SearchAttributes::default(),
        SearchAttributes(
            [
                ("Kw".into(), SearchAttrValue::Keyword("b".into())),
                (
                    "Tags".into(),
                    SearchAttrValue::KeywordList(vec!["a".into()]),
                ),
                ("Num".into(), SearchAttrValue::Int(2)),
            ]
            .into(),
        ),
        SearchAttributes(
            [
                ("Kw".into(), SearchAttrValue::Keyword("a".into())),
                (
                    "Tags".into(),
                    SearchAttrValue::KeywordList(vec!["b".into()]),
                ),
                ("Num".into(), SearchAttrValue::Int(1)),
            ]
            .into(),
        ),
    ];
    for attributes in rows {
        let run_key = RunKey(Uuid::new_v4());
        let mut image = sample_context(run_key);
        image.namespace_id = namespace;
        image.archetype_id = archetype;
        image.search_attributes = attributes;
        let record = ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key,
            transition_seq: TransitionSeq(1),
            context: image,
        };
        dsql.apply(&record, 0).await?;
        memory_sink.apply(&record, 0).await?;
    }
    let dsql = ComponentVisibility::new(dsql, namespace, archetype);
    let memory = ComponentVisibility::new(Arc::new(memory), namespace, archetype);
    let run_ids = |page: tokeira_projection::ComponentPage| {
        page.executions
            .into_iter()
            .map(|row| row.run_id.0)
            .collect::<std::collections::BTreeSet<_>>()
    };
    for (query, expected) in [
        ("Kw != 'a'", 1),
        ("NOT Kw = 'a'", 1),
        ("Kw NOT STARTS_WITH 'a'", 1),
        ("Kw NOT IN ('a')", 1),
        ("Kw NOT BETWEEN 'a' AND 'a'", 1),
        ("Tags != 'a'", 1),
        ("NOT Tags = 'a'", 1),
        ("Tags NOT IN ('a')", 1),
        ("Tags = ('a','b')", 0),
        ("Tags != ('a','b')", 2),
        ("Tags IN ('a',('a','b'))", 1),
        ("Tags NOT IN (('a','b'))", 2),
        ("Num != 2", 1),
        ("NOT (Num = 1 AND Kw = 'x')", 2),
        ("NOT Kw IS NULL", 2),
        ("Kw IS NULL", 1),
    ] {
        let request = || ComponentQuery {
            query: Some(query.into()),
            ..Default::default()
        };
        let from_dsql = run_ids(dsql.list(request()).await?);
        assert_eq!(from_dsql, run_ids(memory.list(request()).await?), "{query}");
        assert_eq!(from_dsql.len(), expected, "{query}");
    }
    Ok(())
}

// A workflow's `Text` set to a string with no tokens is a stored value, as `1.32.0`'s
// empty `tsvector` is: one run with no value, one with `""`, one with `"hello"`.
#[tokio::test]
async fn a_workflows_tokenless_text_is_a_value_negation_returns() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let dsql = Arc::new(context.visibility_store().await?);
    let memory = InMemoryVisibilityStore::default();
    let memory_sink = VisibilitySink::new(memory.clone());
    let namespace = NamespaceId(Uuid::new_v4());
    let attr_type = tokeira_projection::search_attr_type_of(&SearchAttrValue::Text(String::new()));
    dsql.register_attr(namespace, "Notes".into(), attr_type)
        .await?;
    memory
        .register_attr(namespace, "Notes".into(), attr_type)
        .await?;
    for attributes in [
        SearchAttributes::default(),
        SearchAttributes([("Notes".into(), SearchAttrValue::Text(String::new()))].into()),
        SearchAttributes(
            [(
                "Notes".into(),
                SearchAttrValue::Text("hello café crème 東京".into()),
            )]
            .into(),
        ),
    ] {
        let run_key = RunKey(Uuid::new_v4());
        let mut image = sample_context(run_key);
        image.namespace_id = namespace;
        image.archetype_id = ArchetypeId::WORKFLOW;
        image.search_attributes = attributes;
        let record = ProjectionRecord {
            partition_id: 0,
            fanout: 1,
            run_key,
            transition_seq: TransitionSeq(1),
            context: image,
        };
        dsql.apply(&record, 0).await?;
        memory_sink.apply(&record, 0).await?;
    }
    let dsql = ComponentVisibility::new(dsql, namespace, ArchetypeId::WORKFLOW);
    let memory = ComponentVisibility::new(Arc::new(memory), namespace, ArchetypeId::WORKFLOW);
    let run_ids = |page: tokeira_projection::ComponentPage| {
        page.executions
            .into_iter()
            .map(|row| row.run_id.0)
            .collect::<std::collections::BTreeSet<_>>()
    };
    let words = (0..70_000).map(|i| format!("word{i}")).collect::<Vec<_>>();
    let large_text = format!("Notes = '{} hello'", words.join(" "));
    let late_miss = format!("Notes != '{} hello'", words.join(" "));
    let all_miss = format!("Notes = '{}'", words.join(" "));
    let no_hit = format!("Notes != '{}'", words.join(" "));
    let large_in = format!("WorkflowId IN ('{}')", words.join("','"));
    for (query, expected) in [
        (large_text.as_str(), 1),
        (late_miss.as_str(), 1),
        (all_miss.as_str(), 0),
        (no_hit.as_str(), 2),
        ("Notes = '東京'", 1),
        ("Notes = 'cafe-creme'", 1),
        ("Notes = 'cafe\0creme'", 1),
        (r"Notes = 'cafe\0creme'", 1),
        ("Notes != 'hello\0creme'", 2),
        (r"Notes != 'hello\0creme'", 2),
        (r"Notes = '\0'", 0),
        ("Notes != '\0'", 2),
        ("Notes = 'hello-creme'", 0),
        ("Notes = 'cafe\"creme'", 1),
        ("Notes = '!!!'", 0),
        ("Notes != '!!!'", 2),
        (large_in.as_str(), 0),
        ("Notes != 'a'", 2),
        ("NOT Notes = 'hello'", 1),
        ("Notes = 'hello'", 1),
        ("Notes = 'hello goodbye'", 1),
        ("Notes = 'hello hello'", 1),
        ("Notes = 'goodbye world'", 0),
        ("Notes != 'hello goodbye'", 1),
        ("Notes != 'goodbye world'", 2),
        ("NOT Notes = 'hello goodbye'", 1),
        ("NOT Notes != 'hello goodbye'", 1),
        ("Notes IS NULL", 1),
        ("Notes IS NOT NULL", 2),
    ] {
        let request = || ComponentQuery {
            query: Some(query.into()),
            ..Default::default()
        };
        assert_eq!(dsql.count(Some(query)).await?, expected as i64);
        assert_eq!(memory.count(Some(query)).await?, expected as i64);
        let from_dsql = run_ids(dsql.list(request()).await?);
        assert_eq!(from_dsql, run_ids(memory.list(request()).await?), "{query}");
        assert_eq!(from_dsql.len(), expected, "{query}");
    }
    Ok(())
}

#[tokio::test]
async fn read_page_pages_projection_log_rows() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let fixture = ProjectionFixture::new(1);
    context.insert_projection_rows(&fixture).await?;
    let log = context.store.projection_log();

    let first = log
        .read_page(fixture.partition_id, fixture.fanout, None, 2)
        .await?;
    assert_eq!(first.images.len(), 2);
    assert_eq!(first.images[0].run_key, fixture.run_keys[0]);
    assert_eq!(first.images[1].run_key, fixture.run_keys[1]);
    assert!(first.oldest_written_at.is_some());

    let second = log
        .read_page(
            fixture.partition_id,
            fixture.fanout,
            Some(first.images[1].key()),
            2,
        )
        .await?;
    assert_eq!(second.images.len(), 1);
    assert_eq!(second.images[0].run_key, fixture.run_keys[2]);

    let third = log
        .read_page(
            fixture.partition_id,
            fixture.fanout,
            Some(second.images[0].key()),
            2,
        )
        .await?;
    assert!(third.images.is_empty());
    assert_eq!(third.oldest_written_at, None);
    context.clear_projection_rows(&fixture.run_keys).await?;
    Ok(())
}

#[tokio::test]
async fn visibility_sink_materializes_open_and_closed_execution_rows() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let store = context.visibility_store().await?;
    let run_key = RunKey(Uuid::new_v4());
    context.clear_visibility_rows(&[run_key]).await?;
    let projection_context = sample_context(run_key);

    store
        .apply(
            &ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(1),
                context: projection_context.clone(),
            },
            0,
        )
        .await?;
    let open = context.read_visibility_row(run_key).await?.unwrap();
    assert_eq!(open.0, workflow_status_keyword(ExecutionStatus::Running));
    assert!(open.1.is_none());

    let closed_at = OffsetDateTime::from_unix_timestamp(1_000_000).unwrap();
    let closed_context = context_with_status(
        projection_context,
        ExecutionStatus::Completed,
        Some(closed_at),
    );
    store
        .apply(
            &ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(2),
                context: closed_context,
            },
            0,
        )
        .await?;
    let closed = context.read_visibility_row(run_key).await?.unwrap();
    assert_eq!(
        closed.0,
        workflow_status_keyword(ExecutionStatus::Completed)
    );
    assert_eq!(closed.1, Some(closed_at));
    Ok(())
}

#[tokio::test]
async fn close_execution_can_insert_catch_up_visibility_row() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let store = context.visibility_store().await?;
    let run_key = RunKey(Uuid::new_v4());
    context.clear_visibility_rows(&[run_key]).await?;
    let closed_at = OffsetDateTime::from_unix_timestamp(1_000_001).unwrap();

    store
        .apply(
            &ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(1),
                context: context_with_status(
                    sample_context(run_key),
                    ExecutionStatus::Failed,
                    Some(closed_at),
                ),
            },
            0,
        )
        .await?;

    let row = context.read_visibility_row(run_key).await?.unwrap();
    assert_eq!(row.0, workflow_status_keyword(ExecutionStatus::Failed));
    assert_eq!(row.1, Some(closed_at));
    Ok(())
}

#[tokio::test]
async fn memo_merge_persists_across_visibility_updates() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let store = context.visibility_store().await?;
    let run_key = RunKey(Uuid::new_v4());
    context.clear_visibility_rows(&[run_key]).await?;
    let mut first_context = sample_context(run_key);
    first_context.memo = memo_entries(&[("key_a", "payload_a")]);
    let mut second_context = sample_context(run_key);
    second_context.memo = memo_entries(&[("key_a", "payload_a"), ("key_b", "payload_b")]);
    let third_context = second_context.clone();

    store
        .apply(
            &ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(1),
                context: first_context,
            },
            0,
        )
        .await?;
    store
        .apply(
            &ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(2),
                context: second_context,
            },
            0,
        )
        .await?;
    store
        .apply(
            &ProjectionRecord {
                partition_id: 0,
                fanout: 1,
                run_key,
                transition_seq: TransitionSeq(3),
                context: third_context,
            },
            0,
        )
        .await?;

    let memo = context.read_visibility_memo(run_key).await?.unwrap();
    assert_eq!(memo.0["key_a"].data, b"payload_a");
    assert_eq!(memo.0["key_b"].data, b"payload_b");
    Ok(())
}

// Storage seeds the run from the whole list at the applied version. Each distinct
// version's cell must join to that list, including duplicates in their original order.
// A present empty list needs one cell with a NULL keyword so presence matches
// without making the empty string searchable.
#[tokio::test]
async fn used_versions_index_rows_each_carry_the_applied_list() -> Result<()> {
    let Some(context) = TestContext::connect().await? else {
        return Ok(());
    };
    let store = context.visibility_store().await?;
    let run_key = RunKey(Uuid::new_v4());
    let mut base = sample_context(run_key);
    // A namespace of its own keeps the registry and rollup rows this test writes apart.
    base.namespace_id = NamespaceId(Uuid::new_v4());
    seed_predefined_search_attributes(&store, base.namespace_id).await?;

    let cases = [
        (vec!["a", "b", "a"], vec![Some("a"), Some("b")]),
        (vec!["c"], vec![Some("c")]),
        (vec![], vec![None]),
    ];
    for (seq, (versions, expected)) in (1..).zip(cases) {
        let list = SearchAttrValue::KeywordList(versions.into_iter().map(str::to_owned).collect());
        let mut image = base.clone();
        image.search_attributes =
            SearchAttributes(BTreeMap::from([(USED_VERSIONS.to_owned(), list.clone())]));
        let outcome = store
            .apply(
                &ProjectionRecord {
                    partition_id: 0,
                    fanout: 1,
                    run_key,
                    transition_seq: TransitionSeq(seq),
                    context: image,
                },
                0,
            )
            .await?;
        assert_eq!(outcome, ApplyOutcome::Advanced);

        let rows = context
            .read_used_versions_rows(base.namespace_id, run_key)
            .await?;
        let mut keywords: Vec<_> = rows.iter().map(|(keyword, _)| keyword.as_deref()).collect();
        keywords.sort_unstable();
        assert_eq!(keywords, expected, "used-versions cells at seq {seq}");
        for (keyword, value) in &rows {
            assert_eq!(
                value, &list,
                "row {keyword:?} at seq {seq} carries the whole applied list"
            );
        }
    }

    let visibility =
        ComponentVisibility::new(Arc::new(store), base.namespace_id, base.archetype_id);
    let page = visibility.list(Default::default()).await?;
    assert_eq!(page.executions.len(), 1);
    let run = &page.executions[0];
    assert_eq!(run.run_id, base.run_id);
    assert_eq!(
        run.search_attributes.0.get(USED_VERSIONS),
        Some(&SearchAttrValue::KeywordList(vec![]))
    );

    context.forget_namespace(base.namespace_id).await?;
    Ok(())
}

#[derive(Debug)]
struct TestContext {
    pool: PgPool,
    store: DsqlStore,
}

impl TestContext {
    async fn connect() -> Result<Option<Self>> {
        let Some(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")
            .ok()
            .or_else(|| std::env::var("DATABASE_URL").ok())
        else {
            return Ok(None);
        };
        let pool = PgPoolOptions::new()
            .max_connections(8)
            .connect(&url)
            .await?;
        let config = DsqlPoolConfig {
            // nextest starts this test in its crate directory, not the workspace root.
            migration: MigrationConfig {
                migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            reservoir: tokeira_storage::dsql::ReservoirConfig::default(),
            ..DsqlPoolConfig::default()
        };
        let store = DsqlStore::from_database_url_for_tests(url.clone(), config).await?;
        store
            .migration_runner()
            .apply(&pool, DsqlPoolConfig::default().shard_count)
            .await?;
        Ok(Some(Self { pool, store }))
    }

    async fn visibility_store(&self) -> Result<DsqlVisibilityStore> {
        Ok(DsqlVisibilityStore::new(
            self.store.connection_director_arc(),
        ))
    }

    async fn clear_projection_rows(&self, run_keys: &[RunKey]) -> Result<()> {
        for run_key in run_keys {
            sqlx::query("DELETE FROM projection_log WHERE run_key = $1")
                .bind(run_key.0)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    async fn clear_visibility_rows(&self, run_keys: &[RunKey]) -> Result<()> {
        for run_key in run_keys {
            sqlx::query("DELETE FROM execution_visibility_current WHERE run_key = $1")
                .bind(run_key.0)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    async fn insert_projection_rows(&self, fixture: &ProjectionFixture) -> Result<()> {
        for (index, run_key) in fixture.run_keys.iter().enumerate() {
            sqlx::query(
                r#"
                INSERT INTO projection_log (
                    partition_id,
                    fanout,
                    run_key,
                    transition_seq,
                    context_data,
                    ops_data
                )
                VALUES ($1, $2, $3, $4, $5, $6)
                "#,
            )
            .bind(fixture.partition_id as i32)
            .bind(fixture.fanout as i16)
            .bind(run_key.0)
            .bind((index + 1) as i64)
            .bind(codec::encode_projection_context(&sample_context(*run_key))?)
            .bind(codec::LEGACY_EMPTY_PROJECTION_OPS_DATA)
            .execute(&self.pool)
            .await?;
        }
        Ok(())
    }

    async fn read_visibility_row(
        &self,
        run_key: RunKey,
    ) -> Result<Option<(String, Option<OffsetDateTime>)>> {
        // The sink writes execution_visibility_current; vis_execution is a legacy table.
        let row = sqlx::query(
            "SELECT status_keyword, close_time FROM execution_visibility_current WHERE run_key = $1",
        )
        .bind(run_key.0)
        .fetch_optional(&self.pool)
        .await?;
        row.map(|row| Ok((row.try_get("status_keyword")?, row.try_get("close_time")?)))
            .transpose()
    }

    async fn read_used_versions_rows(
        &self,
        namespace_id: NamespaceId,
        run_key: RunKey,
    ) -> Result<Vec<(Option<String>, SearchAttrValue)>> {
        let rows = sqlx::query(
            "SELECT c.keyword_value, value.value_data FROM execution_visibility_current v \
             JOIN sa_registry r ON r.namespace_id = v.namespace_id AND r.attr_name = $3 \
             JOIN execution_visibility_attr_cell c ON c.namespace_id = v.namespace_id \
                 AND c.run_key = v.run_key AND c.authority_epoch = v.authority_epoch \
                 AND c.source_transition_seq = v.source_transition_seq AND c.attr_id = r.attr_id \
             JOIN execution_visibility_attr_value value ON value.namespace_id = v.namespace_id \
                 AND value.run_key = v.run_key AND value.authority_epoch = v.authority_epoch \
                 AND value.source_transition_seq = v.source_transition_seq \
                 AND value.attr_id = r.attr_id \
             WHERE v.namespace_id = $1 AND v.archetype_id = 0 AND v.run_key = $2",
        )
        .bind(namespace_id.0)
        .bind(run_key.0)
        .bind(USED_VERSIONS)
        .fetch_all(&self.pool)
        .await?;
        rows.into_iter()
            .map(|row| {
                let keyword: Option<String> = row.try_get("keyword_value")?;
                let data: Vec<u8> = row.try_get("value_data")?;
                Ok((keyword, codec::decode::<SearchAttrValue>(&data)?))
            })
            .collect()
    }

    async fn forget_namespace(&self, namespace_id: NamespaceId) -> Result<()> {
        for statement in [
            "DELETE FROM execution_visibility_attr_cell WHERE namespace_id = $1",
            "DELETE FROM execution_visibility_attr_value WHERE namespace_id = $1",
            "DELETE FROM execution_visibility_current WHERE namespace_id = $1",
            "DELETE FROM execution_visibility_rollup WHERE namespace_id = $1",
            "DELETE FROM sa_registry WHERE namespace_id = $1",
        ] {
            sqlx::query(statement)
                .bind(namespace_id.0)
                .execute(&self.pool)
                .await?;
        }
        Ok(())
    }

    async fn read_visibility_memo(&self, run_key: RunKey) -> Result<Option<Memo>> {
        let row =
            sqlx::query("SELECT memo_blob FROM execution_visibility_current WHERE run_key = $1")
                .bind(run_key.0)
                .fetch_optional(&self.pool)
                .await?;
        row.map(|row| {
            let data: Vec<u8> = row.try_get("memo_blob")?;
            codec::decode::<Memo>(&data)
        })
        .transpose()
    }
}

#[derive(Debug)]
struct ProjectionFixture {
    partition_id: u32,
    fanout: u16,
    run_keys: Vec<RunKey>,
}

impl ProjectionFixture {
    fn new(fanout: u16) -> Self {
        // Storage suites leave projection rows in ordinary execution partitions.
        // A fresh positive-i32 partition keeps pagination assertions local to
        // this fixture without deleting another suite's transition evidence.
        let partition_id = ((Uuid::new_v4().as_u128() as u32) & 0x3fff_ffff) | 0x4000_0000;
        let mut run_keys = (0..3).map(|_| RunKey(Uuid::new_v4())).collect::<Vec<_>>();
        run_keys.sort_by_key(|key| key.0);
        Self {
            partition_id,
            fanout,
            run_keys,
        }
    }
}

fn sample_context(run_key: RunKey) -> ProjectionContext {
    let run_id = RunId(Uuid::new_v4());
    let workflow_id = format!("workflow-{}", run_key.0);
    ProjectionContext {
        archetype_id: ArchetypeId::WORKFLOW,
        namespace_id: NamespaceId(Uuid::from_u128(1)),
        business_id: workflow_id.clone(),
        authority_epoch: 0,
        status_keyword: "Running".to_owned(),
        lifecycle_state: VisibilityLifecycleState::Open,
        workflow_id: WorkflowId(workflow_id.clone()),
        run_id,
        workflow_type: WorkflowType("workflow-type".to_owned()),
        task_queue: TaskQueueName("queue".to_owned()),
        execution_status: ExecutionStatus::Running,
        start_time: OffsetDateTime::from_unix_timestamp(100).expect("fixture timestamp is valid"),
        update_time: OffsetDateTime::from_unix_timestamp(100).expect("fixture timestamp is valid"),
        execution_time: None,
        close_time: None,
        history_length: 1,
        execution_duration: None,
        state_transition_count: 1,
        transition_count: 1,
        history_size_bytes: 0,
        parent_workflow_id: None,
        parent_run_id: None,
        root_workflow_id: Some(WorkflowId(workflow_id)),
        root_run_id: Some(run_id),
        search_attr_generation: 0,
        memo: Memo::default(),
        search_attributes: SearchAttributes::default(),
    }
}

fn context_with_status(
    mut context: ProjectionContext,
    status: ExecutionStatus,
    close_time: Option<OffsetDateTime>,
) -> ProjectionContext {
    context.execution_status = status;
    context.status_keyword = workflow_status_keyword(status);
    context.lifecycle_state = if close_time.is_some() {
        VisibilityLifecycleState::Closed
    } else {
        VisibilityLifecycleState::Open
    };
    context.close_time = close_time;
    context.update_time = close_time.unwrap_or(context.update_time);
    context
}

fn memo_entries(entries: &[(&str, &str)]) -> Memo {
    let mut memo = Memo::default();
    for (key, value) in entries {
        memo.0
            .insert((*key).to_owned(), Payload::new(value.as_bytes().to_vec()));
    }
    memo
}

// Admission protects both authoritative keys and asynchronous visibility writes.
// Exercise the actual driver path, since SQL string escapes use a different parser.
#[tokio::test]
#[ignore = "requires a live DSQL cluster"]
async fn dsql_text_parameter_refuses_nul() -> Result<()> {
    let context = TestContext::connect()
        .await?
        .expect("set TOKEIRA_DSQL_TEST_DATABASE_URL");
    let text = "a\0日本語";
    let error = sqlx::query_scalar::<_, String>("SELECT $1::TEXT")
        .bind(text)
        .fetch_one(&context.pool)
        .await
        .expect_err("DSQL must refuse a NUL in TEXT");
    assert_eq!(
        error.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("22021"),
        "{error}"
    );
    let valid = text.replace('\0', "");
    let result: String = sqlx::query_scalar("SELECT $1::TEXT")
        .bind(&valid)
        .fetch_one(&context.pool)
        .await?;
    assert_eq!(result, valid);
    Ok(())
}
