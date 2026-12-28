//! Exercise worker admission and Describe against the same DSQL registry
//! that serves List. Only the projection and its registry use the live store.

use std::{path::Path, sync::Arc};

use anyhow::{Result, bail};
use sqlx::PgPool;
use tokeira_edge::{RepositoryBackedNamespaceCache, ResolvedNamespace};
use tokeira_projection::DsqlVisibilityStore;
use tokeira_proto::enums::IndexedValueType;
use tokeira_runtime::{RuntimeShutdownHandle, construction::RuntimeConstruction};
use tokeira_storage::{
    InMemoryChasmNodeStore, InMemoryStore,
    dsql::{DsqlPoolConfig, DsqlStore, MigrationConfig},
};
use tokeira_types::RandomIdentities;

use super::{ManualStack, attributes, check_untyped_upsert};
use crate::{
    ConstructedStack, NoConnectionHeadroom, StackTransport, build_service_stack_with_storage,
    visibility_forms,
};

#[tokio::test]
async fn dsql_reported_problems_match_describe_list_and_count_until_success() -> Result<()> {
    check_dsql(attributes::check_reported_problems).await
}

#[tokio::test]
async fn dsql_untyped_text_upsert_is_queryable_and_returned() -> Result<()> {
    check_dsql(async |stack| check_untyped_upsert(stack, IndexedValueType::Text).await).await
}

#[tokio::test]
async fn dsql_untyped_datetime_upsert_is_queryable_and_returned() -> Result<()> {
    check_dsql(async |stack| check_untyped_upsert(stack, IndexedValueType::Datetime).await).await
}

#[tokio::test]
async fn dsql_untyped_schedule_action_is_queryable_and_returned() -> Result<()> {
    check_dsql(attributes::check_schedule).await
}

#[tokio::test]
async fn dsql_untyped_activity_is_queryable_and_returned() -> Result<()> {
    check_dsql(attributes::check_activity).await
}

#[tokio::test]
async fn dsql_stored_keyword_is_visible_as_text_after_another_write() -> Result<()> {
    check_dsql(attributes::check_stored_keyword).await
}

#[tokio::test]
async fn dsql_nested_empty_keyword_list_is_present_but_has_no_elements() -> Result<()> {
    check_dsql(attributes::check_empty_keyword_list).await
}

#[tokio::test]
async fn dsql_retyped_scores_do_not_hide_a_close() -> Result<()> {
    check_dsql(attributes::check_retyped_scores).await
}

async fn check_dsql(check: impl AsyncFnOnce(&mut ManualStack) + 'static) -> Result<()> {
    let Ok(url) = std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL") else {
        return Ok(());
    };
    let pool = PgPool::connect(&url).await?;
    let dsql = DsqlStore::from_database_url_for_tests(
        url,
        DsqlPoolConfig {
            migration: MigrationConfig {
                migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            ..Default::default()
        },
    )
    .await?;
    dsql.migration_runner()
        .apply(&pool, DsqlPoolConfig::default().shard_count)
        .await?;
    let (visibility_queries, projection_sink, client_sink) =
        visibility_forms(DsqlVisibilityStore::new(dsql.connection_director_arc()));
    let store = InMemoryStore::default();
    let namespace = ResolvedNamespace::active("default");
    let id = namespace.namespace_id;
    RepositoryBackedNamespaceCache::new(Arc::new(store.clone()))
        .ensure_namespace(namespace)
        .await?;
    let repository = Arc::new(store.clone());
    let shared_forms = store.shared_forms().clone();
    let construction =
        RuntimeConstruction::manual(Arc::new(RandomIdentities), RuntimeShutdownHandle::manual());
    let mut config = crate::TokeiraConfig::default();
    config.policy.compatibility.enable_standalone_activities = true;
    let ConstructedStack::Embedded(mut stack) = Box::pin(build_service_stack_with_storage(
        StackTransport::Embedded,
        Arc::new(config),
        repository.clone(),
        repository.clone(),
        true,
        repository.clone(),
        None,
        repository.clone(),
        repository.clone(),
        repository.clone(),
        shared_forms,
        repository.clone(),
        repository.clone(),
        repository,
        store,
        visibility_queries,
        projection_sink,
        client_sink,
        None,
        None,
        Arc::new(InMemoryChasmNodeStore::new()),
        false,
        Arc::new(NoConnectionHeadroom),
        None,
        Default::default(),
        None,
        tokeira_clock::system_clock(),
        construction,
        tokio_util::sync::CancellationToken::new(),
        crate::alone::AloneStart::default(),
    ))
    .await?
    else {
        bail!("expected embedded stack");
    };
    let mut manual = stack.manual.take().expect("direct services");
    // A failed assertion must still reach namespace cleanup. The manual
    // drivers can only be borrowed on the test runtime's thread.
    let local = tokio::task::LocalSet::new();
    let result = local
        .run_until(local.spawn_local(async move {
            check(&mut manual).await;
        }))
        .await;
    for sql in [
        "DELETE FROM execution_visibility_attr_cell WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_attr_value WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_current WHERE namespace_id = $1",
        "DELETE FROM execution_visibility_rollup WHERE namespace_id = $1",
        "DELETE FROM sa_registry WHERE namespace_id = $1",
    ] {
        sqlx::query(sql).bind(id.0).execute(&pool).await?;
    }
    pool.close().await;
    dsql.shutdown().await?;
    result?;
    Ok(())
}
