#![cfg(feature = "dsql-integration")]
//! Exercise a host changing engines with a client still using the old endpoint.
//! Run serially on a disposable DSQL cluster with no other user. The withdrawal
//! test needs an empty cluster of its own, and also the previous release binaries
//! and their live test settings.

// The shared fixture includes fleet operations and prints redacted diagnostics on failure.
#[allow(dead_code, clippy::print_stdout)]
#[path = "support/previous_release.rs"]
mod previous_release;

use std::time::Duration;

use anyhow::{Context, Result, ensure};
use http::HeaderMap;
use previous_release::{Settings, Standalone, install_previous};
use prost::Message as _;
use tokeira_config::{
    DsqlMigrationPolicy, EmbeddedDsqlLimits, EmbeddedEngineConfig, EmbeddedStorageConfig,
    ExistingEmbeddedDsqlConfig,
};
use tokeira_engine::{EmbeddedEngineStartError, Engine, InProcessGrpcRequest, TemporalEndpoint};
use tokeira_proto::{
    common::{WorkflowExecution, WorkflowType},
    taskqueue::TaskQueue,
    workflowservice::{
        DescribeWorkflowExecutionRequest, DescribeWorkflowExecutionResponse,
        StartWorkflowExecutionRequest,
    },
};
use tokeira_storage::dsql::{
    EMBEDDED_OWNER, TOKEIRAD_OWNER,
    control_lease_state_for_tests::{claim, remove},
    schema_state_for_tests::{bring_to_target, state},
};
use tokio::time::{Instant, MissedTickBehavior, interval, timeout};

fn config() -> Result<EmbeddedEngineConfig> {
    Ok(EmbeddedEngineConfig {
        storage: EmbeddedStorageConfig::ExistingDsql(ExistingEmbeddedDsqlConfig {
            region: std::env::var("TOKEIRA_DSQL_TEST_REGION")?,
            cluster_id: std::env::var("TOKEIRA_DSQL_TEST_CLUSTER_ID")?,
            cluster_arn: std::env::var("TOKEIRA_DSQL_TEST_CLUSTER_ARN")?,
            endpoint: std::env::var("TOKEIRA_DSQL_TEST_ENDPOINT")?,
            migration_policy: DsqlMigrationPolicy::Automatic,
            limits: EmbeddedDsqlLimits::default(),
        }),
        ..Default::default()
    })
}

fn request(rpc: &str, message: impl prost::Message) -> InProcessGrpcRequest {
    InProcessGrpcRequest {
        service: "temporal.api.workflowservice.v1.WorkflowService".into(),
        rpc: rpc.into(),
        headers: HeaderMap::new(),
        proto: message.encode_to_vec().into(),
    }
}

async fn answers(endpoint: &TemporalEndpoint, workflow_id: &str) -> Result<bool> {
    let call = request(
        "DescribeWorkflowExecution",
        DescribeWorkflowExecutionRequest {
            namespace: "default".into(),
            execution: Some(WorkflowExecution {
                workflow_id: workflow_id.into(),
                ..Default::default()
            }),
        },
    );
    let response = match endpoint.call(call).await {
        Ok(response) => response,
        Err(status) if status.code() == tonic::Code::Unavailable => return Ok(false),
        Err(status) => return Err(status.into()),
    };
    let description = DescribeWorkflowExecutionResponse::decode(response.proto.as_slice())?;
    let execution = description
        .workflow_execution_info
        .and_then(|info| info.execution)
        .context("the responding engine knows the workflow")?;
    ensure!(execution.workflow_id == workflow_id);
    Ok(true)
}

/// A test that was aborted leaves its claim, which would refuse the next one its
/// first engine. The cluster is these tests' own, so no live engine holds one.
async fn remove_claims(db: &mut sqlx::PgConnection) -> Result<()> {
    for name in [EMBEDDED_OWNER, TOKEIRAD_OWNER] {
        remove(db, name).await?;
    }
    Ok(())
}

async fn replace(first_release: Option<&str>) -> Result<()> {
    let config = config()?;
    let pool = sqlx::PgPool::connect(&std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?).await?;
    let mut db = pool.acquire().await?;
    bring_to_target(&mut db, config.server.infrastructure.placement.shard_count).await?;
    remove_claims(&mut db).await?;
    let old = Engine::start_with_embedded_config(config.clone()).await?;
    let endpoint = old.endpoint();
    let id = format!("embedded-{}", tokeira_types::IncarnationId::new());
    endpoint
        .call(request(
            "StartWorkflowExecution",
            StartWorkflowExecutionRequest {
                namespace: "default".into(),
                workflow_id: id.clone(),
                workflow_type: Some(WorkflowType {
                    name: "upgrade".into(),
                }),
                task_queue: Some(TaskQueue {
                    name: id.clone(),
                    ..Default::default()
                }),
                request_id: id.clone(),
                ..Default::default()
            },
        ))
        .await?;
    ensure!(answers(&endpoint, &id).await?);
    let owner = claim(&mut db, EMBEDDED_OWNER)
        .await?
        .and_then(|row| row.owner_id)
        .context("the first engine owns the store")?;
    let replaced = tokio_util::sync::CancellationToken::new();
    let switching = async {
        if let Some(release) = first_release {
            // Both engines are this binary. Change only the advertised release
            // on this hold so the real first look can choose the older one.
            let updated = sqlx::query("UPDATE tokeira_control_lease SET holder_release = $1 WHERE claim_name = $2 AND owner_id = $3")
                .bind(release).bind(EMBEDDED_OWNER).bind(&owner).execute(&mut *db).await?;
            ensure!(updated.rows_affected() == 1);
        }
        let prepared = Engine::prepare_successor(config.clone()).await?;
        ensure!(prepared.holder().await?.as_ref() == Some(&owner));
        let (next, requester) = if first_release.is_some() {
            let mut taking = std::pin::pin!(prepared.take_over());
            let who = tokio::select! {
                request = timeout(Duration::from_secs(90), old.handover_requested()) => request?,
                result = &mut taking => anyhow::bail!("takeover ended before shutdown: {:?}", result.err()),
            };
            ensure!(answers(&endpoint, &id).await?);
            old.shutdown().await?;
            (taking.await?, Some(who))
        } else {
            let start = Engine::start_with_embedded_config(config.clone()).await;
            ensure!(
                matches!(start, Err(EmbeddedEngineStartError::OwnerLeaseHeld { owner_id, .. }) if owner_id == owner)
            );
            old.shutdown().await?;
            (prepared.take_over().await?, None)
        };
        let holder = claim(&mut db, EMBEDDED_OWNER)
            .await?
            .and_then(|row| row.owner_id)
            .context("the second engine holds the claim")?;
        ensure!(holder != owner && requester.is_none_or(|who| who == holder));
        replaced.cancel();
        Ok::<_, anyhow::Error>(next)
    };
    let mut tick = interval(Duration::from_millis(50));
    tick.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let traffic = async {
        let mut last_answer = Instant::now();
        loop {
            tokio::select! {
                biased;
                () = replaced.cancelled() => return Ok::<_, anyhow::Error>(last_answer),
                _ = tick.tick() => {
                    if answers(&endpoint, &id).await? { last_answer = Instant::now(); }
                }
            }
        }
    };
    let (next, last_answer) = tokio::try_join!(switching, traffic)?;
    ensure!(!answers(&endpoint, &id).await?);
    let current = next.endpoint();
    timeout(Duration::from_secs(90), async {
        loop {
            tick.tick().await;
            if answers(&current, &id).await? {
                return Ok::<_, anyhow::Error>(());
            }
        }
    })
    .await??;
    tracing::info!(gap = ?last_answer.elapsed(), "the new engine answers for the same workflow");
    next.shutdown().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires an exclusive live DSQL cluster"]
async fn prepare_then_shutdown_then_take_over() -> Result<()> {
    replace(None).await
}

#[tokio::test]
#[ignore = "requires an exclusive live DSQL cluster"]
async fn take_over_first_and_obey_the_request() -> Result<()> {
    replace(Some("0.0.1")).await
}

#[tokio::test]
#[ignore = "requires an empty live DSQL cluster of its own and the previous release binaries"]
async fn preparing_takes_nothing_and_the_previous_release_can_start() -> Result<()> {
    Settings::load()?.with_logs(withdraw).await
}

async fn withdraw(settings: &Settings) -> Result<()> {
    let mut config = config()?;
    if let EmbeddedStorageConfig::ExistingDsql(existing) = &config.storage {
        ensure!(
            existing.endpoint == settings.endpoint && existing.region == settings.region,
            "the two fixtures must point at the same cluster"
        );
    }
    let placement = &mut config.server.infrastructure.placement;
    placement.shard_count = previous_release::SHARDS as u32;
    placement.bundle_count = placement.shard_count;
    placement.partition_count = previous_release::PARTITIONS;
    let pool = sqlx::PgPool::connect(&std::env::var("TOKEIRA_DSQL_TEST_DATABASE_URL")?).await?;
    let mut db = pool.acquire().await?;
    install_previous(&mut db).await?;
    // The previous release must open this store again after the preparation, so
    // everything in it comes from a first start of that release.
    let mut first = Standalone::start(settings)?;
    first.serving().await?;
    first.stop().await?;
    // Without its released claims, a claim's row can only come from the preparation,
    // even if that gives the claim back at once.
    remove_claims(&mut db).await?;
    let before = state(&mut db).await?;
    let mut check = config.clone();
    let EmbeddedStorageConfig::ExistingDsql(existing) = &mut check.storage else {
        unreachable!()
    };
    existing.migration_policy = DsqlMigrationPolicy::ValidateOnly;
    ensure!(matches!(
        Engine::prepare_successor(check).await,
        Err(EmbeddedEngineStartError::SchemaMigrationRequired { .. })
    ));
    ensure!(state(&mut db).await? == before);
    let prepared = Engine::prepare_successor(config).await?;
    let after = state(&mut db).await?;
    ensure!(after.observation.applied_migrations == before.observation.applied_migrations);
    ensure!(after.shard_leases == before.shard_leases);
    for name in [EMBEDDED_OWNER, TOKEIRAD_OWNER] {
        ensure!(claim(&mut db, name).await?.is_none());
    }
    ensure!(prepared.holder().await?.is_none());
    let mut old = Standalone::start(settings)?;
    old.serving().await?;
    ensure!(prepared.holder().await?.is_some());
    prepared.close().await?;
    old.stop().await
}
