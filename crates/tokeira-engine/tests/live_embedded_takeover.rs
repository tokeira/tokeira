#![cfg(feature = "dsql-integration")]

//! How an embedded engine takes a store over: from an owner whose claim expired,
//! and from the earlier release.
//!
//! The test of an expired claim needs an empty database of its own.
//! The live environment is the same as the embedded attribute-copy suite. The tests
//! remove the owner claims, so the supplied cluster must have no other engine running.

use std::{path::Path, time::Duration};

use anyhow::{Context as _, Result, bail, ensure};
use http::HeaderMap;
use prost::Message as _;
use sqlx::PgConnection;
use tokeira_config::{
    DsqlMigrationPolicy, EmbeddedDsqlLimits, EmbeddedEngineConfig, EmbeddedStorageConfig,
    ExistingEmbeddedDsqlConfig,
};
use tokeira_engine::{EmbeddedEngineStartError, Engine, InProcessGrpcRequest, TokeiraConfig};
use tokeira_proto::workflowservice::{GetSystemInfoRequest, GetSystemInfoResponse};
use tokeira_storage::dsql::{
    ControlLeaseAcquireOutcome, DsqlPoolConfig, DsqlStore, EXPIRED_TAKEOVER_QUIESCENCE,
    MINIMUM_SERVED_VERSION, MigrationConfig, MigrationRunner, TOKEIRAD_OWNER,
    control_lease_state_for_tests::{claim, database_now, remove},
    schema_state_for_tests::{bring_to_target, forget_versions_from, state},
};
use tokio::time::{Instant, MissedTickBehavior};

const CLAIM_NAME: &str = "embedded-owner";

struct LiveCluster {
    url: String,
    cluster_id: String,
    cluster_arn: String,
    endpoint: String,
    region: String,
}

impl LiveCluster {
    fn from_env() -> Option<Self> {
        let var = |name: &str| std::env::var(name).ok();
        Some(Self {
            url: var("TOKEIRA_DSQL_TEST_DATABASE_URL")?,
            cluster_id: var("TOKEIRA_DSQL_TEST_CLUSTER_ID")?,
            cluster_arn: var("TOKEIRA_DSQL_TEST_CLUSTER_ARN")?,
            endpoint: var("TOKEIRA_DSQL_TEST_ENDPOINT")?,
            region: var("TOKEIRA_DSQL_TEST_REGION")?,
        })
    }
}

impl LiveCluster {
    fn config(&self) -> EmbeddedEngineConfig {
        EmbeddedEngineConfig {
            server: TokeiraConfig::default(),
            storage: EmbeddedStorageConfig::ExistingDsql(ExistingEmbeddedDsqlConfig {
                region: self.region.clone(),
                cluster_id: self.cluster_id.clone(),
                cluster_arn: self.cluster_arn.clone(),
                endpoint: self.endpoint.clone(),
                migration_policy: DsqlMigrationPolicy::ValidateOnly,
                limits: EmbeddedDsqlLimits::default(),
            }),
            startup_timeout_ms: 600_000,
        }
    }

    /// Leave the store as the earlier release's last process does, with this
    /// release's migrations prepared, so that a start has little to do before
    /// it records them.
    async fn go_back_to_previous_release(&self, connection: &mut PgConnection) -> Result<()> {
        let shard_count = self.config().server.infrastructure.placement.shard_count;
        bring_to_target(connection, shard_count).await?;
        remove_claims(connection).await?;
        // A store has served once there are shard leases. An engine leaves them.
        let engine = Engine::start_with_embedded_config(self.config()).await?;
        engine.shutdown().await?;

        forget_versions_from(connection, MINIMUM_SERVED_VERSION + 1).await?;
        sqlx::query("DELETE FROM store_upgrade")
            .execute(&mut *connection)
            .await?;
        remove_claims(connection).await?;
        // Not `apply_connection`, which is for a store that is being created. On one
        // that has served, it records every migration but the last.
        MigrationRunner::embedded().prepare(connection).await?;
        let recorded = state(connection).await?.observation.applied_migrations;
        let last = recorded.iter().map(|migration| migration.version).max();
        ensure!(
            last == Some(MINIMUM_SERVED_VERSION),
            "a preparation records nothing, but the last version recorded is {last:?}"
        );
        Ok(())
    }
}

async fn remove_claims(connection: &mut PgConnection) -> Result<()> {
    for name in [CLAIM_NAME, TOKEIRAD_OWNER] {
        remove(connection, name).await?;
    }
    Ok(())
}

/// The host of an embedded engine can go back to the earlier release after a
/// start that ran out of time, however far it had got.
#[tokio::test]
#[ignore = "requires a disposable live DSQL cluster with no other engine running"]
async fn an_embedded_start_that_runs_out_of_time_leaves_the_ledger_alone() -> Result<()> {
    let Some(cluster) = LiveCluster::from_env() else {
        return Ok(());
    };
    let pool = sqlx::PgPool::connect(&cluster.url).await?;
    let mut connection = pool.acquire().await?;
    cluster.go_back_to_previous_release(&mut connection).await?;
    let before = state(&mut connection).await?;

    let mut in_time = None;
    for limit_ms in [1_000, 2_000, 4_000, 8_000] {
        let config = EmbeddedEngineConfig {
            startup_timeout_ms: limit_ms,
            ..cluster.config()
        };
        match Engine::start_with_embedded_config(config).await {
            Err(EmbeddedEngineStartError::DeadlineExceeded { .. }) => {}
            Err(error) => bail!("a start in {limit_ms} ms failed otherwise: {error}"),
            Ok(engine) => {
                ensure!(limit_ms > 1_000, "no start is that quick");
                in_time = Some(engine);
                break;
            }
        }
        let after = state(&mut connection).await?;
        ensure!(
            after == before,
            "a start in {limit_ms} ms changed the store"
        );
        ensure!(after.observation.applied_migrations.len() == MINIMUM_SERVED_VERSION as usize);
        // Every kind of claim, because the recording marks each of them.
        let marks: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tokeira_control_lease WHERE data_version IS NOT NULL",
        )
        .fetch_one(&mut *connection)
        .await?;
        ensure!(marks == 0, "a start in {limit_ms} ms marked a claim");
        // This one's hold would keep the next one out for a minute, and then
        // its quiescence for five more.
        remove_claims(&mut connection).await?;
    }

    if let Some(engine) = in_time {
        engine.shutdown().await?;
    }
    let shard_count = cluster.config().server.infrastructure.placement.shard_count;
    bring_to_target(&mut connection, shard_count).await?;
    remove_claims(&mut connection).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable live DSQL cluster with no other engine running"]
async fn an_embedded_engine_finishes_the_upgrade() -> Result<()> {
    const FINISHED: &str = "SELECT finished_at IS NOT NULL FROM store_upgrade";
    let Some(cluster) = LiveCluster::from_env() else {
        return Ok(());
    };
    let pool = sqlx::PgPool::connect(&cluster.url).await?;
    let mut connection = pool.acquire().await?;
    cluster.go_back_to_previous_release(&mut connection).await?;

    let engine = Engine::start_with_embedded_config(cluster.config()).await?;
    let mut reads = tokio::time::interval(Duration::from_secs(1));
    let finished = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            reads.tick().await;
            let row: Option<bool> = sqlx::query_scalar(FINISHED)
                .fetch_optional(&mut *connection)
                .await?;
            if row == Some(true) {
                break Ok::<_, sqlx::Error>(());
            }
        }
    })
    .await;
    engine.shutdown().await?;
    finished.context("the engine finishes the upgrade once it has every shard")??;
    let target = MigrationRunner::compatibility_contract().target_version;
    let recorded = state(&mut connection).await?.observation;
    ensure!(recorded.applied_migrations.len() == target as usize);
    remove_claims(&mut connection).await?;
    Ok(())
}

#[tokio::test]
#[ignore = "requires a disposable live DSQL cluster; waits through lease expiry and five-minute quiescence"]
async fn embedded_expired_takeover_renews_through_quiescence_and_serving() -> Result<()> {
    let Some(cluster) = LiveCluster::from_env() else {
        return Ok(());
    };
    let pool = sqlx::PgPool::connect(&cluster.url).await?;
    // Refuse a reused fixture before applying migrations or removing
    // the claim. A new database need not have any of these tables yet.
    for probe in [
        "SELECT 1 FROM workflow_hot LIMIT 1",
        "SELECT 1 FROM chasm_node LIMIT 1",
        "SELECT 1 FROM execution_visibility_current LIMIT 1",
        "SELECT 1 FROM projection_log LIMIT 1",
        "SELECT 1 FROM execution_visibility_attr_cell LIMIT 1",
        "SELECT 1 FROM execution_visibility_attr_value LIMIT 1",
    ] {
        match sqlx::query(probe).fetch_optional(&pool).await {
            Ok(None) => {}
            Ok(Some(_)) => {
                anyhow::bail!("The embedded takeover test needs an empty database of its own.")
            }
            Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42P01") => {}
            Err(error) => return Err(error.into()),
        }
    }
    let store = DsqlStore::from_database_url_for_tests(
        cluster.url.clone(),
        DsqlPoolConfig {
            migration: MigrationConfig {
                migrations_dir: Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("../tokeira-storage/migrations"),
            },
            ..DsqlPoolConfig::default()
        },
    )
    .await?;
    let shard_count = cluster.config().server.infrastructure.placement.shard_count;
    store.migration_runner().apply(&pool, shard_count).await?;
    store.shutdown().await?;
    let mut connection = pool.acquire().await?;
    tokeira_storage::dsql::schema_state_for_tests::reset_markers(&mut connection, shard_count)
        .await?;
    remove(&mut connection, CLAIM_NAME).await?;

    let engine_a = Engine::start_with_embedded_config(cluster.config()).await?;
    ensure!(
        engine_a
            .startup_report()
            .ownership
            .as_ref()
            .context("A has an owner report")?
            .outcome
            == ControlLeaseAcquireOutcome::Clean,
        "A must acquire a clean claim"
    );
    let owner_a = claim(&mut connection, CLAIM_NAME)
        .await?
        .context("A holds the claim")?;
    ensure!(owner_a.owner_id.is_some(), "A must own the claim");
    drop(engine_a);

    let mut expiry_checks = tokio::time::interval(Duration::from_secs(1));
    expiry_checks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            expiry_checks.tick().await;
            let current = claim(&mut connection, CLAIM_NAME)
                .await?
                .context("A's claim remains")?;
            ensure!(
                current.owner_id == owner_a.owner_id,
                "drop must not release A's claim"
            );
            ensure!(
                current.fence_token == owner_a.fence_token,
                "A's fence must remain"
            );
            if database_now(&mut connection).await? >= current.expires_at {
                break Ok::<_, anyhow::Error>(());
            }
        }
    })
    .await
    .context("A's hold expires after drop without further renewals")??;

    let takeover_started = Instant::now();
    let engine_b = Engine::start_with_embedded_config(cluster.config()).await?;
    let serving_started = Instant::now();
    let report_b = engine_b
        .startup_report()
        .ownership
        .as_ref()
        .context("B has an owner report")?;
    ensure!(
        report_b.outcome == ControlLeaseAcquireOutcome::ExpiredTakeover,
        "B must take an expired claim"
    );
    ensure!(
        serving_started.duration_since(takeover_started)
            >= Duration::try_from(EXPIRED_TAKEOVER_QUIESCENCE)?,
        "B must wait out quiescence before returning"
    );
    let owner_b = claim(&mut connection, CLAIM_NAME)
        .await?
        .context("B holds the claim")?;
    ensure!(
        owner_b.owner_id.is_some() && owner_b.owner_id != owner_a.owner_id,
        "B must be a new owner"
    );
    ensure!(
        owner_b.fence_token == report_b.fence_token && owner_b.fence_token > owner_a.fence_token,
        "B's report must identify the takeover claim"
    );

    let mut calls = tokio::time::interval(Duration::from_secs(3));
    calls.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        calls.tick().await;
        let response = engine_b
            .endpoint()
            .call(InProcessGrpcRequest {
                service: "temporal.api.workflowservice.v1.WorkflowService".to_owned(),
                rpc: "GetSystemInfo".to_owned(),
                headers: HeaderMap::new(),
                proto: GetSystemInfoRequest::default().encode_to_vec().into(),
            })
            .await
            .context("B keeps admitting calls after takeover")?;
        ensure!(
            GetSystemInfoResponse::decode(response.proto.as_slice())?
                .capabilities
                .is_some(),
            "B serves the endpoint"
        );
        if serving_started.elapsed() >= Duration::from_secs(65) {
            break;
        }
    }
    let renewed = claim(&mut connection, CLAIM_NAME)
        .await?
        .context("B still holds the claim")?;
    ensure!(
        renewed.owner_id == owner_b.owner_id && renewed.fence_token == owner_b.fence_token,
        "B remains the owner after serving"
    );
    ensure!(
        renewed.expires_at > database_now(&mut connection).await?,
        "B's hold is unexpired"
    );
    engine_b.shutdown().await?;
    let released = claim(&mut connection, CLAIM_NAME)
        .await?
        .context("the released row remains")?;
    ensure!(released.owner_id.is_none(), "shutdown releases B's claim");
    drop(connection);
    pool.close().await;
    Ok(())
}
