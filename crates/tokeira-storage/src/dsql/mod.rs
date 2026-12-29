//! Aurora DSQL storage foundation.
//!
//! This module contains the schema/migration and connection-management
//! primitives used by the production DSQL backend. The public entry point is
//! [`DsqlStore`], which wires a connection director, migration runner, and
//! DSQL `RunRepository` over mode-specific connection foundations.
//!
//! Distributed startup builds a reservoir sized by its live connections and a
//! connection-rate limiter shared through DynamoDB. Exclusive embedded startup
//! uses a separate bounded process-local reservoir and never constructs
//! DynamoDB resources; the repository implementations remain shared.

use std::{sync::Arc, time::Instant};

pub mod aws_http;
pub mod batch_operation;
pub mod chasm_node;
pub mod codec;
mod commit_wakes;
pub mod config;
pub mod connection;
pub mod connection_factory;
pub mod control_lease;
#[cfg(any(test, feature = "dsql-integration"))]
pub mod control_lease_state_for_tests;
pub(crate) mod convert;
pub mod fast_path;
pub(crate) mod key_codec;
#[cfg(all(test, feature = "dsql-integration"))]
mod large_value_tests;
pub(crate) mod ledger;
#[cfg(test)]
pub(crate) mod look_plan_tests;
pub mod migration;
pub mod namespace;
pub mod nexus_endpoint;
pub mod operation;
#[cfg(test)]
mod previous_release;
pub(crate) mod process_limits;
pub(crate) mod projection_image_parts;
pub mod projection_log;
#[cfg(any(test, feature = "dsql-integration"))]
pub mod query_plan_for_tests;
pub(crate) mod quota;
mod record_write;
pub mod reservoir;
pub mod run_repository;
pub mod schedule;
pub mod schema_compatibility;
#[cfg(any(test, feature = "dsql-integration"))]
pub mod schema_state_for_tests;
pub mod shared_forms;
mod store_upgrade;
pub mod task_queue_config;
pub mod validation;
pub use crate::value_parts;
pub mod worker_compute_repository;
pub mod worker_deployment_repository;
pub mod worker_task_provenance;

pub use aws_http::offline_ddb_client;
pub use batch_operation::*;
pub use chasm_node::*;
pub use config::*;
pub use connection::*;
pub use connection_factory::*;
pub use control_lease::*;
pub use fast_path::DsqlFastPathStore;
pub use migration::*;
pub use namespace::*;
pub use nexus_endpoint::*;
pub use operation::{OperationOutcome, in_operation, is_store_fault};
pub use projection_log::*;
pub use reservoir::*;
pub use run_repository::*;
pub use schedule::*;
pub use schema_compatibility::*;
pub use shared_forms::*;
pub use store_upgrade::{StoreUpgradeRefusal, THEN_THE_RELEASE_BEFORE, check_store_upgrade};
pub use task_queue_config::*;
pub use validation::*;
pub use worker_compute_repository::*;
pub use worker_deployment_repository::*;
pub use worker_task_provenance::*;

/// The most connections a test store holds. Many test processes share one
/// cluster, each with a connection ledger of its own that believes it is the
/// cluster's only node, so each holds few: its starting connections, one per
/// operation class, and room for the rotator to replace one before retiring
/// it.
#[cfg(any(test, feature = "dsql-integration"))]
pub const TEST_STORE_CONNECTIONS: usize = 10;

/// Production DSQL storage foundation.
#[derive(Debug)]
pub struct DsqlStore {
    /// Shared connection admission and reservoir controller.
    director: Arc<connection::DsqlConnectionDirector>,
    /// Forward-only schema migration runner.
    migration_runner: migration::MigrationRunner,
    /// Projection log reader used by projectors.
    projection_log: projection_log::DsqlProjectionLog,
    /// Semantic run repository backed by DSQL tables.
    run_repository: run_repository::DsqlRunRepository,
    /// Worker Deployment registry repository backed by DSQL.
    worker_deployment_repository: worker_deployment_repository::DsqlWorkerDeploymentRepository,
    /// See [`Self::with_new_parts`].
    config: StoreFoundationConfig,
}

#[derive(Clone, Debug)]
struct StoreFoundationConfig {
    migration: config::MigrationConfig,
    shard_count: u32,
    projection_partition_count: u32,
    conflict_policy: crate::CurrentExecutionConflictPolicy,
    lease_duration: time::Duration,
}

impl From<config::DsqlPoolConfig> for StoreFoundationConfig {
    fn from(config: config::DsqlPoolConfig) -> Self {
        Self {
            migration: config.migration,
            shard_count: config.shard_count,
            projection_partition_count: config.projection_partition_count,
            conflict_policy: config.conflict_policy,
            lease_duration: config.lease_duration,
        }
    }
}

impl From<config::EmbeddedDsqlPoolConfig> for StoreFoundationConfig {
    fn from(config: config::EmbeddedDsqlPoolConfig) -> Self {
        Self {
            migration: config.migration,
            shard_count: config.shard_count,
            projection_partition_count: config.projection_partition_count,
            conflict_policy: config.conflict_policy,
            lease_duration: config.lease_duration,
        }
    }
}

impl DsqlStore {
    /// Construct the foundational DSQL components from IAM auth settings.
    ///
    /// The full startup sequence is internal: the fleet's connection ledger,
    /// then reservoir warmup.
    pub async fn connect(
        auth: config::DsqlAuthConfig,
        config: config::DsqlPoolConfig,
        ddb_client: aws_sdk_dynamodb::Client,
    ) -> anyhow::Result<Self> {
        Self::connect_distributed(auth, config, ddb_client).await
    }

    /// Construct the distributed DSQL foundation with DynamoDB coordination.
    pub async fn connect_distributed(
        auth: config::DsqlAuthConfig,
        config: config::DsqlPoolConfig,
        ddb_client: aws_sdk_dynamodb::Client,
    ) -> anyhow::Result<Self> {
        Self::connect_until(auth, config, ddb_client, std::future::pending()).await
    }

    /// [`Self::connect`], for a process that can be told to `stop` while it
    /// connects. The reservoir's warmup ends then, and the store is returned
    /// with the connections that it has by that time, for the caller to
    /// [shut down](Self::shutdown). Dropping this future instead would leave the
    /// node's entry in the fleet's ledger until it lapses.
    pub async fn connect_until(
        auth: config::DsqlAuthConfig,
        config: config::DsqlPoolConfig,
        ddb_client: aws_sdk_dynamodb::Client,
        stop: impl Future<Output = ()>,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        auth.validate()?;
        let region = auth.resolved_region().ok_or_else(|| {
            anyhow::anyhow!("dsql region must be configured or derivable from endpoint")
        })?;
        // The Aurora connector owns IAM token generation. Tokeira keeps the
        // boundary at "raw PgConnection factory" so token caching/refresh
        // details never leak into repository code.
        let factory = Arc::new(connection_factory::ConnectionFactory::new(
            &auth.endpoint,
            &region,
        )?);
        // Every node of the fleet books its connects from one ledger in the
        // coordination table, so the fleet keeps within the cluster's limits
        // however many nodes it runs. A table that does not answer does not
        // stop the start: the node opens nothing until it does, the ledger
        // says why, naming the table, and warmup says how far it filled. The
        // client is injected by the caller (a runtime resource, not config) so
        // config defaults never construct an SDK/TLS stack.
        let ledger = ledger::Ledger::in_dynamodb(
            ddb_client,
            &config.coordination.rate_limiter_table,
            &auth.endpoint,
            &region,
        )
        .await;
        let reservoir = reservoir::Reservoir::start_until(
            config.reservoir.clone(),
            factory,
            ledger,
            Arc::new(process_limits::ProcessLimits::start()?),
            reservoir::WarmupDeadline::new(std::time::Instant::now() + reservoir::WARMUP_TIMEOUT),
            stop,
        )
        .await?;
        let director = connection::DsqlConnectionDirector::start(reservoir)?;
        Self::from_director(director, StoreFoundationConfig::from(config)).await
    }

    /// Construct a DynamoDB-free DSQL foundation for one embedded engine process.
    ///
    /// The caller owns the end-to-end startup deadline. This path constructs
    /// only IAM authentication, the reservoir, class admission, and a
    /// connection ledger in memory: the engine's owner claim makes it the
    /// cluster's only engine. Like a fleet node, it holds what the ledger and
    /// its process's limits allow.
    pub async fn connect_embedded(
        auth: config::DsqlAuthConfig,
        config: config::EmbeddedDsqlPoolConfig,
        warmup_deadline: reservoir::WarmupDeadline,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        auth.validate()?;
        let region = auth.resolved_region().ok_or_else(|| {
            anyhow::anyhow!("dsql region must be configured or derivable from endpoint")
        })?;
        let factory = Arc::new(connection_factory::ConnectionFactory::new(
            &auth.endpoint,
            &region,
        )?);
        let ledger = ledger::Ledger::in_memory(&auth.endpoint, &region).await;
        let reservoir = reservoir::Reservoir::start(
            config.reservoir_config(),
            factory,
            ledger,
            Arc::new(process_limits::ProcessLimits::start()?),
            warmup_deadline,
        )
        .await?;
        let director = connection::DsqlConnectionDirector::start_embedded(reservoir)?;
        Self::from_director(director, StoreFoundationConfig::from(config)).await
    }

    /// Construct the foundational DSQL components from a database URL for tests.
    ///
    /// This path deliberately bypasses IAM and DynamoDB so unit/integration
    /// tests can exercise repository behavior against a local PostgreSQL-like
    /// endpoint without requiring AWS credentials: its connection ledger is
    /// in memory, and reads a connection limit small enough for the test
    /// processes of one run to share a cluster.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub async fn from_database_url_for_tests(
        url: impl Into<String>,
        config: config::DsqlPoolConfig,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        Self::from_database_url_holding_for_tests(url, config, TEST_STORE_CONNECTIONS).await
    }

    /// [`Self::from_database_url_for_tests`], holding at most `most`
    /// connections, for a test that depends on the node's size. At least
    /// [`MIN_TARGET`], one per operation class, or warmup waits its full time.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub async fn from_database_url_holding_for_tests(
        url: impl Into<String>,
        config: config::DsqlPoolConfig,
        most: usize,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let factory = Arc::new(connection_factory::DatabaseUrlConnectionFactory::new(url));
        let reservoir =
            reservoir::Reservoir::start_alone_for_tests(config.reservoir.clone(), factory, most)
                .await?;
        let director = connection::DsqlConnectionDirector::start(reservoir)?;
        Self::from_director(director, StoreFoundationConfig::from(config)).await
    }

    /// [`Self::from_database_url_holding_for_tests`] on the ledger an
    /// embedded engine uses: its items in memory, and the cluster's own
    /// connection limit read through Service Quotas in `region` with the
    /// default credentials. `most` may then reach past the small limit every
    /// other test store reads, for a test of a large node.
    #[cfg(feature = "dsql-integration")]
    pub async fn from_database_url_with_quota_for_tests(
        url: impl Into<String>,
        config: config::DsqlPoolConfig,
        most: usize,
        region: &str,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let url = url.into();
        let endpoint = url
            .parse::<sqlx::postgres::PgConnectOptions>()?
            .get_host()
            .to_owned();
        let factory = Arc::new(connection_factory::DatabaseUrlConnectionFactory::new(url));
        let ledger = ledger::Ledger::in_memory(&endpoint, region).await;
        let reservoir = reservoir::Reservoir::start_on_ledger_for_tests(
            config.reservoir.clone(),
            factory,
            ledger,
            most,
        )
        .await?;
        let director = connection::DsqlConnectionDirector::start(reservoir)?;
        Self::from_director(director, StoreFoundationConfig::from(config)).await
    }

    /// Construct an embedded DSQL foundation from a database URL for tests.
    ///
    /// The embedded counterpart of [`Self::from_database_url_for_tests`]: no
    /// IAM and no DynamoDB, and a connection ledger in memory. `most` caps the
    /// connections it holds, as a process's limits would; at least
    /// [`MIN_TARGET`], one per operation class.
    #[cfg(any(test, feature = "dsql-integration"))]
    pub async fn embedded_from_database_url_for_tests(
        url: impl Into<String>,
        config: config::EmbeddedDsqlPoolConfig,
        warmup_deadline: reservoir::WarmupDeadline,
        most: usize,
    ) -> anyhow::Result<Self> {
        config.validate()?;
        let factory = Arc::new(connection_factory::DatabaseUrlConnectionFactory::new(url));
        let ledger = ledger::Ledger::alone_for_tests("embedded.dsql.test").await;
        let reservoir = reservoir::Reservoir::start(
            config.reservoir_config(),
            factory,
            ledger,
            Arc::new(process_limits::ProcessLimits::capped(
                u64::try_from(most).unwrap_or(u64::MAX),
            )),
            warmup_deadline,
        )
        .await?;
        let director = connection::DsqlConnectionDirector::start_embedded(reservoir)?;
        Self::from_director(director, StoreFoundationConfig::from(config)).await
    }

    /// A store with the same configuration over the same connections, and with
    /// repositories of its own.
    ///
    /// [`Self::into_parts`] gives a store's repositories away, and a run
    /// repository takes the process's owner claim only once. A process that
    /// has to give up its claim before it serves builds itself again with these,
    /// without connecting again.
    pub async fn with_new_parts(&self) -> anyhow::Result<Self> {
        Self::from_director(Arc::clone(&self.director), self.config.clone()).await
    }

    async fn from_director(
        director: impl Into<Arc<connection::DsqlConnectionDirector>>,
        config: StoreFoundationConfig,
    ) -> anyhow::Result<Self> {
        let director = director.into();
        let migration_runner = migration::MigrationRunner::new(config.migration.clone());
        let run_repository = run_repository::DsqlRunRepository::new(
            Arc::clone(&director),
            config.shard_count,
            config.projection_partition_count,
            config.conflict_policy,
            config.lease_duration,
        )?;
        let projection_log = projection_log::DsqlProjectionLog::new(Arc::clone(&director));
        let worker_deployment_repository =
            worker_deployment_repository::DsqlWorkerDeploymentRepository::new(Arc::clone(
                &director,
            ));
        Ok(Self {
            director,
            migration_runner,
            projection_log,
            run_repository,
            worker_deployment_repository,
            config,
        })
    }

    /// Access the migration runner for schema management.
    pub fn migration_runner(&self) -> &migration::MigrationRunner {
        &self.migration_runner
    }

    /// Access the connection director used by the DSQL backend.
    pub fn connection_director(&self) -> &connection::DsqlConnectionDirector {
        self.director.as_ref()
    }

    /// Clone the shared connection director handle.
    ///
    /// Tokeirad startup needs owned handles for runtime, projection, visibility,
    /// and schema surfaces that outlive the facade value. Cloning the `Arc`
    /// preserves one coordinated reservoir and rate-limiter state.
    pub fn connection_director_arc(&self) -> Arc<connection::DsqlConnectionDirector> {
        Arc::clone(&self.director)
    }

    /// Access the DSQL-backed run repository.
    pub fn run_repository(&self) -> &run_repository::DsqlRunRepository {
        &self.run_repository
    }

    /// Construct a DSQL-backed CHASM node store over the shared connection
    /// director. The repository is stateless (it only holds the director handle),
    /// so it is built on demand rather than stored as a facade field.
    pub fn chasm_node_repository(&self) -> chasm_node::DsqlChasmNodeRepository {
        chasm_node::DsqlChasmNodeRepository::new(Arc::clone(&self.director))
    }

    /// Access the DSQL-backed projection log reader.
    pub fn projection_log(&self) -> &projection_log::DsqlProjectionLog {
        &self.projection_log
    }

    /// Access the DSQL-backed Worker Deployment registry repository.
    pub fn worker_deployment_repository(
        &self,
    ) -> &worker_deployment_repository::DsqlWorkerDeploymentRepository {
        &self.worker_deployment_repository
    }

    /// Construct a task-queue policy repository over the shared director.
    ///
    /// Like the CHASM node repository, this facade is stateless beyond the
    /// director handle and therefore does not need another owned `DsqlStore`
    /// field or a wider `into_parts` tuple.
    pub fn task_queue_config_repository(&self) -> task_queue_config::DsqlTaskQueueConfigRepository {
        task_queue_config::DsqlTaskQueueConfigRepository::new(Arc::clone(&self.director))
    }

    /// Construct a scoped Worker task-provenance repository.
    pub fn worker_task_provenance_store(
        &self,
    ) -> worker_task_provenance::DsqlWorkerTaskProvenanceStore {
        worker_task_provenance::DsqlWorkerTaskProvenanceStore::new(Arc::clone(&self.director))
    }

    /// Construct a Worker Compute Controller repository over the shared director.
    pub fn worker_compute_repository(
        &self,
    ) -> worker_compute_repository::DsqlWorkerComputeRepository {
        worker_compute_repository::DsqlWorkerComputeRepository::new(Arc::clone(&self.director))
    }

    /// Decompose the facade into owned backend components.
    ///
    /// This is the production bootstrap escape hatch: each subsystem takes
    /// ownership of the handle it needs while all DSQL paths continue sharing
    /// the same connection director.
    pub fn into_parts(
        self,
    ) -> (
        Arc<connection::DsqlConnectionDirector>,
        run_repository::DsqlRunRepository,
        projection_log::DsqlProjectionLog,
        worker_deployment_repository::DsqlWorkerDeploymentRepository,
        migration::MigrationRunner,
    ) {
        (
            self.director,
            self.run_repository,
            self.projection_log,
            self.worker_deployment_repository,
            self.migration_runner,
        )
    }

    pub async fn shutdown(&self) -> anyhow::Result<()> {
        self.director.shutdown().await
    }

    /// Shut down embedded storage within the caller's remaining monotonic budget.
    pub async fn shutdown_with_deadline(&self, deadline: Instant) -> anyhow::Result<()> {
        self.director.shutdown_with_deadline(deadline).await
    }
}

#[cfg(test)]
mod tests {

    use super::*;

    #[tokio::test]
    async fn store_connect_rejects_invalid_config_before_network() {
        let auth = config::DsqlAuthConfig {
            endpoint: "cluster.dsql.us-east-1.on.aws".to_owned(),
            ..config::DsqlAuthConfig::default()
        };
        let config = config::DsqlPoolConfig {
            reservoir: config::ReservoirConfig {
                scan_interval: time::Duration::ZERO,
                ..config::ReservoirConfig::default()
            },
            ..config::DsqlPoolConfig::default()
        };

        assert!(
            DsqlStore::connect(auth, config, aws_http::offline_ddb_client())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn store_connect_rejects_invalid_auth_before_network() {
        let auth = config::DsqlAuthConfig::default();
        let config = config::DsqlPoolConfig::default();

        assert!(
            DsqlStore::connect(auth, config, aws_http::offline_ddb_client())
                .await
                .is_err()
        );
    }
}
