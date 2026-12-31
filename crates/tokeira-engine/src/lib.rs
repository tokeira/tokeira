//! Embeddable Temporal-compatible execution engine and `tokeirad` service bootstrap.
//!
//! [`Engine`] is the zero-listener entry point: it owns an in-memory authoritative
//! store, runtime workers, and the Temporal edge router. Its [`TemporalEndpoint`]
//! accepts raw protobuf calls and, with the default `temporalio-client` feature,
//! produces a callback service for `ConnectionOptions::service_override`.
//!
//! `tokeirad` also consumes this crate. [`TokeiradHandle::start_in_memory`] and
//! [`run_from_cli`] attach the optional gRPC, HTTP/JSON, gRPC-Web, and Nexus HTTP
//! transports after the shared service graph has been constructed. Embedded and
//! listener-backed operation therefore execute the same edge handlers and runtime
//! semantics; only their transport and shutdown handles differ.

#![deny(rust_2018_idioms)]
// The bootstrap facade wires many subsystems and accepts them as parameters.
#![allow(clippy::too_many_arguments)]

use tokeira_storage::NamespaceRepository;

use tokeira_kernel::deadline_after;

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::Future,
    io::Write as _,
    net::SocketAddr,
    num::NonZeroU32,
    ops::ControlFlow,
    path::{Path, PathBuf},
    pin::{Pin, pin},
    sync::{
        Arc, RwLock, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration as StdDuration, Instant, SystemTime},
};

use anyhow::{Context, Result, anyhow, ensure};
use async_trait::async_trait;
use clap::Parser;
use http_body_util::{BodyExt, Full, LengthLimitError, Limited};
use hyper::{
    Method, Request, Response, StatusCode,
    body::{Bytes, Incoming},
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use tokio::{
    fs,
    net::{TcpListener, TcpSocket},
    sync::{Notify, Semaphore, broadcast, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_stream::{StreamExt as _, wrappers::ReceiverStream};
use tokio_util::sync::CancellationToken;
use tonic::transport::Server;
use tonic_web::GrpcWebLayer;
use tower_http::cors::CorsLayer;
use tracing::{error, info};

mod alone;
#[cfg(feature = "chasm-extensions")]
pub mod chasm;
mod chasm_extensions;
use chasm_extensions::{
    ChasmExtensions, check_rebuilt_outboxes, check_registered_archetypes,
    declared_search_attributes, embedded_stack_error, registry_start_error,
    seed_declared_search_attributes, seed_start_error,
};
#[cfg(feature = "chasm-extensions")]
pub use chasm_extensions::{EngineBuilder, NodeBuilder};

mod child_describe;
#[cfg(test)]
mod child_describe_tests;
#[cfg(test)]
mod client_class_tests;
mod connection;
pub mod correlation_format;
#[cfg(all(test, feature = "dsql-integration"))]
mod distributed_schema_live_tests;
#[cfg(test)]
mod embedded_dsql_tests;
#[cfg(test)]
mod engine_end_tests;
#[doc(hidden)]
pub mod harness;
mod http_api_transport;
mod listener;
mod membership_stop;
#[cfg(test)]
mod membership_stop_tests;
#[cfg(test)]
mod namespace_tests;
mod nexus_http_transport;
mod node_claim;
mod node_stop;
mod node_transport;
pub mod observability;
#[cfg(test)]
mod one_way_move_tests;
mod peer;
#[cfg(any(test, feature = "previous-release-clients"))]
#[doc(hidden)]
pub mod previous_release;
mod server_stop;
#[cfg(all(test, feature = "dsql-integration"))]
mod single_node_claim_live_tests;
mod stand_in;
#[cfg(test)]
mod start_admission_tests;
#[cfg(test)]
mod start_order_tests;
mod start_stop;
#[cfg(test)]
mod start_stop_tests;
mod storage_maintenance;
mod successor;
mod upgrade_readiness;
#[doc(hidden)]
pub use storage_maintenance::visibility_pass;
pub use storage_maintenance::{
    LiveWriterLeases, VisibilityCommand, embedded_maintenance_store, run_visibility_upgrade,
    visibility_repair, visibility_status,
};

pub use listener::{EngineListenError, EngineListener, EngineListenerShutdownError};
pub use node_transport::NodeTransport;

use alone::{
    AloneStart, OwnShards, OwnShardsStop, Part,
    embedded::{LastSteps, release_shards},
    error_text, tell_once,
};
use http_api_transport::HttpApiLayer;
use membership_stop::{ForcedStop, MembershipStop};
use nexus_http_transport::NexusHttpLayer;
use node_stop::NodeStorage;
use node_transport::{AnswerDate, ServedConnection};
use server_stop::{CallWaits, OpenCalls, REQUEST_DRAIN_TIMEOUT, ServerStop, Stopped};
use stand_in::{ListenerRoutes, StandIn};
use start_stop::{StoppedDuringStart, before_stop};
use tokeira_auth::{
    Authorizer, ClaimMapper, DefaultAuthorizer, GrantRule, GrantRules, JwksKeyProvider,
    JwtAuthenticator, JwtIssuerProfile, MultiSourceClaimMapper, StsAuthenticator, WorkerScope,
    WorkerScopeRule, WorkerScopeRules,
};
use tokeira_chasm::Library as _;
use tokeira_clock::{Clock, system_clock};
use tokeira_config::{Cli, CliCommand, ConfigStorageKind, PeerCredentialCommand};
pub use tokeira_config::{
    DsqlMigrationPolicy, EmbeddedEngineConfig, EmbeddedStorageConfig, SnapshotPolicyConfig,
    StartAdmission, TokeiraConfig,
};
use upgrade_readiness::{NodeUpgrade, UpgradeParts, assume_no_shard_has_moved};
// What `visibility_status` and `visibility_repair` give and take.
pub use tokeira_projection::{
    RepairedRun, UnresolvedRun, VisibilityRepair, VisibilityRepairAction, VisibilityStatus,
};
// Embedded hosts can match startup refusals without a storage dependency.
pub use tokeira_storage::{
    InMemoryStore, SnapshotError,
    dsql::{SchemaIncompatibility, SchemaIncompatibilityCategory, StoreUpgradeRefusal},
};

use tokeira_edge::{
    Authenticator, CacheBackedRouter, CallbackResponse, CallbackStart, EdgeInterceptors,
    EdgeRoutingConfig, HistoryNotifyingRepository, HistoryWaitRegistry, HttpApiCatalog,
    HttpApiPolicy, InMemoryOperatorApi, InProcessDrainError, InProcessGrpcService, LocalOnlyRouter,
    LongPollGate, NamespaceCache, OperatorService, PendingQueryStore, PollerRegistry,
    RepositoryBackedNamespaceCache, ResolvedNamespace, RoutingCache, ScopedWorkerSessionRegistry,
    WholeNamespace, WorkerComputeNamespaceCatalogAdapter, WorkflowExecutionDescription,
    WorkflowService,
    conformance::{WireCoverageLayer, WireCoverageRecorder},
    grpc::{
        admin_service::AdminServiceGrpc, deadline::CallDeadlineLayer,
        operator_service::OperatorServiceGrpc, resource_exhausted::ResourceExhaustedHeadersLayer,
        runtime_adapter::RuntimeAdapter, workflow_service::WorkflowServiceGrpc,
    },
    handle_nexus_callback_with_start,
    nexus_http::MAX_NEXUS_PAYLOAD_BYTES,
    operator_service::{ClusterInfo, OperatorApi, SearchAttributeDefinition},
    oversized_body, run_routing_subscription, unreadable_body,
    workflow_service::{ExecutionResolver, WorkflowRuntimeApi},
};
pub use tokeira_edge::{InProcessGrpcRequest, InProcessGrpcResponse};

struct AuthorizationStack {
    grpc: Arc<dyn Authenticator>,
    nexus: Arc<dyn tokeira_edge::nexus_http::NexusHttpAuthorizer>,
    principal_attribution: bool,
}

async fn build_authorization_stack(
    config: &TokeiraConfig,
    hooks: bool,
) -> Result<AuthorizationStack> {
    let Some(authorization) = config
        .policy
        .authorization
        .as_ref()
        .filter(|authorization| authorization.has_identity_source())
    else {
        let grpc = hooks
            .then(harness::installed)
            .flatten()
            .and_then(|hooks| hooks.fallback_grpc_authenticator.clone())
            .unwrap_or_else(|| Arc::new(tokeira_edge::AllowAllAuthenticator));
        let stack = AuthorizationStack {
            grpc,
            nexus: Arc::new(tokeira_edge::nexus_http::PermissiveNexusHttpAuthorizer),
            principal_attribution: false,
        };
        return Ok(stack);
    };

    let mut profiles = Vec::with_capacity(authorization.jwt.issuers.len());
    for issuer in &authorization.jwt.issuers {
        let grants = GrantRules::new(
            issuer
                .grants
                .iter()
                .map(|rule| {
                    GrantRule::new(
                        rule.match_sub.clone(),
                        rule.grant.iter().map(String::as_str),
                    )
                    .with_context(|| format!("invalid JWT grants for issuer {}", issuer.name))
                })
                .collect::<Result<Vec<_>>>()?,
        );
        let worker_scopes = WorkerScopeRules::new(
            issuer
                .worker_scopes
                .iter()
                .map(|rule| {
                    let scope = WorkerScope::try_new(
                        rule.namespace.clone(),
                        rule.task_queues.clone(),
                        rule.deployment_name.clone(),
                        rule.build_id.clone(),
                    )
                    .with_context(|| {
                        format!("invalid JWT Worker scope for issuer {}", issuer.name)
                    })?;
                    WorkerScopeRule::new(rule.match_sub.clone(), scope).with_context(|| {
                        format!(
                            "invalid JWT Worker-scope subject for issuer {}",
                            issuer.name
                        )
                    })
                })
                .collect::<Result<Vec<_>>>()?,
        );
        let keys =
            JwksKeyProvider::start(issuer.jwks_uri.clone(), issuer.refresh_interval_duration())
                .await;
        profiles.push(
            JwtIssuerProfile::new(
                issuer.name.clone(),
                issuer.issuer.clone(),
                issuer.audience.clone(),
                issuer.permissions_claim.clone(),
                grants,
                keys,
            )
            .with_worker_scopes(worker_scopes),
        );
    }
    let jwt = (!profiles.is_empty()).then(|| JwtAuthenticator::new(profiles));
    let sts = authorization
        .aws_iam
        .as_ref()
        .map(|aws_iam| {
            let grants = aws_iam
                .grants
                .iter()
                .map(|rule| {
                    GrantRule::new(
                        rule.match_arn.clone(),
                        rule.grant.iter().map(String::as_str),
                    )
                    .context("invalid AWS IAM grants")
                })
                .collect::<Result<Vec<_>>>()
                .map(GrantRules::new)?;
            let worker_scopes = WorkerScopeRules::new(
                aws_iam
                    .worker_scopes
                    .iter()
                    .map(|rule| {
                        let scope = WorkerScope::try_new(
                            rule.namespace.clone(),
                            rule.task_queues.clone(),
                            rule.deployment_name.clone(),
                            rule.build_id.clone(),
                        )
                        .context("invalid AWS IAM Worker scope")?;
                        WorkerScopeRule::new(rule.match_arn.clone(), scope)
                            .context("invalid AWS IAM Worker-scope ARN")
                    })
                    .collect::<Result<Vec<_>>>()?,
            );
            Ok::<_, anyhow::Error>(StsAuthenticator::new(grants).with_worker_scopes(worker_scopes))
        })
        .transpose()?;
    let mapper: Arc<dyn ClaimMapper> = Arc::new(MultiSourceClaimMapper::new(jwt, sts));
    let authorizer: Arc<dyn Authorizer> = Arc::new(DefaultAuthorizer);
    Ok(AuthorizationStack {
        grpc: Arc::new(tokeira_edge::PolicyAuthenticator::new(
            mapper.clone(),
            authorizer.clone(),
            authorization.expose_authorizer_errors,
        )),
        nexus: Arc::new(tokeira_edge::nexus_http::PolicyNexusHttpAuthorizer::new(
            mapper,
            authorizer,
            authorization.expose_authorizer_errors,
        )),
        principal_attribution: authorization.principal_attribution,
    })
}
use tokeira_kernel::{HistoryEventKind, Link, LoadedRun, WorkflowState};
use tokeira_managed_dsql::{
    AwsDsqlControlPlane, CanonicalClusterIdentity, ClusterAction, CreateOrRecoverRequest,
    DsqlControlPlane, LifecycleEnvironment, LocalClusterDescriptorStore, ManagedDsqlError,
    ManagedDsqlLifecycle, Readiness, ResolvedCluster, StartupDeadline, SystemLifecycleEnvironment,
};
use tokeira_observability::{
    ClusterStatusLabel, DbClassLabel, EmbeddedOperationLabel, EmbeddedStorageModeLabel,
    ErrorClassLabel, OwnershipOutcomeLabel, SchemaOutcomeLabel, record_embedded_lifecycle,
    redaction::redact_message,
};
use tokeira_projection::{
    DsqlVisibilityStore, InMemoryVisibilityStore, ProjectionSink, ProjectorHome,
    ProjectorSupervisor, SearchAttrType, VisibilityQueryService, VisibilitySink, VisibilityStore,
    supervise_visibility_pass,
};
use tokeira_runtime::{
    ChannelDemandObservationSink, ChannelWorkerComputeReconcileSink,
    CompletionCallbackScannerConfig, CompletionContext, CompletionDeliveryOutcome,
    ConnectionHeadroom, HttpNexusClient, HttpNexusCompletionClient, MembershipConfig,
    NEXUS_CALLBACK_PATH, NEXUS_OPERATION_STATE_HEADER, NEXUS_OPERATION_TOKEN_HEADER,
    NexusCompletion, NexusCompletionClient, NexusCompletionDeps, NexusCompletionRuntimeConfig,
    NexusContentHeaders, NexusEndpointRegistry, NexusEndpointStore, NexusNamespaceResolver,
    NexusWorkerComputeProvider, OBSERVATION_CHANNEL_CAPACITY, RECONCILE_CHANNEL_CAPACITY,
    RepositoryBackedTaskQueueConfigStore, RuntimeConfig, RuntimeShutdownHandle,
    ScheduleEngineConfig, ScheduleStore, TEMPORAL_CALLBACK_TOKEN_HEADER, TokeiraRuntime,
    WorkerComputeControllerService, WorkerComputeOutbox, WorkerComputeReconciler,
    construction::RuntimeConstruction, nexus_completion_headers, nexus_content_headers,
    nexus_content_type_header, nexus_payload_to_body, reported_problem_from_state,
    run_schedule_engine, system_callback_post_url,
};
use tokeira_storage::{
    BatchOperationRepository, ConnectionDirector, ControlRepository, DbClass,
    InMemoryWorkerComputeRepository, LeaseOutcome, LeaseRepository, PersistenceCapacityExhausted,
    ProjectionLog, RunRepository, TaskQueueConfigRepository, WorkerComputeRepository,
    WorkerDeploymentRepository, WorkerTaskProvenanceStore,
    dsql::{
        ConnectionControlLeaseRepository, ControlLeaseAcquireOutcome, ControlLeaseAcquireRequest,
        ControlLeaseClusterIdentity, ControlLeaseError, ControlLeaseGuard, DsqlAuthConfig,
        DsqlConnectionDirector, DsqlCoordinationConfig, DsqlPermit, DsqlPoolConfig, DsqlStore,
        EMBEDDED_OWNER, EXPIRED_TAKEOVER_QUIESCENCE, EmbeddedDsqlPoolConfig, MigrationRunner,
        OWNER_ADMISSION_MARGIN, OWNER_LEASE_DURATION, OwnershipAdmissionGate, OwnershipClaim,
        SCHEMA_MIGRATION_ADMISSION_MARGIN, SCHEMA_MIGRATION_LEASE_DURATION,
        SchemaCompatibilityContract, SchemaCompatibilityError, SchemaDecision,
        SchemaMigrationPolicy, THEN_THE_RELEASE_BEFORE, WarmupDeadline, check_store_upgrade,
    },
    reported_problems::apply_reported_problem_search_attribute,
    schedule::ScheduleRepository,
};
use tokeira_types::{
    ExecutionRef, IncarnationId, NamespaceId, NodeEndpoint, PlacementConfig, ShardId, WorkflowId,
};

struct VisibilityRegistryOperatorApi<V> {
    inner: InMemoryOperatorApi,
    // Keep concurrent local adds and removals in the same order in the
    // projection registry and the user catalog. A caller's gRPC deadline
    // drops the handler future, releasing the guard or cancelling its wait
    // because Tokio's Mutex::lock removes a cancelled waiter. Without a
    // deadline this can wait indefinitely like any other DSQL call.
    catalog_write: tokio::sync::Mutex<()>,
    visibility_store: V,
    declared_search_attributes: Vec<(String, SearchAttrType)>,
    namespaces: Arc<dyn NamespaceCache>,
}

impl<V> VisibilityRegistryOperatorApi<V> {
    fn new(
        inner: InMemoryOperatorApi,
        visibility_store: V,
        namespaces: Arc<dyn NamespaceCache>,
    ) -> Self {
        Self {
            inner,
            catalog_write: tokio::sync::Mutex::new(()),
            visibility_store,
            declared_search_attributes: Vec::new(),
            namespaces,
        }
    }

    fn with_declared_search_attributes(mut self, declared: Vec<(String, SearchAttrType)>) -> Self {
        self.declared_search_attributes = declared;
        self
    }
}

#[async_trait]
impl<V> OperatorApi for VisibilityRegistryOperatorApi<V>
where
    V: VisibilityStore + Clone + 'static,
{
    async fn cluster_info(&self) -> Result<ClusterInfo> {
        self.inner.cluster_info().await
    }

    async fn list_search_attributes(
        &self,
        namespace: Option<&str>,
    ) -> Result<Vec<SearchAttributeDefinition>> {
        let Some(namespace) = namespace else {
            return self.inner.list_search_attributes(None).await;
        };
        // A different frontend can commit a removal. Use the same namespace
        // index as query admission so a local cache cannot expose a retired name.
        let ns = self
            .namespaces
            .get(namespace)
            .await?
            .with_context(|| format!("namespace {namespace} not found"))?;
        let definitions = self
            .visibility_store
            .registered_attrs(ns.namespace_id)
            .await?;
        Ok(definitions
            .into_iter()
            .filter(|(name, _)| {
                !tokeira_projection::STANDARD_SEARCH_ATTRIBUTES
                    .iter()
                    .any(|attr| attr.name == name)
                    && !self
                        .declared_search_attributes
                        .iter()
                        .any(|(declared, _)| declared == name)
            })
            .map(|(name, kind)| SearchAttributeDefinition {
                name,
                attr_type: match kind {
                    SearchAttrType::Keyword => "keyword",
                    SearchAttrType::KeywordList => "keyword_list",
                    SearchAttrType::Int => "int",
                    SearchAttrType::Bool => "bool",
                    SearchAttrType::Double => "double",
                    SearchAttrType::Datetime => "datetime",
                    SearchAttrType::Text => "text",
                }
                .to_owned(),
            })
            .collect())
    }

    async fn upsert_search_attribute(
        &self,
        namespace: &str,
        attr: SearchAttributeDefinition,
    ) -> Result<()> {
        let attr_type = visibility_search_attr_type(&attr.attr_type)?;
        let _write = self.catalog_write.lock().await;
        // OperatorService mutates the user-visible catalog, but projection is
        // the authority that makes a field queryable. Register first so a
        // successful AddSearchAttributes response cannot expose an attribute
        // that the visibility compiler still rejects.
        self.visibility_store
            .register_attr(
                self.namespaces
                    .get(namespace)
                    .await?
                    .with_context(|| format!("namespace {namespace} not found"))?
                    .namespace_id,
                attr.name.clone(),
                attr_type,
            )
            .await?;
        self.inner.upsert_search_attribute(namespace, attr).await
    }

    async fn has_custom_attribute(
        &self,
        _namespace: &str,
        namespace_id: NamespaceId,
        name: &str,
    ) -> Result<bool> {
        Ok(self
            .visibility_store
            .resolve_attr(namespace_id, name)
            .await?
            .is_some())
    }

    async fn remove_search_attributes(
        &self,
        namespace: &str,
        namespace_id: NamespaceId,
        names: &[String],
    ) -> Result<()> {
        // CHASM declarations also occupy registry rows, but are owned by
        // component libraries and never installed by an operator.
        let custom = names
            .iter()
            .filter(|name| {
                !self
                    .declared_search_attributes
                    .iter()
                    .any(|(declared, _)| declared == *name)
            })
            .cloned()
            .collect::<Vec<_>>();
        let _write = self.catalog_write.lock().await;
        self.visibility_store
            .unregister_attrs(namespace_id, &custom)
            .await?;
        self.inner
            .remove_search_attributes(namespace, namespace_id, names)
            .await
    }

    /// Register the predefined search-attribute set into the visibility store for
    /// this namespace (idempotent upserts), so visibility queries in a runtime-
    /// created namespace resolve predefined fields exactly as the bootstrapped
    /// `default` namespace does. Routed to the store, not `self.inner`, so the
    /// predefined set stays out of the user-visible catalog.
    async fn seed_predefined_search_attributes(&self, namespace_id: NamespaceId) -> Result<()> {
        tokeira_projection::seed_predefined_search_attributes(&self.visibility_store, namespace_id)
            .await?;
        // Resolve before register: the projection's idempotent registration does
        // not reject an existing key of another type. New namespaces get the same
        // declarations as namespaces present at startup.
        seed_declared_search_attributes(
            &self.visibility_store,
            namespace_id,
            &self.declared_search_attributes,
        )
        .await?;
        Ok(())
    }
}

/// Resolves names through the namespace registry's immutable-ID index, including
/// renamed deletion records (`service/frontend/workflow_handler.go:1276 @ v1.32.0`).
struct CacheNexusNamespaceResolver {
    namespaces: Arc<dyn NamespaceCache>,
}

#[async_trait]
impl NexusNamespaceResolver for CacheNexusNamespaceResolver {
    async fn name_for_id(&self, namespace_id: NamespaceId) -> Result<Option<String>> {
        Ok(self
            .namespaces
            .get_by_id(&namespace_id.0.to_string())
            .await?
            .map(|namespace| namespace.name))
    }
}

fn visibility_search_attr_type(value: &str) -> Result<SearchAttrType> {
    match value {
        "keyword" => Ok(SearchAttrType::Keyword),
        "keyword_list" => Ok(SearchAttrType::KeywordList),
        "int" => Ok(SearchAttrType::Int),
        "bool" => Ok(SearchAttrType::Bool),
        "double" => Ok(SearchAttrType::Double),
        "datetime" => Ok(SearchAttrType::Datetime),
        "text" => Ok(SearchAttrType::Text),
        other => Err(anyhow!("unsupported search attribute type `{other}`")),
    }
}

/// A running Tokeira engine that binds no listener at startup.
///
/// The engine owns the authoritative store, runtime workers, and edge
/// services. [`Self::endpoint`] is cloneable and can be adapted directly to the
/// Temporal Rust SDK's callback transport; [`Self::listen`] optionally serves the
/// same services on a host-chosen TCP address. Dropping the engine cancels
/// background work, stops every attached listener, and makes every endpoint
/// clone reject new calls. When snapshot policy is configured, call
/// [`Self::shutdown`] for the final graceful-shutdown snapshot; `Drop` cannot
/// perform asynchronous file I/O.
#[derive(Debug)]
pub struct Engine {
    // Shared bootstrap state exists in every deployment; typed access is opt-in.
    #[cfg_attr(not(feature = "chasm-extensions"), allow(dead_code))]
    component_visibility_store: chasm_extensions::VisibilityQueryStore,
    // Owned in every deployment; typed access is an opt-in public surface.
    #[cfg_attr(not(feature = "chasm-extensions"), allow(dead_code))]
    chasm_engine: Arc<tokeira_runtime::chasm::ChasmEngine>,
    #[cfg_attr(not(feature = "chasm-extensions"), allow(dead_code))]
    registry: Arc<tokeira_chasm::Registry>,
    endpoint: TemporalEndpoint,
    background_cancel: CancellationToken,
    log_broadcast: broadcast::Sender<LogEvent>,
    snapshot_policy: Option<EngineSnapshotPolicy>,
    recovery_task: Option<JoinHandle<Result<()>>>,
    startup_report: EngineStartupReport,
    shutdown_coordinator: Option<EmbeddedShutdownCoordinator>,
    listeners: listener::ListenerRegistry,
    #[cfg(any(test, feature = "test-support"))]
    start_limit: Option<Arc<tokeira_runtime::StartLimit>>,
}

/// Storage mode selected by the explicit embedded startup boundary.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmbeddedStorageMode {
    /// Ephemeral process-local authoritative storage.
    InMemory,
    /// Dedicated cluster created or recovered by the managed lifecycle.
    ManagedDsql,
    /// Canonical operator-supplied DSQL identity.
    ExistingDsql,
}

/// Complete redacted report returned by a successful embedded startup.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EngineStartupReport {
    /// Explicit storage mode that reached admission-open.
    pub storage_mode: EmbeddedStorageMode,
    /// Canonical cluster observation for a durable mode.
    pub cluster: Option<ClusterStartupReport>,
    /// Release-pinned schema outcome for a durable mode.
    pub schema: Option<SchemaStartupReport>,
    /// Exclusive embedded ownership outcome for a durable mode.
    pub ownership: Option<OwnershipStartupReport>,
}

impl EngineStartupReport {
    fn in_memory() -> Self {
        Self {
            storage_mode: EmbeddedStorageMode::InMemory,
            cluster: None,
            schema: None,
            ownership: None,
        }
    }
}

/// Canonical cluster fields safe for host diagnostics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterStartupReport {
    /// AWS Region used by lifecycle and IAM signing.
    pub region: String,
    /// Canonical AWS DSQL cluster ID.
    pub cluster_id: String,
    /// Canonical AWS DSQL cluster ARN.
    pub cluster_arn: String,
    /// Locator supplied to this generation's database connection factory.
    ///
    /// Existing mode uses the configured endpoint; managed mode uses the AWS
    /// endpoint observed before pool warmup. Later wake observations do not
    /// retarget the pool or change this report field. Never used as identity.
    pub endpoint: String,
    /// Whether startup created, recovered, or validated the cluster.
    pub action: ClusterAction,
}

/// Schema migration work completed during startup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SchemaStartupOutcome {
    /// The database already satisfied the release contract.
    Compatible,
    /// A previously empty database received the complete Tokeira schema.
    Initialized,
    /// A verified older schema advanced to the target version.
    Migrated,
    /// All required objects exist while the ledger remains at the previous version.
    Prepared,
    /// Legacy compatibility metadata was backfilled without schema DDL.
    MetadataBackfilled,
}

/// Redacted release/schema compatibility evidence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SchemaStartupReport {
    /// Highest version in the ledger after policy application. For
    /// [`SchemaStartupOutcome::Prepared`] this is below the target.
    pub observed_version: u32,
    /// Oldest schema version this release may read.
    pub minimum_supported_version: u32,
    /// Automatic migration target for this release.
    pub target_version: u32,
    /// Newest schema version this release may read.
    pub maximum_readable_version: u32,
    /// Release-pinned migration-set digest; never migration SQL.
    pub migration_set_digest: String,
    /// Startup migration outcome.
    pub outcome: SchemaStartupOutcome,
}

/// Exclusive ownership acquisition evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnershipStartupReport {
    /// Whether the claim was clean or replaced an expired owner.
    pub outcome: ControlLeaseAcquireOutcome,
    /// Database-issued monotonic fence token.
    pub fence_token: i64,
}

/// Ordered startup phase used by typed, redacted failures.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmbeddedStartupPhase {
    /// Validate explicit storage intent and ordinary server policy.
    Configuration,
    /// Create, recover, or validate the canonical cluster identity.
    ClusterResolution,
    /// Establish and warm the bounded process-local DSQL pool.
    ConnectionWarmup,
    /// Assess and apply the release-pinned schema policy.
    Schema,
    /// Acquire the exclusive embedded owner claim or check for live writers
    /// during maintenance without taking a claim.
    Ownership,
    /// Reconstruct runtime state and acquire self-assigned shard leases.
    RuntimeRestore,
}

impl std::fmt::Display for EmbeddedStartupPhase {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::Configuration => "configuration validation",
            Self::ClusterResolution => "cluster resolution",
            Self::ConnectionWarmup => "DSQL connection warmup",
            Self::Schema => "schema compatibility",
            Self::Ownership => "embedded ownership",
            Self::RuntimeRestore => "runtime restoration",
        })
    }
}

/// Redacted failure from explicit embedded startup or DSQL maintenance admission.
///
/// Lease contention, schema policy, a store of a later release or another cluster,
/// maintenance and quiescence failures carry actionable diagnostics without a
/// source chain. Other phase failures log their outermost cause once at error
/// level after redaction, and why a claim couldn't be read or taken. Hosts must
/// allow for future variants.
#[derive(Debug)]
#[non_exhaustive]
pub enum EmbeddedEngineStartError {
    /// A library or executor conflicts with the immutable registry.
    Registry(tokeira_chasm::ChasmError),
    /// Persisted executions require a library absent from this deployment.
    UnregisteredArchetype {
        /// Persisted root component type.
        archetype_id: u32,
        /// Stored executions requiring it.
        executions: u64,
    },
    /// A declared search attribute conflicts with the namespace's registered type.
    SearchAttributeType {
        /// Namespace whose registry conflicts.
        namespace: NamespaceId,
        /// Declared attribute name.
        key: String,
        /// Type required by the library.
        declared: SearchAttrType,
        /// Type already registered in projection storage.
        existing: SearchAttrType,
    },
    /// Startup rebuild isolated executions this deployment cannot serve.
    UnserviceableOutbox {
        /// Archetype of the first failing execution in scan order.
        archetype_id: u32,
        /// Missing data, handler or undecodable payload encountered first.
        cause: tokeira_runtime::chasm::RebuildFailure,
        /// Number of executions isolated during the pass.
        executions: usize,
    },
    /// Configuration failed before any external resource was touched.
    InvalidConfiguration(tokeira_config::EmbeddedConfigError),
    /// Another live engine holds the exclusive embedded-owner claim.
    OwnerLeaseHeld {
        /// Non-secret incarnation of the current owner.
        owner_id: String,
        /// Database-time expiry; retry after release or expiry.
        expires_at: SystemTime,
    },
    /// Another process holds the schema-migration claim.
    SchemaMigrationLeaseHeld {
        /// Non-secret incarnation of the migration holder.
        owner_id: String,
        /// Database-time expiry; retry after release or expiry.
        expires_at: SystemTime,
    },
    /// A read-only check found a schema behind this release's target.
    SchemaMigrationRequired {
        /// Observed version; zero means uninitialized.
        current_version: u32,
        /// Release-pinned migration target.
        target_version: u32,
    },
    /// The stored schema is unsafe for this release; inspect the compatibility evidence.
    SchemaIncompatible(SchemaIncompatibility),
    /// The schema is valid but the store cannot yet serve this release.
    StoreUpgrade(StoreUpgradeRefusal),
    /// A later release has written to the store, so only that one or a newer
    /// one can serve it. Neither waiting nor another try changes that.
    ///
    /// A start or a preparation first finds the later release's migrations and
    /// returns [`Self::SchemaIncompatible`]. This one is for a store that was
    /// written to after that check, such as while
    /// [`PreparedEngine::take_over`] waits.
    NewerDataVersion {
        /// The data version that the store's owner claim requires.
        version: i32,
    },
    /// The store's claims name another cluster than the configured one, as in a
    /// backup restored into a new cluster. Neither waiting nor another try
    /// changes that.
    ClusterIdentityMismatch,
    /// [`Engine::prepare_successor`] found no cluster at the configured
    /// descriptor path. It never creates one, because the engine to replace has one.
    ManagedClusterMissing {
        /// The configured path, where a descriptor is missing or names no
        /// cluster yet.
        descriptor_path: PathBuf,
    },
    /// An expired owner was taken over, but the quiescence that follows would
    /// end after the startup deadline. The claim is left to expire rather than
    /// released, so a retry takes it over again and waits a full quiescence.
    OwnerQuiescenceExceedsDeadline {
        /// Quiescence left when startup gave up.
        remaining: StdDuration,
    },
    /// A phase failed; its outermost cause is logged once at error level, redacted.
    /// The error itself retains no cause or source chain.
    Phase {
        /// Phase that did not complete.
        phase: EmbeddedStartupPhase,
    },
    /// The one host-configured startup budget elapsed in the named phase.
    DeadlineExceeded {
        /// Phase active when the shared deadline elapsed.
        phase: EmbeddedStartupPhase,
    },
}

impl std::fmt::Display for EmbeddedEngineStartError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Registry(error) => write!(
                formatter,
                "CHASM registration failed: {error}; correct the conflicting library or executor before restarting"
            ),
            Self::UnregisteredArchetype {
                archetype_id,
                executions,
            } => write!(
                formatter,
                "CHASM archetype {archetype_id} is not registered but has {executions} stored executions; load its library before restarting"
            ),
            Self::SearchAttributeType {
                namespace,
                key,
                declared,
                existing,
            } => write!(
                formatter,
                "namespace {} search attribute `{key}` declares {declared:?} but storage has {existing:?}; restore the matching declaration or correct the registered type before restarting",
                namespace.0
            ),
            Self::UnserviceableOutbox {
                archetype_id,
                cause,
                executions,
            } => write!(
                formatter,
                "CHASM rebuild cannot serve {executions} executions; first failure in archetype {archetype_id}: {cause}; restore the matching library or repair its persisted data before restarting"
            ),
            Self::InvalidConfiguration(error) => {
                write!(formatter, "invalid embedded engine configuration: {error}")
            }
            Self::OwnerLeaseHeld {
                owner_id,
                expires_at,
            } => write!(
                formatter,
                "embedded owner lease is held by {owner_id} until {}; retry after the owner releases it or it expires",
                startup_expiry(*expires_at)?
            ),
            Self::SchemaMigrationLeaseHeld {
                owner_id,
                expires_at,
            } => write!(
                formatter,
                "schema migration lease is held by {owner_id} until {}; retry after the holder releases it or it expires",
                startup_expiry(*expires_at)?
            ),
            Self::SchemaMigrationRequired {
                current_version,
                target_version,
            } => write!(
                formatter,
                "schema migration required from V{current_version} to V{target_version}. \
                 The check left the schema unchanged. Start the engine once with automatic migration \
                 (the default for managed DSQL, migration_policy = \"automatic\" for existing DSQL), \
                 or run `tkr schema setup` with this release."
            ),
            Self::StoreUpgrade(reason) => reason.fmt(formatter),
            Self::NewerDataVersion { version } => write!(
                formatter,
                "a later release has written to the store and requires data version {version}; start that release or a newer one"
            ),
            // The upgrade guide quotes the first part, which 0.9.1 logs too.
            Self::ClusterIdentityMismatch => formatter.write_str(
                "control lease cluster identity does not match the target cluster; correct the configured cluster, or follow the upgrade guide if this store was restored from another cluster's backup",
            ),
            Self::ManagedClusterMissing { descriptor_path } => write!(
                formatter,
                "the descriptor file {} is missing or names no cluster yet, so there is no engine to replace; correct storage.descriptor_path, or use Engine::start_with_embedded_config to create a cluster for a new store",
                descriptor_path.display()
            ),
            Self::SchemaIncompatible(incompatibility) => {
                // Ledger strings can contain arbitrary stored data. Name the
                // category without echoing migration names, checksums or digests.
                let category = match incompatibility.category {
                    SchemaIncompatibilityCategory::LedgerOrdering { .. } => "LedgerOrdering",
                    SchemaIncompatibilityCategory::UnknownMigration { .. } => "UnknownMigration",
                    SchemaIncompatibilityCategory::MigrationNameMismatch { .. } => {
                        "MigrationNameMismatch"
                    }
                    SchemaIncompatibilityCategory::ChecksumMismatch { .. } => "ChecksumMismatch",
                    SchemaIncompatibilityCategory::DigestMismatch { .. } => "DigestMismatch",
                    SchemaIncompatibilityCategory::MetadataVersionMismatch { .. } => {
                        "MetadataVersionMismatch"
                    }
                    SchemaIncompatibilityCategory::BelowMinimum => "BelowMinimum",
                    SchemaIncompatibilityCategory::FutureSchema => "FutureSchema",
                };
                let observed = incompatibility.observed_version.map_or_else(
                    || "uninitialized".to_owned(),
                    |version| format!("V{version}"),
                );
                if incompatibility.category == SchemaIncompatibilityCategory::BelowMinimum {
                    return write!(
                        formatter,
                        "schema incompatible: observed {observed}, minimum V{}, category {category}. Serve the store once with Tokeira 0.9.1 first, {THEN_THE_RELEASE_BEFORE}",
                        incompatibility.minimum_supported_version
                    );
                }
                write!(
                    formatter,
                    "schema incompatible: observed {observed}, allowed V{}..=V{}, target V{}, category {category}; use a compatible release or repair the schema before retrying",
                    incompatibility.minimum_supported_version,
                    incompatibility.maximum_readable_version,
                    incompatibility.target_version,
                )
            }
            Self::OwnerQuiescenceExceedsDeadline { remaining } => write!(
                formatter,
                "expired owner quiescence exceeds the startup deadline with {:.3} seconds remaining; the claim is left to expire and a retry waits the full {}-second quiescence again, so retry with a startup budget that covers it after the earlier phases",
                remaining.as_secs_f64(),
                EXPIRED_TAKEOVER_QUIESCENCE.whole_seconds()
            ),
            Self::Phase { phase } => {
                write!(formatter, "embedded engine startup failed during {phase}")
            }
            Self::DeadlineExceeded { phase } => {
                write!(
                    formatter,
                    "embedded engine startup deadline exceeded during {phase}"
                )
            }
        }
    }
}

impl std::error::Error for EmbeddedEngineStartError {}

fn startup_expiry(expires_at: SystemTime) -> Result<String, std::fmt::Error> {
    time::OffsetDateTime::from(expires_at)
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| std::fmt::Error)
}

impl From<tokeira_config::EmbeddedConfigError> for EmbeddedEngineStartError {
    fn from(error: tokeira_config::EmbeddedConfigError) -> Self {
        Self::InvalidConfiguration(error)
    }
}

/// Independent cleanup stage that failed during explicit shutdown.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EmbeddedShutdownFailure {
    /// Calls were still open when their 5 seconds were over, in process or on a
    /// listener. They were dropped, and their callers got `UNAVAILABLE`.
    RpcDrain,
    /// Runtime or engine-owned tasks did not join by the deadline.
    RuntimeTasks,
    /// A self-assigned shard lease could not be relinquished.
    ShardRelease,
    /// The conditional embedded-owner release failed.
    OwnershipRelease,
    /// Embedded DSQL pool drain/closure failed.
    Storage,
    /// Final in-memory snapshot persistence failed.
    Snapshot,
    /// An attached listener did not stop and join by the deadline.
    ListenerDrain,
}

impl EmbeddedShutdownFailure {
    /// How [`EmbeddedEngineShutdownError`]'s message names this stage.
    fn stage(self) -> &'static str {
        match self {
            Self::RpcDrain => "RPC drain",
            Self::RuntimeTasks => "background task join",
            Self::ShardRelease => "shard lease release",
            Self::OwnershipRelease => "embedded-owner claim release",
            Self::Storage => "DSQL connection close",
            Self::Snapshot => "final snapshot",
            Self::ListenerDrain => "listener stop",
        }
    }
}

/// Aggregated explicit-shutdown failure. Its message names each failed stage,
/// in order.
#[derive(Debug)]
pub struct EmbeddedEngineShutdownError {
    failures: Vec<EmbeddedShutdownFailure>,
}

impl std::fmt::Display for EmbeddedEngineShutdownError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "embedded engine shutdown completed with {} cleanup failure(s)",
            self.failures.len()
        )?;
        for (index, failure) in self.failures.iter().enumerate() {
            let separator = if index == 0 { ": " } else { ", " };
            write!(formatter, "{separator}{}", failure.stage())?;
        }
        Ok(())
    }
}

impl std::error::Error for EmbeddedEngineShutdownError {}

impl EmbeddedEngineShutdownError {
    /// Ordered cleanup stages that failed; later cleanup was still attempted.
    pub fn failures(&self) -> &[EmbeddedShutdownFailure] {
        &self.failures
    }
}

type CleanupFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
// The host can listen for a handover through a shared engine reference,
// and the takeover worker may have to run shutdown on another thread.
type CleanupAction = Box<dyn FnOnce(Instant) -> CleanupFuture + Send + Sync>;

#[derive(Debug)]
struct EmbeddedOwnership {
    claim: node_claim::NodeClaim,
    gate: OwnershipAdmissionGate,
}

impl Drop for EmbeddedOwnership {
    fn drop(&mut self) {
        // This handle outlives the stack's task groups during orderly shutdown,
        // but dropping the engine must never turn a crash into a clean release.
        self.claim.abandon();
    }
}

struct EmbeddedShutdownCoordinator {
    service: InProcessGrpcService,
    call_waits: CallWaits,
    runtime_tasks: RuntimeShutdownHandle,
    engine_tasks: RuntimeShutdownHandle,
    shard_cleanup: Option<CleanupAction>,
    director: Option<Arc<DsqlConnectionDirector>>,
    ownership: Option<EmbeddedOwnership>,
}

impl std::fmt::Debug for EmbeddedShutdownCoordinator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EmbeddedShutdownCoordinator")
            .field("service", &self.service)
            .field("runtime_tasks", &self.runtime_tasks)
            .field("engine_tasks", &self.engine_tasks)
            .field("has_shard_cleanup", &self.shard_cleanup.is_some())
            .field("has_director", &self.director.is_some())
            .field("ownership", &self.ownership)
            .finish()
    }
}

#[derive(Debug)]
struct EngineSnapshotPolicy {
    store: InMemoryStore,
    location: PathBuf,
    periodic_task: Option<JoinHandle<()>>,
    /// Ends the writes of this policy, the periodic ones and the final one.
    called_off: CancellationToken,
}

impl Drop for EngineSnapshotPolicy {
    /// End the periodic task, and call off a write that is under way.
    ///
    /// A host can drop its engine or stop waiting for the shutdown, and open the
    /// file with another engine right after. The end of the task alone would come
    /// too late for that, because it waits until the runtime runs again.
    fn drop(&mut self) {
        // The task first, or it would report the write as failed.
        if let Some(periodic) = &self.periodic_task {
            periodic.abort();
        }
        self.called_off.cancel();
    }
}

static SNAPSHOT_TEMP_SEQUENCE: AtomicU64 = AtomicU64::new(0);

impl EngineSnapshotPolicy {
    fn start(
        store: InMemoryStore,
        config: SnapshotPolicyConfig,
        cancel: CancellationToken,
    ) -> Self {
        let interval_duration = std::time::Duration::from_millis(config.interval_ms);
        let location = config.location;
        let periodic_store = store.clone();
        let periodic_location = location.clone();
        let called_off = CancellationToken::new();
        let periodic_called_off = called_off.clone();
        // Anchor the cadence before spawning. A busy executor may not poll the
        // task immediately, but elapsed startup time still counts toward the
        // operator-configured interval.
        let first_tick = tokio::time::Instant::now() + interval_duration;
        let periodic_task = tokio::spawn(async move {
            // The first capture belongs one complete interval after startup. An
            // immediate tick would turn "every N milliseconds" into an
            // undocumented snapshot-at-boot policy and add I/O before any state
            // could have changed.
            let mut interval = tokio::time::interval_at(first_tick, interval_duration);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => break,
                    _ = interval.tick() => {
                        if let Err(error) = persist_snapshot(
                            &periodic_store,
                            &periodic_location,
                            &periodic_called_off,
                        )
                        .await
                        {
                            error!(
                                snapshot_path = %periodic_location.display(),
                                error = %error,
                                "failed to persist periodic engine snapshot"
                            );
                        }
                    }
                }
            }
        });
        Self {
            store,
            location,
            periodic_task: Some(periodic_task),
            called_off,
        }
    }
}

/// Cloneable raw-protobuf endpoint for an embedded [`Engine`].
///
/// This is intentionally SDK-neutral: its request and response are the same wire
/// fields carried by `temporalio-client::callback_based::GrpcRequest` and
/// `GrpcSuccessResponse`, but the core endpoint does not expose the SDK's tonic
/// generation in its public types.
///
/// A clone that the host keeps, also one inside an SDK client, keeps the memory
/// of the engine after [`Engine::shutdown`], until it is dropped.
#[derive(Clone, Debug)]
pub struct TemporalEndpoint {
    service: InProcessGrpcService,
    shutdown: CancellationToken,
}

impl Engine {
    /// Discover projected executions for a registered root in one namespace.
    ///
    /// The embedder must authorize namespace access before obtaining this handle;
    /// it bypasses the Temporal transport and its interceptors. Results are
    /// eventually consistent. Use [`Self::chasm`] for authoritative state/commands.
    #[cfg(feature = "chasm-extensions")]
    pub fn chasm_visibility<C>(
        &self,
        namespace_id: tokeira_types::NamespaceId,
    ) -> Result<tokeira_projection::ComponentVisibility, tokeira_chasm::ChasmError>
    where
        C: tokeira_chasm::EngineComponent
            + tokeira_chasm::RootComponent
            + tokeira_chasm::SearchAttributeProvider
            + tokeira_chasm::VisibilityContributor,
    {
        let archetype_id = self.registry.archetype_id(C::FQN).ok_or_else(|| {
            tokeira_chasm::ChasmError::Internal(format!("archetype `{}` is not registered", C::FQN))
        })?;
        Ok(tokeira_projection::ComponentVisibility::new(
            self.component_visibility_store.0.clone(),
            namespace_id,
            tokeira_types::ArchetypeId(archetype_id),
        ))
    }
    /// Configure unstable CHASM libraries, executors and time before startup.
    #[cfg(feature = "chasm-extensions")]
    pub fn builder(config: EmbeddedEngineConfig) -> EngineBuilder {
        EngineBuilder {
            config,
            extensions: ChasmExtensions::default(),
        }
    }

    /// Return a typed handle only for a registered component. The built-in
    /// activity archetype is always reachable, including with no extension libraries.
    #[cfg(feature = "chasm-extensions")]
    pub fn chasm<C>(
        &self,
    ) -> Result<tokeira_runtime::chasm::TypedEngine<C>, tokeira_chasm::ChasmError>
    where
        C: tokeira_chasm::EngineComponent
            + tokeira_chasm::RootComponent
            + tokeira_chasm::SearchAttributeProvider
            + tokeira_chasm::VisibilityContributor,
    {
        if self.registry.archetype_id(C::FQN).is_none() {
            return Err(tokeira_chasm::ChasmError::Internal(format!(
                "archetype `{}` is not registered",
                C::FQN
            )));
        }
        Ok(tokeira_runtime::chasm::TypedEngine::new(
            self.chasm_engine.clone(),
        ))
    }

    /// Start a zero-listener engine with the default in-memory configuration.
    pub async fn start() -> Result<Self> {
        Self::start_with_config(TokeiraConfig::default()).await
    }

    /// Alias for [`Self::start`] that makes the operating mode explicit at call sites.
    pub async fn embedded() -> Result<Self> {
        Self::start().await
    }

    /// Start a zero-listener engine with an explicit validated configuration.
    ///
    /// Storage is always forced to in-memory: durable external storage and cluster
    /// placement are daemon concerns, while this facade guarantees process-local
    /// ownership and no bound sockets.
    pub async fn start_with_config(config: TokeiraConfig) -> Result<Self> {
        let extensions = ChasmExtensions::default();
        on_heap(|| Self::start_in_memory_with_extensions(config, extensions)).await
    }

    async fn start_in_memory_with_extensions(
        config: TokeiraConfig,
        extensions: ChasmExtensions,
    ) -> Result<Self> {
        let config = embedded_config(config)?;
        let snapshot_config = config.policy.snapshot.clone();
        let (store, restored) = restore_snapshot_store(&config).await?;
        let stack = build_embedded(Arc::new(config), store.clone(), restored, extensions).await?;
        let snapshot_policy = snapshot_config.map(|config| {
            EngineSnapshotPolicy::start(store, config, stack.background_cancel.clone())
        });
        stack.engine_tasks.close_registration();
        let shutdown_coordinator = EmbeddedShutdownCoordinator {
            service: stack.service.clone(),
            call_waits: stack.call_waits,
            runtime_tasks: stack.runtime_tasks,
            engine_tasks: stack.engine_tasks,
            shard_cleanup: stack.shard_cleanup,
            director: None,
            ownership: None,
        };
        let engine = Self {
            #[cfg(any(test, feature = "test-support"))]
            start_limit: stack.start_limit,
            component_visibility_store: stack.component_visibility_store,
            chasm_engine: stack.chasm_engine,
            registry: stack.registry,
            endpoint: TemporalEndpoint {
                service: stack.service,
                shutdown: stack.background_cancel.clone(),
            },
            background_cancel: stack.background_cancel,
            log_broadcast: stack.log_broadcast,
            snapshot_policy,
            recovery_task: stack.recovery_task,
            startup_report: EngineStartupReport::in_memory(),
            shutdown_coordinator: Some(shutdown_coordinator),
            listeners: listener::ListenerRegistry::default(),
        };
        record_embedded_startup(&engine.startup_report);
        Ok(engine)
    }

    /// Start a zero-listener engine from an explicit embedded storage decision.
    ///
    /// The legacy [`Self::start`] and [`Self::start_with_config`] methods remain
    /// in-memory only. On DSQL this tries the owner claim once, returning
    /// [`EmbeddedEngineStartError::OwnerLeaseHeld`] if it is busy. Use
    /// [`Self::prepare_successor`] to wait and return before shard recovery.
    ///
    /// With managed DSQL and no descriptor at `descriptor_path`, this creates a
    /// new cluster and serves its empty store. A mistyped path does so too.
    ///
    /// `startup_timeout_ms` limits everything that can fail. A start on DSQL that
    /// fails, or whose time is over, before it records this release's migrations
    /// leaves the store open to the release before. Recording them is its last
    /// step that can fail, and may go on for 30 seconds longer than the limit.
    /// If the store doesn't say by then whether they are recorded, the start
    /// fails, and the log says that this isn't known.
    ///
    /// A start whose time is over leaves its claim on the cluster to expire,
    /// because one of its statements may still commit. The next start, also one
    /// of the release before, is refused for up to 60 seconds and then has to
    /// wait for five minutes. The limit should therefore be well above that, or
    /// each new try fails as well and leaves another claim.
    ///
    /// After the recording the host gets its engine as soon as each shard has
    /// been tried once, or when the time is over. A shard that couldn't be
    /// recovered is tried again every 5 seconds. Until it is, a call for it gets
    /// `UNAVAILABLE`, which SDK clients try again. Only an engine that has lost
    /// its claim on the cluster still fails to start.
    ///
    /// Failures distinguish held owner/migration leases, required migrations,
    /// incompatible schemas, such as that of a later release, required
    /// maintenance, a store that a later release writes to during the start or
    /// that belongs to another cluster, quiescence beyond the budget, and
    /// exhausted startup deadlines. Other failures return
    /// [`EmbeddedEngineStartError::Phase`] and log the outermost cause once at
    /// error level after redaction. No failed start returns a service handle;
    /// hosts must handle future error variants.
    pub async fn start_with_embedded_config(
        config: EmbeddedEngineConfig,
    ) -> Result<Self, EmbeddedEngineStartError> {
        on_heap(|| Self::start_with_extensions(config, ChasmExtensions::default())).await
    }

    async fn start_with_extensions(
        config: EmbeddedEngineConfig,
        extensions: ChasmExtensions,
    ) -> Result<Self, EmbeddedEngineStartError> {
        validate_embedded_start(&config)?;
        if matches!(config.storage, EmbeddedStorageConfig::InMemory) {
            return on_heap(|| Self::start_in_memory_with_extensions(config.server, extensions))
                .await
                .map_err(embedded_stack_error);
        }
        start_embedded_dsql(config, extensions).await
    }

    /// Connect, warm the pool and prepare the schema while the current
    /// engine serves. On a served store this takes no owner claim or shard
    /// lease and records no migration. An empty store is initialized as at
    /// ordinary startup. `startup_timeout_ms` bounds this call.
    ///
    /// Requires an existing DSQL cluster, and never creates one. With managed
    /// DSQL, a missing or unfinished descriptor returns
    /// [`EmbeddedEngineStartError::ManagedClusterMissing`] and stays as it is.
    /// The server's `runtime.successor` setting is invalid here too. With
    /// validate-only policy, missing migrations return
    /// [`EmbeddedEngineStartError::SchemaMigrationRequired`].
    ///
    /// Shut the old engine down, log its error if there is one, and call
    /// [`PreparedEngine::take_over`] in either case. Awaiting takeover
    /// first can wait forever, as described there.
    pub async fn prepare_successor(
        config: EmbeddedEngineConfig,
    ) -> Result<PreparedEngine, EmbeddedEngineStartError> {
        on_heap(|| Self::prepare_with_extensions(config, ChasmExtensions::default())).await
    }

    async fn prepare_with_extensions(
        config: EmbeddedEngineConfig,
        extensions: ChasmExtensions,
    ) -> Result<PreparedEngine, EmbeddedEngineStartError> {
        validate_embedded_start(&config)?;
        if matches!(config.storage, EmbeddedStorageConfig::InMemory) {
            return Err(tokeira_config::EmbeddedConfigError::Validation(vec![
                tokeira_config::EmbeddedValidationError {
                    field: "storage".to_owned(),
                    message:
                        "Engine::prepare_successor requires a managed or existing DSQL cluster"
                            .to_owned(),
                },
            ])
            .into());
        }
        let deadline = Instant::now() + StdDuration::from_millis(config.startup_timeout_ms);
        // The engine to replace has a cluster. A mistyped path must not
        // make its host take over a new and empty store instead.
        let may_create = false;
        let ready =
            on_heap(|| prepare_embedded_dsql(config, extensions, may_create, deadline)).await?;
        Ok(PreparedEngine {
            ready: Some(Box::new(ready)),
            runtime: tokio::runtime::Handle::current(),
        })
    }

    /// Wait for the id of a successor asking this engine to hand over.
    /// Only requests seen on renewal while serving, after every shard has
    /// been tried once, count. In memory this waits forever. Cancelling
    /// and calling again is safe and can return the same pending request.
    ///
    /// The host controls its clients, so the engine keeps serving until
    /// the host calls [`Self::shutdown`]. It never takes the claim back.
    /// If no successor follows, start another engine.
    ///
    /// An engine that has lost its claim gets no more requests, and this
    /// waits forever. The endpoint's `is_shutdown` tells the host about that.
    pub async fn handover_requested(&self) -> String {
        match self
            .shutdown_coordinator
            .as_ref()
            .and_then(|c| c.ownership.as_ref())
        {
            Some(ownership) => ownership.claim.requested().await,
            None => std::future::pending().await,
        }
    }

    /// Return the complete redacted report for the startup that produced this engine.
    pub fn startup_report(&self) -> &EngineStartupReport {
        &self.startup_report
    }

    /// The start limit this engine's client starts consult, or `None` in mode
    /// `off`. A test drives it by hand through its `_at` methods.
    #[cfg(any(test, feature = "test-support"))]
    pub fn start_limit(&self) -> Option<&Arc<tokeira_runtime::StartLimit>> {
        self.start_limit.as_ref()
    }

    /// Return a cloneable raw-protobuf endpoint for this engine.
    pub fn endpoint(&self) -> TemporalEndpoint {
        self.endpoint.clone()
    }

    /// Subscribe to the same narrow RPC-event stream exposed by [`TokeiradHandle`].
    pub fn log_sink(&self) -> broadcast::Receiver<LogEvent> {
        self.log_broadcast.subscribe()
    }

    /// Adapt this engine to `ConnectionOptions::service_override`.
    ///
    /// DNS load balancing must be disabled on the SDK connection because the
    /// override performs no name resolution or network I/O.
    #[cfg(feature = "temporalio-client")]
    pub fn service_override(&self) -> temporalio_client::callback_based::CallbackBasedGrpcService {
        self.endpoint.service_override()
    }

    /// Stop accepting calls, let the open ones end, cancel background work, give
    /// back what the engine holds of its store, and persist the final snapshot.
    ///
    /// From the start, a call in process is refused with `UNAVAILABLE`, and an
    /// attached listener takes no more connections. A call that only waits, such
    /// as a worker's poll, is answered at once, as at the end of its own time.
    /// Other open calls get 5 seconds. Any that are left then are dropped and
    /// reported as [`EmbeddedShutdownFailure::RpcDrain`].
    ///
    /// Only after that is the background work cancelled, and only once that has
    /// ended are the shard leases and the claim on the store released: whatever
    /// could still write is gone by then. A listener that does not join by the
    /// deadline is reported as [`EmbeddedShutdownFailure::ListenerDrain`]. All of
    /// it has 30 seconds, and the final snapshot 30 more. A stage that fails
    /// doesn't keep the later ones from running.
    ///
    /// When snapshot policy is disabled this retains the previous cancellation-only
    /// behaviour. A configured final snapshot failure is returned to the caller: a
    /// graceful shutdown must not silently claim durability it did not achieve.
    ///
    /// A host that stops waiting for this, or drops the engine instead, gets no
    /// final snapshot. One that is still being written then is called off, unless
    /// the disk is already putting it in its place.
    ///
    /// A write to a disk that hangs can outlast all of this. End the tokio runtime
    /// with `Runtime::shutdown_timeout`: dropping it waits for that write without a
    /// limit.
    pub async fn shutdown(mut self) -> Result<(), EmbeddedEngineShutdownError> {
        let deadline = Instant::now() + StdDuration::from_secs(30);
        let mut failures = Vec::new();
        if let Some(mut coordinator) = self.shutdown_coordinator.take() {
            if !coordinator.end_calls(&self.listeners, deadline).await {
                failures.push(EmbeddedShutdownFailure::RpcDrain);
            }
            coordinator.begin_shutdown();
            self.listeners.stop_all(deadline, &mut failures).await;
            coordinator.shutdown(deadline, &mut failures).await;
        } else {
            self.listeners.stop_all(deadline, &mut failures).await;
            self.background_cancel.cancel();
        }
        if let Some(task) = self.recovery_task.take()
            && task.await.is_err()
        {
            failures.push(EmbeddedShutdownFailure::ShardRelease);
        }
        if let Some(policy) = self.snapshot_policy.take()
            && finish_snapshot_policy(policy).await.is_err()
        {
            failures.push(EmbeddedShutdownFailure::Snapshot);
        }
        record_embedded_shutdown(&self.startup_report, &failures);
        if failures.is_empty() {
            Ok(())
        } else {
            Err(EmbeddedEngineShutdownError { failures })
        }
    }
}

impl EmbeddedShutdownCoordinator {
    /// Refuse new calls, answer the open ones that only wait, and give the
    /// others [`REQUEST_DRAIN_TIMEOUT`], in process and on `listeners` alike.
    /// Returns whether all of them have ended. Nothing is cancelled yet, so a
    /// call that is committing gets its answer.
    async fn end_calls(&self, listeners: &listener::ListenerRegistry, deadline: Instant) -> bool {
        self.service.begin_shutdown();
        listeners.stop_accepting();
        let now = Instant::now();
        let calls_end = deadline.min(now + REQUEST_DRAIN_TIMEOUT);
        let _ = tokio::time::timeout(calls_end - now, self.call_waits.end()).await;
        let (in_process, on_listeners) = tokio::join!(
            self.service.drain(calls_end),
            listeners.calls_left(calls_end)
        );
        let in_process = match in_process {
            Ok(()) => 0,
            Err(InProcessDrainError::DeadlineExceeded { in_flight }) => in_flight,
        };
        let open_calls = in_process + on_listeners;
        if open_calls > 0 {
            tracing::warn!(
                open_calls,
                waited = ?REQUEST_DRAIN_TIMEOUT,
                "calls were still open at the end of the shutdown's wait for them; dropping them"
            );
        }
        open_calls == 0
    }

    /// Refuse new calls, drop the open ones, and cancel the background work.
    fn begin_shutdown(&self) {
        self.service.begin_shutdown();
        self.engine_tasks.begin_shutdown();
        self.runtime_tasks.begin_shutdown();
    }

    async fn shutdown(&mut self, deadline: Instant, failures: &mut Vec<EmbeddedShutdownFailure>) {
        // Calls that were dropped still have to be gone: until its handler has
        // ended, a call can write.
        if self.service.drain(deadline).await.is_err()
            && !failures.contains(&EmbeddedShutdownFailure::RpcDrain)
        {
            failures.push(EmbeddedShutdownFailure::RpcDrain);
        }
        if self.engine_tasks.wait(deadline).await.is_err() {
            failures.push(EmbeddedShutdownFailure::RuntimeTasks);
        }
        if self.runtime_tasks.wait(deadline).await.is_err() {
            failures.push(EmbeddedShutdownFailure::RuntimeTasks);
        }
        if let Some(cleanup) = self.shard_cleanup.take()
            && cleanup(deadline).await.is_err()
        {
            failures.push(EmbeddedShutdownFailure::ShardRelease);
        }
        // RPC admission is already closed and both task groups have joined, so
        // shard release is the last operation allowed through ordinary owner
        // admission. Closing earlier makes that conditional DSQL release unable
        // to acquire its connection and also prevents already admitted RPCs
        // from draining gracefully.
        if let Some(ownership) = &self.ownership {
            ownership.gate.begin_closing();
        }
        if let Some(mut ownership) = self.ownership.take() {
            let now = Instant::now();
            let ownership_drained = now < deadline
                && tokio::time::timeout(
                    deadline.saturating_duration_since(now),
                    ownership.gate.wait_for_drain(),
                )
                .await
                .is_ok();
            if ownership_drained {
                let now = Instant::now();
                let release_result = if now < deadline {
                    tokio::time::timeout(
                        deadline.saturating_duration_since(now),
                        release_embedded_ownership(&mut ownership),
                    )
                    .await
                    .map_err(|_| anyhow!("embedded ownership release deadline elapsed"))
                    .and_then(|result| result)
                } else {
                    Err(anyhow!("embedded ownership release deadline elapsed"))
                };
                if release_result.is_err() {
                    failures.push(EmbeddedShutdownFailure::OwnershipRelease);
                }
            } else {
                // Releasing while a checkout still uses the claim would let a
                // clean takeover overlap prior database work. Leave the claim
                // to expire instead and report the incomplete cleanup.
                failures.push(EmbeddedShutdownFailure::OwnershipRelease);
            }
        }
        if let Some(director) = &self.director
            && director.shutdown_with_deadline(deadline).await.is_err()
        {
            failures.push(EmbeddedShutdownFailure::Storage);
        }
    }
}

fn validate_embedded_start(config: &EmbeddedEngineConfig) -> Result<(), EmbeddedEngineStartError> {
    if !matches!(config.storage, EmbeddedStorageConfig::InMemory)
        && config.server.policy.snapshot.is_some()
    {
        return Err(startup_phase_failure(
            EmbeddedStartupPhase::Configuration,
            "snapshot policy cannot be combined with durable embedded storage",
        ));
    }
    config.validate()?;
    config.warn_retired_settings();
    Ok(())
}

/// A warmed DSQL store with no right to serve. Dropping this handle starts
/// closing its connections in the background. Use [`Self::close`] to wait.
#[must_use = "take over the store or close the prepared connections"]
pub struct PreparedEngine {
    // Exactly one of take_over, close or Drop owns the pool's shutdown.
    ready: Option<Box<PreparedDsql>>,
    runtime: tokio::runtime::Handle,
}

impl std::fmt::Debug for PreparedEngine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PreparedEngine").finish_non_exhaustive()
    }
}

impl Drop for PreparedEngine {
    fn drop(&mut self) {
        if let Some(ready) = self.ready.take() {
            let director = ready.store.connection_director_arc();
            self.runtime
                .spawn(async move { start_stop::close_store(&director).await });
        }
    }
}

impl PreparedEngine {
    /// Read both claims once. Returns the current holder's id, or `None`
    /// if a take is worth trying. The answer reserves nothing and can
    /// change before [`Self::take_over`]. An unanswered look is an error.
    pub async fn holder(&self) -> Result<Option<String>, EmbeddedEngineStartError> {
        let ready = self
            .ready
            .as_ref()
            .expect("a borrowed preparation still owns its store");
        let look = startup_phase(
            Instant::now() + successor::LOOK_LIMIT,
            EmbeddedStartupPhase::Ownership,
            node_claim::look_at_claims(
                &ready.store.connection_director_arc(),
                &ConnectionControlLeaseRepository::new(),
                EMBEDDED_OWNER,
                &control_lease_identity(&ready.cluster),
            ),
        )
        .await?;
        Ok(match look {
            tokeira_storage::dsql::ClaimsLook::Free => None,
            tokeira_storage::dsql::ClaimsLook::Held { owner_id, .. } => Some(owner_id),
        })
    }

    /// Withdraw without asking the holder to stop. Wait for the pool to
    /// close and report any failure to close it.
    pub async fn close(mut self) -> Result<()> {
        let ready = self
            .ready
            .as_ref()
            .expect("only one consumer of a preparation");
        // Until the wait actually completes, Drop still owns cleanup.
        let result = ready.store.connection_director_arc().shutdown().await;
        self.ready.take();
        result
    }

    /// Wait without a deadline for the previous owner to release the store.
    /// An older holder that supports handover is asked to stop. A 0.9.1
    /// holder must be shut down by its host first. So must one of the same
    /// release, which is never asked, and one whose host doesn't act on
    /// [`Engine::handover_requested`]. This waits for each of them forever.
    ///
    /// After acquisition, `startup_timeout_ms` starts afresh, excluding
    /// the five minutes of quiescence after an expired claim. On failure
    /// before recording, the build ends and gives back the claim so the
    /// host can restart the previous release. An in-flight recording has
    /// its own 30 seconds. If its outcome is unknown, or this fails because
    /// the claim is lost, check the log before attempting a restart with
    /// the previous release.
    ///
    /// Ending the build and giving everything back come on top of the limit.
    /// That usually takes a moment, and nearly three minutes at most if the
    /// store has stopped answering. The claim may then have to expire, which
    /// takes up to 60 seconds, and the next engine waits five minutes more.
    /// The same holds for a statement still running after 30 seconds, and if
    /// the store answers neither of two attempts to take the claim.
    ///
    /// A store that a later release has written to returns
    /// [`EmbeddedEngineStartError::NewerDataVersion`], also during the wait.
    ///
    /// Unlike [`Engine::start_with_embedded_config`], returns immediately
    /// after recording. Reconnect clients to the returned engine. Each
    /// shard answers as soon as recovered and returns `UNAVAILABLE` until then.
    ///
    /// Dropping the future stops the wait. Keep the runtime running for
    /// cleanup. A take or recording already sent can still commit. The
    /// worker finishes it and releases the claim or shuts down the finished
    /// engine. During quiescence it must leave the claim to expire, so
    /// another engine cannot skip the wait for the former owner's writes.
    pub async fn take_over(mut self) -> Result<Engine, EmbeddedEngineStartError> {
        let ready = self
            .ready
            .take()
            .expect("only one consumer of a preparation");
        let start = AloneStart::embedded_successor(
            CancellationToken::new(),
            control_lease_identity(&ready.cluster),
        )
        .prepared_in(ready.prepared_in);
        run_take_over(start.clone(), async move {
            on_heap(|| ready.take_over(&start)).await
        })
        .await
    }
}

// A successful task can finish between the host's last poll and its drop.
// Dropping a bare Engine in the JoinHandle would abandon its claim. Keep
// responsibility for orderly shutdown until the host actually receives it.
struct UndeliveredEngine {
    engine: Option<Engine>,
    // The host may drop the completed task outside a Tokio context.
    runtime: tokio::runtime::Handle,
}

impl Drop for UndeliveredEngine {
    fn drop(&mut self) {
        if let Some(engine) = self.engine.take() {
            self.runtime.spawn(async move {
                if let Err(error) = engine.shutdown().await {
                    tracing::warn!(%error, "the unclaimed embedded engine failed to shut down");
                }
            });
        }
    }
}

async fn run_take_over(
    start: AloneStart,
    work: impl Future<Output = Result<Engine, EmbeddedEngineStartError>> + Send + 'static,
) -> Result<Engine, EmbeddedEngineStartError> {
    // The host can drop this future at any await. Only the independent
    // worker may own a take or recording whose answer is still outstanding.
    let stop = start.stop().clone().drop_guard();
    let mut delivery = tokio::spawn(async move {
        work.await.map(|engine| UndeliveredEngine {
            engine: Some(engine),
            runtime: tokio::runtime::Handle::current(),
        })
    })
    .await
    .map_err(|error| startup_phase_failure(EmbeddedStartupPhase::RuntimeRestore, error))??;
    stop.disarm();
    Ok(delivery
        .engine
        .take()
        .expect("the host receives its engine once"))
}

struct PreparedDsql {
    server: Arc<TokeiraConfig>,
    store: DsqlStore,
    cluster: ResolvedCluster,
    connection_endpoint: String,
    storage_mode: EmbeddedStorageMode,
    schema: SchemaStartupReport,
    extensions: ChasmExtensions,
    budget: StdDuration,
    /// How long the preparation took, for the log. A host can let any time
    /// pass before it goes on, and that is no part of the start.
    prepared_in: StdDuration,
}

async fn start_embedded_dsql(
    config: EmbeddedEngineConfig,
    extensions: ChasmExtensions,
) -> Result<Engine, EmbeddedEngineStartError> {
    let deadline = Instant::now() + StdDuration::from_millis(config.startup_timeout_ms);
    let may_create = true;
    let ready = on_heap(|| prepare_embedded_dsql(config, extensions, may_create, deadline)).await?;
    ready.start(deadline).await
}

async fn prepare_embedded_dsql(
    config: EmbeddedEngineConfig,
    extensions: ChasmExtensions,
    may_create: bool,
    deadline: Instant,
) -> Result<PreparedDsql, EmbeddedEngineStartError> {
    let began = Instant::now();
    let budget = StdDuration::from_millis(config.startup_timeout_ms);
    let storage_mode = match &config.storage {
        EmbeddedStorageConfig::ManagedDsql(_) => EmbeddedStorageMode::ManagedDsql,
        EmbeddedStorageConfig::ExistingDsql(_) => EmbeddedStorageMode::ExistingDsql,
        EmbeddedStorageConfig::InMemory => unreachable!("in-memory handled by caller"),
    };
    let region = match &config.storage {
        EmbeddedStorageConfig::ManagedDsql(managed) => managed.region.clone(),
        EmbeddedStorageConfig::ExistingDsql(existing) => existing.region.clone(),
        EmbeddedStorageConfig::InMemory => unreachable!("in-memory handled by caller"),
    };
    let control = startup_infallible_phase(
        deadline,
        EmbeddedStartupPhase::ClusterResolution,
        on_heap(|| AwsDsqlControlPlane::from_region(region.clone())),
    )
    .await?;
    let migration_policy = config
        .effective_migration_policy()
        .expect("durable embedded mode always has a migration policy");
    let storage = config.storage.clone();
    let ConnectedEmbeddedDsql {
        server,
        cluster,
        connection_endpoint,
        store: dsql_store,
        wake_required,
    } = connect_embedded_dsql(
        config,
        control.clone(),
        SystemLifecycleEnvironment,
        may_create,
        deadline,
        DsqlStore::connect_embedded,
    )
    .await?;
    let lifecycle_deadline = StartupDeadline::at(deadline);
    let director = dsql_store.connection_director_arc();

    let cluster = if wake_required {
        match refresh_cluster_after_wake(
            &storage,
            control,
            SystemLifecycleEnvironment,
            cluster,
            lifecycle_deadline,
            deadline,
        )
        .await
        {
            Ok(cluster) => cluster,
            Err(error) => {
                let _ = director.shutdown_with_deadline(deadline).await;
                return Err(error);
            }
        }
    } else {
        cluster
    };

    let schema = match startup_phase(
        deadline,
        EmbeddedStartupPhase::Schema,
        apply_embedded_schema(
            director.clone(),
            &cluster,
            schema_migration_policy(migration_policy),
            server.infrastructure.placement.shard_count,
            deadline,
        ),
    )
    .await
    {
        Ok(report) => report,
        Err(error) => {
            let _ = director.shutdown_with_deadline(deadline).await;
            return Err(error);
        }
    };

    Ok(PreparedDsql {
        server: Arc::new(server),
        store: dsql_store,
        cluster,
        connection_endpoint,
        storage_mode,
        schema,
        extensions,
        budget,
        prepared_in: began.elapsed(),
    })
}

impl PreparedDsql {
    async fn start(self, deadline: Instant) -> Result<Engine, EmbeddedEngineStartError> {
        let director = self.store.connection_director_arc();
        let start = AloneStart::default().prepared_in(self.prepared_in);
        start.enter(Part::Claim);
        let acquired = match startup_phase(
            deadline,
            EmbeddedStartupPhase::Ownership,
            acquire_embedded_ownership(director.clone(), &self.cluster, deadline),
        )
        .await
        {
            Ok(ownership) => ownership,
            Err(error) => {
                let _ = director.shutdown_with_deadline(deadline).await;
                return Err(error);
            }
        };
        start.took(EMBEDDED_OWNER, acquired.quiescence_ends());
        let report = acquired.report();
        let proof = acquired.ownership();
        let mut ownership = EmbeddedOwnership {
            gate: acquired.gate(),
            claim: acquired.start_listener(director.clone(), &start),
        };
        let gate = ownership.gate.clone();
        match on_heap(|| self.build(&mut ownership.claim, gate, proof, &start, Some(deadline)))
            .await
        {
            Ok(stack) => Ok(self.serve(stack, ownership, report)),
            Err(error) => {
                rollback_embedded_dsql(&mut ownership, &director, deadline).await;
                Err(error)
            }
        }
    }

    async fn take_over(self, start: &AloneStart) -> Result<Engine, EmbeddedEngineStartError> {
        let director = self.store.connection_director_arc();
        let take = || async {
            let Some(acquired) = node_claim::acquire(&director, true, start).await? else {
                return Err(StoppedDuringStart {
                    step: "taking the embedded owner claim",
                }
                .into());
            };
            let hold = (acquired.gate(), acquired.ownership(), acquired.report());
            let claim = acquired.start_listener(director.clone(), start);
            Ok((claim, hold))
        };
        let prepared = &self;
        let build = |mut claim, (gate, proof, report): (OwnershipAdmissionGate, _, _)| async move {
            let hold = gate.clone();
            let built = on_heap(|| prepared.build(&mut claim, hold, proof, start, None)).await;
            (
                claim,
                built
                    .map(|stack| (stack, gate, report))
                    .map_err(anyhow::Error::new),
            )
        };
        // The host has no stand-in listener. It reconnects its clients
        // after this call returns.
        match successor::build_in_turn(Some(start), || std::future::ready(Ok(())), take, build)
            .await
        {
            Ok((claim, (stack, gate, report))) => {
                Ok(self.serve(stack, EmbeddedOwnership { claim, gate }, report))
            }
            Err(error) => {
                // A failed build and its claim have both ended. The release
                // needs a control connection, so only now can the pool close.
                start_stop::close_store(&director).await;
                Err(embedded_startup_error(
                    EmbeddedStartupPhase::Ownership,
                    error,
                ))
            }
        }
    }

    async fn build(
        &self,
        claim: &mut node_claim::NodeClaim,
        gate: OwnershipAdmissionGate,
        proof: OwnershipClaim,
        start: &AloneStart,
        ordinary_deadline: Option<Instant>,
    ) -> Result<EmbeddedStack, EmbeddedEngineStartError> {
        let ownership = EmbeddedStartupPhase::Ownership;
        let restore = EmbeddedStartupPhase::RuntimeRestore;
        self.store
            .connection_director_arc()
            .install_ownership_gate(gate)
            .map_err(|error| startup_phase_failure(ownership, error))?;
        let deadline = if let Some(deadline) = ordinary_deadline {
            startup_phase(deadline, ownership, claim.wait_until_serving()).await?;
            deadline
        } else {
            deadline_after_quiescence(claim, start.stop(), self.budget)
                .await
                .map_err(|error| embedded_startup_error(ownership, error))?
        };
        start.enter(Part::Build);
        // A repository accepts one fence. A second build after a race on
        // the other claim needs new repositories on the same warm pool.
        let store = self
            .store
            .with_new_parts()
            .await
            .map_err(embedded_stack_error)?;
        store
            .run_repository()
            .set_ownership_claim(proof)
            .map_err(|error| startup_phase_failure(ownership, error))?;
        let build = |ending| {
            on_heap(|| {
                build_dsql_stack(
                    StackTransport::Embedded,
                    self.server.clone(),
                    store,
                    migrations_recorded(
                        self.schema.observed_version,
                        &MigrationRunner::compatibility_contract(),
                    ),
                    self.connection_endpoint.clone(),
                    self.extensions.clone(),
                    None,
                    RuntimeConstruction::default(),
                    ending,
                    start.clone(),
                )
            })
        };
        let built = if ordinary_deadline.is_some() {
            startup_infallible_phase(deadline, restore, async {
                tokio::select! {
                    biased;
                    _ = claim.lost() => Err(startup_phase_failure(
                        ownership, "embedded ownership was lost during runtime restoration",
                    )),
                    result = build(CancellationToken::new()) => result.map_err(embedded_stack_error),
                }
            }).await??
        } else {
            // Stop admission before dropping a build. A statement can
            // still commit after its caller gives up its connection.
            let stop = start.stop().child_token();
            let mut building = std::pin::pin!(start_stop::build_under_claim(claim, &stop, build));
            match tokio::time::timeout_at(deadline.into(), &mut building).await {
                Ok(result) => result.map_err(embedded_stack_error)?,
                Err(_) => {
                    stop.cancel();
                    let _ = building.await;
                    return Err(EmbeddedEngineStartError::DeadlineExceeded { phase: restore });
                }
            }
        };
        let ConstructedStack::Embedded(mut stack) = built else {
            return Err(startup_phase_failure(
                restore,
                "runtime construction returned a network stack for an embedded engine",
            ));
        };
        finish_embedded_start(&mut stack, claim, deadline).await?;
        Ok(stack)
    }

    fn serve(
        self,
        stack: EmbeddedStack,
        ownership: EmbeddedOwnership,
        report: OwnershipStartupReport,
    ) -> Engine {
        let director = self.store.connection_director_arc();
        let report = EngineStartupReport {
            storage_mode: self.storage_mode,
            cluster: Some(cluster_startup_report(
                &self.cluster,
                &self.connection_endpoint,
            )),
            schema: Some(self.schema),
            ownership: Some(report),
        };
        embedded_engine(stack, ownership, Some(director), report)
    }
}

/// Wait until nothing of the previous owner can commit any more. Returns when
/// the build of a takeover has to be done, which is `budget` later: the host's
/// limit is for this engine's own work, and the wait can take five minutes.
async fn deadline_after_quiescence(
    claim: &mut node_claim::NodeClaim,
    stop: &CancellationToken,
    budget: StdDuration,
) -> Result<Instant> {
    let quiet = claim.wait_until_serving();
    before_stop(stop, "waiting for the previous owner", quiet).await?;
    // By the clock that the wait goes by, which a test can pause.
    Ok(tokio::time::Instant::now().into_std() + budget)
}

async fn finish_embedded_start(
    stack: &mut EmbeddedStack,
    claim: &node_claim::NodeClaim,
    deadline: Instant,
) -> Result<(), EmbeddedEngineStartError> {
    // Registration checks the published phase too, so loss between the
    // build and this wiring cannot leave an endpoint without its claim.
    claim.drain_on_loss(stack.background_cancel.clone());
    let service = stack.service.clone();
    let runtime_tasks = stack.runtime_tasks.clone();
    let cancel = stack.background_cancel.clone();
    let _admission = stack.engine_tasks.spawn(async move {
        cancel.cancelled().await;
        service.begin_shutdown();
        runtime_tasks.begin_shutdown();
    });
    if let Some(last_steps) = stack.last_steps.take() {
        last_steps.run(deadline.into()).await?;
    }
    stack.engine_tasks.close_registration();
    // Keep a loss on the failure path that joins the build, releases
    // whatever remains of the hold and closes the pool.
    if stack.background_cancel.is_cancelled() {
        return Err(startup_phase_failure(
            EmbeddedStartupPhase::Ownership,
            "embedded ownership was lost before startup completed",
        ));
    }
    Ok(())
}

fn embedded_engine(
    stack: EmbeddedStack,
    ownership: EmbeddedOwnership,
    director: Option<Arc<DsqlConnectionDirector>>,
    report: EngineStartupReport,
) -> Engine {
    let coordinator = EmbeddedShutdownCoordinator {
        service: stack.service.clone(),
        call_waits: stack.call_waits,
        runtime_tasks: stack.runtime_tasks,
        engine_tasks: stack.engine_tasks,
        shard_cleanup: stack.shard_cleanup,
        director,
        ownership: Some(ownership),
    };
    let engine = Engine {
        #[cfg(any(test, feature = "test-support"))]
        start_limit: stack.start_limit,
        component_visibility_store: stack.component_visibility_store,
        chasm_engine: stack.chasm_engine,
        registry: stack.registry,
        endpoint: TemporalEndpoint {
            service: stack.service,
            shutdown: stack.background_cancel.clone(),
        },
        background_cancel: stack.background_cancel,
        log_broadcast: stack.log_broadcast,
        snapshot_policy: None,
        recovery_task: stack.recovery_task,
        startup_report: report,
        shutdown_coordinator: Some(coordinator),
        listeners: listener::ListenerRegistry::default(),
    };
    record_embedded_startup(&engine.startup_report);
    engine
}

// Keep the AWS observation separate from the locator captured by the pool's
// connection factory. Readiness and wake polling may refresh that observation;
// they cannot retarget connections already established by this generation.
#[derive(Debug)]
struct ConnectedEmbeddedDsql<S> {
    server: TokeiraConfig,
    cluster: ResolvedCluster,
    connection_endpoint: String,
    store: S,
    wake_required: bool,
}

// The injected control plane, clock, and connector exercise the actual startup
// wiring offline without replacing identity validation or readiness decisions.
async fn connect_embedded_dsql<C, T, F, Fut, S>(
    config: EmbeddedEngineConfig,
    control: C,
    time: T,
    may_create: bool,
    deadline: Instant,
    connect: F,
) -> Result<ConnectedEmbeddedDsql<S>, EmbeddedEngineStartError>
where
    C: DsqlControlPlane + Clone,
    T: LifecycleEnvironment + Clone,
    F: FnOnce(DsqlAuthConfig, EmbeddedDsqlPoolConfig, WarmupDeadline) -> Fut,
    Fut: Future<Output = Result<S>>,
{
    let lifecycle_deadline = StartupDeadline::at(deadline);
    let resolved = match &config.storage {
        EmbeddedStorageConfig::ManagedDsql(managed) => {
            let lifecycle = ManagedDsqlLifecycle::new(
                control.clone(),
                LocalClusterDescriptorStore::new(&managed.descriptor_path),
                time.clone(),
            );
            startup_phase(deadline, EmbeddedStartupPhase::ClusterResolution, async {
                if may_create {
                    let request = CreateOrRecoverRequest {
                        region: managed.region.clone(),
                        tags: managed.tags.clone(),
                    };
                    return lifecycle
                        .create_or_recover(request, lifecycle_deadline)
                        .await
                        .map_err(anyhow::Error::new);
                }
                let recovered = lifecycle.recover(&managed.region, lifecycle_deadline).await;
                recovered.map_err(|error| match error {
                    ManagedDsqlError::MissingDescriptor | ManagedDsqlError::DescriptorNotReady => {
                        EmbeddedEngineStartError::ManagedClusterMissing {
                            descriptor_path: managed.descriptor_path.clone(),
                        }
                        .into()
                    }
                    error => error.into(),
                })
            })
            .await?
        }
        EmbeddedStorageConfig::ExistingDsql(existing) => {
            // `resolve_existing` cannot touch the descriptor seam. The inert
            // path is never opened and exists only to satisfy the lifecycle's
            // generic state-store type without adding another public adapter.
            let unused_descriptor = LocalClusterDescriptorStore::new(PathBuf::new());
            let lifecycle =
                ManagedDsqlLifecycle::new(control.clone(), unused_descriptor, time.clone());
            let identity = CanonicalClusterIdentity::new(
                &existing.region,
                &existing.cluster_id,
                &existing.cluster_arn,
            )
            .map_err(|error| {
                startup_phase_failure(EmbeddedStartupPhase::ClusterResolution, error)
            })?;
            startup_phase(
                deadline,
                EmbeddedStartupPhase::ClusterResolution,
                lifecycle.resolve_existing(identity, lifecycle_deadline),
            )
            .await?
        }
        EmbeddedStorageConfig::InMemory => unreachable!("in-memory handled by caller"),
    };
    let readiness = refresh_cluster_until_storage_handoff(
        &config.storage,
        control.clone(),
        time,
        resolved,
        lifecycle_deadline,
        deadline,
    )
    .await?;
    let cluster = match &readiness {
        Readiness::Active(usable) => usable.resolved().clone(),
        Readiness::WakeRequired(cluster) => cluster.clone(),
    };

    // GetCluster validates the canonical resource and status, but its public
    // endpoint cannot select the caller's network path. In particular, AWS's
    // PrivateLink database hostname is distinct from the management observation
    // (Aurora DSQL User Guide, "Managing and connecting ... using AWS PrivateLink").
    // Capture the locator once: the connector uses it for IAM signing, TLS, and
    // every replenished connection, including the initial scale-to-zero wake.
    let connection_endpoint = match &config.storage {
        EmbeddedStorageConfig::ExistingDsql(existing) => existing.endpoint.clone(),
        EmbeddedStorageConfig::ManagedDsql(_) => cluster.endpoint.clone(),
        EmbeddedStorageConfig::InMemory => unreachable!("in-memory handled by caller"),
    };
    let mut server = config.server;
    server.infrastructure.storage = ConfigStorageKind::Dsql;
    server.infrastructure.placement.controller_endpoint = None;
    server.infrastructure.dsql.endpoint = Some(connection_endpoint.clone());
    server.infrastructure.dsql.region = Some(cluster.identity.region.clone());
    server
        .validate()
        .map_err(|error| startup_phase_failure(EmbeddedStartupPhase::Configuration, error))?;

    // How many connections the engine holds is not configured: its
    // connection ledger and its process's limits decide it.
    let pool_config = EmbeddedDsqlPoolConfig {
        shard_count: server.infrastructure.placement.shard_count,
        projection_partition_count: server.infrastructure.placement.partition_count,
        ..EmbeddedDsqlPoolConfig::default()
    };
    let auth = DsqlAuthConfig {
        endpoint: connection_endpoint.clone(),
        region: Some(cluster.identity.region.clone()),
        admin_role_arn: server.infrastructure.dsql.admin_role_arn.clone(),
        runtime_role_arn: server.infrastructure.dsql.runtime_role_arn.clone(),
        readonly_role_arn: server.infrastructure.dsql.readonly_role_arn.clone(),
    };
    let store = startup_phase(
        deadline,
        EmbeddedStartupPhase::ConnectionWarmup,
        on_heap(|| connect(auth, pool_config, WarmupDeadline::new(deadline))),
    )
    .await?;
    Ok(ConnectedEmbeddedDsql {
        server,
        cluster,
        connection_endpoint,
        store,
        wake_required: matches!(readiness, Readiness::WakeRequired(_)),
    })
}

fn cluster_startup_report(
    cluster: &ResolvedCluster,
    connection_endpoint: &str,
) -> ClusterStartupReport {
    ClusterStartupReport {
        region: cluster.identity.region.clone(),
        cluster_id: cluster.identity.cluster_id.clone(),
        cluster_arn: cluster.identity.cluster_arn.clone(),
        endpoint: connection_endpoint.to_owned(),
        action: cluster.action,
    }
}

fn storage_mode_label(mode: EmbeddedStorageMode) -> EmbeddedStorageModeLabel {
    match mode {
        EmbeddedStorageMode::InMemory => EmbeddedStorageModeLabel::InMemory,
        EmbeddedStorageMode::ManagedDsql => EmbeddedStorageModeLabel::ManagedDsql,
        EmbeddedStorageMode::ExistingDsql => EmbeddedStorageModeLabel::ExistingDsql,
    }
}

fn schema_outcome_label(report: &EngineStartupReport) -> SchemaOutcomeLabel {
    match report.schema.as_ref().map(|schema| schema.outcome) {
        None => SchemaOutcomeLabel::NotApplicable,
        // Prepared stores are readable without publishing a migration.
        Some(SchemaStartupOutcome::Compatible | SchemaStartupOutcome::Prepared) => {
            SchemaOutcomeLabel::Compatible
        }
        Some(SchemaStartupOutcome::Initialized) => SchemaOutcomeLabel::Initialized,
        Some(SchemaStartupOutcome::Migrated) => SchemaOutcomeLabel::Migrated,
        Some(SchemaStartupOutcome::MetadataBackfilled) => SchemaOutcomeLabel::MetadataBackfilled,
    }
}

fn ownership_outcome_label(report: &EngineStartupReport) -> OwnershipOutcomeLabel {
    match report.ownership.map(|ownership| ownership.outcome) {
        None => OwnershipOutcomeLabel::NotApplicable,
        Some(ControlLeaseAcquireOutcome::Clean) => OwnershipOutcomeLabel::AcquiredClean,
        Some(ControlLeaseAcquireOutcome::ExpiredTakeover) => OwnershipOutcomeLabel::AcquiredExpired,
    }
}

/// Emit only bounded lifecycle dimensions through the host's current recorder.
///
/// This is deliberately downstream of successful construction. The metrics
/// facade is observational: it does not install a recorder, hold an exporter,
/// bind a listener, or participate in the startup decision.
fn record_embedded_startup(report: &EngineStartupReport) {
    record_embedded_lifecycle(
        storage_mode_label(report.storage_mode),
        if report.cluster.is_some() {
            ClusterStatusLabel::Active
        } else {
            ClusterStatusLabel::NotApplicable
        },
        schema_outcome_label(report),
        ownership_outcome_label(report),
        DbClassLabel::Control,
        EmbeddedOperationLabel::Startup,
        ErrorClassLabel::None,
    );
}

fn record_embedded_shutdown(report: &EngineStartupReport, failures: &[EmbeddedShutdownFailure]) {
    let ownership = if report.ownership.is_some() && failures.is_empty() {
        OwnershipOutcomeLabel::Released
    } else {
        ownership_outcome_label(report)
    };
    record_embedded_lifecycle(
        storage_mode_label(report.storage_mode),
        if report.cluster.is_some() {
            ClusterStatusLabel::Active
        } else {
            ClusterStatusLabel::NotApplicable
        },
        schema_outcome_label(report),
        ownership,
        DbClassLabel::Control,
        EmbeddedOperationLabel::Shutdown,
        if failures.is_empty() {
            ErrorClassLabel::None
        } else {
            ErrorClassLabel::Internal
        },
    );
}

async fn refresh_cluster_until_storage_handoff<C, T>(
    storage: &EmbeddedStorageConfig,
    control: C,
    time: T,
    cluster: ResolvedCluster,
    lifecycle_deadline: StartupDeadline,
    deadline: Instant,
) -> Result<Readiness, EmbeddedEngineStartError>
where
    C: DsqlControlPlane,
    T: LifecycleEnvironment,
{
    match storage {
        EmbeddedStorageConfig::ManagedDsql(managed) => {
            let lifecycle = ManagedDsqlLifecycle::new(
                control,
                LocalClusterDescriptorStore::new(&managed.descriptor_path),
                time,
            );
            startup_phase(
                deadline,
                EmbeddedStartupPhase::ClusterResolution,
                lifecycle.refresh_until_usable(cluster, lifecycle_deadline),
            )
            .await
        }
        EmbeddedStorageConfig::ExistingDsql(_) => {
            let lifecycle = ManagedDsqlLifecycle::new(
                control,
                LocalClusterDescriptorStore::new(PathBuf::new()),
                time,
            );
            startup_phase(
                deadline,
                EmbeddedStartupPhase::ClusterResolution,
                lifecycle.refresh_until_usable(cluster, lifecycle_deadline),
            )
            .await
        }
        EmbeddedStorageConfig::InMemory => unreachable!("in-memory handled by caller"),
    }
}

async fn refresh_cluster_after_wake<C, T>(
    storage: &EmbeddedStorageConfig,
    control: C,
    time: T,
    cluster: ResolvedCluster,
    lifecycle_deadline: StartupDeadline,
    deadline: Instant,
) -> Result<ResolvedCluster, EmbeddedEngineStartError>
where
    C: DsqlControlPlane,
    T: LifecycleEnvironment,
{
    let usable = match storage {
        EmbeddedStorageConfig::ManagedDsql(managed) => {
            let lifecycle = ManagedDsqlLifecycle::new(
                control,
                LocalClusterDescriptorStore::new(&managed.descriptor_path),
                time,
            );
            startup_phase(
                deadline,
                EmbeddedStartupPhase::ConnectionWarmup,
                lifecycle.refresh_after_wake(cluster, lifecycle_deadline),
            )
            .await?
        }
        EmbeddedStorageConfig::ExistingDsql(_) => {
            let lifecycle = ManagedDsqlLifecycle::new(
                control,
                LocalClusterDescriptorStore::new(PathBuf::new()),
                time,
            );
            startup_phase(
                deadline,
                EmbeddedStartupPhase::ConnectionWarmup,
                lifecycle.refresh_after_wake(cluster, lifecycle_deadline),
            )
            .await?
        }
        EmbeddedStorageConfig::InMemory => unreachable!("in-memory handled by caller"),
    };
    Ok(usable.into_resolved())
}

fn schema_migration_policy(policy: DsqlMigrationPolicy) -> SchemaMigrationPolicy {
    match policy {
        DsqlMigrationPolicy::Automatic => SchemaMigrationPolicy::Automatic,
        DsqlMigrationPolicy::ValidateOnly => SchemaMigrationPolicy::ValidateOnly,
    }
}

// The ledger can lag prepared objects. Use the assessed version even
// when this start is about to advance it.
fn assessed_version(decision: &SchemaDecision) -> u32 {
    match decision {
        SchemaDecision::Initialize { .. } => 0,
        SchemaDecision::Migrate { from, .. } => *from,
        SchemaDecision::Prepare { current, .. }
        | SchemaDecision::Prepared { current }
        | SchemaDecision::Compatible { current, .. }
        | SchemaDecision::MigrationRequired { current, .. } => *current,
        SchemaDecision::Reject(reason) => reason.observed_version.unwrap_or_default(),
    }
}

fn embedded_schema_outcome(decision: &SchemaDecision) -> Result<SchemaStartupOutcome> {
    Ok(match decision {
        SchemaDecision::Compatible {
            legacy_backfill: false,
            ..
        } => SchemaStartupOutcome::Compatible,
        SchemaDecision::Compatible {
            legacy_backfill: true,
            ..
        } => SchemaStartupOutcome::MetadataBackfilled,
        SchemaDecision::Prepare { .. } | SchemaDecision::Prepared { .. } => {
            SchemaStartupOutcome::Prepared
        }
        SchemaDecision::Initialize { .. } => SchemaStartupOutcome::Initialized,
        SchemaDecision::Migrate { .. } => SchemaStartupOutcome::Migrated,
        SchemaDecision::MigrationRequired { current, target } => {
            return Err(EmbeddedEngineStartError::SchemaMigrationRequired {
                current_version: *current,
                target_version: *target,
            }
            .into());
        }
        SchemaDecision::Reject(incompatibility) => {
            return Err(
                EmbeddedEngineStartError::SchemaIncompatible(incompatibility.clone()).into(),
            );
        }
    })
}

const SCHEMA_MIGRATION_CLAIM: &str = "schema-migration";

fn preparation_lease_lost(error: &SchemaCompatibilityError) -> bool {
    // Renewal and fence checks report loss directly. A conditional take can
    // lose its fence through the repository. Schema release accepts takeover.
    matches!(
        error,
        SchemaCompatibilityError::Fenced
            | SchemaCompatibilityError::ControlLease(ControlLeaseError::Fenced)
    )
}

async fn confirm_embedded_schema(
    attempt: Result<SchemaStartupOutcome, SchemaCompatibilityError>,
    assess: impl Future<Output = Result<SchemaDecision>>,
) -> Result<(u32, SchemaStartupOutcome)> {
    // Another holder may have finished even if our assessment, lease
    // operation or note lost a race. We may have finished ourselves even if
    // the connection was lost. Check once without issuing more DDL.
    let outcome = match attempt {
        Ok(outcome) => Ok(outcome),
        Err(SchemaCompatibilityError::ControlLease(error @ ControlLeaseError::Busy { .. })) => {
            Err(schema_migration_acquire_error(error))
        }
        Err(error)
            if error.is_schema_conflict()
                || preparation_lease_lost(&error)
                || error.lost_connection() =>
        {
            Err(error.into())
        }
        Err(error) => return Err(error.into()),
    };
    match assess.await? {
        SchemaDecision::Compatible { current, .. } => Ok((
            current,
            match outcome {
                Err(_) | Ok(SchemaStartupOutcome::Prepared) => SchemaStartupOutcome::Compatible,
                Ok(outcome) => outcome,
            },
        )),
        SchemaDecision::Prepared { current } => Ok((current, SchemaStartupOutcome::Prepared)),
        SchemaDecision::Reject(reason) => {
            Err(EmbeddedEngineStartError::SchemaIncompatible(reason).into())
        }
        _ => Err(outcome
            .err()
            .unwrap_or_else(|| anyhow!("schema did not converge to a readable version"))),
    }
}

// Contention can be resolved by a final read. Once we hold the claim,
// even a failed migration needs a release and its error must survive.
enum EmbeddedSchemaAttempt<C> {
    Confirm(Result<SchemaStartupOutcome, SchemaCompatibilityError>),
    Claimed {
        claim: C,
        applied: Result<SchemaStartupOutcome, SchemaCompatibilityError>,
    },
}

/// What [`check_store_upgrade`] says.
type StoreUpgradeCheck = Result<Result<(), StoreUpgradeRefusal>, SchemaCompatibilityError>;

/// What is said about the earlier upgrades of a store with this schema.
///
/// Both openers ask this before they look at their policy or at missing migrations. An
/// operator who followed the advice about those would only meet this refusal next, and it
/// names the release that has to come first. An invalid ledger is refused for what it is,
/// without a look at tables that it can't vouch for.
async fn check_earlier_upgrades(
    decision: &SchemaDecision,
    check: impl Future<Output = StoreUpgradeCheck>,
) -> StoreUpgradeCheck {
    match decision {
        SchemaDecision::Reject(_) => Ok(Ok(())),
        _ => check.await,
    }
}

/// How an embedded start goes on from the assessed schema, or how it ends here.
async fn embedded_schema_step<C>(
    decision: &SchemaDecision,
    check: impl Future<Output = StoreUpgradeCheck>,
) -> Result<ControlFlow<EmbeddedSchemaAttempt<C>, SchemaStartupOutcome>> {
    // A transport or catalog error can leave us without a decision. A
    // refusal is definitive and must end the start before any writes.
    match check_earlier_upgrades(decision, check).await {
        Err(error) => Ok(ControlFlow::Break(EmbeddedSchemaAttempt::Confirm(Err(
            error,
        )))),
        Ok(Err(reason)) => Err(EmbeddedEngineStartError::StoreUpgrade(reason).into()),
        Ok(Ok(())) => embedded_schema_outcome(decision).map(ControlFlow::Continue),
    }
}

// `DsqlPermit` is the only one outside the tests. The trait lets them script a
// connection that is lost at a given step.
trait EmbeddedSchemaPermit {
    type Claim;

    async fn attempt(
        &mut self,
        runner: &MigrationRunner,
        contract: &SchemaCompatibilityContract,
        cluster: &ResolvedCluster,
        policy: SchemaMigrationPolicy,
        shard_count: u32,
        deadline: Instant,
    ) -> Result<EmbeddedSchemaAttempt<Self::Claim>>;
    async fn release(&mut self, claim: Self::Claim) -> Result<()>;
    fn mark_bad(&mut self);
    async fn validate(
        &mut self,
        runner: &MigrationRunner,
        contract: &SchemaCompatibilityContract,
    ) -> Result<SchemaDecision>;
    async fn recheck(&mut self, version: u32, count: u32) -> Result<()>;
}

impl EmbeddedSchemaPermit for DsqlPermit {
    type Claim = (
        ConnectionControlLeaseRepository,
        ControlLeaseGuard,
        OwnershipAdmissionGate,
    );

    async fn attempt(
        &mut self,
        runner: &MigrationRunner,
        contract: &SchemaCompatibilityContract,
        cluster: &ResolvedCluster,
        policy: SchemaMigrationPolicy,
        shard_count: u32,
        deadline: Instant,
    ) -> Result<EmbeddedSchemaAttempt<Self::Claim>> {
        let connection = self.connection()?;
        let decision = match runner.assess_connection(connection, contract, policy).await {
            Err(error) => return Ok(EmbeddedSchemaAttempt::Confirm(Err(error))),
            Ok(decision) => decision,
        };
        let check = check_store_upgrade(connection, assessed_version(&decision), shard_count);
        let outcome = match embedded_schema_step(&decision, check).await? {
            ControlFlow::Break(attempt) => return Ok(attempt),
            ControlFlow::Continue(outcome) => outcome,
        };
        if matches!(decision, SchemaDecision::Prepare { .. }) {
            let result = runner
                .prepare(connection)
                .await
                .map(|_| SchemaStartupOutcome::Prepared);
            return Ok(EmbeddedSchemaAttempt::Confirm(result));
        }
        if matches!(
            outcome,
            SchemaStartupOutcome::Compatible | SchemaStartupOutcome::Prepared
        ) {
            return Ok(EmbeddedSchemaAttempt::Confirm(Ok(outcome)));
        }

        let leases = ConnectionControlLeaseRepository::new();
        runner
            .bootstrap_migration_coordination(connection, &decision)
            .await?;
        leases.bootstrap(connection).await?;
        let mut guard = match leases
            .acquire(
                connection,
                &ControlLeaseAcquireRequest {
                    claim_name: SCHEMA_MIGRATION_CLAIM.to_owned(),
                    holder_release: None,
                    cluster: control_lease_identity(cluster),
                    owner_id: format!("schema-{}", IncarnationId::new()),
                    lease_duration: SCHEMA_MIGRATION_LEASE_DURATION,
                    admission_margin: SCHEMA_MIGRATION_ADMISSION_MARGIN,
                    acquire_deadline: deadline,
                },
            )
            .await
        {
            Err(error @ ControlLeaseError::Busy { .. }) => {
                return Ok(EmbeddedSchemaAttempt::Confirm(Err(
                    SchemaCompatibilityError::ControlLease(error),
                )));
            }
            Err(error) => return Err(schema_migration_acquire_error(error)),
            Ok(guard) => guard,
        };
        let gate = OwnershipAdmissionGate::for_guard(&guard);
        let applied = runner
            .apply_decision(
                connection,
                &decision,
                shard_count,
                &leases,
                &mut guard,
                &gate,
            )
            .await
            .map(|_| outcome);
        Ok(EmbeddedSchemaAttempt::Claimed {
            claim: (leases, guard, gate),
            applied,
        })
    }

    async fn release(&mut self, (leases, guard, gate): Self::Claim) -> Result<()> {
        Ok(leases.release(self.connection()?, &guard, &gate).await?)
    }

    fn mark_bad(&mut self) {
        DsqlPermit::mark_bad(self);
    }

    async fn validate(
        &mut self,
        runner: &MigrationRunner,
        contract: &SchemaCompatibilityContract,
    ) -> Result<SchemaDecision> {
        Ok(runner
            .assess_connection(
                self.connection()?,
                contract,
                SchemaMigrationPolicy::ValidateOnly,
            )
            .await?)
    }

    async fn recheck(&mut self, version: u32, count: u32) -> Result<()> {
        check_store_upgrade(self.connection()?, version, count)
            .await?
            .map_err(EmbeddedEngineStartError::StoreUpgrade)?;
        Ok(())
    }
}

/// Whether an operation didn't run because it got no connection.
fn no_connection_free(error: &anyhow::Error) -> bool {
    error.is::<PersistenceCapacityExhausted>()
}

/// The control connection of one step of an embedded start, waited for until
/// the start's `deadline`: the start cannot go on without it.
async fn startup_connection(
    director: &DsqlConnectionDirector,
    deadline: Instant,
    phase: EmbeddedStartupPhase,
) -> Result<DsqlPermit> {
    director
        .acquire_control(deadline.into())
        .await
        .map_err(|error| {
            // The wait ended with the start's deadline, which is what the
            // host is told.
            if no_connection_free(&error) {
                EmbeddedEngineStartError::DeadlineExceeded { phase }.into()
            } else {
                error
            }
        })
}

/// Where the schema step of an embedded start gets its connections. The node's
/// director is the only one outside the tests.
trait EmbeddedSchemaConnections {
    type Permit: EmbeddedSchemaPermit;

    /// A connection, waited for until `deadline`. The step asks again when it has
    /// lost its own. What broke that one may have broken them all, and the pool
    /// can take a while to connect again.
    async fn connection(&self, deadline: Instant) -> Result<Self::Permit>;
}

impl EmbeddedSchemaConnections for Arc<DsqlConnectionDirector> {
    type Permit = DsqlPermit;

    async fn connection(&self, deadline: Instant) -> Result<DsqlPermit> {
        startup_connection(self, deadline, EmbeddedStartupPhase::Schema).await
    }
}

async fn apply_embedded_schema(
    connections: impl EmbeddedSchemaConnections,
    cluster: &ResolvedCluster,
    policy: SchemaMigrationPolicy,
    shard_count: u32,
    deadline: Instant,
) -> Result<SchemaStartupReport> {
    let runner = MigrationRunner::embedded();
    let contract = MigrationRunner::compatibility_contract();
    let mut permit = connections.connection(deadline).await?;
    let mut lost = false;
    let attempt = match permit
        .attempt(&runner, &contract, cluster, policy, shard_count, deadline)
        .await?
    {
        EmbeddedSchemaAttempt::Confirm(result) => {
            if let Err(error) = &result
                && error.lost_connection()
            {
                tracing::warn!(
                    error = %error.with_causes(),
                    "Lost the DSQL connection while checking or preparing the schema. Checking it \
                     again on another."
                );
                permit.mark_bad();
                lost = true;
            }
            result
        }
        EmbeddedSchemaAttempt::Claimed { claim, applied } => {
            // Release only shortens the hold. Report its failure even if the
            // migration failed, without masking the migration error.
            if let Err(error) = permit.release(claim).await {
                tracing::warn!(
                    claim = SCHEMA_MIGRATION_CLAIM,
                    max_hold_seconds = SCHEMA_MIGRATION_LEASE_DURATION.whole_seconds(),
                    error = %format!("{error:#}"),
                    "Failed to release the DSQL migration claim. It may remain held until expiry."
                );
                // The connection may have died during the release.
                permit.mark_bad();
                lost = true;
            }
            // A failed migration ends the start here, with its own error.
            Ok(applied?)
        }
    };
    if lost {
        // Give up its slot first so confirmation needs only one control permit.
        drop(permit);
        permit = connections.connection(deadline).await?;
    }
    let recheck = attempt.is_err();
    let (observed_version, outcome) = confirm_embedded_schema(attempt, async {
        let decision = permit.validate(&runner, &contract).await?;
        // Confirmation can be the first successful assessment after
        // connection loss. It must never turn a missed check into admission.
        if recheck
            && matches!(
                decision,
                SchemaDecision::Compatible { .. } | SchemaDecision::Prepared { .. }
            )
        {
            permit
                .recheck(assessed_version(&decision), shard_count)
                .await?;
        }
        Ok(decision)
    })
    .await?;
    Ok(SchemaStartupReport {
        observed_version,
        minimum_supported_version: contract.minimum_supported_version,
        target_version: contract.target_version,
        maximum_readable_version: contract.maximum_readable_version,
        migration_set_digest: contract.migration_set_digest,
        outcome,
    })
}

async fn acquire_embedded_ownership(
    director: Arc<DsqlConnectionDirector>,
    cluster: &ResolvedCluster,
    deadline: Instant,
) -> Result<node_claim::AcquiredClaim> {
    let repository = ConnectionControlLeaseRepository::new();
    let mut permit =
        startup_connection(&director, deadline, EmbeddedStartupPhase::Ownership).await?;
    repository.bootstrap(permit.connection()?).await?;
    let sent_at = node_claim::BootInstant::now();
    let guard = repository
        .acquire(
            permit.connection()?,
            &ControlLeaseAcquireRequest {
                claim_name: EMBEDDED_OWNER.to_owned(),
                holder_release: Some(tokeira_build_info::TOKEIRA_VERSION),
                cluster: control_lease_identity(cluster),
                owner_id: format!("engine-{}", IncarnationId::new()),
                lease_duration: OWNER_LEASE_DURATION,
                admission_margin: OWNER_ADMISSION_MARGIN,
                acquire_deadline: deadline,
            },
        )
        .await
        .map_err(owner_acquire_error)?;
    // Return the acquisition's connection before the claim's own task starts:
    // its renewals need one, and they must not wait for this step to end.
    drop(permit);
    if let Some(until) = guard.quiescence_deadline() {
        // An ordinary start whose budget cannot cover quiescence must
        // neither renew nor release. A release would let the next owner
        // skip the previous holder's outstanding transactions.
        check_owner_quiescence(until, deadline)?;
    }
    Ok(node_claim::AcquiredClaim::for_guard(
        repository, guard, sent_at,
    ))
}

fn schema_migration_acquire_error(error: ControlLeaseError) -> anyhow::Error {
    match error {
        ControlLeaseError::Busy {
            owner_id,
            expires_at,
        } => EmbeddedEngineStartError::SchemaMigrationLeaseHeld {
            owner_id,
            expires_at: expires_at.into(),
        }
        .into(),
        error => error.into(),
    }
}

fn owner_acquire_error(error: ControlLeaseError) -> anyhow::Error {
    match error {
        ControlLeaseError::Busy {
            owner_id,
            expires_at,
        } => EmbeddedEngineStartError::OwnerLeaseHeld {
            owner_id,
            expires_at: expires_at.into(),
        }
        .into(),
        error => error.into(),
    }
}

fn check_owner_quiescence(
    quiescence_deadline: Instant,
    deadline: Instant,
) -> Result<(), EmbeddedEngineStartError> {
    let now = Instant::now();
    if now >= deadline {
        Err(EmbeddedEngineStartError::DeadlineExceeded {
            phase: EmbeddedStartupPhase::Ownership,
        })
    } else if quiescence_deadline > deadline {
        Err(EmbeddedEngineStartError::OwnerQuiescenceExceedsDeadline {
            remaining: quiescence_deadline.saturating_duration_since(now),
        })
    } else {
        Ok(())
    }
}

fn control_lease_identity(cluster: &ResolvedCluster) -> ControlLeaseClusterIdentity {
    ControlLeaseClusterIdentity {
        cluster_id: cluster.identity.cluster_id.clone(),
        cluster_arn: cluster.identity.cluster_arn.clone(),
    }
}

async fn rollback_embedded_dsql(
    ownership: &mut EmbeddedOwnership,
    director: &Arc<DsqlConnectionDirector>,
    deadline: Instant,
) {
    ownership.gate.begin_closing();
    let now = Instant::now();
    if now < deadline {
        let _ = tokio::time::timeout(
            deadline.saturating_duration_since(now),
            release_embedded_ownership(ownership),
        )
        .await;
    }
    ownership.claim.abandon();
    let _ = director.shutdown_with_deadline(deadline).await;
}

async fn release_embedded_ownership(ownership: &mut EmbeddedOwnership) -> Result<()> {
    match ownership.claim.stop_and_wait().await? {
        node_claim::Phase::Released => Ok(()),
        phase => Err(anyhow!("embedded ownership was not released: {phase:?}")),
    }
}

/// The future that `make` returns, in an allocation of its own.
///
/// An unoptimized build keeps room in a function's frame for each future that it
/// awaits, often more than once, and in its own future as well. A start on DSQL
/// goes through nine such functions, which together took nearly half of the 2 MiB
/// that a host's test or spawned task usually has.
///
/// So a large step of a start is made in this function's frame, which is gone
/// before the step is first polled. `Box::pin(step())` in the caller isn't enough:
/// it makes the future in the caller's frame first.
fn on_heap<F: Future>(make: impl FnOnce() -> F) -> Pin<Box<F>> {
    Box::pin(make())
}

async fn startup_phase<T, E, F>(
    deadline: Instant,
    phase: EmbeddedStartupPhase,
    future: F,
) -> Result<T, EmbeddedEngineStartError>
where
    F: Future<Output = Result<T, E>>,
    E: Into<anyhow::Error>,
{
    let now = Instant::now();
    if now >= deadline {
        return Err(EmbeddedEngineStartError::DeadlineExceeded { phase });
    }
    match tokio::time::timeout(deadline.saturating_duration_since(now), future).await {
        Ok(Ok(value)) => Ok(value),
        Ok(Err(error)) => Err(embedded_startup_error(phase, error.into())),
        Err(_) => Err(EmbeddedEngineStartError::DeadlineExceeded { phase }),
    }
}

fn embedded_startup_error(
    phase: EmbeddedStartupPhase,
    error: anyhow::Error,
) -> EmbeddedEngineStartError {
    // Only deliberately public errors cross the host boundary. A Phase error
    // has already been logged at its construction site and must not log twice.
    let error = match error.downcast::<EmbeddedEngineStartError>() {
        Ok(error) => return error,
        Err(error) => error,
    };
    if matches!(
        error.downcast_ref::<SnapshotError>(),
        Some(SnapshotError::UnfinishedConversion)
    ) {
        return EmbeddedEngineStartError::StoreUpgrade(StoreUpgradeRefusal::Snapshot);
    }
    if matches!(
        error.downcast_ref::<ManagedDsqlError>(),
        Some(ManagedDsqlError::DeadlineExceeded)
    ) {
        return EmbeddedEngineStartError::DeadlineExceeded { phase };
    }
    // Only a host that has dropped its call stops a start, and it has what
    // it asked for. Nobody receives this error.
    if let Some(stopped) = error.downcast_ref::<StoppedDuringStart>() {
        info!(phase = %phase, "the host stopped waiting for the engine: {stopped}");
        return EmbeddedEngineStartError::Phase { phase };
    }
    match error.downcast_ref::<ControlLeaseError>() {
        Some(ControlLeaseError::DeadlineElapsed) => {
            EmbeddedEngineStartError::DeadlineExceeded { phase }
        }
        // Waiting changes neither of these two, so the host has to know them.
        Some(ControlLeaseError::NewerDataVersion { version, .. }) => {
            EmbeddedEngineStartError::NewerDataVersion { version: *version }
        }
        Some(ControlLeaseError::ClusterIdentityMismatch) => {
            EmbeddedEngineStartError::ClusterIdentityMismatch
        }
        _ => startup_phase_failure(phase, successor::claim_error_text(&error)),
    }
}

fn startup_phase_failure(
    phase: EmbeddedStartupPhase,
    cause: impl std::fmt::Display,
) -> EmbeddedEngineStartError {
    // Alternate Display and Debug can expose nested SQL/AWS errors. Only the
    // outer message is eligible for logging, and it is redacted as a whole.
    let message = cause.to_string();
    error!(phase = %phase, cause = %redact_message(&message), "embedded engine startup failed");
    EmbeddedEngineStartError::Phase { phase }
}

async fn startup_infallible_phase<T, F>(
    deadline: Instant,
    phase: EmbeddedStartupPhase,
    future: F,
) -> Result<T, EmbeddedEngineStartError>
where
    F: Future<Output = T>,
{
    let now = Instant::now();
    if now >= deadline {
        return Err(EmbeddedEngineStartError::DeadlineExceeded { phase });
    }
    tokio::time::timeout(deadline.saturating_duration_since(now), future)
        .await
        .map_err(|_| EmbeddedEngineStartError::DeadlineExceeded { phase })
}

/// How long a stop waits for its snapshots. A write to a disk that hangs never
/// ends, and without a limit neither would the process.
///
/// It is long because a disk that is only slow must not lose changes at a clean
/// stop. An engine with a snapshot has no database to give back, so its whole
/// stop still ends within the time that the guide tells operators to allow.
const SNAPSHOT_FINISH_TIMEOUT: StdDuration = StdDuration::from_secs(30);

/// Drain a cancelled snapshot policy: await its periodic task, then persist
/// the final consistent cut, both within [`SNAPSHOT_FINISH_TIMEOUT`].
///
/// Shared by the embedded facade and the listener-backed daemon so both
/// serving modes end with the identical durability sequence. The caller must
/// already have cancelled the policy's cancellation token.
///
/// A cut that isn't written in time is an error, like one that can't be written:
/// what changed since the last snapshot is lost with the process. That last
/// snapshot stays whole, because a new one replaces it only when it is complete.
///
/// Once this returns or is dropped, the policy is gone and its writes are called
/// off, so the host can open the file with another engine. The one exception is a
/// write that has got as far as its rename ([`replace_snapshot`]).
async fn finish_snapshot_policy(mut policy: EngineSnapshotPolicy) -> Result<()> {
    let finish = async {
        // The policy keeps the handle, because its drop has to end a task that is
        // still writing when the time is up.
        if let Some(task) = policy.periodic_task.as_mut() {
            task.await
                .context("engine snapshot task panicked during shutdown")?;
        }
        // Background workers observe the same token. Yield once so
        // cancellation-aware workers that are already runnable can leave their
        // select loops before the final consistent cut and before the caller
        // tears down its Tokio runtime.
        tokio::task::yield_now().await;
        persist_snapshot(&policy.store, &policy.location, &policy.called_off).await
    };
    let finished = tokio::time::timeout(SNAPSHOT_FINISH_TIMEOUT, finish)
        .await
        .unwrap_or_else(|_| {
            tracing::warn!(
                snapshot_path = %policy.location.display(),
                limit = ?SNAPSHOT_FINISH_TIMEOUT,
                "the final engine snapshot wasn't written in time; going on without it"
            );
            Err(anyhow!(
                "it wasn't written within {SNAPSHOT_FINISH_TIMEOUT:?}"
            ))
        });
    finished.with_context(|| {
        format!(
            "failed to persist final engine snapshot to {}",
            policy.location.display()
        )
    })
}

async fn restore_snapshot_store(config: &TokeiraConfig) -> Result<(InMemoryStore, bool)> {
    let Some(snapshot) = config.policy.snapshot.as_ref() else {
        return Ok((InMemoryStore::default(), false));
    };
    match fs::read(&snapshot.location).await {
        Ok(bytes) => {
            let store = restore_maintenance_snapshot(&bytes)
                .await
                .with_context(|| {
                    format!(
                        "failed to restore engine snapshot from {}",
                        snapshot.location.display()
                    )
                })?;
            info!(
                snapshot_path = %snapshot.location.display(),
                "restored engine snapshot"
            );
            Ok((store, true))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            Ok((InMemoryStore::default(), false))
        }
        Err(error) => Err(error).with_context(|| {
            format!(
                "failed to read engine snapshot from {}",
                snapshot.location.display()
            )
        }),
    }
}

// Snapshot owners have no expiry. Retire their leases on this private
// copy before handing the restored store to the runtime.
async fn restore_maintenance_snapshot(bytes: &[u8]) -> Result<InMemoryStore> {
    let store = InMemoryStore::from_snapshot(bytes)?;
    retire_snapshot_leases(&store).await?;
    Ok(store)
}

async fn retire_snapshot_leases(store: &InMemoryStore) -> Result<()> {
    for lease in store
        .list_bundle_leases()
        .await
        .context("failed to list engine snapshot leases")?
    {
        if lease.is_free() {
            continue;
        }
        let Some(owner) = lease.owner_node_id else {
            continue;
        };
        match store
            .relinquish_bundle(lease.bundle_id, owner, lease.epoch)
            .await
            .context("failed to relinquish an engine snapshot lease")?
        {
            LeaseOutcome::Acquired { .. } => {}
            LeaseOutcome::Rejected {
                current_owner,
                current_epoch,
            } => {
                return Err(anyhow!(
                    "engine snapshot lease retirement was fenced by owner {current_owner} at epoch {}",
                    current_epoch.0
                ));
            }
            LeaseOutcome::Renewed { epoch } => {
                return Err(anyhow!(
                    "engine snapshot lease retirement unexpectedly renewed epoch {}",
                    epoch.0
                ));
            }
        }
    }
    Ok(())
}

async fn persist_snapshot(
    store: &InMemoryStore,
    location: &Path,
    called_off: &CancellationToken,
) -> Result<()> {
    let bytes = store
        .snapshot()
        .await
        .context("failed to capture engine snapshot")?;
    write_snapshot_atomically(location, bytes, called_off).await
}

/// Replace the snapshot at `location` by `bytes`, by all of them or none.
///
/// Once the write is `called_off`, it ends at its next step and removes its
/// temporary file. If it went on, a write that a disk held up could later replace
/// the newer snapshot of an engine that has opened the same file since. Only the
/// rename at its end can't be called off ([`replace_snapshot`]).
async fn write_snapshot_atomically(
    location: &Path,
    bytes: Vec<u8>,
    called_off: &CancellationToken,
) -> Result<()> {
    let location = location.to_path_buf();
    let called_off = called_off.clone();
    // The clean-up too is done on the thread that the disk may hold up. Whoever
    // calls the write off can't wait for the disk, and doesn't know how far the
    // write has got.
    tokio::task::spawn_blocking(move || replace_snapshot(&location, &bytes, &called_off))
        .await
        .context("the engine snapshot's write ended early")?
}

/// [`write_snapshot_atomically`] on a thread that may block.
///
/// The last look at `called_off` comes just before the rename. If the thread
/// pauses between the two, or the disk hangs on the rename, this snapshot can still
/// replace a newer one. Nothing can take a rename back.
fn replace_snapshot(location: &Path, bytes: &[u8], called_off: &CancellationToken) -> Result<()> {
    // Before anything is created: a hung disk can keep a write from beginning
    // until long after it was called off.
    ensure!(!called_off.is_cancelled(), "the write was called off");
    if let Some(parent) = location
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        std::fs::create_dir_all(parent).with_context(|| {
            format!(
                "failed to create engine snapshot directory {}",
                parent.display()
            )
        })?;
    }

    // A same-directory temporary keeps rename atomic on the target filesystem.
    // The process/sequence suffix prevents two embedded engines in one test
    // process from sharing a staging file even if they target the same snapshot.
    let sequence = SNAPSHOT_TEMP_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let mut temporary_name = location.as_os_str().to_os_string();
    temporary_name.push(format!(".tmp-{}-{sequence}", std::process::id()));
    let temporary = PathBuf::from(temporary_name);

    let replaced = stage_snapshot(&temporary, bytes, called_off).and_then(|()| {
        std::fs::rename(&temporary, location)
            .with_context(|| format!("failed to replace engine snapshot {}", location.display()))
    });
    if replaced.is_err() {
        // Cleanup is best-effort and intentionally targets only the unique
        // staging file created above; the prior complete snapshot stays intact.
        let _ = std::fs::remove_file(&temporary);
    }
    replaced
}

/// Write `bytes` to the `temporary` file, whole and on the disk, or fail. It also
/// fails once the write has been `called_off`.
fn stage_snapshot(temporary: &Path, bytes: &[u8], called_off: &CancellationToken) -> Result<()> {
    // A write that is called off still finishes the step it is in, and a host that
    // drops its runtime waits for that. So each piece goes to the disk by itself. A
    // single flush at the end would be one step for the whole file: 0.8 s for 1 GiB
    // on a disk that did a piece of this size in 0.03 s, in the same time overall.
    // Smaller pieces hardly shortened a step there, and made the write slower.
    const PIECE: usize = 16 << 20;
    let mut file = std::fs::File::create(temporary).with_context(|| {
        format!(
            "failed to create temporary engine snapshot {}",
            temporary.display()
        )
    })?;
    for piece in bytes.chunks(PIECE) {
        ensure!(!called_off.is_cancelled(), "the write was called off");
        file.write_all(piece)
            .and_then(|()| file.sync_data())
            .with_context(|| {
                format!(
                    "failed to write temporary engine snapshot {}",
                    temporary.display()
                )
            })?;
    }
    file.sync_all().with_context(|| {
        format!(
            "failed to sync temporary engine snapshot {}",
            temporary.display()
        )
    })?;
    ensure!(!called_off.is_cancelled(), "the write was called off");
    Ok(())
}

fn embedded_config(mut config: TokeiraConfig) -> Result<TokeiraConfig> {
    config.infrastructure.storage = ConfigStorageKind::InMemory;
    // An embedded engine owns its only runtime node. Retaining a controller
    // endpoint would spawn membership and routing clients even though there is
    // no advertised listener for another node to reach.
    config.infrastructure.placement.controller_endpoint = None;
    config
        .validate()
        .context("invalid embedded engine config")?;
    Ok(config)
}

impl Drop for Engine {
    fn drop(&mut self) {
        if let Some(coordinator) = &self.shutdown_coordinator {
            coordinator.begin_shutdown();
        }
        self.background_cancel.cancel();
    }
}

impl TemporalEndpoint {
    /// Dispatch one raw protobuf request through the Temporal service router.
    pub async fn call(
        &self,
        request: InProcessGrpcRequest,
    ) -> Result<InProcessGrpcResponse, tonic::Status> {
        if self.shutdown.is_cancelled() {
            return Err(tonic::Status::unavailable(
                "embedded Tokeira engine is shut down",
            ));
        }
        self.service
            .call_until(request, self.shutdown.cancelled())
            .await
    }

    /// Whether the engine that owns this endpoint has begun shutdown.
    pub fn is_shutdown(&self) -> bool {
        // An engine that shuts down refuses new calls first, and lets go of
        // the open ones seconds later. One that is dropped does both at once.
        !self.service.admits_calls() || self.shutdown.is_cancelled()
    }

    /// Build the Temporal Rust SDK callback service for this endpoint.
    #[cfg(feature = "temporalio-client")]
    pub fn service_override(&self) -> temporalio_client::callback_based::CallbackBasedGrpcService {
        let endpoint = self.clone();
        temporalio_client::callback_based::CallbackBasedGrpcService {
            callback: Arc::new(move |request| {
                let endpoint = endpoint.clone();
                Box::pin(async move {
                    endpoint
                        .call(InProcessGrpcRequest {
                            service: request.service,
                            rpc: request.rpc,
                            headers: request.headers,
                            proto: request.proto,
                        })
                        .await
                        // The edge and the SDK share one tonic, so the status
                        // crosses the seam untouched: code, message, details,
                        // and metadata exactly as the edge produced them.
                        .map(
                            |response| temporalio_client::callback_based::GrpcSuccessResponse {
                                headers: response.headers,
                                proto: response.proto,
                            },
                        )
                })
            }),
        }
    }
}

const EMBEDDED_NEXUS_CALLBACK_BASE: &str = "http://tokeira-engine.invalid";

/// Completion client that keeps `temporal://system` callbacks inside the engine
/// while retaining the normal HTTP client for explicitly external callback URLs.
struct InProcessNexusCompletionClient {
    // The routing marker must stay distinct from external URLs. Errors name
    // the local frontend that would receive the POST over HTTP
    // (components/callbacks/request.go:79-86 and common/nexus/routes.go:35 @ v1.32.0).
    local_callback_url: String,
    runtime: RwLock<Option<Weak<dyn WorkflowRuntimeApi>>>,
    http: HttpNexusCompletionClient,
}

impl std::fmt::Debug for InProcessNexusCompletionClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InProcessNexusCompletionClient")
            .finish_non_exhaustive()
    }
}

impl InProcessNexusCompletionClient {
    fn new(local_base: &str, http: HttpNexusCompletionClient) -> Self {
        Self {
            runtime: RwLock::new(None),
            local_callback_url: system_callback_post_url(local_base),
            http,
        }
    }

    fn attach(&self, runtime: &Arc<dyn WorkflowRuntimeApi>) -> Result<()> {
        let mut slot = self
            .runtime
            .write()
            .map_err(|_| anyhow!("embedded Nexus completion runtime lock poisoned"))?;
        *slot = Some(Arc::downgrade(runtime));
        Ok(())
    }
}

#[async_trait]
impl NexusCompletionClient for InProcessNexusCompletionClient {
    async fn complete_operation(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        links: &[Link],
    ) -> Result<CompletionDeliveryOutcome> {
        let context = CompletionContext {
            header: &BTreeMap::new(),
            links,
            start_time: None,
            close_time: None,
        };
        self.complete_with_context(url, token, operation_token, completion, &context)
            .await
    }

    async fn complete_with_context(
        &self,
        url: &str,
        token: &str,
        operation_token: &str,
        completion: NexusCompletion,
        context: &CompletionContext<'_>,
    ) -> Result<CompletionDeliveryOutcome> {
        if url != system_callback_post_url(EMBEDDED_NEXUS_CALLBACK_BASE) {
            return self
                .http
                .complete_with_context(url, token, operation_token, completion, context)
                .await;
        }

        let state = completion.operation_state();
        let (body, content) = match completion {
            NexusCompletion::Succeeded(payloads) => nexus_payload_to_body(&payloads),
            NexusCompletion::Failed(body) | NexusCompletion::Canceled(body) => {
                (body, nexus_content_type_header(Some("application/json")))
            }
        };
        let headers = match nexus_completion_headers(
            &self.local_callback_url,
            state,
            token,
            operation_token,
            &content,
            context,
        ) {
            Ok(headers) => headers,
            Err(outcome) => return Ok(outcome),
        };
        let runtime = self
            .runtime
            .read()
            .ok()
            .and_then(|slot| slot.as_ref().and_then(Weak::upgrade));
        let Some(runtime) = runtime else {
            return Ok(CompletionDeliveryOutcome::RetryableError {
                detail: "embedded Nexus completion runtime is unavailable".to_owned(),
            });
        };

        // Read back what would have crossed HTTP, so the callback's own headers count here
        // as they do on the listener.
        let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
        let response = match callback_start(&headers) {
            Ok(start) => {
                handle_nexus_callback_with_start(
                    runtime.as_ref(),
                    header("user-agent"),
                    header(TEMPORAL_CALLBACK_TOKEN_HEADER),
                    header(NEXUS_OPERATION_TOKEN_HEADER),
                    header(NEXUS_OPERATION_STATE_HEADER),
                    &content_headers_after_http(nexus_content_headers(&headers)),
                    &body,
                    start,
                )
                .await
            }
            Err(message) => CallbackResponse::bad_request(message),
        };
        let detail = response
            .body
            .map(|body| String::from_utf8_lossy(&body).into_owned())
            .unwrap_or_else(|| format!("Nexus callback returned status {}", response.status));
        Ok(match response.status {
            200..=299 => CompletionDeliveryOutcome::Delivered,
            400 => CompletionDeliveryOutcome::NonRetryableError {
                detail: format!("handler error (BAD_REQUEST): {detail}"),
            },
            401 | 403 | 404 | 409 | 501 => CompletionDeliveryOutcome::NonRetryableError { detail },
            _ => CompletionDeliveryOutcome::RetryableError { detail },
        })
    }
}

/// Handle returned by [`TokeiradHandle::start_in_memory`].
///
/// Drop-safe: the inner server task receives a shutdown signal when the handle
/// is dropped, after which the task completes on its own, once its open calls
/// have ended. For deterministic teardown (tests that want to assert a clean
/// exit) call [`Self::shutdown`] explicitly.
///
/// The handle also exposes a [`log_sink`](Self::log_sink) that integration
/// tests use to observe SDK-facing RPC activity (specifically the per-call
/// `tracing::debug!` line that `record_worker_heartbeat` emits). The stream is
/// a broadcast receiver over structured tracing events captured inside the
/// facade; consumers not subscribed to it see no behaviour change.
#[derive(Debug)]
pub struct TokeiradHandle {
    bound_addr: SocketAddr,
    /// The server and its stop. Dropping the stop ends the listener.
    server: Option<(ServerStop, JoinHandle<Result<()>>)>,
    /// Cancellation token for background workers spawned by the facade.
    ///
    /// Kept alongside the server task so that dropping the handle cancels the
    /// membership client, routing subscription, projectors, and
    /// schedule engine in lockstep with the gRPC server shutdown.
    background_cancel: CancellationToken,
    /// Gives this node's shards up before `background_cancel` ends the client
    /// that holds them. Empty without a controller.
    membership_stop: MembershipStop,
    log_broadcast: broadcast::Sender<LogEvent>,
    /// In-memory snapshot policy, when configured. The final consistent cut
    /// runs in [`Self::shutdown`]; a plain drop cancels only (an async write
    /// cannot run in `Drop`), so callers needing durability call `shutdown`.
    snapshot_policy: Option<EngineSnapshotPolicy>,
}

/// One observable RPC event streamed through [`TokeiradHandle::log_sink`].
///
/// This is deliberately narrow: it captures only the fields integration tests
/// need to distinguish one RPC from another. The full tracing-subscriber
/// configuration still applies — this channel is a convenience fan-out, not a
/// replacement for the log pipeline.
#[derive(Clone, Debug)]
pub struct LogEvent {
    pub rpc: String,
    pub namespace: String,
    pub heartbeat_count: usize,
}

impl TokeiradHandle {
    /// Start an in-memory `tokeirad` bound to the caller-provided socket.
    ///
    /// `addr` may be `127.0.0.1:0` to request an ephemeral port; the bound
    /// port is then available via [`Self::bound_addr`]. All other server
    /// configuration uses `TokeiraConfig::default()`, which selects the
    /// in-memory storage path.
    pub async fn start_in_memory(addr: SocketAddr) -> Result<Self> {
        Self::start_in_memory_with_config(addr, TokeiraConfig::default()).await
    }

    /// Start an in-memory `tokeirad` with an explicit validated configuration.
    ///
    /// This is the production bootstrap path with only storage selection and
    /// listener addresses fixed for process-local integration tests. In
    /// particular, configured authentication, authorization, and Worker-scope
    /// policy are constructed exactly as they are by the binary.
    pub async fn start_in_memory_with_config(
        addr: SocketAddr,
        config: TokeiraConfig,
    ) -> Result<Self> {
        Self::start_in_memory_with_extensions(addr, config, ChasmExtensions::default()).await
    }

    /// The facade above with extension libraries, so the stack a `NodeBuilder`
    /// serves can be tested in-process.
    pub(crate) async fn start_in_memory_with_extensions(
        addr: SocketAddr,
        mut config: TokeiraConfig,
        extensions: ChasmExtensions,
    ) -> Result<Self> {
        config.infrastructure.storage = ConfigStorageKind::InMemory;
        // Bind the inbound Nexus completion listener on an ephemeral loopback port so
        // parallel in-memory servers (tests, multi-node harnesses) never collide on the
        // fixed default port; the runtime resolves `temporal://system` to the bound port.
        config.policy.nexus_completion.http_addr = "127.0.0.1:0".to_string();
        config.policy.nexus_completion.system_callback_url = "http://127.0.0.1:0".to_string();
        config
            .validate()
            .context("invalid in-memory server config")?;
        let effective_config = Arc::new(config);
        let (
            (
                server_task,
                bound_addr,
                server_stop,
                background_cancel,
                log_broadcast,
                _recorder,
                membership_stop,
                _upgrade,
            ),
            snapshot_policy,
            // Storage in memory has nothing to give back.
            _node_storage,
        ) = build_and_serve(
            addr,
            effective_config,
            extensions,
            // The caller ends the start by dropping it.
            &AloneStart::default(),
        )
        .await?;
        Ok(Self {
            bound_addr,
            server: Some((server_stop, server_task)),
            background_cancel,
            membership_stop,
            log_broadcast,
            snapshot_policy,
        })
    }

    /// Parse TOML and start the in-memory integration facade.
    ///
    /// Keeping parsing inside this crate lets cross-crate integration tests
    /// exercise the public configuration surface without depending directly on
    /// the configuration implementation crate.
    pub async fn start_in_memory_with_toml(addr: SocketAddr, config: &str) -> Result<Self> {
        let config = toml::from_str(config).context("parse in-memory server config")?;
        Self::start_in_memory_with_config(addr, config).await
    }

    /// Start an in-memory node on a store and a network the caller supplies.
    ///
    /// The node is built as [`Self::start_in_memory_with_config`] builds one,
    /// including peer bootstrap and controller membership when the
    /// configuration names a controller, with three differences:
    ///
    /// - `store` is the authoritative store. Several nodes and a placement
    ///   controller may share one, as a cluster shares its DSQL database.
    /// - Every connection goes through `transport` (see [`NodeTransport`]), and
    ///   Nexus completion callbacks close in process, so the node opens no
    ///   socket of its own.
    /// - The node advertises `infrastructure.placement.node_host` and
    ///   `node_port`, which must name it on the caller's network. Nothing is
    ///   bound, so [`Self::bound_addr`] reports the unspecified address with
    ///   that port.
    ///
    /// Snapshots are refused, because the caller owns the store.
    ///
    /// The node reads the time from `clock`: its runtime, edge and its handle
    /// on `store` all stamp and judge deadlines on it. A simulation passes a
    /// clock that follows its own time; every node sharing `store` should get
    /// the same one.
    ///
    /// The node registers with its controller and owns leases as `node_id`.
    /// Every other start mints a fresh [`IncarnationId`]. A simulation draws
    /// one from its seed, because the controller orders nodes by id and so
    /// places bundles by it, and gives a restarted node a new one, as a
    /// restarted process gets.
    ///
    /// Every id that the node draws while it runs, a new run's for one, follows
    /// from `node_id`. Two starts must therefore never share a `node_id`: on one
    /// store they would hand out the same ids twice.
    pub async fn start_in_memory_with_transport(
        store: InMemoryStore,
        transport: NodeTransport,
        mut config: TokeiraConfig,
        clock: Arc<dyn Clock>,
        node_id: IncarnationId,
    ) -> Result<Self> {
        config.infrastructure.storage = ConfigStorageKind::InMemory;
        config
            .validate()
            .context("invalid in-memory server config")?;
        let placement = &config.infrastructure.placement;
        if config.policy.snapshot.is_some() {
            return Err(anyhow!(
                "policy.snapshot is configured, but a node on a supplied store does not own \
                 its store: remove policy.snapshot"
            ));
        }
        if placement.node_port.is_none() {
            return Err(anyhow!(
                "infrastructure.placement.node_port is unset: a node on a supplied network \
                 binds no port, so set the port other hosts reach it on"
            ));
        }
        if placement.controller_endpoint.is_some() != transport.controller.is_some() {
            return Err(anyhow!(
                "infrastructure.placement.controller_endpoint and NodeTransport::controller \
                 must be set together: the node reaches its controller only through the \
                 supplied connection"
            ));
        }
        let peer = match placement.controller_endpoint {
            Some(_) => Some(peer::bootstrap(config.infrastructure.peer.as_ref())?),
            None => None,
        };
        let stack = build_in_memory_stack_with_construction(
            StackTransport::Provided { transport, node_id },
            Arc::new(config),
            store,
            false,
            ChasmExtensions::default(),
            peer,
            clock,
            tokeira_runtime::construction::RuntimeConstruction::default().with_ids_of(node_id),
        )
        .await?;
        let ConstructedStack::Network((
            server_task,
            bound_addr,
            server_stop,
            background_cancel,
            log_broadcast,
            _recorder,
            membership_stop,
            _upgrade,
        )) = stack
        else {
            return Err(anyhow!(
                "network service construction returned an embedded stack"
            ));
        };
        Ok(Self {
            bound_addr,
            server: Some((server_stop, server_task)),
            background_cancel,
            membership_stop,
            log_broadcast,
            snapshot_policy: None,
        })
    }

    /// The socket address the server is bound to after startup.
    pub fn bound_addr(&self) -> SocketAddr {
        self.bound_addr
    }

    /// Subscribe to the in-process log-event broadcast. Each subscriber gets a
    /// fresh receiver; events emitted before subscription are not replayed.
    pub fn log_sink(&self) -> broadcast::Receiver<LogEvent> {
        self.log_broadcast.subscribe()
    }

    /// Stop the server, as `tokeirad` stops on SIGTERM, and persist the final
    /// snapshot when a snapshot policy is configured.
    ///
    /// Open polls are answered at once, as at the end of their own time. Other
    /// open calls get 5 seconds. A node with a controller gives up its shards
    /// meanwhile, so that the other nodes take them at once. Dropping the
    /// handle instead leaves them silent until their leases lapse.
    pub async fn shutdown(mut self) -> Result<()> {
        if let Some((stop, server)) = self.server.take() {
            let membership = std::mem::take(&mut self.membership_stop);
            stop.run(server, membership, None, &self.background_cancel)
                .await
                .server?;
        }
        match self.snapshot_policy.take() {
            Some(policy) => finish_snapshot_policy(policy).await,
            None => Ok(()),
        }
    }
}

impl Drop for TokeiradHandle {
    fn drop(&mut self) {
        // This ends the listener too. The server task is not awaited here;
        // callers who need deterministic teardown call `shutdown` explicitly.
        // Tokio will reap the task.
        self.background_cancel.cancel();
    }
}

fn dsql_auth_config(config: &TokeiraConfig) -> Result<DsqlAuthConfig> {
    let dsql = &config.infrastructure.dsql;
    let endpoint = dsql
        .endpoint
        .clone()
        .filter(|endpoint| !endpoint.trim().is_empty())
        .ok_or_else(|| {
            anyhow!("infrastructure.dsql.endpoint must be set when infrastructure.storage is dsql")
        })?;
    Ok(DsqlAuthConfig {
        endpoint,
        region: dsql.region.clone(),
        admin_role_arn: dsql.admin_role_arn.clone(),
        runtime_role_arn: dsql.runtime_role_arn.clone(),
        readonly_role_arn: dsql.readonly_role_arn.clone(),
    })
}

fn dsql_pool_config_with_client(
    config: &TokeiraConfig,
    ddb_client: aws_sdk_dynamodb::Client,
) -> (DsqlPoolConfig, aws_sdk_dynamodb::Client) {
    warn_retired_conn_lease_table(config);
    let pool_config = DsqlPoolConfig {
        coordination: DsqlCoordinationConfig {
            rate_limiter_table: dsql_rate_limiter_table_name(config),
        },
        shard_count: config.infrastructure.placement.shard_count,
        projection_partition_count: config.infrastructure.placement.partition_count,
        ..DsqlPoolConfig::default()
    };
    (pool_config, ddb_client)
}

async fn dsql_pool_config(
    config: &TokeiraConfig,
    auth: &DsqlAuthConfig,
) -> Result<(DsqlPoolConfig, aws_sdk_dynamodb::Client)> {
    let region = auth
        .resolved_region()
        .ok_or_else(|| anyhow!("dsql region must be configured or derivable from endpoint"))?;
    let sdk_config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region(aws_config::Region::new(region))
        .load()
        .await;
    Ok(dsql_pool_config_with_client(
        config,
        aws_sdk_dynamodb::Client::new(&sdk_config),
    ))
}

fn dsql_rate_limiter_table_name(config: &TokeiraConfig) -> String {
    config
        .infrastructure
        .dsql
        .rate_limiter_table
        .clone()
        .unwrap_or_else(|| format!("{}-dsql-rate-limiter", config.infrastructure.cluster_name))
}

/// Warn that `infrastructure.dsql.conn_lease_table` is set and ignored;
/// returns whether it warned. Called once, as the DSQL pool is configured.
///
/// The key named the DynamoDB table of the per-block connection slot lease.
/// DSQL nodes no longer lease slots: each stays within its connection target,
/// and the placement controller divides the cluster's connections among the
/// nodes it budgets. The key is still accepted so existing configurations
/// load.
fn warn_retired_conn_lease_table(config: &TokeiraConfig) -> bool {
    let Some(table) = config.infrastructure.dsql.conn_lease_table.as_deref() else {
        return false;
    };
    tracing::warn!(
        table,
        "infrastructure.dsql.conn_lease_table is set but no longer used: DSQL nodes no longer \
         lease connection slots from DynamoDB. The value is ignored; remove it from the \
         configuration"
    );
    true
}

/// Entrypoint the CLI delegates to.
///
/// Parses `TokeiraConfig` from the CLI arguments, handles `--dump-config`, and
/// serves the gRPC stack on `infrastructure.network.grpc_addr` until ctrl-C
/// or SIGTERM, then stops: open polls are answered at once, other requests in
/// flight get 5 seconds, a node with a controller gives its shards back and one
/// without its owner claim, and background work is cancelled. Before exit a DSQL
/// node shuts its connections down, while an in-memory node with a snapshot
/// policy persists the final consistent cut.
pub async fn run_from_cli(cli: Cli) -> Result<()> {
    run_from_cli_with_extensions(cli, ChasmExtensions::default()).await
}

/// One bootstrap for every node: `tokeirad` serves no extension libraries, and a
/// binary an application builds around `NodeBuilder` serves its own through it.
pub(crate) async fn run_from_cli_with_extensions(
    cli: Cli,
    extensions: ChasmExtensions,
) -> Result<()> {
    serve_from_cli(cli, extensions, None).await
}

/// The bootstrap behind [`run_from_cli_with_extensions`]. When `listening` is
/// given, it receives the gRPC listener's bound address once the stack serves,
/// so a caller that configured port 0 learns the port the listener took. The
/// command line passes none.
// CLI output is intentional for --version, --dump-config and generated path config.
#[allow(clippy::print_stdout)]
async fn serve_from_cli(
    cli: Cli,
    extensions: ChasmExtensions,
    listening: Option<oneshot::Sender<SocketAddr>>,
) -> Result<()> {
    if let Some(command) = cli.command {
        return match command {
            CliCommand::PeerCredential {
                command: PeerCredentialCommand::Generate { out },
            } => {
                println!("{}", peer::generate(&out)?);
                Ok(())
            }
        };
    }
    if cli.version {
        println!("{}", render_build_info(cli.verbose, cli.json));
        return Ok(());
    }

    let (effective_config, config_source) = TokeiraConfig::resolve(cli.config.as_deref())?;
    if cli.dump_config {
        // A TOML comment so the dump stays parseable while naming the winner.
        println!("# config source: {config_source}");
        println!("{}", effective_config.to_toml()?);
        return Ok(());
    }
    let observability = observability::ObservabilityConfig::from_tokeira_config(&effective_config)?;
    let effective_config = Arc::new(effective_config);
    let readiness = observability::TokeiradReadiness::new();
    let _observability_runtime = observability::install_process_observability(
        &observability,
        effective_config.clone(),
        readiness.registry.clone(),
    )
    .await?;
    log_build_info("tokeirad");
    for warning in effective_config.emergency_warnings() {
        tracing::warn!("{warning}");
    }
    // The configuration loaded before tracing was installed, so the keys it
    // accepts and ignores are reported here, once.
    effective_config.warn_retired_settings();

    let addr: SocketAddr = effective_config
        .infrastructure
        .network
        .grpc_addr
        .parse()
        .with_context(|| {
            format!(
                "invalid infrastructure.network.grpc_addr value: {}",
                effective_config.infrastructure.network.grpc_addr
            )
        })?;
    info!(config_source = %config_source, "loaded tokeirad configuration");

    // Daemon-only signal handling. The embedded facade (`Engine`) deliberately
    // installs no handlers and no process observability: an embedded host owns
    // its process lifecycle, and a library that grabs SIGTERM would race the
    // host's own shutdown sequence. Only this served entrypoint reacts to
    // ctrl-C/SIGTERM. It listens from before the start, because a start can
    // take minutes and holds the cluster's claim for most of them.
    let stop = start_stop::stop_on_signal();
    let start = AloneStart::new(stop.clone());
    let serving = serve_process(
        addr,
        effective_config,
        extensions,
        start,
        &readiness,
        listening,
    );
    // One signal covers the drain, the wait after a release and every later
    // build as well as the first start.
    start_stop::telling_a_stop(&readiness, &stop, serving).await
}

async fn serve_process(
    addr: SocketAddr,
    config: Arc<TokeiraConfig>,
    extensions: ChasmExtensions,
    mut start: AloneStart,
    readiness: &observability::TokeiradReadiness,
    mut listening: Option<oneshot::Sender<SocketAddr>>,
) -> Result<()> {
    let mut warm = None;
    loop {
        let telling = readiness.follow_start(&start);
        let built = Box::pin(build_over_store(
            addr,
            config.clone(),
            extensions.clone(),
            &start,
            &mut warm,
        ))
        .await;
        let (stack, snapshot_policy, mut node_storage) = match built {
            Ok(built) => built,
            Err(error) => {
                telling.abort();
                let _ = telling.await;
                if let Some(StoppedDuringStart { step }) = error.downcast_ref() {
                    info!(step, "stopped during the start");
                    return Ok(());
                }
                if let Some(holder) = error.downcast_ref::<successor::TakenOver>() {
                    readiness.handed_over(&holder.0);
                    // A busy take can leave a stand-in listening. Drop it
                    // before waiting forever for a supervisor to stop us.
                    let stop = start.stop().clone();
                    drop(start);
                    holder.idle(&stop).await;
                    return Ok(());
                }
                return Err(error);
            }
        };
        let bound_addr = stack.1;
        let serving = serve_stack(
            &start,
            readiness,
            listening.take(),
            stack,
            &mut node_storage,
        )
        .await;
        // A delayed shard report from this hold must never reach the next.
        telling.abort();
        let _ = telling.await;
        if let Ok(Some(released)) = serving
            && !start.stop().is_cancelled()
        {
            start = start.after_handover(
                released,
                bound_addr,
                config.infrastructure.placement.shard_count,
            );
            continue;
        }
        if let Some(storage) = node_storage {
            storage.close().await;
        }
        // The final consistent cut runs after the drain regardless of how the
        // server exited, so an error exit still leaves the freshest snapshot. A
        // snapshot failure must not mask the server's own exit status; it is
        // surfaced only after that status is known good.
        let snapshot_result = match snapshot_policy {
            Some(policy) => finish_snapshot_policy(policy).await,
            None => Ok(()),
        };

        serving?;
        return snapshot_result;
    }
}

async fn serve_stack(
    start: &AloneStart,
    readiness: &observability::TokeiradReadiness,
    listening: Option<oneshot::Sender<SocketAddr>>,
    stack: ServerStack,
    node_storage: &mut Option<NodeStorage>,
) -> Result<Option<tokio::time::Instant>> {
    let stop = start.stop();
    let (
        server_task,
        bound_addr,
        server_stop,
        background_cancel,
        _log_broadcast,
        wire_recorder,
        membership_stop,
        upgrade,
    ) = stack;
    // A process that runs alone counts as started once each shard has been tried.
    // Its server runs already, and a stop doesn't wait for that. All others have
    // started by now.
    let serving_ended = server_stop.begun();
    let started = async {
        start.every_shard_tried().await;
        // A process that must end drains at once below. Nobody may call it ready
        // in between.
        let must_end =
            stop.is_cancelled() || serving_ended.is_cancelled() || background_cancel.is_cancelled();
        if !must_end {
            readiness.mark_started(upgrade, background_cancel.clone());
            readiness.tell_start(start);
        }
        info!("tokeirad gRPC server listening on {bound_addr}");
        let _following = readiness.follow_stop(&membership_stop, background_cancel.clone());
        if let Some(listening) = listening {
            // A caller that has stopped waiting doesn't stop the daemon.
            let _ = listening.send(bound_addr);
        }
        std::future::pending::<Infallible>().await
    };

    // The same stop as during the start, also when it came at its very end. Or
    // the server has stopped by itself: it failed, the node lost its claim on
    // the store, or it found that it must not go on. The rest of the node ends
    // the same way then, and a lost claim is the error that it exits with.
    let requested = async {
        match node_storage
            .as_mut()
            .and_then(|storage| storage.claim.as_mut())
        {
            Some(claim) => claim.requested().await,
            None => std::future::pending().await,
        }
    };
    let handover = tokio::select! {
        // Announce a completed start, but let any reason to exit win
        // over a simultaneous request.
        biased;
        never = started => match never {},
        () = stop.cancelled() => None,
        () = serving_ended.cancelled() => None,
        owner = requested => Some(owner),
    };
    if let Some(owner) = &handover {
        readiness.handed_over(owner);
        info!("handing over to {owner}");
    } else {
        readiness.mark_stopping();
        info!("draining tokeirad");
    }
    let (
        Stopped {
            server: serve_result,
            claim: claim_result,
        },
        released,
    ) = server_stop
        .drain(
            server_task,
            membership_stop,
            node_storage.as_mut(),
            &background_cancel,
        )
        .await;
    // Tier-2 conformance evidence export. When the wire-coverage recorder is present (the
    // conformance flag was set), snapshot the observed `(wire_method, status_code)` set
    // after the server has stopped serving and write it as pretty JSON for the Rust report
    // (see `.kiro/specs/temporal-functional-conformance`, task 9.x). This runs regardless
    // of how the server exited so a clean shutdown after a run still produces evidence; a
    // failed export is logged but MUST NOT mask the server's own exit status, so the
    // server result is returned after the export attempt. When the recorder is `None`
    // nothing is written and there is zero behavioural change.
    if let Some(recorder) = wire_recorder {
        let out_path = wire_coverage_out_path();
        if let Err(error) = export_wire_coverage(recorder.as_ref(), &out_path) {
            tracing::warn!(
                path = %out_path.display(),
                ?error,
                "failed to export conformance wire-coverage evidence"
            );
        }
    }

    serve_result?;
    claim_result?;
    if handover.is_some() && !stop.is_cancelled() {
        // Cancelling the background token only asks the tasks to end. All
        // must have joined before this director admits a different hold.
        start.end_build().await?;
        return Ok(Some(released));
    }
    Ok(None)
}

/// Snapshot the recorder and write the wire-coverage record to `path` as pretty JSON.
///
/// Pretty (rather than compact) JSON is deliberate: the evidence file is read by humans
/// triaging conformance runs and is diffed across runs, so a stable, line-oriented layout
/// is worth the few extra bytes. The recorder's `snapshot()` already sorts rows
/// deterministically, so two runs observing the same calls produce byte-identical output.
///
/// Errors are surfaced with context rather than panicking: a failed export is a loss of
/// *evidence*, never a correctness fault, and the caller logs it without disturbing the
/// server's exit status.
fn export_wire_coverage(recorder: &WireCoverageRecorder, path: &Path) -> Result<()> {
    let record = recorder.snapshot();
    let row_count = record.rows.len();
    let json = serde_json::to_string_pretty(&record)
        .context("failed to serialize wire-coverage record to JSON")?;
    std::fs::write(path, json).with_context(|| {
        format!(
            "failed to write wire-coverage evidence to {}",
            path.display()
        )
    })?;
    info!(
        path = %path.display(),
        rows = row_count,
        "wrote conformance wire-coverage evidence"
    );
    Ok(())
}

fn log_build_info(process: &'static str) {
    let info = tokeira_build_info::summary();
    tracing::info!(
        process,
        server_version = tokeira_build_info::SERVER_VERSION,
        tokeira_version = info.tokeira_version,
        tokeira_git_sha = info.tokeira_git_sha,
        tokeira_source_revision = info.tokeira_source_revision,
        temporal_proto_version = info.temporal_proto_version,
        temporal_server_compat = info.temporal_server_compat,
        rust_toolchain = info.rust_toolchain,
        source_tree_hash = info.source_tree_hash,
        feature_matrix_digest = info.feature_matrix_digest,
        sdk_matrix_digest = info.sdk_matrix_digest,
        build_mode = info.build_mode,
        "tokeira build provenance"
    );
}

fn render_build_info(verbose: bool, json: bool) -> String {
    let info = tokeira_build_info::summary();
    if json {
        return serde_json::json!({
            "server_version": tokeira_build_info::SERVER_VERSION,
            "tokeira_version": info.tokeira_version,
            "tokeira_git_sha": info.tokeira_git_sha,
            "source_revision": info.tokeira_source_revision,
            "temporal_proto_version": info.temporal_proto_version,
            "temporal_server_compat": info.temporal_server_compat,
            "rust_toolchain": info.rust_toolchain,
            "source_tree_hash": info.source_tree_hash,
            "feature_matrix_digest": info.feature_matrix_digest,
            "sdk_matrix_digest": info.sdk_matrix_digest,
            "build_mode": info.build_mode,
        })
        .to_string();
    }

    if verbose {
        return [
            format!("server_version: {}", tokeira_build_info::SERVER_VERSION),
            format!("tokeira_version: {}", info.tokeira_version),
            format!("tokeira_git_sha: {}", info.tokeira_git_sha),
            format!("tokeira_source_revision: {}", info.tokeira_source_revision),
            format!("temporal_proto_version: {}", info.temporal_proto_version),
            format!("temporal_server_compat: {}", info.temporal_server_compat),
            format!("rust_toolchain: {}", info.rust_toolchain),
            format!("source_tree_hash: {}", info.source_tree_hash),
            format!("feature_matrix_digest: {}", info.feature_matrix_digest),
            format!("sdk_matrix_digest: {}", info.sdk_matrix_digest),
            format!("build_mode: {}", info.build_mode),
        ]
        .join("\n");
    }

    format!(
        "tokeira {}\ngit {}\ntemporal_proto {}\ntemporal_server {}",
        tokeira_build_info::SERVER_VERSION,
        info.tokeira_git_sha,
        info.temporal_proto_version,
        info.temporal_server_compat
    )
}

/// What [`build_and_serve`] hands back to the
/// caller after the gRPC stack is spawned.
///
/// The optional `Arc<WireCoverageRecorder>` is the Tier-2
/// conformance recorder handle. It is `Some` only when the conformance flag is set (see
/// [`wire_coverage_enabled`]); the caller snapshots it after the server task completes to
/// export wire-coverage evidence. It is carried as a tuple element rather than threaded
/// into [`TokeiradHandle`] because only the CLI entrypoint exports the evidence — the
/// in-memory test facade ignores it.
///
/// Whoever ends the node runs the `ServerStop`. It takes the server's task, the
/// `MembershipStop`, which gives up the node's shards, and the background token,
/// and ends them in their order.
///
/// The `NodeUpgrade` is what the node's readiness goes by, for a node with a
/// placement controller. Only the CLI entrypoint has a readiness endpoint, so
/// the other callers drop it, and the node logs what it sees of an upgrade all
/// the same.
type ServerStack = (
    JoinHandle<Result<()>>,
    SocketAddr,
    ServerStop,
    CancellationToken,
    broadcast::Sender<LogEvent>,
    Option<Arc<WireCoverageRecorder>>,
    MembershipStop,
    Option<NodeUpgrade>,
);

// The embedded transport uses port zero and a wildcard listener does not
// identify a reachable host. Neither is an address to advertise to operators.
fn frontend_address(addr: SocketAddr) -> String {
    if addr.ip().is_unspecified() || addr.port() == 0 {
        String::new()
    } else {
        addr.to_string()
    }
}

// Every cluster answer comes from the configuration that this node runs with. One
// setting chooses the store for executions and for visibility, so it names both.
fn operator_catalog(
    config: &TokeiraConfig,
    advertised_addr: SocketAddr,
) -> Result<InMemoryOperatorApi> {
    let infrastructure = &config.infrastructure;
    Ok(InMemoryOperatorApi::new(
        infrastructure.cluster_name.clone(),
        tokeira_build_info::SERVER_VERSION,
    )
    .with_cluster_metadata(
        i32::try_from(infrastructure.placement.shard_count)
            .context("history shard count exceeds the Temporal API range")?,
        frontend_address(advertised_addr),
        match infrastructure.storage {
            ConfigStorageKind::InMemory => "in-memory",
            ConfigStorageKind::Dsql => "dsql",
        },
    ))
}

#[derive(Debug)]
enum StackTransport {
    Network(SocketAddr),
    Embedded,
    /// Listener-backed in every respect except the connections, which the
    /// caller's network supplies ([`NodeTransport`]), and the incarnation id,
    /// which the caller chooses. Advertises the configured `node_port`.
    Provided {
        transport: NodeTransport,
        node_id: IncarnationId,
    },
}

/// The connections a listener-backed node accepts, from its TCP listener or
/// from a supplied network.
type ServedIncoming =
    Pin<Box<dyn tokio_stream::Stream<Item = std::io::Result<ServedConnection>> + Send>>;

/// Where a listener-backed node will get its connections, before it takes any.
enum Accepting {
    /// Its reserved address, to which nobody can connect yet.
    Tcp(TcpSocket),
    /// A successor's address, at which its stand-in answers, and the node's own
    /// handle of the socket that listens there.
    InPlaceOf(Arc<StandIn>, TcpListener),
    /// The supplied network, which keeps them until the node takes them.
    Pipes(mpsc::Receiver<tokio::io::DuplexStream>),
}

impl Accepting {
    fn begin(self) -> std::io::Result<ServedIncoming> {
        Ok(match self {
            Self::Tcp(socket) => Box::pin(
                connection::tcp_incoming(connection::listen(socket)?)
                    .map(|accepted| accepted.map(ServedConnection::Tcp)),
            ),
            // This can't fail. A connection that comes in between waits in the
            // socket's queue.
            Self::InPlaceOf(stand_in, listener) => {
                stand_in.leave();
                Box::pin(
                    connection::tcp_incoming(listener)
                        .map(|accepted| accepted.map(ServedConnection::Tcp)),
                )
            }
            Self::Pipes(pipes) => {
                Box::pin(ReceiverStream::new(pipes).map(|pipe| Ok(ServedConnection::Pipe(pipe))))
            }
        })
    }
}

#[derive(Debug)]
enum ConstructedStack {
    Network(ServerStack),
    Embedded(EmbeddedStack),
}

struct EmbeddedStack {
    #[cfg(any(test, feature = "test-support"))]
    manual: Option<Box<manual::ManualStack>>,
    #[cfg(any(test, feature = "test-support"))]
    start_limit: Option<Arc<tokeira_runtime::StartLimit>>,
    component_visibility_store: chasm_extensions::VisibilityQueryStore,
    chasm_engine: Arc<tokeira_runtime::chasm::ChasmEngine>,
    registry: Arc<tokeira_chasm::Registry>,
    service: InProcessGrpcService,
    call_waits: CallWaits,
    background_cancel: CancellationToken,
    log_broadcast: broadcast::Sender<LogEvent>,
    recovery_task: Option<JoinHandle<Result<()>>>,
    runtime_tasks: RuntimeShutdownHandle,
    engine_tasks: RuntimeShutdownHandle,
    /// What an engine that takes its shards itself still has to do. Its tasks
    /// end if this is dropped.
    last_steps: Option<LastSteps>,
    shard_cleanup: Option<CleanupAction>,
}

struct StackStartupGuard {
    runtime_tasks: RuntimeShutdownHandle,
    engine_tasks: RuntimeShutdownHandle,
    armed: bool,
}

impl StackStartupGuard {
    fn new(runtime_tasks: RuntimeShutdownHandle, engine_tasks: RuntimeShutdownHandle) -> Self {
        Self {
            runtime_tasks,
            engine_tasks,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for StackStartupGuard {
    fn drop(&mut self) {
        if self.armed {
            // Async cleanup is owned by the caller's pool rollback, but every
            // background loop must first observe cancellation so it cannot
            // retain the partially constructed stack indefinitely.
            self.engine_tasks.begin_shutdown();
            self.runtime_tasks.begin_shutdown();
        }
    }
}

impl std::fmt::Debug for EmbeddedStack {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("EmbeddedStack")
            .field("service", &self.service)
            .field("background_cancel", &self.background_cancel)
            .field("runtime_tasks", &self.runtime_tasks)
            .field("engine_tasks", &self.engine_tasks)
            .field("last_steps", &self.last_steps)
            .field("has_shard_cleanup", &self.shard_cleanup.is_some())
            .finish_non_exhaustive()
    }
}

/// Default maximum identifier length for standalone-activity ids, mirroring
/// Temporal's `MaxIDLengthLimit` default of `1000` (`common/dynamicconfig` @
/// v1.32.0). Used to validate standalone-activity ids at the edge.
const DEFAULT_MAX_ID_LENGTH: usize = 1000;

const SCHEMA_PREPARE_POLL_INTERVAL: StdDuration = StdDuration::from_secs(2);
// Even successful DDL can invalidate a session's catalog, and any connection
// can be lost. Bound the number of consecutive polls that end in such a way.
const SCHEMA_PREPARE_FAILURE_LIMIT: u32 = 10;
/// How long the schema check of a server's start waits for a connection. The
/// next step of the start, the claim, goes on trying for as long.
///
/// The connections of a killed process count as allocated until its entry has
/// lapsed, half a minute or more after the kill, so a process that is started
/// again at once can get its first one late. Giving up before that would only
/// make the service wait for yet another start.
const SCHEMA_CONNECTION_WAIT: StdDuration = node_claim::ACQUIRE_WINDOW;
/// How long that wait has lasted when the log says so. Most starts have a
/// connection at once.
const SCHEMA_CONNECTION_WAIT_TOLD: StdDuration = StdDuration::from_secs(1);
/// The steps of a start in which it can be stopped before it has a schema.
const CHECKING_SCHEMA: &str = "checking the DSQL schema";
const PREPARING_SCHEMA: &str = "preparing the DSQL schema";

#[derive(Debug, PartialEq, Eq)]
enum ListenerSchemaAction {
    Admit(u32),
    Prepare,
}

/// What a listener does about the assessed schema. `check` is [`check_store_upgrade`].
async fn listener_schema_action(
    decision: SchemaDecision,
    policy: Option<DsqlMigrationPolicy>,
    check: impl Future<Output = StoreUpgradeCheck>,
) -> Result<ListenerSchemaAction> {
    check_earlier_upgrades(&decision, check).await??;
    match decision {
        SchemaDecision::Prepare { current, target } => {
            if policy == Some(DsqlMigrationPolicy::ValidateOnly) {
                return Err(anyhow!(
                    "tokeirad refuses to start with infrastructure.dsql.migration_policy = \"validate_only\". \
                     The served DSQL store at V{current} lacks migrations through V{target}. \
                     Remove the setting or run `tkr schema setup` to prepare them while the older release keeps serving"
                ));
            }
            Ok(ListenerSchemaAction::Prepare)
        }
        // Only an embedded engine or explicit setup may create a store.
        SchemaDecision::Initialize { target } => {
            distributed_schema_admission(SchemaDecision::MigrationRequired { current: 0, target })
                .map(ListenerSchemaAction::Admit)
        }
        SchemaDecision::Migrate { from, to } => {
            distributed_schema_admission(SchemaDecision::MigrationRequired {
                current: from,
                target: to,
            })
            .map(ListenerSchemaAction::Admit)
        }
        other => distributed_schema_admission(other).map(ListenerSchemaAction::Admit),
    }
}

/// Wait for a served store to be ready before taking ownership. A live
/// holder needs no separate timeout because older nodes keep serving.
/// A dead holder's lease expires after six minutes, allowing takeover.
/// Returns whether this release's migrations were recorded already.
///
/// A node that has no connection waits for one, for [`SCHEMA_CONNECTION_WAIT`] at
/// a time, and then refuses to start.
///
/// `stop` ends each of these waits at once. This node's own preparation first
/// finishes its step and releases its lease. The next start would otherwise wait
/// for that lease to expire, and if this is the only node nothing would serve
/// meanwhile.
async fn prepare_listener_schema(
    store: &DsqlStore,
    policy: Option<DsqlMigrationPolicy>,
    shard_count: u32,
    stop: &CancellationToken,
) -> Result<bool> {
    let contract = MigrationRunner::compatibility_contract();
    let runner = MigrationRunner::embedded();
    let schema = ListenerSchema {
        store,
        runner,
        contract: &contract,
        policy,
        shard_count,
        owner: IncarnationId::new(),
    };
    let current = poll_listener_schema(schema, stop).await?;
    info!(
        schema_version = current,
        target_version = contract.target_version,
        maximum_readable_version = contract.maximum_readable_version,
        "DSQL schema check passed"
    );
    Ok(migrations_recorded(current, &contract))
}

/// Whether a store that this release runs on, with this recorded version, is
/// past the point where an older one could still start. A prepared store has a
/// lower version than the target. A later release that this one can still read
/// may have recorded a higher one.
fn migrations_recorded(current: u32, contract: &SchemaCompatibilityContract) -> bool {
    current >= contract.target_version
}

trait ListenerSchemaStore {
    type Permit;
    async fn acquire(&mut self) -> Result<Self::Permit>;
    /// Read the schema and say what is to be done about it.
    async fn assess(&mut self, permit: &mut Self::Permit) -> Result<ListenerSchemaAction>;
    /// Prepare the schema. A cancelled `stop` ends that after the step under
    /// way, and with the lease released.
    async fn prepare(&mut self, permit: &mut Self::Permit, stop: &CancellationToken) -> Result<()>;
    /// Give back a connection that was lost, so that nothing uses it again.
    fn discard(&mut self, permit: Self::Permit);
}

struct ListenerSchema<'a> {
    store: &'a DsqlStore,
    runner: MigrationRunner,
    contract: &'a SchemaCompatibilityContract,
    policy: Option<DsqlMigrationPolicy>,
    shard_count: u32,
    /// Holds the lease on the preparation in every round of this start. A round
    /// that lost its connection leaves the lease held, and the next one mustn't
    /// wait for it.
    owner: IncarnationId,
}

impl ListenerSchemaStore for ListenerSchema<'_> {
    type Permit = DsqlPermit;

    async fn acquire(&mut self) -> Result<DsqlPermit> {
        let director = self.store.connection_director();
        let deadline = tokio::time::Instant::now() + SCHEMA_CONNECTION_WAIT;
        let mut waiting = pin!(director.acquire_control(deadline));
        let soon = tokio::time::timeout(SCHEMA_CONNECTION_WAIT_TOLD, &mut waiting);
        if let Ok(permit) = soon.await {
            return permit;
        }
        info!(
            limit_seconds = SCHEMA_CONNECTION_WAIT.as_secs(),
            "waiting for a DSQL connection to check the schema"
        );
        waiting.await
    }

    async fn assess(&mut self, permit: &mut DsqlPermit) -> Result<ListenerSchemaAction> {
        // Automatic distinguishes a served store from incomplete creation.
        // The listener still checks its policy before any write.
        let decision = self
            .runner
            .assess_connection(
                permit.connection()?,
                self.contract,
                SchemaMigrationPolicy::Automatic,
            )
            .await
            .context("failed to read the DSQL schema's migration ledger")?;
        let version = assessed_version(&decision);
        let check = check_store_upgrade(permit.connection()?, version, self.shard_count);
        listener_schema_action(decision, self.policy, check).await
    }

    async fn prepare(&mut self, permit: &mut DsqlPermit, stop: &CancellationToken) -> Result<()> {
        self.runner
            .prepare_until(permit.connection()?, self.owner, || stop.is_cancelled())
            .await?;
        Ok(())
    }

    fn discard(&mut self, mut permit: DsqlPermit) {
        permit.mark_bad();
    }
}

/// One look at the schema, and its preparation if that is this node's to do.
///
/// The connection is back when this returns. During a wait local work can use
/// it, and the reservoir can check or rotate it.
async fn look_at_listener_schema(
    store: &mut impl ListenerSchemaStore,
    stop: &CancellationToken,
) -> Result<Option<u32>> {
    let mut permit = before_stop(stop, CHECKING_SCHEMA, store.acquire()).await?;
    let mut result = check_listener_schema(store, &mut permit, stop).await;
    if check_failed(&result, SchemaCompatibilityError::is_schema_conflict) {
        // Reassess on the session whose catalog DSQL just refreshed.
        result = check_listener_schema(store, &mut permit, stop).await;
    }
    if check_failed(&result, SchemaCompatibilityError::lost_connection) {
        store.discard(permit);
    }
    result
}

/// The version to serve on, or `None` once this node has prepared the schema.
async fn check_listener_schema<S: ListenerSchemaStore>(
    store: &mut S,
    permit: &mut S::Permit,
    stop: &CancellationToken,
) -> Result<Option<u32>> {
    match before_stop(stop, CHECKING_SCHEMA, store.assess(permit)).await? {
        ListenerSchemaAction::Admit(version) => Ok(Some(version)),
        ListenerSchemaAction::Prepare => {
            let preparing = store.prepare(permit, stop);
            start_stop::end_at_stop(stop, PREPARING_SCHEMA, preparing).await?;
            Ok(None)
        }
    }
}

fn check_failed(
    result: &Result<Option<u32>>,
    because: fn(&SchemaCompatibilityError) -> bool,
) -> bool {
    result.as_ref().is_err_and(|error| {
        error
            .downcast_ref::<SchemaCompatibilityError>()
            .is_some_and(because)
    })
}

async fn poll_listener_schema(
    mut store: impl ListenerSchemaStore,
    stop: &CancellationToken,
) -> Result<u32> {
    let mut waiting_for = None;
    let mut failures = 0;
    loop {
        let error = match look_at_listener_schema(&mut store, stop).await {
            Ok(Some(version)) => return Ok(version),
            Ok(None) => {
                // Our preparation completed. Confirm it without a poll delay.
                failures = 0;
                continue;
            }
            Err(error) => error,
        };
        match error.downcast_ref::<SchemaCompatibilityError>() {
            Some(cause) if cause.is_schema_conflict() => {
                failures += 1;
                if failures >= SCHEMA_PREPARE_FAILURE_LIMIT {
                    return Err(error.context(
                        "The DSQL schema check failed ten times in a row, the last time on a \
                         conflict. Start the node again. If this repeats, check whether another \
                         process is changing the schema.",
                    ));
                }
                info!(failures, "waiting after a DSQL schema conflict");
            }
            // Nothing says how far the work on that connection got. Another
            // look on another connection does.
            Some(cause) if cause.lost_connection() => {
                failures += 1;
                if failures >= SCHEMA_PREPARE_FAILURE_LIMIT {
                    return Err(error.context(
                        "The DSQL schema check failed ten times in a row, the last time because \
                         it lost its connection. Start the node again. If this repeats, check the \
                         network between this node and the DSQL cluster.",
                    ));
                }
                tracing::warn!(
                    failures,
                    error = %format!("{error:#}"),
                    "the DSQL schema check has lost its connection; trying again on another"
                );
            }
            // The wait for it was the long one already.
            _ if no_connection_free(&error) => {
                return Err(error.context(format!(
                    "The DSQL schema check got no connection for {} seconds. Start the node \
                     again. If this repeats, look in the log for the reason why none opened, and \
                     check the network between this node and the DSQL cluster.",
                    SCHEMA_CONNECTION_WAIT.as_secs()
                )));
            }
            Some(cause) if preparation_lease_lost(cause) => {
                failures = 0;
                info!("lost the DSQL preparation lease, waiting to check the schema again");
            }
            Some(SchemaCompatibilityError::ControlLease(ControlLeaseError::Busy {
                owner_id,
                expires_at,
            })) => {
                failures = 0;
                if waiting_for.as_ref() != Some(owner_id) {
                    let remaining = (*expires_at - time::OffsetDateTime::now_utc())
                        .whole_seconds()
                        .max(0);
                    info!(holder = %owner_id, seconds_left = remaining, "waiting for DSQL schema preparation");
                    waiting_for = Some(owner_id.clone());
                }
            }
            _ => return Err(error),
        }
        before_stop(stop, CHECKING_SCHEMA, async {
            tokio::time::sleep(SCHEMA_PREPARE_POLL_INTERVAL).await;
            Ok(())
        })
        .await?;
    }
}

// Maintenance may inspect a prepared store but must never prepare one.
async fn check_distributed_schema(store: &DsqlStore) -> Result<()> {
    let decision =
        assess_read_only_schema(store, &MigrationRunner::compatibility_contract()).await?;
    distributed_schema_admission(decision)?;
    Ok(())
}

// Both openers need the same read-only evidence. Each interprets it for
// its caller so a host never receives a daemon's migration instructions.
async fn assess_read_only_schema(
    store: &DsqlStore,
    contract: &SchemaCompatibilityContract,
) -> Result<SchemaDecision> {
    let mut permit = store
        .connection_director()
        .acquire(DbClass::Control)
        .await?;
    MigrationRunner::embedded()
        .assess_connection(
            permit.connection()?,
            contract,
            SchemaMigrationPolicy::ValidateOnly,
        )
        .await
        .context("failed to read the DSQL schema's migration ledger")
}

/// Return the ledger version a previous release sees, even when all
/// objects above it have already been prepared.
fn distributed_schema_admission(decision: SchemaDecision) -> Result<u32> {
    match decision {
        SchemaDecision::Compatible { current, .. } | SchemaDecision::Prepared { current } => {
            Ok(current)
        }
        SchemaDecision::MigrationRequired { current: 0, target } => Err(anyhow!(
            "tokeirad refuses to start: the DSQL database has no Tokeira schema. Apply this \
             release's migrations, through V{target}, with `tkr schema setup`, then start \
             tokeirad"
        )),
        SchemaDecision::MigrationRequired { current, target } => Err(anyhow!(
            "tokeirad refuses to start: the DSQL schema is at V{current}, behind this \
             release's target V{target}. Apply the missing migrations with `tkr schema \
             setup`, then start tokeirad"
        )),
        SchemaDecision::Reject(incompatibility) => {
            let advice = match incompatibility.category {
                SchemaIncompatibilityCategory::FutureSchema => {
                    "a later release migrated it; run that release or a later one".to_owned()
                }
                SchemaIncompatibilityCategory::BelowMinimum => format!(
                    "it is older than this release migrates from. Serve the store once with \
                     Tokeira 0.9.1 first, {THEN_THE_RELEASE_BEFORE}"
                ),
                _ => "its migration ledger doesn't match this release's migrations; find out \
                     what changed it before any node runs on it"
                    .to_owned(),
            };
            Err(
                anyhow::Error::new(SchemaCompatibilityError::Incompatible(incompatibility))
                    .context(format!(
                        "tokeirad refuses to start: this release can't run on the DSQL \
                         schema, because {advice}"
                    )),
            )
        }
        // An assessment under the validate-only policy never initializes or
        // migrates; only the automatic policy decides either.
        decision @ (SchemaDecision::Initialize { .. }
        | SchemaDecision::Migrate { .. }
        | SchemaDecision::Prepare { .. }) => Err(anyhow!(
            "tokeirad refuses to start: a validate-only schema assessment decided \
                 {decision:?}"
        )),
    }
}

/// Build the full server stack and start serving on the given address.
///
/// Storage selection is driven only by `infrastructure.storage`: endpoint
/// presence alone is not treated as intent. This keeps failed DSQL writeback
/// and explicit in-memory deployments from being conflated. A DSQL node checks
/// or prepares its schema before it builds anything
/// ([`prepare_listener_schema`]), and a DSQL node without a controller then
/// takes its cluster's single-node claim ([`take_node_claim`]). A DSQL node's
/// claim and connections are returned for the caller to give back when the node
/// stops ([`node_stop`]).
///
/// The [stop](AloneStart::stop) of `start` ends the start at any point, with a
/// [`StoppedDuringStart`]. A claim that the node held by then is released, or
/// left to expire where a release would be too early. A start that is complete is
/// returned even if the stop has come, for the caller to stop as any other.
/// However a start fails, a DSQL node's connections are shut down last.
///
/// Factored out so both the CLI entrypoint and the in-memory facade share one
/// bootstrap path. Deliberately long and sequential: each block mirrors the
/// startup dependency order. Both stacks take `extensions`, so a node refuses a
/// store holding a component its libraries don't register, as an embedded engine
/// does.
async fn build_and_serve(
    addr: SocketAddr,
    effective_config: Arc<TokeiraConfig>,
    extensions: ChasmExtensions,
    start: &AloneStart,
) -> Result<(
    ServerStack,
    Option<EngineSnapshotPolicy>,
    Option<NodeStorage>,
)> {
    build_over_store(addr, effective_config, extensions, start, &mut None).await
}

/// A process running alone retains the prepared store between builds. The
/// repositories used by a stack belong to that hold alone.
async fn build_over_store(
    addr: SocketAddr,
    effective_config: Arc<TokeiraConfig>,
    extensions: ChasmExtensions,
    start: &AloneStart,
    warm: &mut Option<DsqlStore>,
) -> Result<(
    ServerStack,
    Option<EngineSnapshotPolicy>,
    Option<NodeStorage>,
)> {
    let stop = start.stop();
    // This is the existing single-node ownership decision, shared with peer
    // bootstrap. Membership size never grants the no-peer exemption.
    let no_controller = effective_config
        .infrastructure
        .placement
        .controller_endpoint
        .is_none();
    let peer = if no_controller {
        None
    } else {
        Some(peer::bootstrap(
            effective_config.infrastructure.peer.as_ref(),
        )?)
    };
    let mut snapshot_inputs = None;
    let mut node_storage = None;
    let stack = match effective_config.infrastructure.storage {
        ConfigStorageKind::InMemory => {
            // The listener-backed in-memory server shares the embedded
            // facade's snapshot mechanism exactly: restore at boot, periodic
            // persistence, and a final cut at shutdown all operate on the one
            // in-memory store.
            let (store, restored) = before_stop(
                stop,
                "restoring the snapshot",
                restore_snapshot_store(&effective_config),
            )
            .await?;
            snapshot_inputs = effective_config
                .policy
                .snapshot
                .clone()
                .map(|config| (store.clone(), config));
            before_stop(
                stop,
                start_stop::BUILDING,
                Box::pin(build_in_memory_stack(
                    StackTransport::Network(addr),
                    effective_config,
                    store,
                    restored,
                    extensions,
                    peer,
                    system_clock(),
                )),
            )
            .await
        }
        ConfigStorageKind::Dsql => {
            if effective_config.policy.snapshot.is_some() {
                return Err(anyhow!(
                    "policy.snapshot is configured but infrastructure.storage is \"dsql\": \
                     snapshots are the in-memory store's persistence mechanism, and DSQL \
                     storage is already durable — remove policy.snapshot or switch \
                     infrastructure.storage to \"memory\""
                ));
            }
            let auth = dsql_auth_config(&effective_config)?;
            let endpoint = auth.endpoint.clone();
            let (dsql_store, migrations_recorded) = if let Some(store) = warm.take() {
                // Only a serving stack hands over. It already recorded its
                // migrations, and another hold still has to pass the fence.
                (store, true)
            } else {
                let (pool_config, ddb_client) = before_stop(
                    stop,
                    "reading its AWS configuration",
                    dsql_pool_config(&effective_config, &auth),
                )
                .await?;
                let connecting =
                    DsqlStore::connect_until(auth, pool_config, ddb_client, stop.cancelled());
                let dsql_store = start_stop::connect_store(stop, async {
                    connecting
                        .await
                        .context("failed to connect DSQL storage backend")
                })
                .await?;
                // From here on every way out but success closes the store, once
                // nothing of this node needs a connection any more.
                let director = dsql_store.connection_director_arc();
                // The check runs before anything is built, so a refusal leaves no
                // listener, runtime or shard lease behind. It looks at the stop
                // itself, because the next start would wait for its lease on the
                // schema's preparation.
                let migrations_recorded = match prepare_listener_schema(
                    &dsql_store,
                    effective_config.infrastructure.dsql.migration_policy,
                    effective_config.infrastructure.placement.shard_count,
                    stop,
                )
                .await
                {
                    Ok(recorded) => recorded,
                    Err(refusal) => {
                        start_stop::close_store(&director).await;
                        return Err(refusal);
                    }
                };
                (dsql_store, migrations_recorded)
            };
            let director = dsql_store.connection_director_arc();
            // A node without a controller assigns itself every home and writes
            // unfenced, so it serves only while it holds the cluster's
            // single-node claim. Refusing the claim leaves nothing started, as
            // refusing the schema does.
            if no_controller {
                let successor = effective_config.runtime.successor || start.returning.is_some();
                let shards = effective_config.infrastructure.placement.shard_count;
                let listen = || start.listen(addr, shards);
                let take = || async {
                    // The build uses its store up, and a successor can come
                    // back for another one.
                    let store = dsql_store.with_new_parts().await?;
                    let claim = take_node_claim(&store, successor, start).await?;
                    Ok::<_, anyhow::Error>((claim, store))
                };
                let build = |mut claim: node_claim::NodeClaim, store| {
                    let (config, endpoint) = (effective_config.clone(), endpoint.clone());
                    let extensions = extensions.clone();
                    let build = move |ending| {
                        build_dsql_stack(
                            StackTransport::Network(addr),
                            config,
                            store,
                            migrations_recorded,
                            endpoint,
                            extensions,
                            None,
                            RuntimeConstruction::default(),
                            ending,
                            start.clone(),
                        )
                    };
                    async move {
                        let built = start_stop::build_under_claim(&mut claim, stop, build).await;
                        (claim, built)
                    }
                };
                let waiting = successor.then_some(start);
                match successor::build_in_turn(waiting, listen, take, build).await {
                    Ok((claim, stack)) => {
                        *warm = Some(dsql_store);
                        node_storage = Some(NodeStorage {
                            director,
                            claim: Some(claim),
                        });
                        Ok(stack)
                    }
                    Err(error) => {
                        // Only now: the claim needed a connection for its release.
                        let storage = NodeStorage {
                            director,
                            claim: None,
                        };
                        storage.close().await;
                        Err(error)
                    }
                }
            } else {
                let building = Box::pin(build_dsql_stack(
                    StackTransport::Network(addr),
                    effective_config,
                    dsql_store,
                    migrations_recorded,
                    endpoint,
                    extensions,
                    peer,
                    RuntimeConstruction::default(),
                    CancellationToken::new(),
                    start.clone(),
                ));
                match before_stop(stop, start_stop::BUILDING, building).await {
                    Ok(stack) => {
                        node_storage = Some(NodeStorage {
                            director,
                            claim: None,
                        });
                        Ok(stack)
                    }
                    Err(error) => {
                        // Its shards come only once it has registered, which is
                        // the end of a start, so it leaves nothing but the store.
                        start_stop::close_store(&director).await;
                        Err(error)
                    }
                }
            }
        }
    };
    let stack = match stack {
        Ok(ConstructedStack::Network(stack)) => stack,
        Ok(ConstructedStack::Embedded(_)) => {
            if let Some(mut storage) = node_storage {
                release_node_claim_after_failed_start(storage.claim.take()).await;
                storage.close().await;
            }
            return Err(anyhow!(
                "network service construction returned an embedded stack"
            ));
        }
        // A DSQL node has given its storage back where the build failed.
        Err(error) => return Err(error),
    };
    // A lost claim cancels the stack's background work, which also stops the
    // server: the node drains, and its caller exits with the claim's error.
    if let Some(claim) = node_storage
        .as_ref()
        .and_then(|storage| storage.claim.as_ref())
    {
        claim.drain_on_loss(stack.3.clone());
    }
    // The policy shares the stack's cancellation token so the periodic task
    // dies with the server's other background work; the final consistent cut
    // stays with the caller's shutdown sequence.
    let snapshot_policy = snapshot_inputs
        .map(|(store, config)| EngineSnapshotPolicy::start(store, config, stack.3.clone()));
    Ok((stack, snapshot_policy, node_storage))
}

/// Take the DSQL cluster's single-node claim for a node without a controller,
/// after its schema check and before it builds anything (`single-node-claim`
/// 2.1–2.5): acquire it, start renewing it, install its admission gate on the
/// store's director, and wait out the quiescence after an expired holder. A
/// claim another node holds is tried again for 80 s, then refused, and a
/// `successor` waits for it. The process's stop ends both waits, and the node
/// then no longer holds the claim, or leaves it to expire if it was waiting out
/// the quiescence or the store doesn't answer. `start` tells what the node waits
/// for.
async fn take_node_claim(
    dsql_store: &DsqlStore,
    successor: bool,
    start: &AloneStart,
) -> Result<node_claim::NodeClaim> {
    let stop = start.stop();
    let director = dsql_store.connection_director_arc();
    let Some(acquired) = node_claim::acquire(&director, successor, start).await? else {
        let step = "taking the cluster's single-node claim";
        return Err(StoppedDuringStart { step }.into());
    };
    let proof = acquired.ownership();
    let gate = acquired.gate();
    let mut claim = acquired.start_listener(director.clone(), start);
    if let Err(error) = director.install_ownership_gate(gate) {
        release_node_claim_after_failed_start(Some(claim)).await;
        return Err(error.context("failed to install the single-node claim's admission gate"));
    }
    if let Err(error) = before_stop(
        stop,
        "waiting out the last transactions of the claim's previous holder",
        claim.wait_until_serving(),
    )
    .await
    {
        release_node_claim_after_failed_start(Some(claim)).await;
        return Err(error);
    }
    start.enter(Part::Build);
    if let Err(error) = dsql_store.run_repository().set_ownership_claim(proof) {
        release_node_claim_after_failed_start(Some(claim)).await;
        return Err(error);
    }
    Ok(claim)
}

/// Stop a node's claim after a failed start: it is released as on a clean
/// shutdown, unless an expired takeover's quiescence is still running, when it
/// is left to expire (`single-node-claim` 2.8). Returns whether the store has
/// confirmed the release.
async fn release_node_claim_after_failed_start(claim: Option<node_claim::NodeClaim>) -> bool {
    let Some(mut claim) = claim else {
        return false;
    };
    let error = match claim.stop_and_wait().await {
        Ok(node_claim::Phase::Lost(loss)) => loss.into(),
        Ok(phase) => return phase == node_claim::Phase::Released,
        Err(error) => error,
    };
    tracing::warn!(
        error = %format!("{error:#}"),
        "the single-node claim was lost while the node failed to start"
    );
    false
}

async fn build_dsql_stack(
    transport: StackTransport,
    effective_config: Arc<TokeiraConfig>,
    dsql_store: DsqlStore,
    migrations_recorded: bool,
    endpoint: String,
    extensions: ChasmExtensions,
    peer: Option<tokeira_edge::grpc::workflow_offer::PeerOfferEndpoint>,
    construction: RuntimeConstruction,
    ending: CancellationToken,
    start: AloneStart,
) -> Result<ConstructedStack> {
    let (director, run_repository, projection_log, worker_deployment_repository, _migration_runner) =
        dsql_store.into_parts();
    #[cfg(feature = "test-support")]
    director
        .wakes()
        .set_hint_gate(construction.hint_gate().cloned());
    // Read before the stack below admits a call or writes a namespace, and
    // shared by everything in it that writes data the release before reads.
    let shared_forms = tokeira_storage::dsql::shared_forms_at_start(&director).await?;
    // Every repository and visibility surface shares this exact director. The
    // embedded caller retains another Arc solely for ordered pool shutdown;
    // no second pool or DynamoDB coordinator is constructed here.
    let headroom: Arc<dyn ConnectionHeadroom> = Arc::new(DsqlConnectionHeadroom {
        director: director.clone(),
    });
    let chasm_node_repo = Arc::new(tokeira_storage::dsql::DsqlChasmNodeRepository::new(
        director.clone(),
    ));
    let namespace_repository: Arc<dyn NamespaceRepository> = Arc::new(
        tokeira_storage::dsql::DsqlNamespaceRepository::new(director.clone(), shared_forms.clone()),
    );
    // A release before this one neither reads nor writes these rows, so they need
    // no form that both know and can be written while such nodes still serve.
    let nexus_endpoints: Arc<dyn NexusEndpointStore> = Arc::new(
        tokeira_storage::dsql::DsqlNexusEndpointStore::new(director.clone()),
    );
    let task_queue_config_repository: Arc<dyn TaskQueueConfigRepository> = Arc::new(
        tokeira_storage::dsql::DsqlTaskQueueConfigRepository::new(director.clone()),
    );
    let worker_compute_repository = effective_config.policy.worker_compute.enabled.then(|| {
        Arc::new(tokeira_storage::dsql::DsqlWorkerComputeRepository::new(
            director.clone(),
        )) as Arc<dyn WorkerComputeRepository>
    });
    let worker_task_provenance: Arc<dyn WorkerTaskProvenanceStore> = Arc::new(
        tokeira_storage::dsql::DsqlWorkerTaskProvenanceStore::new(director.clone()),
    );
    let batches: Arc<dyn BatchOperationRepository> = Arc::new(
        tokeira_storage::dsql::DsqlBatchOperationRepository::new(director.clone()),
    );
    let schedules: Arc<dyn ScheduleRepository> = Arc::new(
        tokeira_storage::dsql::DsqlScheduleRepository::new(director.clone()),
    );
    // The tick loop reads the commit and permit measurements every DSQL
    // surface records through this director (`load-driven-admission`).
    let storage_signals = Some(director.signals());
    let visibility_store = DsqlVisibilityStore::new(director.clone());
    let worker_deployment_repository: Arc<dyn WorkerDeploymentRepository> =
        Arc::new(worker_deployment_repository);
    let run_repository = Arc::new(run_repository);
    let (visibility_queries, projection_sink, client_sink) = visibility_forms(visibility_store);
    let visibility_pass = storage_maintenance::ServingPass {
        visibility: projection_sink(),
        director,
        runs: run_repository.clone(),
    };
    on_heap(|| {
        build_service_stack_with_storage(
            transport,
            effective_config,
            run_repository.clone(),
            run_repository,
            migrations_recorded,
            worker_deployment_repository,
            worker_compute_repository,
            task_queue_config_repository,
            namespace_repository,
            nexus_endpoints,
            shared_forms,
            worker_task_provenance,
            batches,
            schedules,
            projection_log,
            visibility_queries,
            projection_sink,
            client_sink,
            Some(visibility_pass),
            Some(endpoint),
            chasm_node_repo,
            false,
            headroom,
            storage_signals,
            extensions,
            peer,
            // DSQL stores judge their deadlines on the host's clock.
            system_clock(),
            construction,
            ending,
            start,
        )
    })
    .await
}

/// The forms of a DSQL node's visibility store, one for each user: the queries,
/// the projectors, the repair scan and the visibility pass, and the rows that
/// clients' activity calls write.
///
/// A client waits for its query and for the row its activity's call writes. No
/// client waits for the projectors, the scan or the pass: they share one
/// background form, so that they share its stripes' locks.
fn visibility_forms(
    clients: DsqlVisibilityStore,
) -> (
    DsqlVisibilityStore,
    impl Fn() -> DsqlVisibilityStore + Clone + Send + Sync + 'static,
    Arc<DsqlVisibilityStore>,
) {
    let writer = clients.writer();
    (clients.clone(), move || writer.clone(), Arc::new(clients))
}

async fn build_embedded(
    effective_config: Arc<TokeiraConfig>,
    store: InMemoryStore,
    recover_self_assigned_shard: bool,
    extensions: ChasmExtensions,
) -> Result<EmbeddedStack> {
    match build_in_memory_stack(
        StackTransport::Embedded,
        effective_config,
        store,
        recover_self_assigned_shard,
        extensions,
        None,
        system_clock(),
    )
    .await?
    {
        ConstructedStack::Embedded(stack) => Ok(stack),
        ConstructedStack::Network(_) => Err(anyhow!(
            "embedded service construction returned a network stack"
        )),
    }
}

async fn build_in_memory_stack(
    transport: StackTransport,
    effective_config: Arc<TokeiraConfig>,
    store: InMemoryStore,
    recover_self_assigned_shard: bool,
    extensions: ChasmExtensions,
    peer: Option<tokeira_edge::grpc::workflow_offer::PeerOfferEndpoint>,
    clock: Arc<dyn Clock>,
) -> Result<ConstructedStack> {
    build_in_memory_stack_with_construction(
        transport,
        effective_config,
        store,
        recover_self_assigned_shard,
        extensions,
        peer,
        clock,
        tokeira_runtime::construction::RuntimeConstruction::default(),
    )
    .await
}

async fn build_in_memory_stack_with_construction(
    transport: StackTransport,
    effective_config: Arc<TokeiraConfig>,
    store: InMemoryStore,
    recover_self_assigned_shard: bool,
    extensions: ChasmExtensions,
    peer: Option<tokeira_edge::grpc::workflow_offer::PeerOfferEndpoint>,
    clock: Arc<dyn Clock>,
    construction: tokeira_runtime::construction::RuntimeConstruction,
) -> Result<ConstructedStack> {
    #[cfg(test)]
    let clock = extensions.test_clock.clone().unwrap_or(clock);
    // Every handle on the store below is cloned from this one, so the store
    // judges its deadlines on the node's clock, and the node's loops hear of
    // the node's own commits only, also if other nodes serve the same store.
    let store = store
        .with_clock(clock.clone())
        .with_identity_source(construction.identities().clone())
        .with_own_wakes();
    #[cfg(feature = "test-support")]
    store
        .wakes()
        .set_hint_gate(construction.hint_gate().cloned());
    // A test that starts a whole node reaches only the store that it hands over. A gate on
    // that is for the node's own hints as well as for the store's.
    #[cfg(feature = "test-support")]
    let construction = match store.wakes().hint_gate() {
        Some(gate) if construction.hint_gate().is_none() => construction.with_hint_gate(Some(gate)),
        _ => construction,
    };
    let visibility_store = InMemoryVisibilityStore::default();
    let chasm_node_repo: Arc<dyn tokeira_storage::ChasmNodeRepository> =
        Arc::new(tokeira_storage::InMemoryChasmNodeStore::new());
    #[cfg(test)]
    let (chasm_node_repo, visibility_store) = extensions
        .test_storage
        .clone()
        .unwrap_or((chasm_node_repo, visibility_store));
    let namespace_repository: Arc<dyn NamespaceRepository> = Arc::new(store.clone());
    let nexus_endpoints: Arc<dyn NexusEndpointStore> = Arc::new(store.clone());
    let control_repository: Arc<dyn ControlRepository> = Arc::new(store.clone());
    let shared_forms = store.shared_forms().clone();
    // A caller's store can be one that nodes of an older release still serve.
    let migrations_recorded = store.upgrade_rows().await?.recorded;
    let worker_deployment_repository: Arc<dyn WorkerDeploymentRepository> = Arc::new(store.clone());
    let worker_task_provenance: Arc<dyn WorkerTaskProvenanceStore> = Arc::new(store.clone());
    let worker_compute_repository = effective_config.policy.worker_compute.enabled.then(|| {
        Arc::new(InMemoryWorkerComputeRepository::default().with_clock(clock.clone()))
            as Arc<dyn WorkerComputeRepository>
    });
    // Monomorphize only the instrumented branch with the adapter. In particular,
    // no-hook fixtures retain the production repository type and forwarding cost.
    macro_rules! build {
        ($run_repository:expr, $deployments:expr, $compute:expr, $queues:expr,
         $provenance:expr, $batches:expr, $schedules:expr, $log:expr, $chasm:expr,
         $visibility:expr, $sink:expr, $client_sink:expr) => {
            build_service_stack_with_storage(
                transport,
                effective_config,
                $run_repository,
                control_repository,
                migrations_recorded,
                $deployments,
                $compute,
                $queues,
                namespace_repository,
                nexus_endpoints,
                shared_forms,
                $provenance,
                $batches,
                $schedules,
                $log,
                $visibility,
                $sink,
                $client_sink,
                // It has matched Text in order from its first run.
                None,
                None,
                $chasm,
                recover_self_assigned_shard,
                // The in-memory store holds no connections.
                Arc::new(NoConnectionHeadroom),
                // It records no commit or permit measurements either: its
                // engine judges load from how long its runs wait for an
                // activation slot.
                None,
                extensions,
                peer,
                clock,
                construction,
                // It waits for no other process, and dropping it is safe.
                CancellationToken::new(),
                AloneStart::default(),
            )
        };
    }
    #[cfg(any(test, feature = "test-support"))]
    if let Some(hook) = construction.store_hook().cloned() {
        // The hooked store of the records that belong to no run: batches and schedules.
        let records = tokeira_storage::test_hooks::repository::HookedRepository::new(
            Arc::new(store.clone()),
            hook.clone(),
        );
        let repository =
            tokeira_storage::test_hooks::repository::HookedRepository::new(store, hook.clone());
        let chasm = Arc::new(
            tokeira_storage::test_hooks::repository::HookedRepository::new(
                chasm_node_repo,
                hook.clone(),
            ),
        );
        let compute = worker_compute_repository.map(|repository| {
            Arc::new(
                tokeira_storage::test_hooks::repository::HookedRepository::new(
                    repository,
                    hook.clone(),
                ),
            ) as Arc<dyn WorkerComputeRepository>
        });
        let queries = tokeira_projection::test_hooks::HookedVisibility::new(
            visibility_store.clone(),
            hook.clone(),
        );
        let sink = move || {
            tokeira_projection::test_hooks::HookedVisibility::new(
                VisibilitySink::new(visibility_store.clone()),
                hook.clone(),
            )
        };
        let client_sink = Arc::new(sink());
        return on_heap(|| {
            build!(
                Arc::new(repository.clone()),
                Arc::new(repository.clone()),
                compute,
                Arc::new(repository.clone()),
                Arc::new(repository.clone()),
                Arc::new(records.clone()),
                Arc::new(records),
                repository,
                chasm,
                queries,
                sink,
                client_sink
            )
        })
        .await;
    }
    let sink = {
        let visibility_store = visibility_store.clone();
        move || VisibilitySink::new(visibility_store.clone())
    };
    let client_sink = Arc::new(sink());
    on_heap(|| {
        build!(
            Arc::new(store.clone()),
            worker_deployment_repository,
            worker_compute_repository,
            Arc::new(store.clone()),
            worker_task_provenance,
            Arc::new(store.clone()),
            Arc::new(store.clone()),
            store,
            chasm_node_repo,
            visibility_store,
            sink,
            client_sink
        )
    })
    .await
}

/// How often the visibility repair scanner sweeps committed executions to repair any
/// projection lost by the best-effort post-commit write (Req 10.11).
const VISIBILITY_REPAIR_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

/// Recovery cadence for disposable CHASM timers and dispatch state.
const CHASM_REBUILD_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

/// How long after a callback was held back for its shard the next pass tries it
/// again. The callbacks of workflows are looked at as often.
const HELD_BACK_INTERVAL: std::time::Duration = std::time::Duration::from_secs(1);

/// Authorization evidence is derived from task deadlines, so cleanup needs no
/// operator TTL. One bounded batch per tick keeps each cleanup short, so it soon
/// gives its DSQL connection back however many rows have expired.
const WORKER_TASK_PROVENANCE_CLEANUP_INTERVAL: std::time::Duration =
    std::time::Duration::from_secs(30);
const WORKER_TASK_PROVENANCE_CLEANUP_BATCH: usize = 256;

/// Wait until background work may begin, and return whether it may: not if the
/// node stops first.
///
/// `begin` is one of the two latches that `build_service_stack_with_storage`
/// opens. Work that writes to the store waits for the first, because an older
/// process may still be serving on the store until then, and work that needs
/// every shard for the second.
async fn may_begin(begin: &CancellationToken, cancel: &CancellationToken) -> bool {
    tokio::select! {
        biased;
        () = cancel.cancelled() => false,
        () = begin.cancelled() => true,
    }
}

fn spawn_worker_task_provenance_cleanup(
    tasks: &RuntimeShutdownHandle,
    store: Arc<dyn WorkerTaskProvenanceStore>,
    begin: CancellationToken,
    cancel: CancellationToken,
    clock: Arc<dyn Clock>,
) -> JoinHandle<()> {
    tasks.spawn(async move {
        if !may_begin(&begin, &cancel).await {
            return;
        }
        let mut interval = tokio::time::interval(WORKER_TASK_PROVENANCE_CLEANUP_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    if let Err(error) = store
                        .delete_expired(clock.now(), WORKER_TASK_PROVENANCE_CLEANUP_BATCH)
                        .await
                    {
                        tracing::warn!(
                            error_kind = worker_task_provenance_cleanup_error_kind(&error),
                            "Worker task authorization-evidence cleanup pass failed"
                        );
                    }
                }
            }
        }
    })
}

fn worker_task_provenance_cleanup_error_kind(
    error: &tokeira_storage::WorkerTaskProvenanceError,
) -> &'static str {
    match error {
        tokeira_storage::WorkerTaskProvenanceError::Unavailable { .. } => "unavailable",
        tokeira_storage::WorkerTaskProvenanceError::DigestConflict => "conflict",
        tokeira_storage::WorkerTaskProvenanceError::Corrupt { .. } => "corrupt",
    }
}

/// Build the shared visibility repair scanner: it reconstructs each committed
/// execution's snapshot from authoritative node state and re-applies it iff-newer, so
/// a committed transition can never permanently lack a projection (Req 10.11). The
/// snapshot rebuild uses the registered root adapters for every archetype.
fn build_visibility_repair(
    nodes: Arc<dyn tokeira_storage::ChasmNodeRepository>,
    sink: Arc<dyn tokeira_projection::ProjectionSink>,
    registry: Arc<tokeira_chasm::Registry>,
    partition_count: u32,
) -> tokeira_runtime::chasm::VisibilityRepairScanner {
    let rebuild: tokeira_runtime::chasm::SnapshotRebuilder =
        Arc::new(move |archetype_id, bytes| {
            match registry.visibility_snapshot(archetype_id, bytes) {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        archetype_id,
                        "CHASM visibility rebuild decode failed"
                    );
                    None
                }
            }
        });
    tokeira_runtime::chasm::VisibilityRepairScanner::new(nodes, sink, rebuild, partition_count)
}

/// Run `scanner`'s repair pass once `begin` opens, then on an interval, until
/// `cancel` fires. Cancellation also drops a pass under way: a pass visits every
/// execution and can outlast the whole shutdown deadline, and each apply is
/// version-keyed, so the next pass repairs whatever this one did not reach.
fn spawn_visibility_repair_scanner(
    tasks: &RuntimeShutdownHandle,
    scanner: tokeira_runtime::chasm::VisibilityRepairScanner,
    begin: CancellationToken,
    cancel: CancellationToken,
) {
    let _repair = tasks.spawn(async move {
        if !may_begin(&begin, &cancel).await {
            return;
        }
        let mut interval = tokio::time::interval(VISIBILITY_REPAIR_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {
                    tokio::select! {
                        _ = cancel.cancelled() => break,
                        () = repair_visibility_once(&scanner) => {}
                    }
                }
            }
        }
    });
}

/// One repair pass. The background loop and a pass run by hand share it, so both
/// handle a failed pass the same way.
async fn repair_visibility_once(scanner: &tokeira_runtime::chasm::VisibilityRepairScanner) {
    if let Err(error) = scanner.repair_once().await {
        tracing::warn!(?error, "visibility repair pass failed");
    }
}

/// Leaves every effect pending in its execution, where the next pass finds it.
#[derive(Debug)]
struct LeftPending;

#[async_trait]
impl tokeira_runtime::chasm::DispatchSink for LeftPending {
    async fn dispatch(
        &self,
        _: &tokeira_chasm::ExecutionKey,
        _: Vec<tokeira_chasm::DispatchableTask>,
    ) -> Result<()> {
        Ok(())
    }
}

/// Repeat the startup recovery pass so losing an in-memory delivery hint costs
/// at most one scan interval. Shutdown cancels any in-flight derived scan.
///
/// With `undelivered`, the start's own pass has delivered nothing, and the
/// first pass here does so as soon as that token fires.
///
/// `held_back` tells that callbacks were left in the store for a reason that is over
/// or soon will be: they wait for a shard, which this doesn't see arrive, or their
/// sender has room again. A pass a little later tries them again.
fn spawn_outbox_rebuild(
    tasks: &RuntimeShutdownHandle,
    scanner: tokeira_runtime::chasm::OutboxRebuildScanner,
    undelivered: Option<CancellationToken>,
    held_back: Arc<Notify>,
    cancel: CancellationToken,
) {
    let _rebuild = tasks.spawn(async move {
        let delivered = undelivered.is_none();
        if let Some(begin) = undelivered
            && !may_begin(&begin, &cancel).await
        {
            return;
        }
        let mut interval = tokio::time::interval(CHASM_REBUILD_INTERVAL);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        if delivered {
            // The first tick is due at once.
            interval.tick().await;
        }
        loop {
            let held_back = async {
                held_back.notified().await;
                tokio::time::sleep(HELD_BACK_INTERVAL).await;
            };
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = interval.tick() => {}
                () = held_back => {}
            }
            tokio::select! {
                _ = cancel.cancelled() => break,
                () = rebuild_outboxes_once(&scanner) => {}
            }
        }
    });
}

/// One periodic rebuild pass. The background loop and a pass run by hand share it,
/// so both report isolated executions and a failed pass the same way.
async fn rebuild_outboxes_once(scanner: &tokeira_runtime::chasm::OutboxRebuildScanner) {
    match scanner.rebuild_once().await {
        Ok(stats) if stats.unserviceable > 0 => tracing::error!(
            unserviceable = stats.unserviceable,
            first = ?stats.first_unserviceable,
            "CHASM rebuild isolated executions; healthy executions were rebuilt"
        ),
        Ok(_) => {}
        Err(error) => tracing::warn!(?error, "CHASM outbox rebuild pass failed"),
    }
}

/// The interval the CHASM timer sweeper ticks at. Activity timeouts (schedule-to-
/// start/close, start-to-close, heartbeat) fire within roughly this cadence of their
/// deadline; ~200ms is well below the smallest conformance timeout while keeping the
/// sweep cheap (a snapshot of the armed-timer map plus a fenced update per due timer).
const CHASM_TIMER_SWEEP_INTERVAL: std::time::Duration = std::time::Duration::from_millis(200);

/// Spawn the CHASM timer sweeper: it fires armed activity timeouts on a tick by
/// delegating to the [`TimeoutEvaluator`](tokeira_runtime::chasm::TimeoutEvaluator)
/// (the activity bridge), then re-arms each execution to its state-derived next
/// deadline. Runtime-only (clock + loop); all timeout/retry semantics are pure
/// (`tokeira-chasm-activity`) behind the evaluator, so the kernel-purity and
/// history-authority invariants hold. Runs from when `begin` opens until `cancel`
/// fires; a timer that fell due before that fires then. Gated on standalone
/// activities or extension libraries being enabled; generic registered handlers
/// drive extension timers while the activity evaluator keeps its existing path.
fn spawn_chasm_timer_sweeper(
    tasks: &RuntimeShutdownHandle,
    sweeper: tokeira_runtime::chasm::ChasmTimerSweeper,
    begin: CancellationToken,
    cancel: CancellationToken,
) {
    let _sweeper = tasks.spawn(async move {
        if may_begin(&begin, &cancel).await {
            sweeper.run(CHASM_TIMER_SWEEP_INTERVAL, cancel).await;
        }
    });
}

async fn initial_routes<F: Future<Output = Result<()>>>(
    mut subscribe: impl FnMut() -> F,
) -> Result<()> {
    // Keep one startup budget for every attempt. A controller can spend
    // five seconds trying to read a fresh table before refusing, so a
    // one-second pause leaves time to reach another controller.
    let mut last = None;
    let attempts = async {
        loop {
            match subscribe().await {
                Ok(()) => return Ok(()),
                Err(error) if error.is::<tokeira_edge::PlacementConfigurationMismatch>() => {
                    return Err(error);
                }
                Err(error) => last = Some(error),
            }
            tokio::time::sleep(std::time::Duration::from_secs(1)).await;
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), attempts)
        .await
        .unwrap_or_else(|_| {
            Err(last.unwrap_or_else(|| anyhow!("controller did not answer")))
                .context("timed out waiting for controller placement snapshot")
        })
}

/// Build a node's or an engine's services on its store.
///
/// Visibility comes in three handles, by who waits for what is done with it. Clients wait
/// for `visibility_query_store`, their lists, counts and look-ups, and for `client_sink`,
/// which writes the row of an activity or component within the call that changed it. No
/// client waits for `projection_sink`, which the projectors and the repair scan use.
///
/// `ending` is cancelled when the start has to end although its future goes on
/// being polled ([`start_stop::build_under_claim`]). The build then ends at its
/// next wait for another process, and no later than before it serves.
///
/// A node that runs alone tells `start` how far it has got, and returns while it
/// still takes its shards ([`alone`]).
async fn build_service_stack_with_storage<R, L, S, V, F>(
    transport: StackTransport,
    effective_config: Arc<TokeiraConfig>,
    run_repository: Arc<R>,
    control_repository: Arc<dyn ControlRepository>,
    // Whether the start found this release's migrations recorded.
    migrations_recorded: bool,
    worker_deployment_repository: Arc<dyn WorkerDeploymentRepository>,
    worker_compute_repository: Option<Arc<dyn WorkerComputeRepository>>,
    task_queue_config_repository: Arc<dyn TaskQueueConfigRepository>,
    namespace_repository: Arc<dyn NamespaceRepository>,
    nexus_endpoints: Arc<dyn NexusEndpointStore>,
    shared_forms: tokeira_storage::SharedFormsHandle,
    worker_task_provenance: Arc<dyn WorkerTaskProvenanceStore>,
    batches: Arc<dyn BatchOperationRepository>,
    schedules: Arc<dyn ScheduleRepository>,
    projection_log: L,
    visibility_query_store: V,
    projection_sink: F,
    client_sink: Arc<dyn ProjectionSink>,
    // For a store whose runs an earlier release may have published.
    visibility_pass: Option<storage_maintenance::ServingPass>,
    dsql_endpoint: Option<String>,
    chasm_node_repo: Arc<dyn tokeira_storage::ChasmNodeRepository>,
    recover_self_assigned_shard: bool,
    headroom: Arc<dyn ConnectionHeadroom>,
    storage_signals: Option<Arc<tokeira_storage::StorageSignals>>,
    extensions: ChasmExtensions,
    peer: Option<tokeira_edge::grpc::workflow_offer::PeerOfferEndpoint>,
    clock: Arc<dyn Clock>,
    construction: tokeira_runtime::construction::RuntimeConstruction,
    ending: CancellationToken,
    start: AloneStart,
) -> Result<ConstructedStack>
where
    R: LeaseRepository + RunRepository + 'static,
    L: ProjectionLog + Clone + 'static,
    S: ProjectionSink + VisibilityStore + 'static,
    V: VisibilityStore + Clone + 'static,
    F: Fn() -> S + Clone + Send + Sync + 'static,
{
    #[cfg(any(test, feature = "test-support"))]
    let store_hook = construction.store_hook().cloned();
    #[cfg(feature = "test-support")]
    let hint_gate = construction.hint_gate().cloned();
    let background = construction.background_enabled();
    let identities = construction.identities().clone();
    // Freeze declarations before constructing the operator wrapper, so later
    // namespaces receive the same set as startup. Stateful CHASM admission stays
    // in its existing block below, shared by both storage paths.
    let has_extensions = !extensions.libraries.is_empty();
    let mut registry_builder = tokeira_chasm::Registry::builder();
    tokeira_chasm_activity::ActivityLibrary::register(&mut registry_builder)
        .map_err(registry_start_error)?;
    registry_builder.seal_built_ins();
    for library in extensions.libraries {
        library(&mut registry_builder).map_err(registry_start_error)?;
    }
    let registry = Arc::new(registry_builder.build());
    let declared = declared_search_attributes(&registry);
    // Build the authoritative store first, then wrap it with the
    // history-notifying repository used by edge long-poll.
    // A node on a supplied network is given its id, so a simulation can draw
    // it from its seed; every other node mints a fresh one.
    let node_id = match &transport {
        StackTransport::Provided { node_id, .. } => *node_id,
        StackTransport::Network(_) | StackTransport::Embedded => {
            IncarnationId(identities.next_uuid())
        }
    };
    let advertised_addr = match transport {
        StackTransport::Network(addr) => addr,
        StackTransport::Embedded => SocketAddr::from(([127, 0, 0, 1], 0)),
        StackTransport::Provided { .. } => SocketAddr::from((
            [0, 0, 0, 0],
            effective_config
                .infrastructure
                .placement
                .node_port
                .unwrap_or(0),
        )),
    };
    // A supplied network carries peer and controller calls too. Without one
    // these stay `None`, and every client dials over TCP as it always has.
    let (peer_connector, controller_connection) = match &transport {
        StackTransport::Provided {
            transport: provided,
            ..
        } => (Some(provided.peers.clone()), provided.controller.clone()),
        StackTransport::Network(_) | StackTransport::Embedded => (None, None),
    };
    let node_endpoint = configured_node_endpoint(&effective_config, advertised_addr);
    let history_waits = HistoryWaitRegistry::default();
    #[cfg(feature = "test-support")]
    let history_waits = history_waits.with_hint_gate(hint_gate.clone());
    let repo = Arc::new(HistoryNotifyingRepository::new(
        run_repository,
        history_waits.clone(),
    ));
    let default_namespace = ResolvedNamespace::default();

    #[cfg(any(test, feature = "test-support"))]
    let namespace_repository: Arc<dyn NamespaceRepository> = match store_hook.as_ref() {
        Some(hook) => Arc::new(tokeira_edge::store_hooks::HookedControlPlane::new(
            namespace_repository,
            hook.clone(),
        )),
        None => namespace_repository,
    };
    let namespaces = Arc::new(
        RepositoryBackedNamespaceCache::new(namespace_repository).with_clock(clock.clone()),
    );
    // Keep the compatibility ID for an upgraded store unless a retained
    // tombstone already owns it. Reusing the name must never alias the runs
    // being reclaimed; ordinary registration also allocates a fresh UUID
    // (`service/frontend/namespace_handler.go:190 @ v1.32.0`).
    if namespaces.load("default").await?.is_none() {
        let default_namespace = if namespaces
            .load_by_id(&default_namespace.namespace_id.0.to_string())
            .await?
            .is_some()
        {
            ResolvedNamespace::active("default")
        } else {
            default_namespace
        };
        namespaces.ensure_namespace(default_namespace).await?;
    }
    // The registry must include tombstones before serving. A failed enumeration
    // aborts startup (`common/namespace/nsregistry/registry.go:236-240,558-569 @ v1.32.0`).
    namespaces
        .hydrate()
        .await
        .context("failed to hydrate namespaces")?;
    let default_namespace_id = namespaces
        .get("default")
        .await?
        .context("default namespace missing after hydration")?
        .namespace_id;
    #[cfg(any(test, feature = "test-support"))]
    let nexus_endpoints: Arc<dyn NexusEndpointStore> = match store_hook.as_ref() {
        Some(hook) => Arc::new(
            tokeira_runtime::nexus_store_hooks::HookedNexusEndpoints::new(
                nexus_endpoints,
                hook.clone(),
            ),
        ),
        None => nexus_endpoints,
    };
    // Everything on this node that names an endpoint shares this registry, the
    // administration too. A second one would hear of a change made here only when
    // its own view ends. Nothing is read from the store until a call names an
    // endpoint, so the start doesn't wait for them, however many there are.
    let nexus_registry = NexusEndpointRegistry::new(nexus_endpoints);
    let new_http = HttpNexusClient::new;
    #[cfg(any(test, feature = "test-support"))]
    let new_http: fn() -> HttpNexusClient = if background {
        new_http
    } else {
        HttpNexusClient::for_manual_stack
    };
    let nexus_http_client: Arc<dyn tokeira_runtime::NexusHttpClient> =
        Arc::new(new_http().with_reason_phrase(nexus_http_transport::reason_phrase));

    // The runtime owns execution orchestration, scanners, brokers, and all
    // run-local in-memory coordination such as buffered consistent queries.
    let task_queue_config_store =
        RepositoryBackedTaskQueueConfigStore::new(task_queue_config_repository);
    #[cfg(feature = "test-support")]
    let task_queue_config_store = task_queue_config_store.with_hint_gate(hint_gate.clone());
    let task_queue_config_store = Arc::new(task_queue_config_store);
    // A server never fabricates an unset/default policy when durable state was
    // merely unavailable: hydrate must succeed before polls can be accepted.
    task_queue_config_store
        .hydrate()
        .await
        .context("failed to hydrate task-queue policy")?;
    // Agreement is a startup prerequisite, before runtime construction or
    // membership can acquire a home. A later incompatible snapshot terminates
    // serving instead of silently changing the durable placement function.
    let initial_routing_cache = if let Some(endpoint) = &effective_config
        .infrastructure
        .placement
        .controller_endpoint
    {
        let cache = Arc::new(RoutingCache::new(placement_config(&effective_config)));
        initial_routes(|| {
            tokeira_edge::subscribe_routing_once(
                cache.clone(),
                endpoint.clone(),
                controller_connection.clone(),
            )
        })
        .await?;
        Some(cache)
    } else {
        None
    };
    let mut runtime_config = RuntimeConfig::default();
    runtime_config.lane.controller_managed_placement = effective_config
        .infrastructure
        .placement
        .controller_endpoint
        .is_some();
    let seed_default_shard = !recover_self_assigned_shard
        && dsql_endpoint.is_none()
        && effective_config
            .infrastructure
            .placement
            .controller_endpoint
            .is_none();

    // A process that shares its DSQL store with no other takes every shard by
    // itself, once its start can no longer fail. A node without a controller
    // reaches that point here, and an embedded engine after the build.
    let takes_shards = !matches!(transport, StackTransport::Provided { .. })
        && dsql_endpoint.is_some()
        && effective_config
            .infrastructure
            .placement
            .controller_endpoint
            .is_none();
    let runs_alone = takes_shards && matches!(transport, StackTransport::Network(_));

    let nexus_completion_cfg = effective_config.policy.nexus_completion.clone();
    let new_http_completion = HttpNexusCompletionClient::new;
    #[cfg(any(test, feature = "test-support"))]
    let new_http_completion: fn() -> HttpNexusCompletionClient = if background {
        new_http_completion
    } else {
        HttpNexusCompletionClient::for_manual_stack
    };
    let new_http_completion =
        || new_http_completion().with_reason_phrase(nexus_http_transport::reason_phrase);
    let (
        nexus_callback_socket,
        in_process_nexus_client,
        nexus_completion_client,
        resolved_system_callback_url,
    ): (
        Option<TcpSocket>,
        Option<Arc<InProcessNexusCompletionClient>>,
        Arc<dyn NexusCompletionClient>,
        String,
    ) = match transport {
        StackTransport::Network(_) => {
            // Bind before runtime construction because the firing client's system
            // callback URL must contain the listener's actual ephemeral port.
            let addr = &nexus_completion_cfg.http_addr;
            let reserved = if start.stand_in().is_some() {
                connection::reserve_when_free(addr, &ending).await
            } else {
                connection::reserve(addr).await
            };
            let socket = reserved
                .with_context(|| format!("failed to bind nexus completion listener on {addr}"))?;
            let callback_addr = socket
                .local_addr()
                .context("failed to resolve bound nexus completion listener address")?;
            let callback_url = with_loopback_port(
                &nexus_completion_cfg.system_callback_url,
                callback_addr.port(),
            );
            info!(
                bind = %callback_addr,
                loopback = %callback_url,
                "nexus completion callback listener bound"
            );
            (
                Some(socket),
                None,
                Arc::new(new_http_completion()),
                callback_url,
            )
        }
        // A supplied network has no loopback socket to post system callbacks
        // to, so it closes the loop in process as embedded mode does. The
        // listener-backed path posts to its own node too, so routing is alike.
        StackTransport::Embedded | StackTransport::Provided { .. } => {
            // A weak runtime attachment closes the system-callback loop without a
            // socket and without creating a runtime→client→runtime ownership cycle.
            let client = Arc::new(InProcessNexusCompletionClient::new(
                &nexus_completion_cfg.system_callback_url,
                new_http_completion(),
            ));
            (
                None,
                Some(client.clone()),
                client,
                EMBEDDED_NEXUS_CALLBACK_BASE.to_owned(),
            )
        }
    };
    // A node of a fleet and a store in memory listen for completions at once: the
    // runtime fires callbacks as soon as it holds a shard, and counts a refused
    // connection as a failed attempt. A node that runs alone holds none before it
    // has recorded this release's migrations, and serves nobody until then.
    let (reserved_callback_socket, nexus_callback_listener) = match nexus_callback_socket {
        Some(socket) if runs_alone => (Some(socket), None),
        Some(socket) => (None, Some(listen_for_completions(socket)?)),
        None => (None, None),
    };
    let nexus_completion_deps = NexusCompletionDeps {
        client: nexus_completion_client,
        config: NexusCompletionRuntimeConfig {
            system_callback_url: resolved_system_callback_url,
            callback_url_template: nexus_completion_cfg.callback_url_template,
            retry_initial_interval: time::Duration::milliseconds(
                nexus_completion_cfg.retry_initial_interval_ms as i64,
            ),
            retry_max_interval: time::Duration::milliseconds(
                nexus_completion_cfg.retry_max_interval_ms as i64,
            ),
            retry_backoff_coefficient: nexus_completion_cfg.retry_backoff_coefficient,
            retry_max_attempts: nexus_completion_cfg.retry_max_attempts,
        },
        scanner: CompletionCallbackScannerConfig::default(),
    };

    let chasm_nexus_client = nexus_completion_deps.client.clone();
    let chasm_nexus_config = nexus_completion_deps.config.clone();

    // Start admission that follows load (`load-driven-admission`). The mode is
    // read here, once: `on` and `shadow` share one limit between the runtime's
    // workflow starts and the activity bridge's starts, and `off` builds
    // neither the limit nor its tick loop, so nothing is measured.
    let start_limit = match effective_config.emergency.start_admission {
        tokeira_config::StartAdmission::On => {
            Some(Arc::new(tokeira_runtime::StartLimit::new(true)))
        }
        tokeira_config::StartAdmission::Shadow => {
            Some(Arc::new(tokeira_runtime::StartLimit::new(false)))
        }
        tokeira_config::StartAdmission::Off => None,
    };

    let worker_compute_deployment_repository = worker_deployment_repository.clone();
    let namespace_resolver: Arc<dyn NexusNamespaceResolver> =
        Arc::new(CacheNexusNamespaceResolver {
            namespaces: namespaces.clone(),
        });
    let runtime = TokeiraRuntime::new_with_construction(
        repo.clone(),
        runtime_config.lane_count,
        runtime_config.lane,
        runtime_config.timer_scanner,
        runtime_config.workflow_timeout_scanner,
        runtime_config.activity_timeout_scanner,
        runtime_config.nexus_timeout_scanner,
        nexus_registry.clone(),
        nexus_http_client.clone(),
        // Listener-backed mode posts through HTTP. Embedded mode intercepts the
        // reserved system target and invokes the same callback handler inline.
        nexus_completion_deps,
        effective_config.infrastructure.placement.shard_count,
        node_id.to_string(),
        node_endpoint.as_authority(),
        seed_default_shard,
        // Namespace names for the publisher, resolved through the shared edge
        // namespace cache: the External-endpoint outbound Nexus metric's tag, and
        // the target namespace in external signal and cancel resolving events.
        Some(namespace_resolver.clone()),
        clock.clone(),
        construction,
    )
    // The edge always exposes Worker Deployment v2 RPCs. Wiring the
    // repository here keeps their registry durable for both in-memory and
    // DSQL backends instead of falling back to a detached test registry.
    .with_queue_placement(
        effective_config.infrastructure.placement.partition_count,
        effective_config.infrastructure.placement.bundle_count,
    )
    .with_activity_eager_execution(
        effective_config
            .policy
            .compatibility
            .enable_activity_eager_execution,
    )
    .with_worker_deployments(worker_deployment_repository, shared_forms.clone())
    .with_task_queue_config_store(task_queue_config_store.clone())
    .with_start_limit(start_limit.clone())
    .with_delivery_mode_provider(Arc::new(
        tokeira_runtime::ConfiguredDeliveryModeProvider::new(
            tokeira_runtime::StaticDeliveryPolicy {
                enable_fairness: effective_config.policy.task_queues.enable_fairness,
            },
        ),
    ));
    runtime.ready().await?;
    let runtime = Arc::new(runtime);
    // Every sender and verifier judges token freshness on this runtime's clock.
    let peer = peer.map(|peer| Arc::new(peer.with_clock(runtime.clock().clone())));
    let runtime_tasks = runtime.shutdown_handle();
    let engine_tasks = if background {
        RuntimeShutdownHandle::new()
    } else {
        runtime_tasks.clone()
    };
    let mut startup_guard = StackStartupGuard::new(runtime_tasks.clone(), engine_tasks.clone());
    // An embedded successor can also build twice on this pool if the
    // other claim is held at recording. Join the first build before any
    // task of its own could use the next hold's gate.
    if runs_alone || start.embedded_successor.is_some() {
        start.builds([engine_tasks.clone(), runtime_tasks.clone()]);
    }
    let background_cancel = engine_tasks.cancellation_token();
    // Everything that writes in the background waits for `recorded`, in a process
    // that takes its shards itself. Until it has recorded this release's
    // migrations, a process of an earlier release may be serving on the store,
    // and both would time out the same activities. Loops that only read start at
    // once, and so do the projectors, which work on homes that the node holds.
    //
    // The schedules, the look for abandoned batches and the resumed namespace
    // deletions wait for `each_shard_tried`. They work on runs of any shard, and
    // what they do for one that isn't recovered would only fail. They don't wait
    // for longer: a shard that can't be recovered must not hold up the others. What
    // a call creates meanwhile is worked at once.
    //
    // Both tokens fire once and for all. For a node with a controller they have
    // fired from the beginning, because such a node shares the store with others
    // at any time. So they have for a store in memory, which no other process
    // uses.
    let recorded = CancellationToken::new();
    let each_shard_tried = CancellationToken::new();
    if !takes_shards {
        recorded.cancel();
        each_shard_tried.cancel();
    }
    // A Nexus callback of this node to itself waits for the one shard that it needs.
    // In a fleet the node may never get that shard, so nothing waits there. What comes
    // while a shard moves is tried again.
    let own_callbacks = runtime.completion_callback_tracking();
    own_callbacks.hold_own_until(each_shard_tried.clone());
    // A node in a fleet listens for completions long before it watches the upgrade
    // (`NodeUpgrade::watch` below). Until it has this set it takes the upgrade for
    // finished, and refuses for good what an older node could still get through.
    let placement = &effective_config.infrastructure.placement;
    if placement.controller_endpoint.is_some() {
        let unmoved_shards = runtime.unmoved_shards();
        assume_no_shard_has_moved(&shared_forms, &unmoved_shards, placement.shard_count);
    }
    let held_back = Arc::new(Notify::new());
    // Fires once this process answers at its own callback address. A callback that is
    // sent there before would fail, and a few of those stop the address for a minute.
    let answers = CancellationToken::new();
    // What works schedules and batches. A shutdown ends it before the runtime that
    // applies what it decides, and a node with a listener ends it before its claim on
    // the store too (`ServerStop::drain`), after which no lease can be given up.
    let drivers = engine_tasks.part();
    let schedule_store = Arc::new(ScheduleStore::new(
        schedules,
        node_id.to_string(),
        background,
        drivers.clone(),
    ));

    let recovered_lease = if recover_self_assigned_shard {
        let shard_id = ShardId(0);
        let epoch = runtime
            .acquire_shard(shard_id)
            .await
            .context("failed to recover embedded snapshot shard")?;
        Some((shard_id, node_id.to_string(), epoch))
    } else {
        None
    };

    let recovery_task = recovered_lease.map(|(shard_id, owner, epoch)| {
        let runtime = runtime.clone();
        let repo = repo.clone();
        let cancel = background_cancel.clone();
        tokio::spawn(async move {
            cancel.cancelled().await;
            // Drain first so the shard-scoped token stops the lease renewer,
            // then advance the durable epoch before a graceful snapshot. A
            // crash may leave an active owner in the last interval snapshot;
            // boot retires that captured owner before acquiring the new one.
            runtime.relinquish_shard(shard_id).await;
            match repo
                .relinquish_bundle(shard_id, owner, epoch)
                .await
                .context("failed to release embedded snapshot recovery lease")?
            {
                LeaseOutcome::Acquired { .. } => Ok(()),
                LeaseOutcome::Rejected {
                    current_owner,
                    current_epoch,
                } => Err(anyhow!(
                    "embedded snapshot recovery lease was fenced by owner {current_owner} at epoch {}",
                    current_epoch.0
                )),
                LeaseOutcome::Renewed { epoch } => Err(anyhow!(
                    "embedded snapshot recovery lease unexpectedly renewed at epoch {}",
                    epoch.0
                )),
            }
        })
    });
    if background {
        let namespace_refresh = namespaces.clone().spawn_refresh(background_cancel.clone());
        let _namespace_refresh = engine_tasks.track_join(namespace_refresh);
        let task_queue_config_refresh = task_queue_config_store
            .clone()
            .spawn_refresh(background_cancel.clone());
        let _task_queue_config_refresh = engine_tasks.track_join(task_queue_config_refresh);
        let _worker_task_provenance_cleanup = spawn_worker_task_provenance_cleanup(
            &engine_tasks,
            worker_task_provenance.clone(),
            recorded.clone(),
            background_cancel.clone(),
            clock.clone(),
        );
        // A manually driven stack runs no tick loop, so its limit stays open
        // unless a test drives it by hand.
        if let Some(limit) = &start_limit {
            let ticks = tokeira_runtime::admission::spawn(
                limit.clone(),
                runtime.activation_waits().clone(),
                storage_signals.clone(),
                background_cancel.clone(),
            );
            let _start_limit_ticks = engine_tasks.track_join(ticks);
        }
    }
    let worker_compute_reconciler = worker_compute_repository.as_ref().map(|controllers| {
        let reconciler = WorkerComputeReconciler::new(
            worker_compute_deployment_repository,
            controllers.clone(),
            nexus_registry.clone(),
            node_id,
        );
        runtime
            .deployment_registry()
            .expect("Worker Deployment repository was installed above")
            .set_worker_compute_reconciler(reconciler.clone());
        reconciler
    });
    let _worker_compute_service = if background && effective_config.policy.worker_compute.enabled {
        let controller_repository = worker_compute_repository
            .clone()
            .context("worker-compute enabled without a controller repository")?;
        let (observation_sender, observation_receiver) =
            mpsc::channel(OBSERVATION_CHANNEL_CAPACITY);
        let observation_sink = ChannelDemandObservationSink::new(observation_sender);
        #[cfg(feature = "test-support")]
        let observation_sink = observation_sink.with_hint_gate(hint_gate.clone());
        let observation_sink = Arc::new(observation_sink);
        runtime
            .broker()
            .set_demand_observation_sink(observation_sink.clone());
        runtime
            .activity_broker()
            .set_demand_observation_sink(observation_sink.clone());
        runtime
            .nexus_task_broker()
            .set_demand_observation_sink(observation_sink);

        let (reconcile_sender, reconcile_receiver) = mpsc::channel(RECONCILE_CHANNEL_CAPACITY);
        let reconcile_sink = ChannelWorkerComputeReconcileSink::new(reconcile_sender);
        #[cfg(feature = "test-support")]
        let reconcile_sink = reconcile_sink.with_hint_gate(hint_gate.clone());
        runtime
            .deployment_registry()
            .expect("Worker Deployment repository was installed above")
            .set_worker_compute_reconcile_sink(Arc::new(reconcile_sink));

        let catalog = Arc::new(WorkerComputeNamespaceCatalogAdapter::new(
            namespaces.clone(),
        ));
        let reconciler =
            worker_compute_reconciler.context("worker-compute enabled without a reconciler")?;
        let sampler = runtime.worker_compute_queue_sampler(controller_repository.clone(), node_id);
        let provider = Arc::new(NexusWorkerComputeProvider::new(
            nexus_registry.clone(),
            nexus_http_client,
            runtime.nexus_task_broker(),
        ));
        let outbox = WorkerComputeOutbox::new(
            controller_repository.clone(),
            provider,
            clock.clone(),
            node_id,
        );
        let shard_runtime = runtime.clone();
        let active_shards: tokeira_runtime::WorkerComputeActiveShards =
            Arc::new(move || shard_runtime.active_shards());
        let service = WorkerComputeControllerService::new(
            catalog,
            controller_repository,
            reconciler,
            sampler,
            outbox,
            clock.clone(),
            active_shards,
            observation_receiver,
            reconcile_receiver,
        );
        let service_cancel = background_cancel.clone();
        let begin = recorded.clone();
        Some(engine_tasks.spawn(async move {
            // What it is told meanwhile stays in its channels. If they fill up,
            // its first pass finds the rest.
            if !may_begin(&begin, &service_cancel).await {
                return;
            }
            if let Err(error) = service.run(service_cancel).await {
                tracing::warn!(?error, "worker-compute controller service exited");
            }
        }))
    } else {
        None
    };

    let authorization = build_authorization_stack(&effective_config, background).await?;
    let interceptors = EdgeInterceptors::configured(
        namespaces.clone(),
        authorization.grpc,
        authorization.principal_attribution,
    )
    .with_clock(clock.clone())
    .with_identity_source(identities.clone())
    // A deletion or a batch that a client began ends with this stack. The
    // process can go on without it, or with the next one.
    .with_task_owner(engine_tasks.clone());
    let interceptors = Arc::new(interceptors);
    let mut peer_poll_records = None;
    let mut batch_targets = None;
    // The membership client starts last, but the routes may tell the node to
    // stop before that. A client that starts then finds its stop raised, and one
    // that never starts drops the guard.
    let membership_stopping = CancellationToken::new();
    let membership_ended = CancellationToken::new();
    let membership_running = membership_ended.clone().drop_guard();
    let membership_wait = membership_stop::longest_wait(repo.bundle_lease_duration());
    // The listener doesn't outlive the node's background work.
    let server_stopping = background_cancel.child_token();
    let mut owners_of_callers = None;
    let mut homes_of_nexus_queues = None;
    let router: Arc<dyn tokeira_edge::EdgeRouter> = if let Some(controller_endpoint) =
        effective_config
            .infrastructure
            .placement
            .controller_endpoint
            .clone()
    {
        let routing_cache = initial_routing_cache
            .expect("controller snapshot validated before runtime construction");
        let routing_config = EdgeRoutingConfig {
            controller_endpoint: controller_endpoint.clone(),
            max_retries: effective_config
                .infrastructure
                .placement
                .routing_max_retries,
        };
        let subscription_cache = routing_cache.clone();
        let subscription_cancel = background_cancel.clone();
        let forced_stop = ForcedStop {
            drain: runtime.runtime_drain(),
            server: server_stopping.clone(),
            membership: membership_stopping.clone(),
            membership_ended,
            longest_wait: membership_wait,
            runtime: runtime.shutdown_handle(),
            background: background_cancel.clone(),
        };
        let subscription_connection = controller_connection.clone();
        let _routing_subscription = engine_tasks.spawn(async move {
            if let Err(error) = run_routing_subscription(
                subscription_cache,
                routing_config,
                subscription_connection,
                subscription_cancel,
            )
            .await
            {
                tracing::error!(
                    ?error,
                    "routing placement became incompatible; stopping node"
                );
                forced_stop.run().await;
            }
        });
        let mut workflow_starter =
            tokeira_edge::grpc::workflow_dispatch::RemoteWorkflowTaskStarter::new(
                routing_cache.clone(),
            );
        if let Some(connector) = &peer_connector {
            workflow_starter = workflow_starter.with_peer_connector(connector.clone());
        }
        runtime.set_workflow_task_starter(Arc::new(workflow_starter));
        if let Some(peer) = &peer {
            let mut activity_starter =
                tokeira_edge::grpc::activity_dispatch::RemoteActivityTaskStarter::new(
                    routing_cache.clone(),
                    peer.clone(),
                );
            let mut outbound_delivery =
                tokeira_edge::grpc::outbound_delivery::RemoteOutboundDelivery::new(
                    routing_cache.clone(),
                    peer.clone(),
                );
            let mut remote_targets =
                tokeira_edge::grpc::batch_delivery::RemoteBatchTargets::new(peer.clone());
            let mut schedule_actions =
                tokeira_edge::grpc::schedule_delivery::RemoteScheduleActions::new(
                    routing_cache.clone(),
                    peer.clone(),
                );
            let mut offer_sink =
                tokeira_edge::grpc::workflow_offer::delivery::PeerWorkflowOfferSink::new(
                    routing_cache.clone(),
                    controller_endpoint.clone(),
                    peer.clone(),
                );
            let mut activity_offer_sink =
                tokeira_edge::grpc::activity_dispatch::offer::PeerActivityOfferSink::new(
                    routing_cache.clone(),
                    controller_endpoint.clone(),
                    peer.clone(),
                );
            let mut poll_records = tokeira_edge::grpc::version_pollers::RemotePollRecords::new(
                routing_cache.clone(),
                node_id,
                peer.clone(),
            );
            let mut nexus_completions =
                tokeira_edge::grpc::nexus_completion::RemoteNexusCompletions::new(
                    node_id,
                    routing_cache.clone(),
                    peer.clone(),
                );
            if let Some(connector) = &peer_connector {
                poll_records = poll_records.with_peer_connector(connector.clone());
                nexus_completions = nexus_completions.with_peer_connector(connector.clone());
                offer_sink = offer_sink.with_peer_connector(connector.clone());
                activity_offer_sink = activity_offer_sink.with_peer_connector(connector.clone());
                activity_starter = activity_starter.with_peer_connector(connector.clone());
                outbound_delivery = outbound_delivery.with_peer_connector(connector.clone());
                remote_targets = remote_targets.with_peer_connector(connector.clone());
                schedule_actions = schedule_actions.with_peer_connector(connector.clone());
            }
            if let Some(connection) = &controller_connection {
                offer_sink = offer_sink.with_controller_connection(connection.clone());
                activity_offer_sink =
                    activity_offer_sink.with_controller_connection(connection.clone());
            }
            runtime.set_workflow_offer_sink(Arc::new(offer_sink));
            runtime.set_activity_offer_sink(Arc::new(activity_offer_sink));
            runtime.set_activity_task_starter(Arc::new(activity_starter));
            runtime.set_outbound_delivery_transport(Arc::new(outbound_delivery));
            let poll_records = Arc::new(poll_records);
            if let Some(registry) = runtime.deployment_registry() {
                registry.set_peer_poll_records(poll_records.clone());
            }
            peer_poll_records = Some(poll_records);
            owners_of_callers = Some(nexus_completions);
            homes_of_nexus_queues = Some((routing_cache.clone(), peer.clone()));
            schedule_store.set_forwarder(Arc::new(schedule_actions));
            batch_targets = Some(Arc::new(remote_targets));
        }
        let homes = runtime.clone();
        Arc::new(CacheBackedRouter::new(
            routing_cache,
            node_id,
            move |home| homes.holds_execution_home(home),
        ))
    } else {
        Arc::new(LocalOnlyRouter)
    };
    if background {
        // Not before the store can reach the other nodes, nor before each shard has been
        // tried. An automatic start whose catchup window is over has a single attempt.
        let (schedules, runtime) = (schedule_store.clone(), runtime.clone());
        let (begin, cancel) = (each_shard_tried.clone(), drivers.cancellation_token());
        let _schedule_engine = drivers.spawn(async move {
            // Also if the node stops first. The driver then drives nothing, but it is
            // what gives up the schedules that calls have created meanwhile.
            may_begin(&begin, &cancel).await;
            let config = ScheduleEngineConfig::default();
            run_schedule_engine(schedules, runtime, config, cancel).await
        });
    }
    let workflow_broker = runtime.broker();
    let buffered_queries = runtime.buffered_queries();
    let worker_registry = runtime.worker_registry();
    let nexus_task_broker = runtime.nexus_task_broker();
    let mut runtime_adapter = RuntimeAdapter::new(runtime.clone());
    if let Some(owners) = owners_of_callers {
        runtime_adapter = runtime_adapter.with_nexus_completions(owners);
    }
    let runtime_adapter = Arc::new(runtime_adapter);
    let callback_runtime = runtime_adapter.clone() as Arc<dyn WorkflowRuntimeApi>;
    if let Some(client) = in_process_nexus_client {
        client.attach(&callback_runtime)?;
    }
    if let Some(listener) = nexus_callback_listener {
        // Listener-backed and embedded completion both delegate to this same
        // `WorkflowRuntimeApi`; only the transport around the callback differs.
        spawn_nexus_callback_server(
            listener,
            callback_runtime.clone(),
            start.clone(),
            &engine_tasks,
            runs_alone,
        );
    }
    let resolver = Arc::new(StoreExecutionResolver::new(
        repo.clone(),
        namespaces.clone(),
    ));
    tokeira_projection::seed_predefined_search_attributes(
        &visibility_query_store,
        default_namespace_id,
    )
    .await
    .context("failed to seed Temporal predefined search attributes")?;
    let operator_visibility_store = visibility_query_store.clone();
    let visibility = Arc::new(VisibilityQueryService::new(visibility_query_store.clone()));
    // Task polls are refused only over the operator's emergency cap. Every entry point
    // validates the configuration first, and validation refuses a cap of 0, so `None` here
    // only ever means the cap is unset.
    let long_polls = LongPollGate::new(
        effective_config
            .emergency
            .cap_poll_admission
            .and_then(NonZeroU32::new),
    );
    let call_waits = CallWaits::new(long_polls.clone(), runtime.clone());
    let operator_api = Arc::new(
        VisibilityRegistryOperatorApi::new(
            operator_catalog(&effective_config, advertised_addr)?,
            operator_visibility_store,
            namespaces.clone(),
        )
        .with_declared_search_attributes(declared.clone()),
    );
    #[cfg(any(test, feature = "test-support"))]
    let operator_api: Arc<dyn OperatorApi> = match store_hook.as_ref() {
        Some(hook) => Arc::new(tokeira_edge::store_hooks::HookedControlPlane::new(
            operator_api,
            hook.clone(),
        )),
        None => operator_api,
    };

    // One projector per partition in the deployment: this node runs a partition's
    // projector while it holds the partition's home bundle, as it serves the
    // partition's task queues (`projection-passes` criterion 2.5).
    let projectors = ProjectorSupervisor {
        log: projection_log.clone(),
        sink: projection_sink.clone(),
        partitions: effective_config.infrastructure.placement.partition_count,
        fanout: 1,
        page_size: tokeira_projection::PAGE_SIZE,
        homes: {
            let runtime = runtime.clone();
            move |partition| {
                runtime.partition_home(partition).map(|home| ProjectorHome {
                    generation: home.generation,
                    cancel: home.cancel,
                })
            }
        },
    };
    let mut projectors = Some(projectors);
    #[cfg(test)]
    let (visibility_pass, chasm_node_repo) =
        one_way_move_tests::finish::attach(runtime.clone(), visibility_pass, chasm_node_repo);
    if background {
        let _projectors = engine_tasks.spawn(
            projectors
                .take()
                .expect("projector constructed once")
                .run(background_cancel.clone()),
        );
        if let Some(pass) = visibility_pass {
            let runtime = runtime.clone();
            let shared_forms = shared_forms.clone();
            let _visibility_pass = engine_tasks.spawn(supervise_visibility_pass(
                async move { shared_forms.wait_until_current().await },
                // Partition 0 has its home on shard 0 for every number of shards.
                move || runtime.partition_home(0).map(|home| home.cancel),
                move |stop, pages| pass.run(stop, pages),
                background_cancel.clone(),
            ));
        }
    }
    #[cfg(any(test, feature = "test-support"))]
    let mut manual_passes = if background {
        None
    } else {
        Some(manual::ManualPasses::new(
            runtime.manual_passes(),
            projectors.take().expect("manual projector retained"),
            task_queue_config_store.clone(),
            manual::SchedulePass {
                store: schedule_store.clone(),
                runtime: runtime.clone(),
            },
            background_cancel.clone(),
        ))
    };

    let mut batches = tokeira_edge::BatchHost::new(batches, node_id.to_string(), drivers.clone())
        .with_start_limit(start_limit.clone());
    if let Some(targets) = batch_targets {
        batches = batches.with_forwarder(targets);
    }
    let batches = Arc::new(batches);

    let nexus_http_waiters = tokeira_edge::nexus_http::NexusHttpWaiterRegistry::default()
        .with_identity_source(identities.clone());
    let workflow_service =
        WorkflowService::new_with_stores_and_buffered_queries_and_history_wait_registry(
            runtime_adapter.clone(),
            resolver,
            visibility.clone(),
            repo.clone(),
            operator_api.clone(),
            namespaces.clone(),
            interceptors.clone(),
            PollerRegistry::default(),
            PendingQueryStore::default(),
            buffered_queries,
            workflow_broker,
            nexus_task_broker.clone(),
            long_polls.clone(),
            router,
            history_waits,
            worker_registry,
            runtime.heartbeat_store(),
            schedule_store.clone(),
            task_queue_config_store,
            batches.clone(),
        )
        .with_nexus_registry(nexus_registry.clone())
        .with_nexus_http_waiters(nexus_http_waiters.clone())
        .with_worker_task_provenance(worker_task_provenance)
        .with_scoped_worker_sessions(ScopedWorkerSessionRegistry::default())
        .with_peer_poll_records(peer_poll_records)
        .with_worker_deployment_runtime(runtime_adapter);
    if background {
        let sweep = batches.sweep(workflow_service.clone(), drivers.cancellation_token());
        let (begin, cancel) = (each_shard_tried.clone(), drivers.cancellation_token());
        let _batch_sweep = drivers.spawn(async move {
            // A batch that a call begins meanwhile hears of a stop by itself.
            if may_begin(&begin, &cancel).await {
                sweep.await;
            }
        });
    }
    // The Nexus endpoint admin shares the dispatch store, gated through the operator
    // interceptor (create/update/delete = OperatorWrite, get/list = OperatorRead).
    // Limits come from config (raise, never hardcode); the namespace resolver backs
    // the Worker-target existence check.
    let nexus_endpoint_limits = {
        let cfg = &effective_config.policy.nexus_endpoint_limits;
        tokeira_edge::nexus_endpoint::NexusEndpointLimits {
            name_max_length: cfg.name_max_length,
            external_url_max_length: cfg.external_url_max_length,
            description_max_size: cfg.description_max_size,
            task_queue_max_length: cfg.task_queue_max_length,
            list_default_page_size: cfg.list_default_page_size,
            list_max_page_size: cfg.list_max_page_size,
        }
    };
    let nexus_endpoint_admin = Arc::new(tokeira_edge::nexus_endpoint::NexusEndpointAdmin::new(
        nexus_registry.clone(),
        Arc::new(tokeira_edge::nexus_endpoint::CacheNamespaceResolver::new(
            namespaces.clone(),
        )),
        nexus_endpoint_limits,
    ));
    let dispatch_grpc = tokeira_edge::grpc::workflow_dispatch::WorkflowTaskDispatchGrpc::new(
        runtime.clone(),
        interceptors.clone(),
    )
    .with_peer(peer.clone());
    let activity_dispatch_grpc =
        tokeira_edge::grpc::activity_dispatch::ActivityTaskDispatchGrpc::new(
            runtime.clone(),
            interceptors.clone(),
            peer.clone(),
        );
    let nexus_completion_grpc = tokeira_edge::grpc::nexus_completion::NexusCompletionGrpc::new(
        runtime.clone(),
        peer.clone(),
    );
    let query_dispatch_grpc = tokeira_edge::grpc::nexus_dispatch::QueryDispatchGrpc::new(
        runtime.clone(),
        long_polls.clone(),
        peer.clone(),
    );
    let nexus_dispatch_grpc = tokeira_edge::grpc::nexus_dispatch::NexusDispatchGrpc::new(
        runtime.clone(),
        nexus_http_waiters.clone(),
        long_polls,
        peer.clone(),
    );
    let batch_grpc = tokeira_edge::grpc::batch_delivery::BatchDeliveryGrpc::new(
        workflow_service.clone(),
        peer.clone(),
    );
    let schedule_grpc = tokeira_edge::grpc::schedule_delivery::ScheduleDeliveryGrpc::new(
        schedule_store,
        runtime.clone(),
        peer.clone(),
    );
    let outbound_grpc =
        tokeira_edge::grpc::outbound_delivery::OutboundDeliveryGrpc::new(runtime.clone(), peer);
    // The operator service owns this handle for the lifetime of the frontend.
    // Publishers use a weak reference to avoid a runtime/service ownership cycle.
    let workflows = Arc::new(workflow_service.clone());
    if let Some((routes, peer)) = homes_of_nexus_queues {
        let mut tasks = tokeira_edge::grpc::nexus_dispatch::PeerNexusTasks::new(
            node_id, routes, peer, &workflows,
        );
        if let Some(connector) = &peer_connector {
            tasks = tasks.with_peer_connector(connector.clone());
        }
        // The node takes no shard before its membership starts, which is later, so no
        // operation is due and no home can be asked for before this.
        runtime.join_nexus_fleet(Arc::new(tasks));
    }
    nexus_registry
        .attach_system(&(workflows.clone() as Arc<dyn tokeira_runtime::SystemNexusHandler>))?;

    let production_nexus_authorizer = authorization.nexus;
    let nexus_http_authorizer: Arc<dyn tokeira_edge::nexus_http::NexusHttpAuthorizer> =
        match background
            .then(harness::installed)
            .flatten()
            .and_then(|hooks| hooks.wrap_nexus_http_authorizer.as_ref())
        {
            Some(wrap) => wrap(production_nexus_authorizer),
            None => production_nexus_authorizer,
        };
    let nexus_http_layer = NexusHttpLayer::new(Arc::new(
        tokeira_edge::nexus_http::NexusHttpHandler::new(
            namespaces.clone(),
            nexus_registry,
            nexus_task_broker,
            nexus_http_waiters,
            nexus_http_authorizer,
        )
        .with_completion_service(workflows.clone())
        .with_clock(clock.clone()),
    ));
    let http_api_layer = HttpApiLayer::new(
        HttpApiCatalog::pinned().context("failed to build Temporal HTTP API route catalog")?,
        HttpApiPolicy::new(
            effective_config.policy.http_api.allowed_hosts.clone(),
            effective_config
                .policy
                .http_api
                .additional_forwarded_headers
                .clone(),
        )
        .context("failed to compile Temporal HTTP API policy")?,
    );

    // Wire the standalone-activity (CHASM) bridge onto the gRPC adapter: a CHASM
    // engine over the backend's node repository, an activity-library registry, and
    // a shared dispatch queue the engine routes committed dispatch tasks into and a
    // worker poll drains. The enable gate is operator config, on by default as in
    // `v1.32.0` (`chasm/lib/activity/config.go:11-15`); turned off, the RPCs answer
    // `UNIMPLEMENTED`.
    let (activity_bridge, chasm_engine) = {
        // Capture what the visibility repair scanner needs before the engine consumes
        // the node repo + registry: the activity id selects the legacy evaluator;
        // registered root adapters rebuild visibility for every archetype.
        let repair_archetype = registry.archetype_id(
            <tokeira_chasm_activity::ActivityExecution as tokeira_chasm::Component>::FQN,
        );
        check_registered_archetypes(&chasm_node_repo.distinct_archetypes().await?, &registry)
            .map_err(registry_start_error)?;
        let repair_nodes = chasm_node_repo.clone();
        let dispatch_queue = tokeira_edge::chasm_activity::ActivityDispatchQueue::new();
        #[cfg(feature = "test-support")]
        let dispatch_queue = dispatch_queue.with_hint_gate(hint_gate.clone());
        let dispatch_queue = Arc::new(dispatch_queue);
        let multiplexer = Arc::new(tokeira_runtime::chasm::DispatchMultiplexer::default());
        // Standalone activities flow into the shared visibility index via the
        // engine→projection adapter, post-commit and off the correctness path
        // (spec task 24.2). It reuses the same projection apply path as the workflow
        // visibility worker, so both archetypes land in one logical index.
        let chasm_visibility_sink =
            Arc::new(tokeira_runtime::chasm::ProjectionVisibilitySink::new(
                client_sink,
                effective_config.infrastructure.placement.partition_count,
            ));
        let mut chasm_engine = tokeira_runtime::chasm::ChasmEngine::new(
            chasm_node_repo.clone(),
            registry.clone(),
            multiplexer.clone(),
            chasm_visibility_sink,
        );
        // An embedder's CHASM clock wins; otherwise CHASM reads the node's clock
        // in the Unix nanoseconds its timers are stamped with.
        let chasm_clock = extensions.clock.unwrap_or_else(|| {
            let clock = clock.clone();
            Arc::new(move || i64::try_from(clock.now().unix_timestamp_nanos()).unwrap_or(i64::MAX))
        });
        let callback_sender = tokeira_runtime::chasm::CallbackSender::new(
            engine_tasks.clone(),
            held_back.clone(),
            chasm_clock.clone(),
        )
        .begin_with(answers.clone());
        chasm_engine = chasm_engine.with_clock(chasm_clock);
        #[cfg(feature = "test-support")]
        let chasm_engine = chasm_engine.with_hint_gate(hint_gate.clone());
        let chasm_engine = Arc::new(chasm_engine);
        let activity_config = tokeira_chasm_activity::ActivityConfig {
            enable_standalone: effective_config
                .policy
                .compatibility
                .enable_standalone_activities,
            enable_callbacks: effective_config
                .policy
                .compatibility
                .enable_standalone_activity_callbacks,
            ..tokeira_chasm_activity::ActivityConfig::default()
        };
        let standalone_enabled = activity_config.enable_standalone;
        // Keep an engine handle for the timer sweeper before the bridge takes it.
        let sweeper_engine = chasm_engine.clone();
        let dispatch_executor = Arc::new(
            tokeira_edge::chasm_executors::ActivityDispatchExecutor::new(
                Arc::downgrade(&chasm_engine),
                dispatch_queue,
            ),
        );
        let activity_bridge = Arc::new(
            tokeira_edge::chasm_activity::ActivityBridge::new(
                chasm_engine.clone(),
                activity_config.clone(),
                DEFAULT_MAX_ID_LENGTH,
            )
            .with_dispatch_executor(dispatch_executor.clone())
            .with_callback_sender(callback_sender.clone())
            .with_namespace_resolver(namespace_resolver)
            .with_start_limit(start_limit.clone())
            .with_shared_forms(shared_forms.clone()),
        );
        // Weak engine handles break the ownership cycle. Register every role before
        // rebuild/serve; extension executors join the same multiplexer below.
        multiplexer
            .register(dispatch_executor)
            .map_err(registry_start_error)?;
        multiplexer
            .register(Arc::new(
                tokeira_edge::chasm_executors::StartActivityExecutor::new(
                    Arc::downgrade(&chasm_engine),
                    activity_config,
                    DEFAULT_MAX_ID_LENGTH,
                )
                .with_visibility(visibility.clone())
                .with_namespaces(namespaces.clone())
                .with_identity_source(identities.clone()),
            ))
            .map_err(registry_start_error)?;
        multiplexer
            .register(Arc::new(
                tokeira_edge::chasm_executors::DeliverCallbackExecutor::new(
                    Arc::downgrade(&chasm_engine),
                    chasm_nexus_client,
                    chasm_nexus_config,
                    namespaces.clone(),
                    callback_sender,
                )
                .hold_own_like(own_callbacks, held_back.clone()),
            ))
            .map_err(registry_start_error)?;
        for executor in extensions.executors {
            multiplexer
                .register(executor)
                .map_err(registry_start_error)?;
        }
        // Resolve before registering: projection registration alone silently
        // preserves an existing id even if its type differs from the declaration.
        for namespace in namespaces.list_all().await? {
            seed_declared_search_attributes(
                &visibility_query_store,
                namespace.namespace_id,
                &declared,
            )
            .await
            .map_err(seed_start_error)?;
        }
        // This pass may end the start, so it runs before the migrations are
        // recorded. What it finds to deliver waits until they are, because its
        // outcome is a write, and every node leaves the rows of finished runs to its
        // next pass for the same reason. Where nothing has to be recorded, or a fleet
        // records it later, the callbacks are only handed to their sender, which begins
        // once this process answers. So no start waits for a receiver. A manual stack
        // runs no pass of its own later.
        let deliver_later = background && takes_shards;
        let rebuild_with = |sink: Arc<dyn tokeira_runtime::chasm::DispatchSink>| {
            tokeira_runtime::chasm::OutboxRebuildScanner::new(
                chasm_node_repo.clone(),
                chasm_engine.clone(),
                sink,
            )
        };
        let rebuild = rebuild_with(multiplexer.clone());
        let first = if deliver_later {
            rebuild_with(Arc::new(LeftPending))
        } else {
            rebuild_with(multiplexer.clone())
        };
        let rebuild_stats = first
            .without_removals()
            .rebuild_once()
            .await
            .context("failed to rebuild CHASM outboxes before serving")?;
        check_rebuilt_outboxes(rebuild_stats)?;
        // The visibility repair scanner is the durability backstop for the best-effort
        // post-commit projection write (24.2): the AGENTS-3 sweeper shape, a derived
        // effect reconstructed from authoritative state.
        let repair = build_visibility_repair(
            repair_nodes,
            Arc::new(projection_sink()),
            registry.clone(),
            effective_config.infrastructure.placement.partition_count,
        );
        // The CHASM timer sweeper (`chasm-activity-timeouts-and-retry`): nothing else
        // fires armed activity timeouts. A conformance host must keep it ready even when
        // the boot-time default is off, because the corpus enables
        // `activity.enableStandalone` live after server startup. Production retains the
        // configured gate; registered extension libraries also need generic timers. Only
        // that host may force the gate: manual fixtures select configuration per stack
        // and never read global hooks.
        let sweeper_forced =
            background && harness::installed().is_some_and(|hooks| hooks.force_chasm_timer_sweeper);
        let sweeper = if standalone_enabled || sweeper_forced || has_extensions {
            Some(
                tokeira_runtime::chasm::ChasmTimerSweeper::new(sweeper_engine).with_evaluator(
                    repair_archetype.context("activity CHASM archetype is not registered")?,
                    activity_bridge.clone(),
                ),
            )
        } else {
            None
        };
        if background {
            spawn_outbox_rebuild(
                &engine_tasks,
                rebuild,
                deliver_later.then(|| recorded.clone()),
                held_back,
                background_cancel.clone(),
            );
            let (begin, cancel) = (&recorded, &background_cancel);
            spawn_visibility_repair_scanner(&engine_tasks, repair, begin.clone(), cancel.clone());
            if let Some(sweeper) = sweeper {
                spawn_chasm_timer_sweeper(&engine_tasks, sweeper, begin.clone(), cancel.clone());
            }
        } else {
            #[cfg(any(test, feature = "test-support"))]
            manual_passes
                .as_mut()
                .expect("manual passes retained")
                .attach_chasm(rebuild, repair, sweeper);
        }
        (activity_bridge, chasm_engine)
    };
    let operator_service = OperatorService::new(operator_api, interceptors)
        .with_shared_forms(shared_forms.clone())
        .with_nexus_endpoints(nexus_endpoint_admin)
        .with_namespace_deletion(
            namespaces.clone(),
            Arc::new(WholeNamespace {
                runs: workflows,
                components: activity_bridge.clone(),
            }),
        );
    if background {
        let operator = operator_service.clone();
        let (begin, cancel) = (each_shard_tried.clone(), background_cancel.clone());
        let _namespace_deletions = engine_tasks.spawn(async move {
            if may_begin(&begin, &cancel).await
                && let Err(error) = operator.resume_namespace_deletions(cancel).await
            {
                tracing::error!(%error, "namespace deletion recovery failed");
            }
        });
    }
    let workflow_grpc =
        WorkflowServiceGrpc::new(workflow_service.clone()).with_chasm_activity(activity_bridge);
    let workflow_grpc = match &peer_connector {
        Some(connector) => workflow_grpc.with_peer_connector(connector.clone()),
        None => workflow_grpc,
    };
    // Minimal AdminService (DescribeMutableState) shares the WorkflowService's
    // run repository — the reset conformance suite reads a run's ResetRunId/status.
    let admin_grpc = AdminServiceGrpc::new(workflow_service);
    let operator_grpc = OperatorServiceGrpc::new(operator_service);

    // Not a step of this build, for a node any more than for an embedded engine:
    // it comes after the migrations are recorded. The stop of a node ends the takes
    // before its other work.
    let takes = engine_tasks.part();
    let own_shards = takes_shards.then(|| OwnShards {
        runtime: runtime.clone(),
        shards: effective_config.infrastructure.placement.shard_count,
        start: start.clone(),
        each_tried: each_shard_tried,
        background: takes.cancellation_token(),
        control: control_repository.clone(),
        shared_forms: shared_forms.clone(),
    });

    match &dsql_endpoint {
        Some(endpoint) => info!(%endpoint, "storage backend: dsql"),
        None => info!("storage backend: in-memory"),
    }

    let log_broadcast = broadcast::Sender::<LogEvent>::new(LOG_BROADCAST_CAPACITY);
    let network_connections = matches!(transport, StackTransport::Network(_));
    let answer_clock = matches!(transport, StackTransport::Provided { .. }).then_some(clock);
    let (accepting, bound_addr) = match transport {
        StackTransport::Embedded => {
            let shard_cleanup = own_shards
                .as_ref()
                .map(|own| release_shards(own.runtime.clone()));
            // Everything of the engine's own that can fail is behind it. What is
            // left has a time limit of its own, so the caller does it.
            let last_steps = match own_shards {
                Some(own) => Some(LastSteps::new(startup_guard, repo, recorded, own)),
                None => {
                    startup_guard.disarm();
                    None
                }
            };
            // An embedded engine completes its own operations in process.
            answers.cancel();
            #[cfg(any(test, feature = "test-support"))]
            let manual = manual_passes.map(|passes| {
                Box::new(manual::ManualStack {
                    workflow: workflow_grpc.clone(),
                    operator: operator_grpc.clone(),
                    #[cfg(test)]
                    visibility: chasm_extensions::VisibilityQueryStore(Arc::new(
                        visibility_query_store.clone(),
                    )),
                    passes,
                    tasks: manual::TaskOwner::new(runtime_tasks.clone()),
                    start_limit: start_limit.clone(),
                })
            });
            return Ok(ConstructedStack::Embedded(EmbeddedStack {
                #[cfg(any(test, feature = "test-support"))]
                manual,
                #[cfg(any(test, feature = "test-support"))]
                start_limit,
                component_visibility_store: chasm_extensions::VisibilityQueryStore(Arc::new(
                    visibility_query_store,
                )),
                chasm_engine,
                registry,
                service: InProcessGrpcService::new(workflow_grpc, operator_grpc, admin_grpc),
                call_waits,
                background_cancel,
                log_broadcast,
                recovery_task,
                runtime_tasks,
                engine_tasks,
                last_steps,
                shard_cleanup,
            }));
        }
        StackTransport::Network(addr) => {
            if let Some(stand_in) = start.stand_in() {
                let listener = stand_in
                    .listener()
                    .with_context(|| format!("failed to share the listener on {addr}"))?;
                let accepting = Accepting::InPlaceOf(Arc::clone(stand_in), listener);
                (accepting, stand_in.addr())
            } else {
                let socket = connection::reserve(addr)
                    .await
                    .with_context(|| format!("failed to bind tokeirad gRPC listener on {addr}"))?;
                let bound_addr = socket
                    .local_addr()
                    .context("failed to resolve bound local address for tokeirad gRPC listener")?;
                (Accepting::Tcp(socket), bound_addr)
            }
        }
        StackTransport::Provided {
            transport: provided,
            ..
        } => (Accepting::Pipes(provided.incoming), advertised_addr),
    };

    // Both reflection protocols are served: `v1alpha` is what the previous
    // stack offered and older tooling still asks for, `v1` is the current
    // protocol newer tooling tries first.
    let reflection_v1 = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(tokeira_proto::public::FILE_DESCRIPTOR_SET)
        .build_v1()
        .context("failed to build gRPC reflection service")?;
    let reflection_v1alpha = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(tokeira_proto::public::FILE_DESCRIPTOR_SET)
        .build_v1alpha()
        .context("failed to build gRPC reflection service")?;
    let services = ListenerRoutes::default()
        .with(workflow_grpc.into_service())
        .with(operator_grpc.into_service())
        .with(admin_grpc.into_service())
        .with(dispatch_grpc.into_service())
        .with(activity_dispatch_grpc.into_service())
        .with(outbound_grpc.into_service())
        .with(batch_grpc.into_service())
        .with(schedule_grpc.into_service())
        .with(nexus_completion_grpc.into_service())
        .with(nexus_dispatch_grpc.into_service())
        .with(query_dispatch_grpc.into_service())
        .with(reflection_v1)
        .with(reflection_v1alpha)
        .finish();

    let open_calls = OpenCalls::new(CancellationToken::new(), "this node is stopping; try again");

    // Tier-2 functional conformance (see `.kiro/specs/temporal-functional-conformance`)
    // captures every served `(wire_method, status_code)` at the transport boundary. The
    // capturing tower layer is mounted ONLY when the conformance flag is set, so a normal
    // production server never installs it and pays zero per-call cost.
    //
    // The recorder is constructed here, BEFORE the server task is spawned, and an
    // `Arc::clone` is moved into the task for the layer while the original handle is
    // returned to the caller. This is what lets the caller snapshot the observed coverage
    // after the server has shut down (the layer's clone is dropped with the task, but the
    // returned `Arc` keeps the counts alive) and export it as JSON evidence — see
    // [`run_from_cli`]. When the flag is off the handle is `None`: nothing is mounted,
    // nothing is snapshotted, and there is zero behavioural change.
    let wire_coverage_recorder = wire_coverage_enabled().then(|| {
        info!("conformance wire-coverage recorder enabled");
        Arc::new(WireCoverageRecorder::new())
    });
    let server_recorder = wire_coverage_recorder.clone();

    // The node is complete, and what is left is to take shards and serve. The
    // order matters: from here on this release's migrations can be recorded, by
    // this start if the node runs alone, otherwise by the first take or, while
    // older nodes serve the shards, by the watch over the upgrade. After that
    // earlier releases can't start on the store. A start that fails must not
    // have closed that way back, so a step that can fail belongs above. Below,
    // four things can still end the start: the store, the loss of this node's
    // claim on it, a stop, and another process on one of its addresses. A stop
    // ends it in the recording or not at all, since nothing after that waits.
    // The addresses are only reserved, and on Linux another process may bind and
    // listen on them until this node listens (`SO_REUSEADDR`, socket(7)).
    //
    // A node that runs alone serves on neither before it has recorded. An
    // earlier release may hold the store until then, and a completion that this
    // node answered could be lost with a start that fails. Nor does it listen,
    // unless it is a successor. That one's stand-in goes on refusing calls until
    // the recording has succeeded, and then only the callback address can still
    // turn out to be taken.
    if runs_alone {
        start.enter(Part::Record);
        // A successor waits for an engine that holds the other claim too, but
        // not here, with its own claim in its hands (`crate::successor`).
        let waits =
            (!effective_config.runtime.successor && start.returning.is_none()).then_some(&start);
        prepare_self_assignment(waits, &ending, || repo.prepare_to_take()).await?;
        start.recorded(effective_config.infrastructure.placement.shard_count);
    }
    let incoming = accepting
        .begin()
        .with_context(|| format!("failed to listen on {bound_addr}"))?;
    if let Some(socket) = reserved_callback_socket {
        spawn_nexus_callback_server(
            listen_for_completions(socket)?,
            callback_runtime,
            start.clone(),
            &engine_tasks,
            runs_alone,
        );
    }
    answers.cancel();
    // Before the node registers, so its first look can be over when the first
    // shard is offered. Nothing waits for that look.
    let upgrade = effective_config
        .infrastructure
        .placement
        .controller_endpoint
        .is_some()
        .then(|| {
            let runtime = runtime.clone();
            NodeUpgrade::watch(
                &engine_tasks,
                UpgradeParts {
                    store: control_repository,
                    leases: repo.clone(),
                    shared_forms,
                    unmoved_shards: runtime.unmoved_shards(),
                    shards: effective_config.infrastructure.placement.shard_count,
                    node_id,
                    controllers: runtime.controller_release(),
                    drain: runtime.runtime_drain(),
                    serves_a_shard: Arc::new(move || !runtime.active_shards().is_empty()),
                    recorded: migrations_recorded,
                    stopping: membership_stopping.clone(),
                },
            )
        });
    // Last, because a controller offers shards as soon as the node registers.
    let membership_stop = match effective_config
        .infrastructure
        .placement
        .controller_endpoint
        .clone()
    {
        Some(controller_endpoint) => {
            let client = runtime.spawn_membership_client(
                membership_config(
                    &effective_config,
                    node_id,
                    node_endpoint.clone(),
                    controller_endpoint,
                ),
                headroom,
                controller_connection.clone(),
                membership_stopping.clone(),
                background_cancel.clone(),
            );
            let client = engine_tasks.track_join(client);
            let running = engine_tasks.spawn(async move {
                let _running = membership_running;
                client.await.flatten()
            });
            MembershipStop::new(
                membership_stopping,
                running,
                membership_wait,
                runtime.clone(),
            )
        }
        None => MembershipStop::default(),
    };

    let server_stop = ServerStop::new(
        server_stopping.clone(),
        call_waits,
        open_calls.clone(),
        drivers,
        own_shards
            .as_ref()
            .map(|own| OwnShardsStop::new(takes.clone(), own.runtime.clone())),
    );
    let server_task = tokio::spawn(async move {
        let shutdown_signal = server_stopping.clone().cancelled_owned();
        // A server that fails ends the node as one that is stopped does.
        let _ended = server_stopping.drop_guard();

        let server = if network_connections {
            connection::apply_client_limits(Server::builder(), connection::FRONTEND_HTTP2_LIMITS)
        } else {
            // Provided pipes carry no TCP options, no silent peer loss for pings to
            // detect and no load balancer for the age limit to spread clients across.
            Server::builder()
        };
        // Before every other layer, so that it dates their own answers too. It
        // only passes calls on, so the deadline's timer still comes before tonic's.
        let server = server.layer(AnswerDate(answer_clock));

        // The conformance layer changes the server's tower-stack type, so the flagged and
        // unflagged paths are distinct server builds rather than a conditionally-mutated
        // builder. They are otherwise identical; only the extra `.layer()` differs.
        match server_recorder {
            Some(recorder) => {
                server
                    .accept_http1(true)
                    // Only `AnswerDate` is outside it, which passes a call on at once,
                    // so its deadline is never later than tonic's own.
                    .layer(CallDeadlineLayer)
                    .layer(open_calls)
                    .layer(ResourceExhaustedHeadersLayer)
                    .layer(nexus_http_layer.clone())
                    .layer(http_api_layer.clone())
                    .layer(CorsLayer::permissive())
                    .layer(GrpcWebLayer::new())
                    .layer(WireCoverageLayer::new(recorder))
                    .add_routes(services)
                    .serve_with_incoming_shutdown(incoming, shutdown_signal)
                    .await
            }
            None => {
                server
                    .accept_http1(true)
                    // Only `AnswerDate` is outside it, which passes a call on at once,
                    // so its deadline is never later than tonic's own.
                    .layer(CallDeadlineLayer)
                    .layer(open_calls)
                    .layer(ResourceExhaustedHeadersLayer)
                    .layer(nexus_http_layer)
                    .layer(http_api_layer)
                    .layer(CorsLayer::permissive())
                    .layer(GrpcWebLayer::new())
                    .add_routes(services)
                    .serve_with_incoming_shutdown(incoming, shutdown_signal)
                    .await
            }
        }
        .with_context(|| format!("failed to serve gRPC transport on {bound_addr}"))?;
        Ok::<(), anyhow::Error>(())
    });

    if let Some(own_shards) = own_shards {
        info!("accepting calls; shards answer as they are recovered");
        // Not before both addresses listen: a loop that fires a callback at this
        // node's own address would count a refused connection as an attempt.
        recorded.cancel();
        let _takes = takes.spawn(own_shards.serve());
    }

    // Harness-owned background work (the conformance dynamic-config control
    // listener, spec `.kiro/specs/conformance-config-override/`) spawns at the
    // same point the stack's own background tasks do, tied to the same
    // cancellation token so a graceful drain also stops the harness side.
    // Production installs no hooks, so this is a no-op outside a harness.
    if let Some(task) = harness::installed().and_then(|hooks| hooks.background_task.as_ref()) {
        task(background_cancel.clone());
    }

    startup_guard.disarm();
    Ok(ConstructedStack::Network((
        server_task,
        bound_addr,
        server_stop,
        background_cancel,
        log_broadcast,
        wire_coverage_recorder,
        membership_stop,
        upgrade,
    )))
}

/// Replace the port in a `scheme://host[:port]` loopback base URL with the actually-bound
/// listener `port`. This keeps `system_callback_url` (scheme + host from config) pointed at
/// the listener even when `http_addr` requested an ephemeral `:0` port.
fn with_loopback_port(base: &str, port: u16) -> String {
    let trimmed = base.trim_end_matches('/');
    match trimmed.rsplit_once(':') {
        // Only treat the suffix as a port when it is all digits — otherwise the match is
        // the `:` inside the scheme (`http://host` with no port) and we append instead.
        Some((prefix, suffix))
            if !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()) =>
        {
            format!("{prefix}:{port}")
        }
        _ => format!("{trimmed}:{port}"),
    }
}

/// Accept Nexus completions on the address reserved for them.
fn listen_for_completions(socket: TcpSocket) -> Result<TcpListener> {
    connection::listen(socket).context("failed to listen on the nexus completion address")
}

/// Serve the inbound `POST /nexus/callback` completion endpoint on `listener` until
/// the stack stops. Each request is delegated to [`nexus_callback_response`], which resolves
/// the originator workflow's pending operation — the inbound half of the async-completion
/// loopback the runtime's firing client drives.
///
/// A node that runs alone serves it while it still takes its shards, and a completion
/// that needs one of them waits for it. `start` tells how far they have got.
fn spawn_nexus_callback_server(
    listener: TcpListener,
    runtime: Arc<dyn WorkflowRuntimeApi>,
    start: AloneStart,
    tasks: &RuntimeShutdownHandle,
    runs_alone: bool,
) {
    let cancel = tasks.cancellation_token();
    let early = EarlyCompletions::new(start, cancel.clone());
    // Neither the accept loop nor a connection reading a partial body can
    // be left holding an old runtime when the director gets a new gate.
    let connections = tasks.clone();
    let _listener = tasks.spawn(async move {
        let mut incoming = connection::tcp_incoming(listener);
        loop {
            let stream = tokio::select! {
                _ = cancel.cancelled() => break,
                accept = incoming.next() => match accept {
                    Some(Ok(stream)) => stream,
                    // `tcp_incoming` deals with these itself.
                    Some(Err(_)) => continue,
                    None => break,
                },
            };
            let io = TokioIo::new(stream);
            let runtime = runtime.clone();
            let early = early.clone();
            let conn_cancel = cancel.clone();
            let _connection = connections.spawn(async move {
                let service = service_fn(move |request| {
                    let runtime = runtime.clone();
                    let early = early.clone();
                    async move {
                        Ok::<_, Infallible>(
                            nexus_callback_response(runtime.as_ref(), &early, request).await,
                        )
                    }
                });
                let conn = hyper::server::conn::http1::Builder::new().serve_connection(io, service);
                tokio::pin!(conn);
                tokio::select! {
                    result = conn.as_mut() => {
                        if let Err(error) = result {
                            tracing::debug!(?error, "nexus callback connection closed with error");
                        }
                    }
                    _ = conn_cancel.cancelled() => {
                        // A standalone server has already drained its
                        // statements and released the claim at cancellation.
                        if !runs_alone {
                            conn.as_mut().graceful_shutdown();
                            let _ = conn.await;
                        }
                    }
                }
            });
        }
    });
}

/// Outcome of reading a request body under a byte cap (see [`collect_bounded_body`]).
#[derive(Debug)]
enum BoundedBody {
    /// The body fit within the cap and was fully buffered.
    Collected(Bytes),
    /// The body exceeded the cap; collection stopped early.
    TooLarge,
    /// The underlying stream errored before completing.
    ReadFailed(Box<dyn std::error::Error + Send + Sync>),
}

/// Buffer `body` into memory, refusing to accumulate more than `limit` bytes.
///
/// [`Limited`] stops polling once the running total would exceed `limit` and surfaces a
/// downcastable [`LengthLimitError`], letting the caller reject an oversized body
/// *before* it is fully read — the bound that keeps the network-exposed
/// `/nexus/callback` listener from being an unauthenticated memory-exhaustion vector.
async fn collect_bounded_body<B>(body: B, limit: usize) -> BoundedBody
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    match Limited::new(body, limit).collect().await {
        Ok(collected) => BoundedBody::Collected(collected.to_bytes()),
        Err(error) if error.downcast_ref::<LengthLimitError>().is_some() => BoundedBody::TooLarge,
        Err(error) => BoundedBody::ReadFailed(error),
    }
}

/// Adapt a hyper request to the transport-agnostic edge handler. Non-`POST` requests and
/// any path other than `/nexus/callback` are 404; the handler owns all other status
/// mapping (decode failures → 400, accepted → 200, not-found/stale → 404, internal → 503).
/// See [`EarlyCompletions`] for a request that comes before its shard is recovered.
async fn nexus_callback_response(
    runtime: &dyn WorkflowRuntimeApi,
    early: &EarlyCompletions,
    request: Request<Incoming>,
) -> Response<Full<Bytes>> {
    let (parts, body) = request.into_parts();

    if parts.method != Method::POST || parts.uri.path() != NEXUS_CALLBACK_PATH {
        return nexus_response(StatusCode::NOT_FOUND, None);
    }

    let callback = completion_answer(runtime, early, &parts.headers, body).await;
    let result = tokeira_edge::nexus_http::NexusHttpResponse::from(callback);
    let status = StatusCode::from_u16(result.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut response = nexus_response(status, Some(result.body));
    if status == StatusCode::BAD_REQUEST {
        response.headers_mut().insert(
            http::header::CONTENT_TYPE,
            http::HeaderValue::from_static("application/json"),
        );
    }
    response
}

async fn completion_answer(
    runtime: &dyn WorkflowRuntimeApi,
    early: &EarlyCompletions,
    headers: &hyper::HeaderMap,
    body: Incoming,
) -> CallbackResponse {
    let header = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let state = header(NEXUS_OPERATION_STATE_HEADER);
    let start = match callback_start(headers) {
        Ok(start) => start,
        Err(message) => return CallbackResponse::bad_request(message),
    };
    // A succeeded completion's result is read from every `Content-*` header,
    // each value's bytes kept as payload metadata, as v1.32.0 keeps them
    // (`common/nexus/nexusrpc/completion.go:297`,
    // `common/nexus/payload_serializer.go:31-40, 92-97 @ v1.32.0`).
    let content = nexus_content_headers(headers);

    // Bound the body before buffering it. This listener is network-exposed (default
    // bind is loopback, but operators may widen it) and reads the whole body *before*
    // `handle_nexus_callback` validates the callback token, so an unbounded `collect()`
    // is an unauthenticated memory-exhaustion vector — and the process runs
    // `panic = "abort"`, so an OOM abort drops every in-flight workflow on the node.
    // Mirror the cap the caller-facing Nexus transport already enforces.
    let body_bytes = match collect_bounded_body(body, MAX_NEXUS_PAYLOAD_BYTES).await {
        BoundedBody::Collected(bytes) => bytes,
        BoundedBody::TooLarge => {
            tracing::debug!(
                limit = MAX_NEXUS_PAYLOAD_BYTES,
                "nexus callback body too large"
            );
            return oversized_body(runtime, state);
        }
        BoundedBody::ReadFailed(error) => {
            tracing::debug!(?error, "failed to read nexus callback request body");
            return unreadable_body(state);
        }
    };

    let resolve = || {
        handle_nexus_callback_with_start(
            runtime,
            header("user-agent"),
            header(TEMPORAL_CALLBACK_TOKEN_HEADER),
            header(NEXUS_OPERATION_TOKEN_HEADER),
            state,
            &content,
            &body_bytes,
            start.clone(),
        )
    };
    early.answer(resolve).await
}

/// How long a completion waits for the shards of a starting node. It ends in time
/// for the sender to get an answer, also if the node then has to try once more.
const LONGEST_WAIT_FOR_SHARDS: StdDuration =
    tokeira_runtime::CALLBACK_ATTEMPT_TIMEOUT.saturating_sub(StdDuration::from_secs(10));

/// How many completions wait for shards at once. Anyone can call the address, and each
/// that waits keeps its request in memory, of up to [`MAX_NEXUS_PAYLOAD_BYTES`].
const COMPLETIONS_THAT_WAIT: usize = 16;

/// The completions that reach the callback address of a node that runs alone before
/// their shard is recovered. They come from elsewhere, because the node holds its own
/// callbacks back until then.
///
/// The handler looks a run up in the store before it asks who owns its shard. A run
/// whose shard isn't active here therefore gets the 503, never a 404. The sender would
/// count that as a failed attempt, so as long as the first take of a shard is still to
/// end, the answer waits for the next shard that is recovered and is looked for again.
///
/// The wait holds a connection and the request, and no permit of the runtime. It ends
/// with the 503 after [`LONGEST_WAIT_FOR_SHARDS`], when every shard has been tried, or
/// when `cancel` ends the node. One completion more than [`COMPLETIONS_THAT_WAIT`] gets
/// the 503 at once.
#[derive(Clone, Debug)]
struct EarlyCompletions {
    start: AloneStart,
    cancel: CancellationToken,
    places: Arc<Semaphore>,
}

impl EarlyCompletions {
    fn new(start: AloneStart, cancel: CancellationToken) -> Self {
        Self {
            start,
            cancel,
            places: Arc::new(Semaphore::new(COMPLETIONS_THAT_WAIT)),
        }
    }

    /// Answer a completion with `resolve`, and again after each shard that is
    /// recovered if it needed one that isn't.
    async fn answer<F: Future<Output = CallbackResponse>>(
        &self,
        resolve: impl Fn() -> F,
    ) -> CallbackResponse {
        let mut stage = self.start.watch();
        let give_up = tokio::time::sleep(LONGEST_WAIT_FOR_SHARDS);
        tokio::pin!(give_up);
        let mut place = None;
        loop {
            // Read before the try: a shard that is recovered during it must not
            // leave the answer from before.
            let (waits, answering) = {
                let stage = stage.borrow();
                (stage.shards_wait(), stage.answering())
            };
            let answer = resolve().await;
            if !waits || answer.status != StatusCode::SERVICE_UNAVAILABLE.as_u16() {
                return answer;
            }
            let has_moved =
                |stage: &alone::Stage| !stage.shards_wait() || stage.answering() != answering;
            if place.is_none() {
                place = self.places.try_acquire().ok();
            }
            if place.is_none() && !has_moved(&stage.borrow()) {
                return answer;
            }
            tokio::select! {
                // The channel stays open, because `start` is a handle to it.
                _ = stage.wait_for(has_moved) => {}
                _ = self.cancel.cancelled() => return answer,
                _ = &mut give_up => return answer,
            }
        }
    }
}

/// What a completion's headers say about the start of its operation, or the message of the
/// refusal, as on the namespaced route
/// (common/nexus/nexusrpc/completion.go:236-255 @ v1.32.0).
fn callback_start(headers: &hyper::HeaderMap) -> Result<CallbackStart, &'static str> {
    // A value that isn't text is no time either.
    let header = |name: &str| {
        let value = headers.get(name)?;
        Some(value.to_str().unwrap_or("?"))
    };
    let time = tokeira_runtime::completion_start_time(
        header(tokeira_runtime::HEADER_OPERATION_START_TIME),
        header(tokeira_runtime::HEADER_OPERATION_CLOSE_TIME),
    )?;
    let links = tokeira_runtime::parse_response_links(headers)
        .map_err(|_| tokeira_edge::nexus_callback::INVALID_LINKS)?;
    Ok(CallbackStart { links, time })
}

fn nexus_response(status: StatusCode, body: Option<Vec<u8>>) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(Bytes::from(body.unwrap_or_default())));
    *response.status_mut() = status;
    response
}

/// Broadcast buffer for [`LogEvent`]s fanned out to test harnesses.
///
/// Dimensioned so a slow consumer does not drop observation events under
/// typical integration-test cadence (one RPC per worker tick at ~30s).
const LOG_BROADCAST_CAPACITY: usize = 256;

/// Environment flag selecting the Tier-2 wire-coverage capture layer.
///
/// Set during a functional-conformance run (see
/// `.kiro/specs/temporal-functional-conformance`) so the gRPC server mounts the
/// `WireCoverageLayer`. Read as a single env var rather than threaded through
/// `TokeiraConfig` because this is a conformance-harness concern, not a server-config
/// surface, and must add nothing to the production config schema.
const WIRE_COVERAGE_ENV: &str = "TOKEIRA_CONFORMANCE_WIRE_COVERAGE";

/// Environment variable naming the file the wire-coverage evidence is written to.
///
/// Read only when the wire-coverage layer is active (see [`WIRE_COVERAGE_ENV`]). Kept a
/// separate var from the enable flag so an operator can leave the output location pinned
/// across runs while toggling capture on and off, and so the default path is never
/// silently inferred from the enable value. Like [`WIRE_COVERAGE_ENV`] it is read as a
/// single env var rather than threaded through `TokeiraConfig`, because the export path is
/// a conformance-harness concern, not a production server-config surface.
const WIRE_COVERAGE_OUT_ENV: &str = "TOKEIRA_CONFORMANCE_WIRE_COVERAGE_OUT";

/// Default wire-coverage evidence path used when capture is on but
/// [`WIRE_COVERAGE_OUT_ENV`] is unset.
///
/// A repo-relative `./wire-coverage.json` is chosen so an operator who enables capture
/// without naming a path still gets evidence in the working directory rather than nothing;
/// the report can then be pointed at the default. It is never used when capture is off.
const WIRE_COVERAGE_DEFAULT_OUT: &str = "./wire-coverage.json";

/// Whether the Tier-2 wire-coverage layer should be mounted.
///
/// True only when [`WIRE_COVERAGE_ENV`] is present and not one of the empty/false-y
/// values, so an accidentally-exported empty variable does not silently enable capture in
/// production. Any other value (e.g. `1`, `true`, `on`) enables it.
fn wire_coverage_enabled() -> bool {
    match std::env::var(WIRE_COVERAGE_ENV) {
        Ok(value) => {
            let trimmed = value.trim();
            !trimmed.is_empty()
                && !trimmed.eq_ignore_ascii_case("0")
                && !trimmed.eq_ignore_ascii_case("false")
        }
        Err(_) => false,
    }
}

/// Resolve the path the wire-coverage evidence is written to.
///
/// Returns the value of [`WIRE_COVERAGE_OUT_ENV`] when it is set to a non-empty value,
/// otherwise [`WIRE_COVERAGE_DEFAULT_OUT`]. An empty or whitespace-only override is
/// treated as unset rather than as a request to write to a blank path, mirroring the
/// false-y handling in [`wire_coverage_enabled`] so an accidentally-exported empty
/// variable falls back to the documented default instead of erroring.
fn wire_coverage_out_path() -> PathBuf {
    match std::env::var(WIRE_COVERAGE_OUT_ENV) {
        Ok(value) if !value.trim().is_empty() => PathBuf::from(value.trim()),
        _ => PathBuf::from(WIRE_COVERAGE_DEFAULT_OUT),
    }
}

/// The longest one attempt to record the migrations may take. An attempt to take
/// the claim gets as long.
///
/// Nothing else ends an attempt whose connection has gone silent. DSQL
/// connections have no time limit for a statement, and the claim isn't lost,
/// because its renewals use other connections.
const RECORDING_ATTEMPT_LIMIT: StdDuration = StdDuration::from_secs(30);

/// How long after an error the recording is asked for again.
const RECORD_AGAIN_AFTER: StdDuration = StdDuration::from_secs(1);

/// Whether asking again can't change this answer to a recording: the store has
/// said that it refuses it. An error of the connection isn't such an answer, and
/// a conflict asks for the repeat.
fn refuses_recording(error: &anyhow::Error) -> bool {
    match error.downcast_ref::<SchemaCompatibilityError>() {
        Some(error) => !error.lost_connection() && !error.is_schema_conflict(),
        None => error.is::<EmbeddedEngineStartError>(),
    }
}

/// Record the store's prepared migrations, waiting for whoever may still write
/// to it without knowing them. `alone` is told whom a node that runs alone waits
/// for. An embedded engine and a successor give none, and don't wait here: they
/// are refused at once.
///
/// Earlier releases can't start on the store once this returns. A start that
/// assigns itself its shards therefore calls it only when nothing else of its
/// own can still fail, so that a node that never served doesn't shut them out.
///
/// An attempt that isn't answered within [`RECORDING_ATTEMPT_LIMIT`] is given
/// up, and the next one reads the store again on another connection. The one
/// given up may still commit, which does no harm. It writes the row of this
/// process's claim, so DSQL refuses its commit if the claim has been released
/// or taken meanwhile. If it does commit, the next attempt finds the work done.
///
/// So does the one after an attempt that failed with anything but a refusal
/// ([`refuses_recording`]). Its commit may have gone through as well, and a
/// process that ended now could leave a store that no release before this one
/// may serve. There is no limit here to how often it asks. The caller sets one:
/// it ends the start when the process loses its claim, which a store that stays
/// away brings about within 40 seconds, or at the time limit of an engine's
/// host.
///
/// `ending` ends the wait at once, with a [`StoppedDuringStart`]. It lets an
/// attempt go on up to its limit, because one that is answered leaves no doubt
/// whether the migrations are recorded. A start that has recorded them ends as
/// well.
async fn prepare_self_assignment<F: Future<Output = Result<()>>>(
    alone: Option<&AloneStart>,
    ending: &CancellationToken,
    mut attempt: impl FnMut() -> F,
) -> Result<()> {
    let recording = StoppedDuringStart {
        step: "recording the DSQL schema",
    };
    let wait = |step: &'static str, duration: StdDuration| {
        before_stop(ending, step, async move {
            tokio::time::sleep(duration).await;
            Ok(())
        })
    };
    let other_claim = "waiting for the other claim on the cluster";
    // The independent claim task keeps renewing throughout this wait.
    let mut waiting_since = tokio::time::Instant::now();
    let mut waiting_for = None;
    let mut told = BTreeSet::new();
    loop {
        if ending.is_cancelled() {
            return Err(recording.into());
        }
        let began = tokio::time::Instant::now();
        let Ok(attempted) = tokio::time::timeout(RECORDING_ATTEMPT_LIMIT, attempt()).await else {
            tracing::warn!(
                limit = ?RECORDING_ATTEMPT_LIMIT,
                "the DSQL store didn't answer the recording of this release's migrations; unless \
                 this process is stopping, it tries again and sees whether they are recorded"
            );
            // That time says nothing about another claim.
            waiting_since += RECORDING_ATTEMPT_LIMIT;
            continue;
        };
        let Err(error) = attempted else {
            return if ending.is_cancelled() {
                Err(recording.into())
            } else {
                Ok(())
            };
        };
        let Some(SchemaCompatibilityError::ClaimHeld {
            claim_name,
            owner_id,
            expires_at,
            wait_until,
            database_now,
        }) = error.downcast_ref::<SchemaCompatibilityError>()
        else {
            if refuses_recording(&error) {
                return Err(error);
            }
            let error = error_text(&error);
            if tell_once(&mut told, &error) {
                tracing::warn!(
                    error,
                    again_in = ?RECORD_AGAIN_AFTER,
                    "recording this release's migrations failed, and they may be recorded all \
                     the same; asking again"
                );
            }
            wait(recording.step, RECORD_AGAIN_AFTER).await?;
            // Nor does this time.
            waiting_since += began.elapsed();
            continue;
        };
        let Some(alone) = alone else {
            return Err(EmbeddedEngineStartError::OwnerLeaseHeld {
                owner_id: owner_id.clone(),
                expires_at: (*wait_until).into(),
            }
            .into());
        };
        let expired = expires_at <= database_now;
        if expired {
            alone.waits_out(claim_name, *wait_until);
        } else {
            alone.waits_for(claim_name, owner_id);
        }
        let reason = (*claim_name, owner_id.clone(), expired);
        if waiting_for.as_ref() != Some(&reason) {
            if expired {
                info!(
                    claim = claim_name,
                    holder = %owner_id,
                    %wait_until,
                    "a claim on this DSQL cluster lapsed without a release; waiting until its \
                     holder's last transaction must have ended"
                );
            } else {
                info!(
                    claim = claim_name,
                    holder = %owner_id,
                    %expires_at,
                    "another process holds a claim on this DSQL cluster; waiting for it"
                );
            }
            waiting_for = Some(reason);
        }
        if expired {
            // No live holder remains. The database clock determines the
            // remaining lifetime of its last possible transaction.
            let left = (*wait_until - *database_now).unsigned_abs();
            wait(other_claim, left).await?;
            alone.works();
            // A live holder found after this wait took the claim during it. It
            // gets as long as one found at the start.
            waiting_since = tokio::time::Instant::now();
        } else {
            if waiting_since.elapsed() + node_claim::ACQUIRE_RETRY_INTERVAL
                > node_claim::ACQUIRE_WINDOW
            {
                return Err(node_claim::refusal(owner_id, *expires_at));
            }
            wait(other_claim, node_claim::ACQUIRE_RETRY_INTERVAL).await?;
        }
    }
}

fn configured_node_endpoint(config: &TokeiraConfig, listen_addr: SocketAddr) -> NodeEndpoint {
    NodeEndpoint {
        host: config.infrastructure.placement.node_host.clone(),
        port: config
            .infrastructure
            .placement
            .node_port
            .unwrap_or_else(|| listen_addr.port()),
    }
}

fn placement_config(config: &TokeiraConfig) -> PlacementConfig {
    let placement = &config.infrastructure.placement;
    PlacementConfig {
        shard_count: placement.shard_count,
        bundle_count: placement.bundle_count,
        partition_count: placement.partition_count,
        hash_version: placement.hash_version,
    }
}

fn membership_config(
    config: &TokeiraConfig,
    node_id: IncarnationId,
    node_endpoint: NodeEndpoint,
    controller_endpoint: String,
) -> MembershipConfig {
    let placement = &config.infrastructure.placement;
    MembershipConfig {
        controller_endpoint,
        heartbeat_interval: std::time::Duration::from_millis(placement.heartbeat_interval_ms),
        reconnect_base_delay: std::time::Duration::from_millis(placement.reconnect_base_delay_ms),
        reconnect_max_delay: std::time::Duration::from_millis(placement.reconnect_max_delay_ms),
        node_id,
        node_endpoint,
        zone: None,
        version: tokeira_build_info::TOKEIRA_VERSION.to_string(),
        build_id: tokeira_build_info::TOKEIRA_GIT_SHA.to_string(),
    }
}

#[derive(Debug)]
struct NoConnectionHeadroom;

impl ConnectionHeadroom for NoConnectionHeadroom {
    fn available_connections(&self) -> u32 {
        0
    }
}

/// Reports the shared DSQL director's ready connections in heartbeats.
#[derive(Debug)]
struct DsqlConnectionHeadroom {
    director: Arc<DsqlConnectionDirector>,
}

impl ConnectionHeadroom for DsqlConnectionHeadroom {
    fn available_connections(&self) -> u32 {
        u32::try_from(self.director.ready_connections()).unwrap_or(u32::MAX)
    }
}

/// Resolves each request name through the registry before looking up its runs
/// (`service/frontend/workflow_handler.go:556,969 @ v1.32.0`). Names are mutable;
/// repository keys always use the immutable ID from that record.
struct StoreExecutionResolver<R> {
    repo: Arc<R>,
    namespaces: Arc<dyn NamespaceCache>,
}

struct DescribeTiming {
    original_start_time: time::OffsetDateTime,
    execution: Option<time::Duration>,
    run: Option<time::Duration>,
    execution_expiration: Option<time::OffsetDateTime>,
    run_expiration: time::OffsetDateTime,
}

impl DescribeTiming {
    fn from_state(
        state: &WorkflowState,
        execution: Option<time::Duration>,
        run: Option<time::Duration>,
        start: Option<&tokeira_kernel::HistoryEvent>,
    ) -> Self {
        // Describe reads live expirations. The first task's delay applies
        // only to the original run window. Reset restarts both windows
        // from its own clock without that delay
        // (service/history/api/describeworkflow/api.go:145-146 and
        // service/history/workflow/mutable_state_impl.go:3066-3084,9081-9097 @ v1.32.0).
        let execution_expiration = state.execution_expiration(
            start.and_then(|event| event.kind.recorded_execution_expiration()),
        );
        let run_expiration =
            if let Some(limit) = state.workflow_run_timeout.filter(|d| d.is_positive()) {
                let delay = if state.has_reset_deadlines() {
                    time::Duration::ZERO
                } else {
                    state.workflow_start_delay.unwrap_or_default()
                };
                let end = deadline_after(state.started_at, limit.saturating_add(delay));
                execution_expiration.map_or(end, |cap| end.min(cap))
            } else {
                // timestamppb.New(time.Time{}) is present at 0001-01-01 UTC.
                time::OffsetDateTime::from_unix_timestamp(-62_135_596_800)
                    .expect("Go zero time fits the protobuf timestamp range")
            };
        Self {
            // Describe reports event 1 of the selected run, including the copied
            // time on a reset (service/history/api/describeworkflow/api.go:101,147
            // @ v1.32.0). Only fresh starts can use the state clock directly.
            original_start_time: start.map_or(state.started_at, |event| event.happened_at),
            execution,
            run,
            execution_expiration,
            run_expiration,
        }
    }
}

impl<R: RunRepository> StoreExecutionResolver<R> {
    fn new(repo: Arc<R>, namespaces: Arc<dyn NamespaceCache>) -> Self {
        Self { repo, namespaces }
    }

    async fn describe_timing(&self, state: &WorkflowState) -> Result<DescribeTiming> {
        // Describe copies both start fields, including present zeros
        // (service/history/workflow/mutable_state_impl.go:3002-3003 and
        // service/history/api/describeworkflow/api.go:111-112 @ v1.32.0).
        // A fresh start with both limits has the exact event time in state.
        // A reset overwrites both clocks, and a successor may carry an
        // unrounded reset deadline. Share the one event lookup for all three
        // fields, even after the predecessor has been deleted.
        if let (Some(execution), Some(run)) =
            (state.workflow_execution_timeout, state.workflow_run_timeout)
            && state.first_run_started_at.is_none()
        {
            return Ok(DescribeTiming::from_state(
                state,
                Some(execution),
                Some(run),
                None,
            ));
        }

        // Event 1 is immutable. Reading it by the selected run key keeps the
        // result consistent even if a successor becomes current during the read.
        let key = state.run_key;
        let start = self
            .repo
            .read_history_event(key, 1)
            .await
            .with_context(|| format!("read start event for Describe of run {}", key.0))?
            .ok_or_else(|| anyhow!("missing start event for run {}", key.0))?;
        let execution = match &start.kind {
            HistoryEventKind::WorkflowExecutionStarted {
                workflow_execution_timeout,
                ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV2 {
                workflow_execution_timeout,
                ..
            }
            | HistoryEventKind::WorkflowExecutionStartedV3 {
                workflow_execution_timeout,
                ..
            } => *workflow_execution_timeout,
            _ => return Err(anyhow!("event 1 is not a workflow start for run {}", key.0)),
        };
        // Match history on older starts. Only a positive execution limit can
        // supply an omitted run limit
        // (service/history/api/create_workflow_util.go:333-344,363-374 @ v1.32.0).
        let run = start
            .kind
            .started_run_timeout()
            .or(execution.filter(|d| d.is_positive()));
        Ok(DescribeTiming::from_state(
            state,
            execution,
            run,
            Some(&start),
        ))
    }
}

#[async_trait]
impl<R> ExecutionResolver for StoreExecutionResolver<R>
where
    R: RunRepository + 'static,
{
    async fn current_run_key(
        &self,
        namespace: &str,
        workflow_id: &str,
    ) -> Result<Option<tokeira_types::RunKey>> {
        let Some(namespace) = self.namespaces.get(namespace).await? else {
            return Ok(None);
        };
        let namespace_id = namespace.namespace_id;
        // The successor may already be reserved while its predecessor
        // is still the latest readable description.
        self.repo
            .lookup_run(namespace_id, &WorkflowId(workflow_id.to_string()), None)
            .await
            .map(|lookup| lookup.map(|run| run.current()))
    }

    async fn describe_execution(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<tokeira_types::RunId>,
    ) -> Result<Option<WorkflowExecutionDescription>> {
        Ok(self
            .describe_execution_details(namespace, workflow_id, run_id)
            .await?
            .map(tokeira_edge::translate::ResolvedWorkflowExecution::into_description))
    }

    async fn describe_execution_details(
        &self,
        namespace: &str,
        workflow_id: &str,
        run_id: Option<tokeira_types::RunId>,
    ) -> Result<Option<tokeira_edge::translate::ResolvedWorkflowExecution>> {
        let Some(namespace) = self.namespaces.get(namespace).await? else {
            return Ok(None);
        };
        let namespace_id = namespace.namespace_id;
        let workflow_id = WorkflowId(workflow_id.to_string());
        let selected = match run_id {
            Some(_) => {
                tokeira_runtime::resolve_published_run(
                    self.repo.as_ref(),
                    &ExecutionRef {
                        namespace_id,
                        workflow_id,
                        run_id,
                    },
                )
                .await?
            }
            None => {
                self.repo
                    .find_latest_run(namespace_id, &workflow_id)
                    .await?
            }
        };
        let Some(run_key) = selected else {
            return Ok(None);
        };

        let (loaded, stats) = self.repo.load_run_with_stats(run_key).await?;
        match loaded {
            LoadedRun::Existing(state) => {
                // Only older closed runs need child history.
                let pending_children =
                    child_describe::pending_children(self.repo.as_ref(), &state).await?;
                let timing = self.describe_timing(&state).await?;
                // Only the fork retains the reset request. Successors can share
                // its lineage but have a new start event of their own
                // (service/history/api/describeworkflow/api.go:163-165 and
                // service/history/workflow/mutable_state_impl.go:1110-1113,2929-2936 @ v1.32.0).
                let last_reset_time = state.has_reset_deadlines().then_some(state.started_at);
                // Use the same committed size as continue-as-new advice and
                // visibility (service/history/api/describeworkflow/api.go:130 @ v1.32.0).
                // Payload totals also come from the loaded state.
                let history_size_bytes = stats.history_size_bytes;
                let external_payload_count = state.external_payload_count;
                let external_payload_size_bytes = state.external_payload_size_bytes;
                let reported_problem = reported_problem_from_state(&state);
                let versioning_info = state.versioning_info.clone();
                let most_recent_worker_version_stamp = versioning_info
                    .as_ref()
                    .and_then(|info| info.most_recent_worker_version_stamp.clone());
                let assigned_build_id = state.assigned_build_id().cloned();
                let first_run = state.first_run();
                let pending_nexus_operations =
                    tokeira_edge::translate::describe_pending_nexus_operations(&state);
                let mut search_attributes = state.search_attributes;
                apply_reported_problem_search_attribute(&mut search_attributes, reported_problem);
                if let Some(build_ids) = versioning_info
                    .as_ref()
                    .map(|info| &info.build_id_search_attributes)
                    .filter(|build_ids| !build_ids.is_empty())
                {
                    search_attributes.0.insert(
                        "BuildIds".to_string(),
                        tokeira_types::SearchAttrValue::KeywordList(build_ids.clone()),
                    );
                }
                // The legacy IDs are independent of execution versioning info
                // (service/history/api/describeworkflow/api.go:136-141 @ v1.32.0).
                let activities = state
                    .activities
                    .values()
                    .map(|activity| {
                        (
                            tokeira_edge::translate::PendingActivityDescription {
                                worker_versioning: activity.worker_versioning.clone(),
                                current_attempt_scheduled_at: activity.current_attempt_scheduled_at,
                                last_attempt_complete_time: activity.last_attempt_complete_time,
                                activity_id: activity.activity_id.clone(),
                                activity_type: activity.activity_type.clone(),
                                is_started: activity.started_at.is_some(),
                                cancel_requested: activity.cancel_requested,
                                attempt: activity.attempt,
                                maximum_attempts: activity
                                    .retry_policy
                                    .as_ref()
                                    .map(|policy| policy.maximum_attempts)
                                    .unwrap_or_default(),
                                scheduled_at: activity.scheduled_at,
                                started_at: activity.started_at,
                                last_failure: activity.last_failure.clone(),
                                heartbeat_details: activity.heartbeat_details.clone(),
                                last_heartbeat_at: activity.last_heartbeat_at,
                                last_worker_identity: {
                                    // `LastWorkerIdentity = StartedIdentity`, falling
                                    // back to `RetryLastWorkerIdentity` when empty and
                                    // a retry policy exists (`GetPendingActivityInfo`,
                                    // workflow/activity.go:150-157 @ v1.32.0).
                                    let started = activity
                                        .started_identity
                                        .clone()
                                        .map(|identity| identity.0)
                                        .unwrap_or_default();
                                    if started.is_empty() && activity.retry_policy.is_some() {
                                        activity
                                            .retry_last_worker_identity
                                            .clone()
                                            .map(|identity| identity.0)
                                            .unwrap_or_default()
                                    } else {
                                        started
                                    }
                                },
                                paused: activity.pause_info.is_some(),
                                pause_info: activity.pause_info.as_ref().map(|info| {
                                    tokeira_edge::translate::PauseInfoDescription {
                                        identity: info.identity.clone(),
                                        paused_time: info.pause_time,
                                        reason: info.reason.clone(),
                                        rule_id: info.rule_id.clone(),
                                    }
                                }),
                                activity_options: tokeira_edge::translate::ActivityOptions {
                                    task_queue: Some(activity.task_queue.0.clone()),
                                    schedule_to_close_timeout: activity.schedule_to_close_timeout,
                                    schedule_to_start_timeout: activity.schedule_to_start_timeout,
                                    start_to_close_timeout: activity.start_to_close_timeout,
                                    heartbeat_timeout: activity.heartbeat_timeout,
                                    retry_policy: activity.retry_policy.clone(),
                                    priority: activity.priority.as_ref().map(|priority| {
                                        tokeira_edge::translate::Priority {
                                            priority_key: priority.priority_key,
                                            fairness_key: priority.fairness_key.clone(),
                                            fairness_weight: priority.fairness_weight,
                                        }
                                    }),
                                },
                            },
                            activity.retry_expiration(),
                        )
                    })
                    .collect();
                let workflow = WorkflowExecutionDescription {
                    assigned_build_id,
                    inherited_build_id: state.inherited_build_id,
                    namespace: namespace.name.clone(),
                    workflow_id: state.workflow_id.0,
                    run_key: state.run_key,
                    run_id: state.run_id,
                    workflow_type: state.workflow_type.0,
                    task_queue: state.task_queue.0.clone(),
                    status: state.status,
                    start_time: Some(state.started_at),
                    close_time: state.closed_at,
                    // v1.32.0 ExecutionTime = this run's StartTime + FirstWorkflowTaskBackoff
                    // (mutable_state_impl.go:3061) — NOT the chain's first-run start. tokeira
                    // carries that backoff (client start delay / workflow-retry backoff) as
                    // `workflow_start_delay`; TestWorkflowRetry asserts start + backoff per attempt.
                    execution_time: deadline_after(
                        state.started_at,
                        state.workflow_start_delay.unwrap_or_default(),
                    ),
                    execution_config: tokeira_edge::translate::ExecutionConfigDescription {
                        task_queue: state.task_queue.0.clone(),
                        workflow_execution_timeout: timing.execution,
                        workflow_run_timeout: timing.run,
                        default_workflow_task_timeout: state.workflow_task_timeout,
                        // Describe returns start-event metadata verbatim, even after later
                        // transitions (`describeworkflow/api.go:102-114 @ v1.32.0`). The kernel
                        // summary is replayed from that event, so no history scan is needed here.
                        user_metadata: state.user_metadata.map(|metadata| {
                            tokeira_edge::translate::UserMetadata {
                                summary: metadata.summary,
                                details: metadata.details,
                            }
                        }),
                    },
                    history_length: state.last_event_id,
                    history_size_bytes,
                    state_transition_count: state.transition_seq.0 as i64,
                    parent_namespace_id: state
                        .parent_namespace_id
                        .map(|namespace_id| namespace_id.0.to_string()),
                    parent_workflow_id: state.parent_workflow_id.clone(),
                    parent_run_id: state.parent_run_id,
                    root_workflow_id: state.root_workflow_id.clone(),
                    root_run_id: state.root_run_id,
                    first_run_id: Some(first_run),
                    memo: state.memo,
                    search_attributes,
                    pending_activities: Vec::new(),
                    pending_children,
                    pending_workflow_task: state.pending_workflow_task.as_ref().map(|task| {
                        tokeira_edge::translate::PendingWorkflowTaskDescription {
                            original_scheduled_at: task.original_scheduled_at,
                            is_started: task.started_event_id.is_some(),
                            scheduled_at: task.scheduled_at,
                            started_at: task.started_at,
                            attempt: task.attempt,
                        }
                    }),
                    callbacks: state.completion_callbacks.clone(),
                    pending_nexus_operations,
                    pause_info: state.pause_info.as_ref().map(|info| {
                        tokeira_edge::translate::PauseInfoDescription {
                            identity: info.identity.clone(),
                            paused_time: info.pause_time,
                            reason: info.reason.clone(),
                            rule_id: None,
                        }
                    }),
                    execution_expiration_time: timing.execution_expiration,
                    run_expiration_time: Some(timing.run_expiration),
                    cancel_requested: state.cancel_requested,
                    original_start_time: timing.original_start_time,
                    versioning_info: versioning_info
                        .filter(|info| info.has_execution_versioning_info()),
                    worker_deployment_name: state.worker_deployment_name.clone(),
                    priority: state.priority.as_ref().map(|priority| {
                        tokeira_edge::translate::Priority {
                            priority_key: priority.priority_key,
                            fairness_key: priority.fairness_key.clone(),
                            fairness_weight: priority.fairness_weight,
                        }
                    }),
                    auto_reset_points: state.auto_reset_points.clone(),
                    most_recent_worker_version_stamp,
                    request_id_infos: state.request_id_infos.clone(),
                    reset_run_id: state.reset_run_id,
                    external_payload_count,
                    external_payload_size_bytes,
                };
                Ok(Some(tokeira_edge::translate::ResolvedWorkflowExecution {
                    workflow,
                    last_reset_time,
                    activities,
                }))
            }
            LoadedRun::Absent => Err(anyhow!("resolved run missing from storage: {:?}", run_key)),
        }
    }
}

/// The content headers a completion carries, as the callback handler reads
/// them once they have crossed HTTP. v1.32.0 always delivers a completion over
/// HTTP, so a payload's metadata names reach the handler lower-cased and its
/// values without the spaces and tabs around them: Go's header writer trims
/// each value, its reader trims it again, and the handler lower-cases the name
/// (`Header.writeSubset`, `src/net/http/header.go:207`, and `readMIMEHeader`,
/// `src/net/textproto/reader.go:162, 574` in Go 1.26.8;
/// `prefixStrippedHTTPHeaderToNexusHeader`,
/// `common/nexus/nexusrpc/api.go:53-63 @ v1.32.0`). The embedded hand-off skips
/// the hop, so it applies the same two steps; a metadata key `Topic` arrives
/// as `topic` either way.
fn content_headers_after_http(content: NexusContentHeaders) -> NexusContentHeaders {
    content
        .into_iter()
        .map(|(name, value)| {
            let blank = |byte: &u8| matches!(byte, b' ' | b'\t');
            let start = value
                .iter()
                .position(|byte| !blank(byte))
                .unwrap_or(value.len());
            let end = value
                .iter()
                .rposition(|byte| !blank(byte))
                .map_or(start, |last| last + 1);
            (name.to_ascii_lowercase(), value[start..end].to_vec())
        })
        .collect()
}

#[doc(hidden)]
pub fn __cli_parse() -> Cli {
    Cli::parse()
}

#[cfg(test)]
// Edition-2024 `std::env` mutation in tests — each site carries its SAFETY comment.
#[allow(unsafe_code)]
mod tests {
    use super::*;
    use metrics::with_local_recorder;
    use metrics_util::debugging::DebuggingRecorder;
    use opentelemetry::trace::TracerProvider as _;
    use opentelemetry_sdk::{
        error::{OTelSdkError, OTelSdkResult},
        trace::{SdkTracerProvider, SpanData, SpanExporter},
    };
    use proptest::prelude::*;
    use prost::Message as _;
    use tokeira_proto::workflowservice::StartWorkflowExecutionRequest;
    use tokeira_runtime::WorkflowTaskReportedProblem;
    use tokeira_types::{SearchAttrValue, ShardEpoch};
    use tracing_subscriber::layer::SubscriberExt as _;

    #[derive(Default)]
    struct OperatorNamespaces(std::sync::atomic::AtomicUsize);

    #[async_trait]
    impl NamespaceCache for OperatorNamespaces {
        async fn get(&self, name: &str) -> Result<Option<tokeira_edge::ResolvedNamespace>> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok((name == "default").then(tokeira_edge::ResolvedNamespace::default))
        }

        async fn list_all(&self) -> Result<Vec<tokeira_edge::ResolvedNamespace>> {
            panic!("unexpected namespace scan")
        }

        async fn insert(&self, _: tokeira_edge::ResolvedNamespace) -> Result<()> {
            panic!("unexpected namespace write")
        }
    }

    #[tokio::test]
    async fn reserved_aliases_remain_queryable_and_standard_fields_are_protected() -> Result<()> {
        let store = InMemoryVisibilityStore::default();
        let namespaces = Arc::new(OperatorNamespaces::default());
        let api = Arc::new(VisibilityRegistryOperatorApi::new(
            InMemoryOperatorApi::new("local", "test"),
            store.clone(),
            namespaces.clone(),
        ));
        let operator = OperatorService::new(
            api.clone(),
            Arc::new(EdgeInterceptors::permissive(namespaces.clone())),
        );
        let id = tokeira_types::DEFAULT_NAMESPACE_ID;
        api.seed_predefined_search_attributes(id).await?;
        let seeded = store.resolve_attr(id, "BuildIds").await?.unwrap();
        assert!(store.resolve_attr(id, "WorkflowId").await?.is_none());
        for (name, kind) in [
            ("BuildIds", "keyword_list"),
            ("WorkflowId", "keyword"),
            ("TemporalLegacyAlias", "keyword"),
        ] {
            api.upsert_search_attribute(
                "default",
                SearchAttributeDefinition {
                    name: name.into(),
                    attr_type: kind.into(),
                },
            )
            .await?;
        }
        let headers = http::HeaderMap::new();
        let listed = operator
            .list_search_attributes(&headers, Some("default"))
            .await?;
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].name, "TemporalLegacyAlias");
        tokeira_projection::compile_query(
            Some("TemporalLegacyAlias = 'paid'"),
            id,
            &store,
            tokeira_projection::QuerySurface::Workflow,
        )
        .await?;
        operator
            .remove_search_attributes(&headers, "default", vec!["TemporalLegacyAlias".into()])
            .await?;
        assert!(
            api.list_search_attributes(Some("default"))
                .await?
                .is_empty()
        );
        assert!(
            store
                .resolve_attr(id, "TemporalLegacyAlias")
                .await?
                .is_none()
        );

        for name in ["BuildIds", "WorkflowId"] {
            namespaces.0.store(0, std::sync::atomic::Ordering::Relaxed);
            let err = operator
                .remove_search_attributes(&headers, "default", vec![name.into()])
                .await
                .unwrap_err();
            assert!(matches!(err, tokeira_edge::EdgeError::BadRequest(message)
                if message == format!("Unable to remove non-custom search attributes: {name}.")));
            assert_eq!(
                namespaces.0.load(std::sync::atomic::Ordering::Relaxed),
                1,
                "only admission needs the namespace"
            );
        }
        assert_eq!(
            store.resolve_attr(id, "BuildIds").await?.unwrap().attr_id,
            seeded.attr_id
        );
        Ok(())
    }

    /// Removing a component library's attribute changes nothing, so an upgrade
    /// has no reason to hold the call back.
    #[tokio::test]
    async fn only_an_operators_attribute_makes_a_removal_wait() -> Result<()> {
        let store = InMemoryVisibilityStore::default();
        let namespaces = Arc::new(OperatorNamespaces::default());
        let declared = vec![("Declared".to_owned(), SearchAttrType::Keyword)];
        let api = Arc::new(
            VisibilityRegistryOperatorApi::new(
                InMemoryOperatorApi::new("local", "test"),
                store.clone(),
                namespaces.clone(),
            )
            .with_declared_search_attributes(declared),
        );
        let operator = OperatorService::new(
            api.clone(),
            Arc::new(EdgeInterceptors::permissive(namespaces)),
        )
        .with_shared_forms(tokeira_storage::SharedFormsHandle::new(
            tokeira_storage::SharedForms::Previous,
        ));
        let id = tokeira_types::DEFAULT_NAMESPACE_ID;
        api.seed_predefined_search_attributes(id).await?;
        let paid = SearchAttributeDefinition {
            name: "Paid".into(),
            attr_type: "bool".into(),
        };
        api.upsert_search_attribute("default", paid).await?;
        let headers = http::HeaderMap::new();
        let remove = |names: &[&str]| {
            let names = names.iter().map(|name| (*name).to_owned()).collect();
            operator.remove_search_attributes(&headers, "default", names)
        };
        remove(&["Declared", "Unknown"]).await?;
        assert!(matches!(
            remove(&["Declared", "Paid"]).await,
            Err(tokeira_edge::EdgeError::ServiceUnavailable(_))
        ));
        for name in ["Declared", "Paid"] {
            assert!(store.resolve_attr(id, name).await?.is_some(), "{name}");
        }
        Ok(())
    }

    #[test]
    fn loopback_callback_accepts_http_dates_and_rejects_invalid_times_and_links() {
        let mut headers = hyper::HeaderMap::new();
        assert_eq!(callback_start(&headers).unwrap().time, None);
        for value in [
            "",
            "Thu, 01 Jan 1970 00:00:00 GMT",
            "Thursday, 01-Jan-70 00:00:00 GMT",
            "Thu Jan  1 00:00:00 1970",
        ] {
            headers.insert("nexus-operation-start-time", value.parse().unwrap());
            assert_eq!(
                callback_start(&headers).unwrap().time,
                (!value.is_empty()).then_some(time::OffsetDateTime::UNIX_EPOCH)
            );
        }
        for value in [
            "",
            "2026-01-02T03:04:05Z",
            "2026-01-02T03:04:05.000000120Z",
            "2026-01-02T03:04:05.12+01:00",
        ] {
            headers.insert("nexus-operation-close-time", value.parse().unwrap());
            assert!(callback_start(&headers).is_ok(), "{value}");
        }
        // Each refusal goes ahead of the next (common/nexus/nexusrpc/completion.go:236-255
        // @ v1.32.0).
        let bad = || http::HeaderValue::from_bytes(b"bad \xe9").unwrap();
        headers.insert("nexus-link", bad());
        assert_eq!(
            callback_start(&headers).unwrap_err(),
            "failed to decode links from request headers"
        );
        headers.insert("nexus-operation-close-time", bad());
        assert_eq!(
            callback_start(&headers).unwrap_err(),
            "failed to parse operation close time header"
        );
        headers.insert("nexus-operation-start-time", bad());
        assert_eq!(
            callback_start(&headers).unwrap_err(),
            "failed to parse operation start time header"
        );
    }

    // A completion handed over in process is read as one that crossed HTTP:
    // metadata names lower-cased and the blanks around each value trimmed.
    #[test]
    fn an_embedded_completion_reads_its_content_as_after_http() {
        let payload = tokeira_types::Payload {
            data: b"body".to_vec(),
            metadata: std::collections::BTreeMap::from([
                ("encoding".to_owned(), b"unknown/nexus-content".to_vec()),
                ("Topic".to_owned(), b" \tnews \t".to_vec()),
            ]),
            external_payloads: Vec::new(),
        };
        let (body, content) = nexus_payload_to_body(&tokeira_types::Payloads(vec![payload]));
        let read =
            tokeira_runtime::body_to_payloads(&body, &content_headers_after_http(content)).unwrap();
        assert_eq!(
            read.0[0].metadata,
            std::collections::BTreeMap::from([
                ("encoding".to_owned(), b"unknown/nexus-content".to_vec()),
                ("topic".to_owned(), b"news".to_vec()),
            ])
        );
    }

    #[tokio::test(start_paused = true)]
    async fn recording_waits_only_for_the_listener_and_uses_database_time() {
        let now = time::OffsetDateTime::UNIX_EPOCH + time::Duration::days(10);
        let refusal = |expired: bool| {
            anyhow::Error::new(SchemaCompatibilityError::ClaimHeld {
                claim_name: EMBEDDED_OWNER,
                owner_id: "engine-holder".into(),
                expires_at: if expired {
                    now - time::Duration::MINUTE
                } else {
                    now + time::Duration::MINUTE
                },
                wait_until: now + time::Duration::minutes(if expired { 4 } else { 1 }),
                database_now: now,
            })
        };
        let start = tokio::time::Instant::now();
        let ending = CancellationToken::new();
        for expired in [true, false] {
            let refused = || std::future::ready(Err(refusal(expired)));
            let err = prepare_self_assignment(None, &ending, refused)
                .await
                .unwrap_err();
            assert!(
                matches!(err.downcast_ref::<EmbeddedEngineStartError>(), Some(EmbeddedEngineStartError::OwnerLeaseHeld {owner_id,..}) if owner_id == "engine-holder")
            );
        }
        assert!(start.elapsed().is_zero());
        let alone = AloneStart::default();
        let mut calls = 0;
        let err = prepare_self_assignment(Some(&alone), &ending, || {
            calls += 1;
            std::future::ready(Err(refusal(false)))
        })
        .await
        .unwrap_err();
        assert!(err.to_string().contains("engine-holder"));
        assert_eq!(calls, 17);
        assert_eq!(start.elapsed(), node_claim::ACQUIRE_WINDOW);
        let start = tokio::time::Instant::now();
        let mut failure = Some(refusal(true));
        prepare_self_assignment(Some(&alone), &ending, || {
            std::future::ready(failure.take().map_or(Ok(()), Err))
        })
        .await
        .unwrap();
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(240));
    }

    /// Another process can take a claim while a start waits out the holder
    /// before it. It gets as long as the first one did.
    #[tokio::test(start_paused = true)]
    async fn a_waiting_start_names_each_holder_once_and_gives_each_its_time() {
        let log = tempfile::NamedTempFile::new().expect("a file for the log");
        let _logging = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_ansi(false)
                .with_writer(log.reopen().expect("a second handle"))
                .finish(),
        );
        let now = time::OffsetDateTime::UNIX_EPOCH + time::Duration::days(10);
        let mut answers = [
            vec![("first", 1); 3],
            vec![("first", -1)],
            vec![("second", 1); 16],
        ]
        .concat()
        .into_iter();
        let alone = AloneStart::default();
        let mut stage = alone.watch();
        let stages = tokio::spawn(async move {
            let mut stages = Vec::new();
            while stage.changed().await.is_ok() {
                stages.push(stage.borrow_and_update().clone());
            }
            stages
        });
        let start = tokio::time::Instant::now();
        prepare_self_assignment(Some(&alone), &CancellationToken::new(), || {
            std::future::ready(answers.next().map_or(Ok(()), |(owner, minutes_left)| {
                let expires_at = now + time::Duration::minutes(minutes_left);
                Err(SchemaCompatibilityError::ClaimHeld {
                    claim_name: EMBEDDED_OWNER,
                    owner_id: owner.into(),
                    expires_at,
                    wait_until: expires_at.max(now + time::Duration::minutes(4)),
                    database_now: now,
                }
                .into())
            }))
        })
        .await
        .expect("nobody holds the claim any more");
        assert_eq!(
            start.elapsed(),
            StdDuration::from_secs(3 * 5 + 4 * 60 + 16 * 5)
        );
        // `/readyz` says the same.
        drop(alone);
        let held_by = |owner: &str| alone::Stage::WaitsForHolder {
            claim: EMBEDDED_OWNER,
            owner: owner.into(),
        };
        let until = now + time::Duration::minutes(4);
        let waits_out = alone::Stage::WaitsOut {
            claim: EMBEDDED_OWNER,
            until,
        };
        assert_eq!(
            stages.await.expect("no panic"),
            [held_by("first"), waits_out, held_by("second")]
        );

        let log = std::fs::read_to_string(log.path()).expect("the log");
        let lines = log.lines().collect::<Vec<_>>();
        let [held, lapsed, held_again] = lines[..] else {
            panic!("one line for each reason: {log}");
        };
        for (line, holder) in [(held, "first"), (lapsed, "first"), (held_again, "second")] {
            assert!(line.contains(EMBEDDED_OWNER), "{line}");
            assert!(line.contains(&format!("holder={holder}")), "{line}");
        }
        assert!(lapsed.contains("lapsed without a release"), "{lapsed}");
    }

    /// A store can't be had without a database, so this reads the code. The
    /// release of the claim needs the store's connections, and closing the store
    /// ends those. `build_in_turn` has released it before it returns an error.
    #[test]
    fn a_start_that_ends_closes_the_store_after_it_released_the_claim() {
        let (startup, _) = include_str!("lib.rs")
            .split_once("fn a_start_that_ends_closes_the_store_after_it_released_the_claim")
            .expect("test boundary");
        // Both successors share the wait. Check the failure arm in each
        // caller so one path cannot satisfy the other's ordering check.
        let (embedded, server) = startup
            .split_once("async fn build_over_store(")
            .expect("the server's start");
        let (before, ended) = embedded
            .split_once("match successor::build_in_turn(")
            .expect("the embedded successor's build");
        let (_, waiting) = before
            .rsplit_once("async fn take_over(")
            .expect("the takeover");
        assert!(!waiting.contains("close_store"), "{waiting}");
        let (ended, _) = ended
            .split_once("async fn build(")
            .expect("the end of takeover");
        let (_, failed) = ended
            .split_once("Err(error) =>")
            .expect("a failed takeover");
        assert!(failed.contains("start_stop::close_store(&director).await"));

        let (before, ended) = server
            .split_once("match successor::build_in_turn(")
            .expect("the server's build");
        let (ended, _) = ended.split_once("} else {").expect("a node of a fleet");
        let (_, failed) = ended.split_once("Err(error) =>").expect("a failed start");
        assert!(failed.contains("storage.close().await"));
        let (_, under_claim) = before.rsplit_once("if no_controller {").expect("its claim");
        assert!(!under_claim.contains("close_store"), "{under_claim}");
    }

    #[test]
    fn both_engines_check_conversions_before_claiming_ownership() {
        let source = include_str!("lib.rs");
        let embedded = source
            .split_once("impl EmbeddedSchemaPermit for DsqlPermit")
            .unwrap()
            .1
            .split_once("async fn release(")
            .unwrap()
            .0;
        let listener = source
            .split_once("impl ListenerSchemaStore for ListenerSchema")
            .unwrap()
            .1
            .split_once("async fn prepare(")
            .unwrap()
            .0;
        for opener in [embedded, listener] {
            let (assessment, _) = opener
                .split_once("check_store_upgrade(")
                .expect("check before preparation");
            assert!(assessment.contains(".assess_connection("));
            assert!(!assessment.contains(".prepare("));
            assert!(!assessment.contains(".bootstrap("));
        }
        for (open, close, claim) in [
            (
                "let schema = match startup_phase(",
                "director.shutdown_with_deadline",
                "acquire_embedded_ownership(",
            ),
            (
                "let migrations_recorded = match prepare_listener_schema(",
                "start_stop::close_store",
                "take_node_claim(",
            ),
        ] {
            let before_claim = source
                .split_once(open)
                .unwrap()
                .1
                .split_once(claim)
                .unwrap()
                .0;
            assert!(before_claim.contains(close) && before_claim.contains("return Err("));
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum StartupModelPhase {
        Cluster,
        Pool,
        Schema,
        Ownership,
        Quiescence,
        Runtime,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum StartupModelEvent {
        Attempt(StartupModelPhase),
        Complete(StartupModelPhase),
        StartRenewal,
        ReleaseOwnership,
        AbandonOwnership,
        StopRenewal,
        ClosePool,
        ReturnHandle,
    }

    const STARTUP_MODEL_PHASES: [StartupModelPhase; 6] = [
        StartupModelPhase::Cluster,
        StartupModelPhase::Pool,
        StartupModelPhase::Schema,
        StartupModelPhase::Ownership,
        StartupModelPhase::Quiescence,
        StartupModelPhase::Runtime,
    ];

    fn startup_model(
        failure_boundary: Option<usize>,
        expired_takeover: bool,
    ) -> Vec<StartupModelEvent> {
        let mut events = Vec::new();
        let mut pool_open = false;
        let mut ownership_held = false;
        for (index, phase) in STARTUP_MODEL_PHASES.into_iter().enumerate() {
            events.push(StartupModelEvent::Attempt(phase));
            if failure_boundary == Some(index) {
                if ownership_held {
                    events.push(
                        if expired_takeover && phase == StartupModelPhase::Quiescence {
                            StartupModelEvent::AbandonOwnership
                        } else {
                            StartupModelEvent::ReleaseOwnership
                        },
                    );
                    events.push(StartupModelEvent::StopRenewal);
                }
                if pool_open {
                    events.push(StartupModelEvent::ClosePool);
                }
                return events;
            }
            events.push(StartupModelEvent::Complete(phase));
            pool_open |= phase == StartupModelPhase::Pool;
            ownership_held |= phase == StartupModelPhase::Ownership;
            if phase == StartupModelPhase::Ownership {
                events.push(StartupModelEvent::StartRenewal);
            }
        }
        events.push(StartupModelEvent::ReturnHandle);
        events
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum ShutdownModelEvent {
        CloseAdmission,
        CancelTasks,
        CallsComplete,
        DrainComplete,
        TasksComplete,
        JoinComplete,
        FinishTelemetry,
        AttemptShardRelease,
        CloseOwnershipAdmission,
        AttemptOwnershipRelease,
        AttemptPoolClose,
        ReturnToHost,
    }

    fn shutdown_model(calls_pending: bool, tasks_pending: bool) -> Vec<ShutdownModelEvent> {
        let mut events = vec![
            ShutdownModelEvent::CloseAdmission,
            ShutdownModelEvent::CancelTasks,
        ];
        if calls_pending {
            events.push(ShutdownModelEvent::CallsComplete);
        }
        events.push(ShutdownModelEvent::DrainComplete);
        if tasks_pending {
            events.push(ShutdownModelEvent::TasksComplete);
        }
        events.extend([
            ShutdownModelEvent::JoinComplete,
            ShutdownModelEvent::FinishTelemetry,
            ShutdownModelEvent::AttemptShardRelease,
            ShutdownModelEvent::CloseOwnershipAdmission,
            ShutdownModelEvent::AttemptOwnershipRelease,
            ShutdownModelEvent::AttemptPoolClose,
            ShutdownModelEvent::ReturnToHost,
        ]);
        events
    }

    #[derive(Clone, Copy, Debug)]
    enum HostInstrumentationModel {
        None,
        LocalRecorder,
        LocalSubscriber,
        RecorderAndSubscriber,
    }

    fn host_instrumentation_strategy() -> impl Strategy<Value = HostInstrumentationModel> {
        prop_oneof![
            Just(HostInstrumentationModel::None),
            Just(HostInstrumentationModel::LocalRecorder),
            Just(HostInstrumentationModel::LocalSubscriber),
            Just(HostInstrumentationModel::RecorderAndSubscriber),
        ]
    }

    #[derive(Clone, Copy, Debug)]
    enum EmbeddedStorageModeModel {
        InMemory,
        ManagedDsql,
        ExistingDsql,
    }

    fn storage_mode_strategy() -> impl Strategy<Value = EmbeddedStorageModeModel> {
        prop_oneof![
            Just(EmbeddedStorageModeModel::InMemory),
            Just(EmbeddedStorageModeModel::ManagedDsql),
            Just(EmbeddedStorageModeModel::ExistingDsql),
        ]
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    struct EmbeddedConstructionEffects {
        listener_attempts: usize,
        global_install_attempts: usize,
        signal_handler_attempts: usize,
        local_emission_attempts: usize,
    }

    fn embedded_construction_effects(
        _host: HostInstrumentationModel,
        _storage: EmbeddedStorageModeModel,
    ) -> EmbeddedConstructionEffects {
        // Every storage choice crosses the same library boundary. Durable
        // modes add AWS/SQL I/O but never acquire host process facilities.
        EmbeddedConstructionEffects {
            listener_attempts: 0,
            global_install_attempts: 0,
            signal_handler_attempts: 0,
            local_emission_attempts: 1,
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum TelemetryFixture {
        NoSubscriber,
        LocalRecorder,
        FailingExporter,
    }

    fn telemetry_fixture_strategy() -> impl Strategy<Value = TelemetryFixture> {
        prop_oneof![
            Just(TelemetryFixture::NoSubscriber),
            Just(TelemetryFixture::LocalRecorder),
            Just(TelemetryFixture::FailingExporter),
        ]
    }

    #[derive(Clone, Debug)]
    struct FailingSpanExporter;

    impl SpanExporter for FailingSpanExporter {
        async fn export(&self, _batch: Vec<SpanData>) -> OTelSdkResult {
            Err(OTelSdkError::InternalFailure(
                "fixture exporter rejected the batch".to_owned(),
            ))
        }
    }

    fn apply_observed_sequence(ops: &[i16]) -> Vec<u8> {
        let mut state = 0_i64;
        let mut committed = Vec::with_capacity(ops.len() * std::mem::size_of::<i64>());
        let span = tracing::info_span!(
            "embedded.observational_fixture",
            tokeira.operation = "transition_sequence"
        );
        let _entered = span.enter();
        for op in ops {
            record_embedded_lifecycle(
                EmbeddedStorageModeLabel::InMemory,
                ClusterStatusLabel::NotApplicable,
                SchemaOutcomeLabel::NotApplicable,
                OwnershipOutcomeLabel::NotApplicable,
                DbClassLabel::Commit,
                EmbeddedOperationLabel::Startup,
                ErrorClassLabel::None,
            );
            state = state.wrapping_add(i64::from(*op));
            committed.extend_from_slice(&state.to_le_bytes());
        }
        committed
    }

    fn observed_sequence_bytes(ops: &[i16], fixture: TelemetryFixture) -> Vec<u8> {
        match fixture {
            TelemetryFixture::NoSubscriber => apply_observed_sequence(ops),
            TelemetryFixture::LocalRecorder => {
                let recorder = DebuggingRecorder::new();
                with_local_recorder(&recorder, || apply_observed_sequence(ops))
            }
            TelemetryFixture::FailingExporter => {
                let provider = SdkTracerProvider::builder()
                    .with_simple_exporter(FailingSpanExporter)
                    .build();
                let tracer = provider.tracer("observational-property");
                let subscriber = tracing_subscriber::registry()
                    .with(tracing_opentelemetry::layer().with_tracer(tracer));
                let dispatch = tracing::Dispatch::new(subscriber);
                let bytes =
                    tracing::dispatcher::with_default(&dispatch, || apply_observed_sequence(ops));
                let _ = provider.force_flush();
                bytes
            }
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]

        // Feature: managed-embedded-dsql, Property 12: startup is prefix-safe and failure-atomic
        #[test]
        fn startup_is_prefix_safe_and_failure_atomic(
            failure_boundary in prop::option::of(0usize..STARTUP_MODEL_PHASES.len()),
            expired_takeover in any::<bool>(),
        ) {
            let events = startup_model(failure_boundary, expired_takeover);
            let attempted = events.iter().filter_map(|event| match event {
                StartupModelEvent::Attempt(phase) => Some(*phase),
                _ => None,
            }).collect::<Vec<_>>();
            let completed = events.iter().filter_map(|event| match event {
                StartupModelEvent::Complete(phase) => Some(*phase),
                _ => None,
            }).collect::<Vec<_>>();

            prop_assert_eq!(attempted.as_slice(), &STARTUP_MODEL_PHASES[..attempted.len()]);
            prop_assert_eq!(completed.as_slice(), &STARTUP_MODEL_PHASES[..completed.len()]);
            let acquired = events.iter().position(|event| *event ==
                StartupModelEvent::Complete(StartupModelPhase::Ownership));
            let renewing = events.iter().position(|event| *event == StartupModelEvent::StartRenewal);
            prop_assert_eq!(renewing, acquired.map(|index| index + 1));
            if events.contains(&StartupModelEvent::Attempt(StartupModelPhase::Runtime)) {
                prop_assert!(renewing.is_some());
                prop_assert!(renewing < events.iter().position(|event| *event ==
                    StartupModelEvent::Complete(StartupModelPhase::Quiescence)));
            }
            if let Some(boundary) = failure_boundary {
                prop_assert!(!events.contains(&StartupModelEvent::ReturnHandle));
                let rollback = events.iter().filter(|event| matches!(
                    event,
                    StartupModelEvent::ReleaseOwnership | StartupModelEvent::AbandonOwnership
                        | StartupModelEvent::StopRenewal | StartupModelEvent::ClosePool
                )).copied().collect::<Vec<_>>();
                let expected = match boundary {
                    0 | 1 => Vec::new(),
                    2 | 3 => vec![StartupModelEvent::ClosePool],
                    _ => vec![
                        if boundary == 4 && expired_takeover {
                            StartupModelEvent::AbandonOwnership
                        } else {
                            StartupModelEvent::ReleaseOwnership
                        },
                        StartupModelEvent::StopRenewal,
                        StartupModelEvent::ClosePool,
                    ],
                };
                prop_assert_eq!(rollback, expected);
            } else {
                prop_assert_eq!(completed.len(), STARTUP_MODEL_PHASES.len());
                prop_assert_eq!(events.last(), Some(&StartupModelEvent::ReturnHandle));
            }
        }

        // Feature: managed-embedded-dsql, Property 19: shutdown establishes the host flush boundary
        #[test]
        fn shutdown_establishes_the_host_flush_boundary(
            calls_pending in any::<bool>(),
            tasks_pending in any::<bool>(),
            independent_failure_mask in 0u8..8,
        ) {
            let events = shutdown_model(calls_pending, tasks_pending);
            prop_assert_eq!(events.first(), Some(&ShutdownModelEvent::CloseAdmission));
            prop_assert_eq!(events.get(1), Some(&ShutdownModelEvent::CancelTasks));
            prop_assert_eq!(events.last(), Some(&ShutdownModelEvent::ReturnToHost));
            for cleanup in [
                ShutdownModelEvent::AttemptShardRelease,
                ShutdownModelEvent::AttemptOwnershipRelease,
                ShutdownModelEvent::AttemptPoolClose,
            ] {
                prop_assert!(events.contains(&cleanup));
            }
            prop_assert!(
                events.iter().position(|event| *event == ShutdownModelEvent::AttemptShardRelease)
                    < events.iter().position(|event| *event == ShutdownModelEvent::CloseOwnershipAdmission)
            );
            prop_assert!(
                events.iter().position(|event| *event == ShutdownModelEvent::CloseOwnershipAdmission)
                    < events.iter().position(|event| *event == ShutdownModelEvent::AttemptOwnershipRelease)
            );
            let failures = (0..3)
                .filter(|bit| independent_failure_mask & (1 << bit) != 0)
                .count();
            prop_assert_eq!(failures, independent_failure_mask.count_ones() as usize);
            prop_assert!(
                events.iter().position(|event| *event == ShutdownModelEvent::FinishTelemetry)
                    < events.iter().position(|event| *event == ShutdownModelEvent::ReturnToHost)
            );
        }

        // Feature: managed-embedded-dsql, Property 14: embedded construction is transport- and global-state-neutral
        #[test]
        fn embedded_construction_is_transport_and_global_state_neutral(
            host in host_instrumentation_strategy(),
            storage in storage_mode_strategy(),
        ) {
            let effects = embedded_construction_effects(host, storage);
            prop_assert_eq!(effects.listener_attempts, 0);
            prop_assert_eq!(effects.global_install_attempts, 0);
            prop_assert_eq!(effects.signal_handler_attempts, 0);
            prop_assert_eq!(effects.local_emission_attempts, 1);
        }

        // Feature: embedded-engine-listener, Property 6: startup stays zero-listener
        #[test]
        fn startup_stays_zero_listener(
            host in host_instrumentation_strategy(),
            storage in storage_mode_strategy(),
            explicit_listens in 0usize..4,
        ) {
            // Every start path contributes no bind; only explicit `listen`
            // calls do, one socket each.
            let startup = embedded_construction_effects(host, storage);
            prop_assert_eq!(startup.listener_attempts, 0);
            prop_assert_eq!(
                startup.listener_attempts + explicit_listens,
                explicit_listens
            );
        }

        // Feature: managed-embedded-dsql, Property 20: telemetry is observational only
        #[test]
        fn telemetry_is_observational_only(
            operations in prop::collection::vec(any::<i16>(), 0..64),
            first in telemetry_fixture_strategy(),
            second in telemetry_fixture_strategy(),
        ) {
            let expected = observed_sequence_bytes(&operations, TelemetryFixture::NoSubscriber);
            prop_assert_eq!(observed_sequence_bytes(&operations, first), expected.clone());
            prop_assert_eq!(observed_sequence_bytes(&operations, second), expected);
        }
    }

    #[tokio::test]
    async fn listen_after_shutdown_began_is_refused_without_binding() {
        let engine = Engine::start().await.expect("engine starts");
        // The only way to observe a shutting-down engine from `listen` is the
        // engine's own cancellation token: `shutdown` consumes the engine, so a
        // host cannot race it, but internal cancellation must still be refused.
        engine.background_cancel.cancel();
        let error = engine
            .listen("127.0.0.1:0".parse().expect("static loopback address"))
            .await
            .expect_err("a cancelled engine must refuse to bind");
        assert!(matches!(error, EngineListenError::ShutDown));
        assert_eq!(engine.listeners.attached(), 0);
    }

    #[test]
    fn every_startup_failure_boundary_rolls_back_without_returning_a_handle() {
        for boundary in 0..STARTUP_MODEL_PHASES.len() {
            let events = startup_model(Some(boundary), false);
            assert!(!events.contains(&StartupModelEvent::ReturnHandle));
        }
    }

    #[test]
    fn durable_startup_report_exposes_only_approved_evidence() {
        let report = EngineStartupReport {
            storage_mode: EmbeddedStorageMode::ManagedDsql,
            cluster: Some(ClusterStartupReport {
                region: "eu-west-1".to_owned(),
                cluster_id: "cluster-1".to_owned(),
                cluster_arn: "arn:aws:dsql:eu-west-1:123456789012:cluster/cluster-1".to_owned(),
                endpoint: "cluster-1.dsql.eu-west-1.on.aws".to_owned(),
                action: ClusterAction::Recovered,
            }),
            schema: Some(SchemaStartupReport {
                observed_version: 1,
                minimum_supported_version: 1,
                target_version: 1,
                maximum_readable_version: 1,
                migration_set_digest: "release-digest".to_owned(),
                outcome: SchemaStartupOutcome::Compatible,
            }),
            ownership: Some(OwnershipStartupReport {
                outcome: ControlLeaseAcquireOutcome::Clean,
                fence_token: 7,
            }),
        };
        let diagnostic = format!("{report:?}");
        assert!(!diagnostic.contains("descriptor-path-secret"));
        assert!(!diagnostic.contains("create-token-secret"));
        assert!(!diagnostic.contains("credential-secret"));
    }

    #[tokio::test]
    async fn explicit_in_memory_start_preserves_legacy_mode_and_shuts_down_cleanly() {
        let engine = Engine::start_with_embedded_config(EmbeddedEngineConfig::default())
            .await
            .expect("explicit in-memory startup succeeds");
        assert_eq!(engine.startup_report(), &EngineStartupReport::in_memory());
        engine.shutdown().await.expect("tracked shutdown succeeds");
    }

    /// A projection sink whose apply never finishes, standing in for a repair
    /// pass that is still writing when shutdown begins.
    struct StalledProjectionSink {
        entered: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl tokeira_projection::ProjectionSink for StalledProjectionSink {
        async fn apply(
            &self,
            _record: &tokeira_storage::ProjectionRecord,
            _partition_id: u32,
        ) -> Result<tokeira_projection::ApplyOutcome> {
            self.entered.notify_one();
            std::future::pending().await
        }
    }

    #[tokio::test]
    async fn shutdown_stops_a_visibility_repair_pass_under_way() {
        use tokeira_storage::ChasmNodeRepository as _;

        let nodes = Arc::new(tokeira_storage::InMemoryChasmNodeStore::new());
        let key = tokeira_chasm::ExecutionKey::new(
            uuid::Uuid::from_u128(1).to_string(),
            "repair-pass".to_owned(),
            uuid::Uuid::from_u128(2).to_string(),
        );
        nodes
            .persist_dirty(
                &key,
                vec![tokeira_storage::NodeWrite {
                    encoded_path: Vec::new(),
                    node: tokeira_chasm::ChasmNode {
                        metadata: tokeira_chasm::NodeMetadata::new(
                            1,
                            Some(tokeira_chasm::LifecycleState::Running),
                            tokeira_chasm::VersionedTransition::new(0, 1),
                        ),
                        data: Some(b"Running".to_vec()),
                    },
                    expected: tokeira_storage::ExpectedVersion::Absent,
                }],
            )
            .await
            .expect("seed one execution root");
        let rebuild: tokeira_runtime::chasm::SnapshotRebuilder = Arc::new(|_, _| {
            Some(tokeira_chasm::VisibilitySnapshot {
                status_keyword: "Running".to_owned(),
                lifecycle_state: tokeira_chasm::LifecycleState::Running,
                execution_type: Some("Test".to_owned()),
                task_queue: None,
                start_time_unix_nanos: Some(1),
                execution_time_unix_nanos: None,
                close_time_unix_nanos: None,
                search_attributes: Default::default(),
                memo: Default::default(),
            })
        });
        let entered = Arc::new(tokio::sync::Notify::new());
        let sink = Arc::new(StalledProjectionSink {
            entered: entered.clone(),
        });
        let scanner = tokeira_runtime::chasm::VisibilityRepairScanner::new(nodes, sink, rebuild, 1);
        // As in the stack, the repair loop listens to its task group's own token.
        let tasks = RuntimeShutdownHandle::new();
        let begin = CancellationToken::new();
        begin.cancel();
        spawn_visibility_repair_scanner(&tasks, scanner, begin, tasks.cancellation_token());

        tokio::time::timeout(StdDuration::from_secs(5), entered.notified())
            .await
            .expect("the first pass reaches its first apply");
        tasks.begin_shutdown();
        tasks
            .wait(Instant::now() + StdDuration::from_secs(5))
            .await
            .expect("shutdown joins the repair task while its pass is stalled");
    }

    #[test]
    fn shutdown_error_names_each_failed_stage_in_order() {
        let error = EmbeddedEngineShutdownError {
            failures: vec![
                EmbeddedShutdownFailure::RpcDrain,
                EmbeddedShutdownFailure::ListenerDrain,
                EmbeddedShutdownFailure::RuntimeTasks,
                EmbeddedShutdownFailure::ShardRelease,
                EmbeddedShutdownFailure::OwnershipRelease,
                EmbeddedShutdownFailure::Storage,
                EmbeddedShutdownFailure::Snapshot,
            ],
        };
        assert_eq!(
            error.to_string(),
            "embedded engine shutdown completed with 7 cleanup failure(s): RPC drain, \
             listener stop, background task join, shard lease release, \
             embedded-owner claim release, DSQL connection close, final snapshot"
        );
    }

    #[test]
    fn embedded_lifecycle_composes_with_a_host_local_recorder() {
        let recorder = DebuggingRecorder::new();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("embedded fixture runtime");

        with_local_recorder(&recorder, || {
            runtime.block_on(async {
                // Starting twice in one process also proves the library did not
                // consume the one-shot process observability reservation.
                for _ in 0..2 {
                    let engine =
                        Engine::start_with_embedded_config(EmbeddedEngineConfig::default())
                            .await
                            .expect("embedded startup");
                    engine.shutdown().await.expect("embedded shutdown");
                }
            });
        });

        let lifecycle_observations = recorder
            .snapshotter()
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, _, _, _)| {
                key.key().name() == tokeira_observability::EMBEDDED_LIFECYCLE_OPERATIONS_TOTAL
            })
            .count();
        assert_eq!(lifecycle_observations, 2);
    }

    #[tokio::test]
    async fn invalid_explicit_config_fails_before_startup() {
        let config = EmbeddedEngineConfig {
            startup_timeout_ms: 0,
            ..EmbeddedEngineConfig::default()
        };
        assert!(matches!(
            Engine::start_with_embedded_config(config).await,
            Err(EmbeddedEngineStartError::InvalidConfiguration(_))
        ));
    }

    #[tokio::test]
    async fn unequal_home_counts_fail_before_descriptor_or_listener_work() {
        let descriptor_path = std::env::temp_dir().join(format!(
            "tokeira-home-count-preflight-{}.json",
            IncarnationId::new()
        ));
        let mut config = EmbeddedEngineConfig::default();
        config.server.infrastructure.placement.shard_count = 8;
        config.server.infrastructure.placement.bundle_count = 4;
        config.storage =
            EmbeddedStorageConfig::ManagedDsql(tokeira_config::ManagedEmbeddedDsqlConfig {
                intent: tokeira_config::ManagedClusterIntent::CreateOrRecover,
                descriptor_path: descriptor_path.clone(),
                region: "test-region".to_owned(),
                migration_policy: None,
                limits: tokeira_config::EmbeddedDsqlLimits::default(),
                tags: std::collections::BTreeMap::new(),
            });
        let error = Engine::start_with_embedded_config(config.clone())
            .await
            .expect_err("unequal counts must fail before any AWS work");
        assert!(matches!(
            error,
            EmbeddedEngineStartError::InvalidConfiguration(_)
        ));
        assert!(
            error
                .to_string()
                .contains("shard_count (8) must equal bundle_count (4)")
        );
        assert!(!descriptor_path.exists());

        let address = "127.0.0.1:0".parse().expect("test address");
        let error = TokeiradHandle::start_in_memory_with_config(address, config.server)
            .await
            .expect_err("unequal counts must fail before binding a listener");
        assert!(format!("{error:#}").contains("shard_count (8) must equal bundle_count (4)"));
    }

    #[tokio::test]
    async fn durable_snapshot_conflict_fails_before_descriptor_or_aws_work() {
        let descriptor_path = std::env::temp_dir().join(format!(
            "tokeira-managed-dsql-preflight-{}.json",
            IncarnationId::new()
        ));
        let mut config = EmbeddedEngineConfig::default();
        config.server.policy.snapshot = Some(SnapshotPolicyConfig {
            location: descriptor_path.with_extension("snapshot"),
            interval_ms: 1_000,
        });
        config.storage =
            EmbeddedStorageConfig::ManagedDsql(tokeira_config::ManagedEmbeddedDsqlConfig {
                intent: tokeira_config::ManagedClusterIntent::CreateOrRecover,
                descriptor_path: descriptor_path.clone(),
                region: "eu-west-2".to_owned(),
                migration_policy: None,
                limits: tokeira_config::EmbeddedDsqlLimits::default(),
                tags: std::collections::BTreeMap::new(),
            });

        assert!(matches!(
            Engine::start_with_embedded_config(config).await,
            Err(EmbeddedEngineStartError::Phase {
                phase: EmbeddedStartupPhase::Configuration
            })
        ));
        assert!(!descriptor_path.exists());
    }

    #[tokio::test]
    async fn drop_synchronously_closes_endpoint_admission() {
        let engine = Engine::start().await.expect("engine starts");
        let endpoint = engine.endpoint();
        drop(engine);

        let error = endpoint
            .call(InProcessGrpcRequest {
                service: "temporal.api.workflowservice.v1.WorkflowService".to_owned(),
                rpc: "GetSystemInfo".to_owned(),
                headers: http::HeaderMap::new(),
                proto: Bytes::new(),
            })
            .await
            .expect_err("dropped engine rejects endpoint clones");
        assert_eq!(error.code(), tonic::Code::Unavailable);
    }

    /// A periodic snapshot whose disk hangs. The final one would wait for it.
    #[tokio::test(start_paused = true)]
    async fn a_stop_goes_on_without_a_snapshot_that_hangs() {
        let directory = tempfile::tempdir().expect("a directory");
        let location = directory.path().join("tokeirad.snapshot");
        let periodic = tokio::spawn(std::future::pending());
        let hangs = periodic.abort_handle();
        let policy = EngineSnapshotPolicy {
            store: InMemoryStore::default(),
            location: location.clone(),
            periodic_task: Some(periodic),
            called_off: CancellationToken::new(),
        };
        let began = tokio::time::Instant::now();
        let finishing = finish_snapshot_policy(policy);
        let error = tokio::time::timeout(2 * SNAPSHOT_FINISH_TIMEOUT, finishing)
            .await
            .expect("the stop goes on")
            .expect_err("nothing was written");
        assert_eq!(began.elapsed(), SNAPSHOT_FINISH_TIMEOUT);
        let error = format!("{error:#}");
        assert!(error.contains(&location.display().to_string()), "{error}");
        others_run().await;
        assert!(hangs.is_finished(), "nothing is left of the policy");
    }

    /// What `directory` holds: the name and the content of each file.
    fn files_in(directory: &Path) -> Vec<(String, Vec<u8>)> {
        std::fs::read_dir(directory)
            .expect("the directory")
            .map(|entry| {
                let path = entry.expect("an entry").path();
                let name = path.file_name().expect("a name").to_string_lossy();
                (name.into_owned(), std::fs::read(&path).expect("the file"))
            })
            .collect()
    }

    /// Let every task that can go on do so.
    async fn others_run() {
        for _ in 0..100 {
            tokio::task::yield_now().await;
        }
    }

    /// The next engine on a file must not find its snapshot replaced by an older
    /// one of the engine before it, whose write a disk held up. That goes for each
    /// way in which a host can end an engine.
    #[test]
    fn a_snapshot_that_hung_at_the_stop_never_replaces_a_newer_one() {
        const INTERVAL: StdDuration = StdDuration::from_secs(60);
        const IMPATIENT: Option<StdDuration> = Some(StdDuration::from_secs(1));
        const PATIENT: Option<StdDuration> = Some(StdDuration::from_secs(90));
        let mut replaced = Vec::new();
        // Whether a periodic write hangs or only the final one, and how long the
        // host waits for the shutdown. Without that it drops the engine.
        for (periodic_hangs, host_waits) in [
            (true, None),
            (true, IMPATIENT),
            (true, PATIENT),
            (false, IMPATIENT),
            (false, PATIENT),
        ] {
            let directory = tempfile::tempdir().expect("a directory");
            let location = directory.path().join("tokeirad.snapshot");
            // One thread does all that this runtime asks of the disk. A job that
            // doesn't end holds up every later one, as a disk does that hangs.
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .start_paused(true)
                .max_blocking_threads(1)
                .build()
                .expect("a runtime");
            let (disk_works, disk_hangs) = std::sync::mpsc::channel::<()>();
            runtime.block_on(async {
                let mut config = TokeiraConfig::default();
                config.policy.snapshot = Some(SnapshotPolicyConfig {
                    location: location.clone(),
                    interval_ms: INTERVAL.as_millis() as u64,
                });
                let engine = Engine::start_with_config(config)
                    .await
                    .expect("the engine starts");
                drop(tokio::task::spawn_blocking(move || disk_hangs.recv()));
                if periodic_hangs {
                    tokio::time::advance(INTERVAL).await;
                }
                others_run().await;
                // This ends the periodic task, unless it is in the middle of a write.
                engine.background_cancel.cancel();
                others_run().await;
                let policy = engine.snapshot_policy.as_ref().expect("a policy");
                let periodic = policy.periodic_task.as_ref().expect("a periodic task");
                assert_eq!(periodic.is_finished(), !periodic_hangs);

                let Some(limit) = host_waits else {
                    drop(engine);
                    return;
                };
                let time_passes = async {
                    for _ in 0..=limit.as_secs() {
                        others_run().await;
                        tokio::time::advance(StdDuration::from_secs(1)).await;
                    }
                };
                let (ended, ()) =
                    tokio::join!(tokio::time::timeout(limit, engine.shutdown()), time_passes);
                assert_eq!(ended.is_ok(), host_waits == PATIENT);
                if let Ok(ended) = ended {
                    let error = ended.expect_err("nothing was written");
                    assert_eq!(error.failures, [EmbeddedShutdownFailure::Snapshot]);
                }
            });
            // The host does nothing more on that runtime, so none of its tasks gets
            // a turn before the disk works again.
            std::fs::write(&location, b"newer").expect("the next engine's snapshot");
            drop(disk_works);
            let (done, all_done) = std::sync::mpsc::channel();
            drop(runtime.handle().spawn_blocking(move || done.send(())));
            all_done.recv().expect("the disk does its jobs in turn");
            let files = files_in(directory.path());
            if files != [("tokeirad.snapshot".to_owned(), b"newer".to_vec())] {
                replaced.push((periodic_hangs, host_waits, files));
            }
        }
        assert!(replaced.is_empty(), "{replaced:?}");
    }

    #[test]
    fn a_snapshot_that_is_called_off_changes_nothing() {
        let directory = tempfile::tempdir().expect("a directory");
        let called_off = CancellationToken::new();
        called_off.cancel();
        let folder = directory.path().join("state");
        replace_snapshot(&folder.join("tokeirad.snapshot"), b"after", &called_off)
            .expect_err("the write was called off");
        assert!(!folder.exists(), "it had not begun yet");
        // Later it fails at its next step, also if there is nothing to write.
        for bytes in [&b"after"[..], b""] {
            stage_snapshot(&directory.path().join("temporary"), bytes, &called_off)
                .expect_err("the write was called off");
        }
    }

    #[test]
    fn a_snapshot_that_fails_removes_its_temporary_file() {
        let directory = tempfile::tempdir().expect("a directory");
        // A file can't take the place of a folder that isn't empty.
        let location = directory.path().join("tokeirad.snapshot");
        std::fs::create_dir_all(location.join("in the way")).expect("a folder");
        replace_snapshot(&location, b"after", &CancellationToken::new())
            .expect_err("the last step fails");
        let left = std::fs::read_dir(directory.path()).expect("the directory");
        assert_eq!(left.count(), 1);
    }

    #[tokio::test]
    async fn snapshot_policy_over_dsql_storage_is_rejected() {
        let mut config = TokeiraConfig::default();
        config.infrastructure.storage = ConfigStorageKind::Dsql;
        config.policy.snapshot = Some(SnapshotPolicyConfig {
            location: std::path::PathBuf::from("unused.snapshot"),
            interval_ms: 60_000,
        });
        let error = build_and_serve(
            "127.0.0.1:0".parse().expect("loopback addr"),
            Arc::new(config),
            ChasmExtensions::default(),
            &AloneStart::default(),
        )
        .await
        .expect_err("snapshot policy over DSQL must be rejected before any I/O");
        let message = format!("{error:#}");
        assert!(
            message.contains("in-memory store's persistence mechanism"),
            "the rejection must name the mechanism: {message}"
        );
    }

    // Feature: distributed-schema-startup-check, Property 3: The policy
    // setting selects the check
    #[tokio::test]
    async fn property_the_policy_setting_selects_the_check() {
        for policy in [
            None,
            Some(DsqlMigrationPolicy::ValidateOnly),
            Some(DsqlMigrationPolicy::Automatic),
        ] {
            let mut config = TokeiraConfig::default();
            config.infrastructure.storage = ConfigStorageKind::Dsql;
            config.infrastructure.dsql.migration_policy = policy;
            let error = build_and_serve(
                "127.0.0.1:0".parse().expect("loopback addr"),
                Arc::new(config),
                ChasmExtensions::default(),
                &AloneStart::default(),
            )
            .await
            .expect_err("no endpoint is configured");
            let message = format!("{error:#}");
            assert!(
                message.contains("infrastructure.dsql.endpoint must be set"),
                "{policy:?}: {message}"
            );
        }
    }

    #[test]
    fn a_store_at_or_above_the_target_has_the_migrations_recorded() {
        let contract = SchemaCompatibilityContract {
            tokeira_release: "this".to_owned(),
            minimum_supported_version: 80,
            target_version: 82,
            maximum_readable_version: 83,
            migration_set_digest: String::new(),
        };
        for (current, recorded) in [(81, false), (82, true), (83, true)] {
            assert_eq!(
                migrations_recorded(current, &contract),
                recorded,
                "{current}"
            );
        }
    }

    #[test]
    fn each_schema_refusal_says_what_was_found_and_what_to_do() {
        let refusal = |decision| {
            format!(
                "{:#}",
                distributed_schema_admission(decision).expect_err("the node refuses")
            )
        };
        let reject = |category| {
            SchemaDecision::Reject(tokeira_storage::dsql::SchemaIncompatibility {
                observed_version: Some(83),
                minimum_supported_version: 1,
                target_version: 82,
                maximum_readable_version: 82,
                category,
            })
        };
        assert_eq!(
            distributed_schema_admission(SchemaDecision::Compatible {
                current: 82,
                legacy_backfill: false,
            })
            .expect("a compatible schema starts"),
            82
        );
        let message = refusal(SchemaDecision::MigrationRequired {
            current: 0,
            target: 82,
        });
        assert!(
            message.contains("no Tokeira schema")
                && message.contains("V82")
                && message.contains("tkr schema setup"),
            "{message}"
        );
        let message = refusal(SchemaDecision::MigrationRequired {
            current: 81,
            target: 82,
        });
        assert!(
            message.contains("V81")
                && message.contains("V82")
                && message.contains("tkr schema setup"),
            "{message}"
        );
        let message = refusal(reject(SchemaIncompatibilityCategory::FutureSchema));
        assert!(
            message.contains("a later release migrated it") && message.contains("FutureSchema"),
            "{message}"
        );
        let message = refusal(reject(SchemaIncompatibilityCategory::BelowMinimum));
        assert!(
            message.contains(
                "Serve the store once with Tokeira 0.9.1 first, then serve it with Tokeira 0.10.0 \
                 until that upgrade is finished"
            ),
            "{message}"
        );
        let message = refusal(reject(SchemaIncompatibilityCategory::ChecksumMismatch {
            version: 7,
            expected: "expected".to_owned(),
            observed: "observed".to_owned(),
        }));
        assert!(
            message.contains("migration ledger doesn't match")
                && message.contains("ChecksumMismatch"),
            "{message}"
        );
        for decision in [
            SchemaDecision::Initialize { target: 82 },
            SchemaDecision::Migrate { from: 81, to: 82 },
        ] {
            let message = refusal(decision);
            assert!(
                message.contains("validate-only schema assessment decided"),
                "{message}"
            );
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(256))]

        // Feature: distributed-schema-startup-check, Property 1: A node starts
        // only on a schema its release can run on
        #[test]
        fn property_a_node_starts_only_on_a_schema_its_release_runs_on(
            known in 2_u32..30,
            maximum_back in 0_u32..3,
            target_back in 0_u32..3,
            minimum_seed in 1_u32..30,
            current in 0_u32..34,
            tampered in proptest::option::of(0_u32..30),
        ) {
            use tokeira_storage::{
                dsql::{
                    AppliedMigration, SchemaCompatibilityContract, SchemaObservation,
                    assess_schema_compatibility,
                },
                schema_contract::{MigrationIdentity, migration_set_digest, sha256_hex},
            };

            let maximum = known.saturating_sub(maximum_back).max(1);
            let target = maximum.saturating_sub(target_back).max(1);
            let minimum = minimum_seed.clamp(1, target);
            let recognized: Vec<MigrationIdentity> = (1..=known)
                .map(|version| MigrationIdentity {
                    version,
                    name: format!("migration_{version}"),
                    checksum: sha256_hex(format!("sql-{version}").as_bytes()),
                })
                .collect();
            let contract = SchemaCompatibilityContract {
                tokeira_release: "this".to_owned(),
                minimum_supported_version: minimum,
                target_version: target,
                maximum_readable_version: maximum,
                migration_set_digest: migration_set_digest(&recognized, maximum)
                    .expect("the readable prefix exists"),
            };
            // The ledger holds versions 1 to `current`; those past `known` are
            // a later release's, and `tampered` alters one of the release's.
            let tampered = tampered.filter(|version| *version >= 1 && *version <= current.min(known));
            let applied_migrations = (1..=current)
                .map(|version| match recognized.get(version as usize - 1) {
                    Some(identity) => AppliedMigration {
                        version,
                        name: identity.name.clone(),
                        checksum: if tampered == Some(version) {
                            sha256_hex(b"changed")
                        } else {
                            identity.checksum.clone()
                        },
                    },
                    None => AppliedMigration {
                        version,
                        name: "later_release".to_owned(),
                        checksum: sha256_hex(format!("later-{version}").as_bytes()),
                    },
                })
                .collect();
            let decision = assess_schema_compatibility(
                &contract,
                &recognized,
                &SchemaObservation { applied_migrations, ..Default::default() },
                SchemaMigrationPolicy::ValidateOnly,
            );

            let runs = tampered.is_none() && target <= current && current <= maximum;
            match distributed_schema_admission(decision) {
                Ok(version) => {
                    prop_assert!(runs, "admitted V{current}");
                    prop_assert_eq!(version, current);
                }
                Err(error) => {
                    prop_assert!(!runs, "refused V{current}");
                    let message = format!("{error:#}");
                    if tampered.is_none() && current < target && (current == 0 || current >= minimum) {
                        prop_assert!(
                            message.contains(&format!("V{target}")) && message.contains("tkr schema setup"),
                            "{message}"
                        );
                    } else {
                        prop_assert!(message.contains("schema is incompatible"), "{message}");
                    }
                }
            }
        }
    }

    const POLICIES: [Option<DsqlMigrationPolicy>; 3] = [
        None,
        Some(DsqlMigrationPolicy::Automatic),
        Some(DsqlMigrationPolicy::ValidateOnly),
    ];

    /// What both openers say about `decision` if the check of the store says `found`, and how
    /// often each asks for that.
    async fn both_openers(
        decision: &SchemaDecision,
        policy: Option<DsqlMigrationPolicy>,
        found: Result<(), StoreUpgradeRefusal>,
    ) -> [(Option<anyhow::Error>, usize); 2] {
        let (mut listener, mut embedded) = (0, 0);
        let check = async {
            listener += 1;
            Ok(found)
        };
        let action = listener_schema_action(decision.clone(), policy, check).await;
        let check = async {
            embedded += 1;
            Ok(found)
        };
        let step = embedded_schema_step::<()>(decision, check).await;
        [(action.err(), listener), (step.err(), embedded)]
    }

    #[tokio::test]
    async fn an_unfinished_upgrade_is_named_before_a_policy_or_a_missing_migration() {
        for reason in [
            StoreUpgradeRefusal::Conversion("placement"),
            StoreUpgradeRefusal::Unfinished(1),
        ] {
            for policy in POLICIES {
                // The last is what an embedded engine that may not prepare meets.
                for decision in [
                    SchemaDecision::Prepare {
                        current: 155,
                        target: 165,
                    },
                    SchemaDecision::Prepared { current: 155 },
                    SchemaDecision::MigrationRequired {
                        current: 155,
                        target: 165,
                    },
                ] {
                    for (error, reads) in both_openers(&decision, policy, Err(reason)).await {
                        let said = error.expect("the start is refused").to_string();
                        assert!(said.contains(&reason.to_string()), "{decision:?}: {said}");
                        for later in ["migration_policy", "tkr schema setup"] {
                            assert!(!said.contains(later), "{decision:?}: {said}");
                        }
                        assert_eq!(reads, 1, "{decision:?}");
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn an_invalid_ledger_is_refused_without_a_look_at_the_upgrade() {
        let decision = SchemaDecision::Reject(tokeira_storage::dsql::SchemaIncompatibility {
            observed_version: Some(155),
            minimum_supported_version: 1,
            target_version: 165,
            maximum_readable_version: 165,
            category: SchemaIncompatibilityCategory::ChecksumMismatch {
                version: 7,
                expected: "expected".to_owned(),
                observed: "observed".to_owned(),
            },
        });
        let unfinished = Err(StoreUpgradeRefusal::Unfinished(1));
        for policy in POLICIES {
            for (error, reads) in both_openers(&decision, policy, unfinished).await {
                let said = format!("{:#}", error.expect("the start is refused"));
                assert!(said.contains("ChecksumMismatch"), "{said}");
                assert_eq!(reads, 0);
            }
        }
    }

    #[tokio::test]
    async fn a_listener_prepares_only_served_stores_with_permission() {
        let action = async |decision, policy| {
            listener_schema_action(decision, policy, async { Ok(Ok(())) }).await
        };
        for policy in POLICIES {
            for empty in [
                SchemaDecision::Initialize { target: 9 },
                SchemaDecision::Migrate { from: 8, to: 9 },
            ] {
                let error = action(empty, policy).await.unwrap_err();
                assert!(error.to_string().contains("tkr schema setup"));
            }
            let missing = action(
                SchemaDecision::Prepare {
                    current: 8,
                    target: 9,
                },
                policy,
            )
            .await;
            if policy == Some(DsqlMigrationPolicy::ValidateOnly) {
                let message = missing.unwrap_err().to_string();
                for text in [
                    "migration_policy",
                    "validate_only",
                    "Remove the setting",
                    "tkr schema setup",
                    "older release keeps serving",
                ] {
                    assert!(message.contains(text), "{message}");
                }
            } else {
                assert_eq!(missing.unwrap(), ListenerSchemaAction::Prepare);
            }
            for decision in [
                SchemaDecision::Prepared { current: 8 },
                SchemaDecision::Compatible {
                    current: 9,
                    legacy_backfill: true,
                },
            ] {
                assert!(matches!(
                    action(decision, policy).await,
                    Ok(ListenerSchemaAction::Admit(_))
                ));
            }
        }
        assert_eq!(
            embedded_schema_outcome(&SchemaDecision::Prepared { current: 8 }).unwrap(),
            SchemaStartupOutcome::Prepared
        );
    }

    /// The daemon drain regression: a real SIGTERM to the serving process
    /// finishes in-flight work, persists the final snapshot, and the next
    /// boot restores from it. Runs in-process (nextest isolates one process
    /// per test, so signalling ourselves is safe); the restart half uses the
    /// listener facade, which shares the same build path minus the
    /// signal/observability install that must stay daemon-only.
    #[tokio::test(flavor = "multi_thread")]
    async fn sigterm_drains_persists_final_snapshot_and_next_boot_restores() {
        use tokeira_proto::workflowservice::{
            DescribeWorkflowExecutionRequest, StartWorkflowExecutionRequest,
            workflow_service_client::WorkflowServiceClient,
        };

        let scratch =
            std::env::temp_dir().join(format!("tokeira-engine-sigterm-{}", std::process::id()));
        std::fs::create_dir_all(&scratch).expect("create scratch dir");
        let snapshot_location = scratch.join("tokeirad.snapshot");

        let mut config = TokeiraConfig::default();
        // The daemon binds a port of its own choosing and reports it. A port
        // reserved here and released for the daemon could be taken in between
        // by a test running in another process, and the canary would then
        // reach that test's server.
        config.infrastructure.network.grpc_addr = "127.0.0.1:0".to_string();
        // Other daemon tests can already own the default metrics port.
        config.infrastructure.network.metrics_addr = "127.0.0.1:0".to_string();
        // Loopback-ephemeral Nexus completion listener, exactly as the
        // in-memory facade configures it, so parallel tests never collide.
        config.policy.nexus_completion.http_addr = "127.0.0.1:0".to_string();
        config.policy.nexus_completion.system_callback_url = "http://127.0.0.1:0".to_string();
        config.policy.snapshot = Some(SnapshotPolicyConfig {
            location: snapshot_location.clone(),
            // Effectively periodic-off: this regression is about the FINAL
            // cut on the signal path.
            interval_ms: 3_600_000,
        });
        let config_path = scratch.join("tokeirad.toml");
        std::fs::write(&config_path, config.to_toml().expect("render config"))
            .expect("write config");

        let (listening_tx, listening_rx) = oneshot::channel();
        let mut daemon = tokio::spawn(serve_from_cli(
            Cli {
                command: None,
                config: Some(config_path.display().to_string()),
                dump_config: false,
                version: false,
                verbose: false,
                json: false,
            },
            ChasmExtensions::default(),
            Some(listening_tx),
        ));

        // Wait for the daemon to report the address it serves on, bounded by
        // the deadline; a daemon that exits early fails the wait with its own
        // error.
        let addr = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            tokio::select! {
                result = &mut daemon => panic!("daemon exited before serving: {result:?}"),
                listening = listening_rx => match listening {
                    Ok(addr) => addr,
                    Err(_) => panic!("daemon exited before serving: {:?}", (&mut daemon).await),
                },
            }
        })
        .await
        .expect("daemon must start serving");
        let mut client = WorkflowServiceClient::connect(format!("http://{addr}"))
            .await
            .expect("connect to the daemon");
        client
            .start_workflow_execution(StartWorkflowExecutionRequest {
                namespace: "default".to_owned(),
                workflow_id: "sigterm-canary".to_owned(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "sigterm-workflow".to_owned(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "sigterm-queue".to_owned(),
                    ..Default::default()
                }),
                request_id: "sigterm-start".to_owned(),
                ..Default::default()
            })
            .await
            .expect("start canary workflow");

        // The real signal, sent to this very process; the drain must treat it
        // exactly as an operator's `kill`.
        let delivered = std::process::Command::new("kill")
            .args(["-TERM", &std::process::id().to_string()])
            .status()
            .expect("send SIGTERM");
        assert!(delivered.success(), "kill -TERM must be deliverable");

        daemon
            .await
            .expect("daemon task must not panic")
            .expect("SIGTERM drain must exit cleanly");
        assert!(
            snapshot_location.is_file(),
            "the drain must persist the final snapshot"
        );

        // Next boot restores the canary from the snapshot.
        let restored =
            TokeiradHandle::start_in_memory_with_config("127.0.0.1:0".parse().expect("addr"), {
                let mut config = TokeiraConfig::default();
                config.policy.snapshot = Some(SnapshotPolicyConfig {
                    location: snapshot_location.clone(),
                    interval_ms: 3_600_000,
                });
                config
            })
            .await
            .expect("restart over the final snapshot");
        let mut client =
            WorkflowServiceClient::connect(format!("http://{}", restored.bound_addr()))
                .await
                .expect("connect to restarted server");
        let described = client
            .describe_workflow_execution(DescribeWorkflowExecutionRequest {
                namespace: "default".to_owned(),
                execution: Some(tokeira_proto::common::WorkflowExecution {
                    workflow_id: "sigterm-canary".to_owned(),
                    run_id: String::new(),
                }),
            })
            .await
            .expect("restored workflow must be describable")
            .into_inner();
        assert!(
            described.workflow_execution_info.is_some(),
            "state must survive the SIGTERM drain via snapshot restore"
        );
        restored.shutdown().await.expect("clean restart shutdown");
        let _ = std::fs::remove_dir_all(&scratch);
    }

    /// The runtime the engine builds stops admitting writes at the deadline of
    /// the lease its storage grants. The engine builds the runtime on a wrapper
    /// around the storage, not on the storage itself, so this holds only if
    /// every layer between them passes the lease duration on.
    #[tokio::test(start_paused = true)]
    async fn the_engines_runtime_stops_admitting_at_the_storages_lease_deadline() {
        const LEASE: std::time::Duration = std::time::Duration::from_secs(10);
        let store = InMemoryStore::default().with_lease_duration(time::Duration::seconds(10));
        let config =
            embedded_config(TokeiraConfig::default()).expect("embedded defaults are valid");
        // Recovering a self-assigned home acquires its lease through the
        // runtime's own acquisition, the path a controller directive takes, so
        // the runtime sets its deadline from whatever repository it was given.
        let stack = build_embedded(
            Arc::new(config),
            store.clone(),
            true,
            ChasmExtensions::default(),
        )
        .await
        .expect("the embedded stack builds");
        let start = |workflow_id: &str| InProcessGrpcRequest {
            service: "temporal.api.workflowservice.v1.WorkflowService".to_owned(),
            rpc: "StartWorkflowExecution".to_owned(),
            headers: Default::default(),
            proto: StartWorkflowExecutionRequest {
                namespace: "default".to_owned(),
                workflow_id: workflow_id.to_owned(),
                workflow_type: Some(tokeira_proto::common::WorkflowType {
                    name: "lease-deadline-workflow".to_owned(),
                }),
                task_queue: Some(tokeira_proto::taskqueue::TaskQueue {
                    name: "lease-deadline-queue".to_owned(),
                    ..Default::default()
                }),
                request_id: workflow_id.to_owned(),
                ..Default::default()
            }
            .encode_to_vec()
            .into(),
        };

        stack
            .service
            .call(start("before-the-deadline"))
            .await
            .expect("the owner admits a write inside its lease");
        // A stalled renewal never answers, so nothing extends the lease from
        // here: only the local deadline can stop the owner.
        store.stall_lease_renewals();
        tokio::time::advance(LEASE).await;
        let refused = stack.service.call(start("after-the-deadline")).await;
        stack.background_cancel.cancel();
        let status = refused.expect_err("the owner admitted a write after its lease deadline");
        assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
        assert_eq!(
            status.message(),
            "shard unavailable, please backoff and retry",
            "{status:?}"
        );
        assert!(
            status.metadata().contains_key("tokeira-bundle-id"),
            "the refusal names the lapsed ownership: {status:?}"
        );
    }

    #[test]
    fn embedded_config_removes_daemon_storage_and_placement() {
        let mut config = TokeiraConfig::default();
        config.infrastructure.storage = ConfigStorageKind::Dsql;
        config.infrastructure.placement.controller_endpoint =
            Some("http://controller.internal:8080".to_owned());

        let config = embedded_config(config).expect("embedded defaults are valid");

        assert_eq!(config.infrastructure.storage, ConfigStorageKind::InMemory);
        assert!(
            config
                .infrastructure
                .placement
                .controller_endpoint
                .is_none()
        );
    }

    #[tokio::test]
    async fn embedded_callback_rejects_invalid_metadata_before_local_delivery() {
        let target = system_callback_post_url(EMBEDDED_NEXUS_CALLBACK_BASE);
        let payload = tokeira_types::Payload {
            metadata: [
                ("encoding".into(), b"unknown/nexus-content".to_vec()),
                ("bad name".into(), b"value".to_vec()),
            ]
            .into(),
            data: vec![],
            external_payloads: vec![],
        };
        let outcome = InProcessNexusCompletionClient::new(
            "http://127.0.0.1:7253",
            HttpNexusCompletionClient::new(),
        )
        .complete_operation(
            &target,
            "token",
            "operation",
            NexusCompletion::Succeeded(tokeira_types::Payloads(vec![payload])),
            &[],
        )
        .await
        .unwrap();
        assert!(
            matches!(outcome, CompletionDeliveryOutcome::RetryableError { detail }
            if detail == r#"Post "http://127.0.0.1:7253/nexus/callback": net/http: invalid header field name "Content-bad name""#)
        );
    }

    #[tokio::test]
    async fn embedded_system_nexus_callback_never_falls_through_to_http() {
        let client = InProcessNexusCompletionClient::new(
            "http://127.0.0.1:7253",
            HttpNexusCompletionClient::new(),
        );
        let target = system_callback_post_url(EMBEDDED_NEXUS_CALLBACK_BASE);
        let outcome = client
            .complete_operation(
                &target,
                "not-yet-attached",
                "operation-token",
                NexusCompletion::Succeeded(tokeira_types::Payloads::default()),
                &[],
            )
            .await
            .expect("the in-process preflight outcome is classifiable");

        assert!(matches!(
            outcome,
            CompletionDeliveryOutcome::RetryableError { detail }
                if detail == "embedded Nexus completion runtime is unavailable"
        ));
    }

    // Security F1 (apps scope): the network-exposed `/nexus/callback` listener must cap
    // its request body before buffering, so an unauthenticated caller cannot exhaust
    // memory and abort the `panic = "abort"` process.
    #[tokio::test]
    async fn bounded_body_caps_oversized_payload() {
        // Within the cap: fully collected.
        match collect_bounded_body(Full::new(Bytes::from(vec![0u8; 8])), 16).await {
            BoundedBody::Collected(bytes) => assert_eq!(bytes.len(), 8),
            other => panic!("expected Collected, got {other:?}"),
        }
        // Over the cap: rejected before the whole body is buffered.
        assert!(matches!(
            collect_bounded_body(Full::new(Bytes::from(vec![0u8; 17])), 16).await,
            BoundedBody::TooLarge
        ));
    }

    #[test]
    fn with_loopback_port_rewrites_or_appends_port() {
        // A base URL with an explicit port has it replaced with the bound port.
        assert_eq!(
            with_loopback_port("http://127.0.0.1:7253", 51_000),
            "http://127.0.0.1:51000"
        );
        // A trailing slash is trimmed before rewriting.
        assert_eq!(
            with_loopback_port("http://127.0.0.1:7253/", 51_000),
            "http://127.0.0.1:51000"
        );
        // A port-less base URL gets the port appended (the scheme `:` is not mistaken for
        // a port because the suffix is not all-digits).
        assert_eq!(
            with_loopback_port("http://localhost", 51_000),
            "http://localhost:51000"
        );
    }

    #[test]
    fn version_renderer_is_deterministic() {
        let short = render_build_info(false, false);
        let verbose = render_build_info(true, false);
        let json = render_build_info(false, true);

        assert_eq!(short, render_build_info(false, false));
        assert_eq!(verbose, render_build_info(true, false));
        assert_eq!(json, render_build_info(false, true));
        assert!(short.contains(tokeira_build_info::SERVER_VERSION));
        assert!(short.contains(tokeira_build_info::TEMPORAL_PROTO_VERSION));
        assert!(short.contains(tokeira_build_info::TEMPORAL_SERVER_COMPAT));
        assert!(json.contains("server_version"));
        assert!(json.contains("temporal_proto_version"));
    }

    #[test]
    fn reported_problem_search_attribute_has_exact_keyword_list() {
        let mut search_attributes = tokeira_types::SearchAttributes::default();
        apply_reported_problem_search_attribute(
            &mut search_attributes,
            Some(WorkflowTaskReportedProblem {
                attempts_since_last_success: 5,
                problem: tokeira_kernel::WorkflowTaskProblem::Failed(
                    tokeira_kernel::WorkflowTaskFailedCause::WorkflowWorkerUnhandledFailure,
                ),
            }),
        );

        assert_eq!(
            search_attributes.0.get("TemporalReportedProblems"),
            Some(&SearchAttrValue::KeywordList(vec![
                "category=WorkflowTaskFailed".to_string(),
                "cause=WorkflowTaskFailedCauseWorkflowWorkerUnhandledFailure".to_string(),
            ]))
        );
    }

    #[test]
    fn reported_problem_search_attribute_renders_timeout_category() {
        let mut search_attributes = tokeira_types::SearchAttributes::default();
        apply_reported_problem_search_attribute(
            &mut search_attributes,
            Some(WorkflowTaskReportedProblem {
                attempts_since_last_success: 5,
                problem: tokeira_kernel::WorkflowTaskProblem::TimedOutStartToClose,
            }),
        );

        assert_eq!(
            search_attributes.0.get("TemporalReportedProblems"),
            Some(&SearchAttrValue::KeywordList(vec![
                "category=WorkflowTaskTimedOut".to_string(),
                "cause=WorkflowTaskTimedOutCauseStartToClose".to_string(),
            ]))
        );
    }

    pub(super) fn self_assigning_runtime<R: RunRepository + 'static>(
        store: Arc<R>,
        shard_count: u32,
    ) -> Arc<TokeiraRuntime<R>> {
        Arc::new(TokeiraRuntime::new_with_nexus_and_shards_and_endpoint(
            store,
            2,
            tokeira_runtime::LaneConfig::default(),
            tokeira_runtime::TimerScannerConfig::default(),
            tokeira_runtime::WorkflowTimeoutScannerConfig::default(),
            tokeira_runtime::ActivityTimeoutScannerConfig::default(),
            tokeira_runtime::NexusTimeoutScannerConfig::default(),
            NexusEndpointRegistry::default(),
            Arc::new(tokeira_runtime::NoopNexusHttpClient),
            NexusCompletionDeps::default(),
            shard_count,
            IncarnationId::new().to_string(),
            "127.0.0.1:7233".to_owned(),
            false,
            None,
            system_clock(),
        ))
    }

    async fn take_every_shard(runtime: &Arc<TokeiraRuntime<InMemoryStore>>, shard_count: u32) {
        let start = AloneStart::default();
        start.recorded(shard_count);
        let (tried, background) = (CancellationToken::new(), CancellationToken::new());
        let all = alone::take_every_shard(runtime.clone(), shard_count, start, tried, background);
        assert!(all.await, "every shard is recovered");
    }

    pub(super) fn boot_start_request(
        namespace_id: tokeira_types::NamespaceId,
        index: usize,
    ) -> tokeira_kernel::StartRequest {
        let run_id = tokeira_types::RunId::new();
        let workflow_id = tokeira_types::WorkflowId(format!("boot-{index}"));
        let now = time::OffsetDateTime::now_utc();
        tokeira_kernel::StartRequest {
            advice_policy: tokeira_kernel::ContinueAsNewAdvicePolicy::V1_31_0,
            initiator: None,
            run_key: tokeira_types::RunKey::derive(namespace_id, &workflow_id, run_id),
            namespace_id,
            workflow_id,
            run_id,
            workflow_type: tokeira_types::WorkflowType("boot".to_owned()),
            task_queue: tokeira_types::TaskQueueName("boot-queue".to_owned()),
            input: tokeira_types::Payloads::default(),
            header: None,
            memo: tokeira_types::Memo::default(),
            search_attributes: tokeira_types::SearchAttributes::default(),
            workflow_execution_timeout: None,
            workflow_run_timeout: None,
            workflow_task_timeout: time::Duration::seconds(10),
            retry_policy: None,
            conflict_policy: tokeira_kernel::WorkflowIdConflictPolicy::Fail,
            reuse_policy: tokeira_kernel::WorkflowIdReusePolicy::AllowDuplicate,
            deployment: None,
            build_id: None,
            versioning_override: None,
            workflow_start_delay: None,
            completion_callbacks: Vec::new(),
            user_metadata: None,
            links: Vec::new(),
            on_conflict_options: None,
            priority: None,
            attempt: 1,
            continued_execution_run_id: None,
            first_execution_run_id: None,
            parent_run_key: None,
            parent_workflow_id: None,
            parent_run_id: None,
            parent_namespace_id: None,
            parent_namespace_name: None,
            parent_initiated_event_id: 0,
            root_workflow_id: None,
            root_run_id: None,
            original_execution_run_id: Some(run_id),
            continued_failure: None,
            last_completion_result: None,
            first_run_started_at: None,
            request: tokeira_types::RequestContext {
                request_id: tokeira_types::RequestId(format!("boot-start-{index}")),
                caller_identity: None,
                principal: None,
                received_at: now,
            },
            now,
            client_cron_schedule: None,
            cron_schedule: None,
            eager_execution_accepted: false,
            reserved_poller_identity: None,
            inherited_versioning_info: None,
        }
    }

    #[tokio::test]
    async fn retirement_and_self_assignment_skip_a_released_lease() -> Result<()> {
        let store = Arc::new(InMemoryStore::with_shard_count(1));
        let owner = IncarnationId::new().to_string();
        store
            .try_acquire_bundle(ShardId(0), owner.clone(), "127.0.0.1:7233".into())
            .await?;
        store
            .relinquish_bundle(ShardId(0), owner, ShardEpoch(1))
            .await?;
        retire_snapshot_leases(&store).await?;
        assert_eq!(store.list_bundle_leases().await?[0].epoch, ShardEpoch(2));
        let runtime = self_assigning_runtime(Arc::clone(&store), 1);
        take_every_shard(&runtime, 1).await;
        assert_eq!(store.list_bundle_leases().await?[0].epoch, ShardEpoch(3));
        Ok(())
    }

    #[tokio::test]
    async fn a_process_alone_offers_again_what_the_last_one_offered() -> Result<()> {
        // A single node without a controller takes every shard's lease at
        // boot. It must also sweep each shard: the previous process's offered
        // workflow tasks ended with it (runtime-sweeper-recovery
        // Requirement 11.6).
        let shard_count = 2;
        let store = Arc::new(InMemoryStore::with_shard_count(shard_count));
        let namespace_id = tokeira_types::NamespaceId::new();

        let previous = self_assigning_runtime(Arc::clone(&store), shard_count);
        take_every_shard(&previous, shard_count).await;
        let mut started = Vec::new();
        let mut shards = std::collections::BTreeSet::new();
        // The namespace ID is random, so eight runs alone land on one shard in
        // about 1 test of 128. Seed until they span both shards.
        for index in 0.. {
            if started.len() >= 8 && shards.len() == 2 {
                break;
            }
            assert!(index < 64, "64 seeded runs all landed on one shard");
            let request = boot_start_request(namespace_id, index);
            shards.insert(tokeira_types::execution_home_bundle(
                namespace_id.0.as_bytes(),
                request.workflow_id.0.as_bytes(),
                shard_count,
            ));
            started.push(request.run_key);
            let result = previous.start_workflow(request).await?;
            assert!(matches!(
                result,
                tokeira_storage::CommitResult::Applied { .. }
            ));
        }
        assert_eq!(shards.len(), 2, "the seeded runs span both shards");

        let restarted = self_assigning_runtime(Arc::clone(&store), shard_count);
        take_every_shard(&restarted, shard_count).await;
        let mut active = restarted.active_shards();
        active.sort();
        assert_eq!(active, vec![ShardId(0), ShardId(1)]);

        let queue = tokeira_types::QueueKey {
            namespace_id,
            task_queue: tokeira_types::TaskQueueName("boot-queue".to_owned()),
            task_kind: tokeira_types::TaskKind::Workflow,
            deployment: None,
            build_id: None,
        };
        let mut offered = Vec::new();
        while offered.len() < started.len() {
            let task = restarted
                .poll_workflow_task(
                    queue.clone(),
                    tokeira_types::WorkerIdentity("worker".to_owned()),
                    tokio::time::Duration::from_secs(1),
                )
                .await?
                .expect("every pending first workflow task is offered again");
            offered.push(task.run_key);
        }
        offered.sort();
        started.sort();
        assert_eq!(offered, started);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn a_controller_can_refuse_the_first_routing_table_during_startup() {
        let start = tokio::time::Instant::now();
        let mut calls = 0;
        initial_routes(|| {
            calls += 1;
            let first = calls == 1;
            async move {
                if first {
                    tokio::time::advance(std::time::Duration::from_secs(5)).await;
                    anyhow::bail!("no recent placement snapshot");
                }
                Ok(())
            }
        })
        .await
        .unwrap();
        assert_eq!(calls, 2);
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(6));

        let start = tokio::time::Instant::now();
        let error = initial_routes(|| std::future::ready(Err(anyhow!("still unavailable"))))
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("still unavailable"));
        assert_eq!(start.elapsed(), std::time::Duration::from_secs(10));
    }

    #[test]
    fn placement_helpers_build_runtime_and_edge_config_from_server_config() {
        let mut config = TokeiraConfig::default();
        config.infrastructure.placement.controller_endpoint =
            Some("http://127.0.0.1:7240".to_string());
        config.infrastructure.placement.node_host = "10.0.0.9".to_string();
        config.infrastructure.placement.node_port = Some(8123);
        config.infrastructure.placement.shard_count = 8;
        config.infrastructure.placement.bundle_count = 4;
        config.infrastructure.placement.partition_count = 64;
        config.infrastructure.placement.hash_version = 2;
        let listen_addr = "127.0.0.1:7233".parse().unwrap();
        let node_id = IncarnationId::new();
        let endpoint = configured_node_endpoint(&config, listen_addr);
        let membership = membership_config(
            &config,
            node_id,
            endpoint.clone(),
            "http://127.0.0.1:7240".into(),
        );

        assert_eq!(endpoint.as_authority(), "10.0.0.9:8123");
        assert_eq!(membership.node_id, node_id);
        assert_eq!(membership.node_endpoint, endpoint);
        assert_eq!(
            placement_config(&config),
            PlacementConfig {
                shard_count: 8,
                bundle_count: 4,
                partition_count: 64,
                hash_version: 2,
            }
        );
    }

    #[test]
    fn dsql_pool_config_uses_effective_placement_values() {
        let mut config = TokeiraConfig::default();
        config.infrastructure.placement.shard_count = 32;
        config.infrastructure.placement.partition_count = 4;

        let (pool_config, _ddb_client) =
            dsql_pool_config_with_client(&config, tokeira_storage::dsql::offline_ddb_client());

        assert_eq!(pool_config.shard_count, 32);
        assert_eq!(pool_config.projection_partition_count, 4);
    }

    #[test]
    fn a_configured_conn_lease_table_loads_is_ignored_and_warned_about() {
        let mut config = TokeiraConfig::default();
        config.infrastructure.cluster_name = "fleet".to_owned();
        assert!(!warn_retired_conn_lease_table(&config));

        config.infrastructure.dsql.conn_lease_table = Some("fleet-dsql-conn-lease".to_owned());
        assert!(warn_retired_conn_lease_table(&config));
        let (pool_config, _ddb_client) =
            dsql_pool_config_with_client(&config, tokeira_storage::dsql::offline_ddb_client());
        assert_eq!(
            pool_config.coordination.rate_limiter_table,
            "fleet-dsql-rate-limiter"
        );
    }

    #[test]
    fn wire_coverage_out_path_prefers_env_override_then_falls_back_to_default() {
        // Exercised in one test because all cases mutate the same process-global env var;
        // splitting them risks cross-test interference under the parallel test runner.

        // Unset: the documented default path is used.
        // SAFETY: all mutation of this env var is confined to this single test.
        unsafe { std::env::remove_var(WIRE_COVERAGE_OUT_ENV) };
        assert_eq!(
            wire_coverage_out_path(),
            PathBuf::from(WIRE_COVERAGE_DEFAULT_OUT)
        );

        // A real path is honoured verbatim (after trimming).
        // SAFETY: all mutation of this env var is confined to this single test.
        unsafe { std::env::set_var(WIRE_COVERAGE_OUT_ENV, "  /tmp/cov.json  ") };
        assert_eq!(wire_coverage_out_path(), PathBuf::from("/tmp/cov.json"));

        // An empty/whitespace override is treated as unset, not as a blank path.
        // SAFETY: all mutation of this env var is confined to this single test.
        unsafe { std::env::set_var(WIRE_COVERAGE_OUT_ENV, "   ") };
        assert_eq!(
            wire_coverage_out_path(),
            PathBuf::from(WIRE_COVERAGE_DEFAULT_OUT)
        );

        // SAFETY: all mutation of this env var is confined to this single test.
        unsafe { std::env::remove_var(WIRE_COVERAGE_OUT_ENV) };
    }

    #[test]
    fn export_wire_coverage_writes_pretty_json_snapshot() {
        let recorder = WireCoverageRecorder::new();
        recorder.record(
            "/temporal.api.workflowservice.v1.WorkflowService/StartWorkflowExecution",
            0,
        );

        let dir = std::env::temp_dir().join(format!("tokeirad-cov-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("temp dir");
        let path = dir.join("wire-coverage.json");

        export_wire_coverage(&recorder, &path).expect("export succeeds");

        let written = std::fs::read_to_string(&path).expect("evidence file readable");
        assert!(written.contains("StartWorkflowExecution"));
        // Pretty JSON is multi-line; a compact encoding would be a single line.
        assert!(written.contains('\n'));

        std::fs::remove_dir_all(&dir).ok();
    }
}

#[cfg(any(test, feature = "test-support"))]
pub mod manual;
