//! Namespace and search-attribute administration at the compatibility edge.
//!
//! A namespace deletion commits its intent before background execution. Reclaim
//! uses the immutable record ID; a conditional deadline makes retries and restart
//! recovery share the same post-reclaim delay.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use tokeira_kernel::deadline_after;
use tokeira_projection::STANDARD_SEARCH_ATTRIBUTES;
use tokeira_types::NamespaceId;

use anyhow::Result;
use async_trait::async_trait;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::{
    errors::{EdgeError, EdgeResult},
    interceptors::{Action, EdgeInterceptors},
    namespace_cache::{NamespaceCache, NamespaceDeletion, NamespaceState, ResolvedNamespace},
    nexus_endpoint::NexusEndpointAdmin,
};

/// The v1.31.0 default post-reclaim namespace-delete delay.
///
/// Temporal reads this from `frontend.deleteNamespaceNamespaceDeleteDelay`, whose
/// release default is zero (`common/dynamicconfig/constants.go @ v1.31.0`). Tokeira
/// pins behavioural defaults rather than exposing Temporal's dynamic-config surface.
pub const DEFAULT_NAMESPACE_DELETE_DELAY: Duration = Duration::ZERO;

const NAMESPACE_TOMBSTONE_OBSERVATION_GRACE: Duration = Duration::from_millis(100);

/// Edge representation of OperatorService `DeleteNamespaceRequest`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteNamespaceRequest {
    /// Non-empty name selector, mutually exclusive with [`Self::namespace_id`].
    pub namespace: Option<String>,
    /// Non-empty stable-ID selector, mutually exclusive with [`Self::namespace`].
    pub namespace_id: Option<String>,
    /// Explicit post-reclaim delay. `Some(Duration::ZERO)` is distinct from absence.
    pub namespace_delete_delay: Option<Duration>,
}

/// Edge representation of OperatorService `DeleteNamespaceResponse`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteNamespaceResponse {
    /// Temporary deleted namespace name published while reclaim runs.
    pub deleted_namespace: String,
}

/// Authoritative execution-reclaim capability used by namespace deletion.
///
/// Implementations delete every run for one namespace through the ordinary fenced
/// run-deletion path. Namespace metadata remains an edge/operator concern and is not
/// exposed to this trait.
#[async_trait]
pub trait NamespaceDeletionApi: Send + Sync + 'static {
    /// Delete every authoritative run owned by `namespace_id`.
    async fn reclaim_namespace_runs(&self, namespace_id: tokeira_types::NamespaceId) -> Result<()>;
}

#[derive(Clone)]
struct NamespaceDeletionConfig {
    namespaces: Arc<dyn NamespaceCache>,
    deletion: Arc<dyn NamespaceDeletionApi>,
}

impl NamespaceDeletionConfig {
    /// Retry persistence/reclaim failures without losing the durable intent. Several
    /// nodes may run this concurrently: run deletion and record removal are
    /// idempotent, and only a successful revision check chooses the deadline.
    async fn finish_deletion(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        clock: &dyn tokeira_clock::Clock,
    ) {
        loop {
            match self.deletion_step(namespace_id, clock).await {
                Ok(()) => return,
                Err(error) => {
                    tracing::warn!(%error, namespace_id = %namespace_id.0, "namespace deletion failed; retrying durable intent");
                    tokio::time::sleep(crate::namespace_cache::NAMESPACE_REFRESH_INTERVAL).await;
                }
            }
        }
    }

    /// One pass over a deletion in progress: reclaim, choose the removal
    /// deadline once, wait for it, remove. A record without a deletion is left
    /// alone, whatever its state: an update that marked it deleted started none
    /// (`service/frontend/namespace_handler.go:434-440`;
    /// `service/worker/deletenamespace/workflow.go:170-188 @ v1.31.0`).
    ///
    /// A repeated `DeleteNamespace` replaces the deletion, as v1.31.0's reclaim
    /// workflow is started under terminate-if-running
    /// (`service/worker/deletenamespace/workflow.go:63-70 @ v1.31.0`). This pass
    /// then finds another deadline than the one it waited for and starts again
    /// with the new delay rather than removing the record early.
    async fn deletion_step(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        clock: &dyn tokeira_clock::Clock,
    ) -> Result<()> {
        let id = namespace_id.0.to_string();
        loop {
            let Some(mut namespace) = self.namespaces.load_by_id(&id).await? else {
                return Ok(());
            };
            if namespace.deletion.is_none() {
                return Ok(());
            }
            // Always prove the namespace empty, including recovery after its deadline
            // was persisted. Another node may have completed the same reclaim already.
            self.deletion.reclaim_namespace_runs(namespace_id).await?;
            let remove_after = loop {
                let Some(mut deletion) = namespace.deletion else {
                    return Ok(());
                };
                if let Some(deadline) = deletion.remove_after {
                    break deadline;
                }
                let delay = if deletion.delay.is_zero() {
                    time::Duration::try_from(NAMESPACE_TOMBSTONE_OBSERVATION_GRACE)?
                } else {
                    deletion.delay
                };
                let deadline = deadline_after(clock.now(), delay);
                deletion.remove_after = Some(deadline);
                namespace.deletion = Some(deletion);
                match self
                    .namespaces
                    .replace(namespace.clone(), namespace.revision)
                    .await
                {
                    Ok(_) => break deadline,
                    Err(error)
                        if error.downcast_ref::<tokeira_storage::NamespaceWriteError>()
                            == Some(&tokeira_storage::NamespaceWriteError::Conflict) =>
                    {
                        // Never overwrite another node's deadline with a later one.
                        let Some(stored) = self.namespaces.load_by_id(&id).await? else {
                            return Ok(());
                        };
                        namespace = stored;
                    }
                    Err(error) => return Err(error),
                }
            };
            tokeira_runtime::deadline::sleep_until(clock, remove_after).await;
            let Some(current) = self.namespaces.load_by_id(&id).await? else {
                return Ok(());
            };
            if current.deletion.and_then(|deletion| deletion.remove_after) == Some(remove_after) {
                self.namespaces.remove_by_id(namespace_id).await?;
                return Ok(());
            }
        }
    }
}

enum NamespaceSelector<'a> {
    Name(&'a str),
    Id(&'a str),
}

fn namespace_selector<'a>(
    name: Option<&'a str>,
    id: Option<&'a str>,
) -> EdgeResult<NamespaceSelector<'a>> {
    match (name, id) {
        (None, None) => Err(EdgeError::BadRequest(
            "Namespace not set on request.".to_owned(),
        )),
        (Some(_), Some(_)) => Err(EdgeError::BadRequest(
            "Only one of namespace name or Id should be set on request.".to_owned(),
        )),
        (Some(name), None) => Ok(NamespaceSelector::Name(name)),
        (None, Some(namespace_id)) => Ok(NamespaceSelector::Id(namespace_id)),
    }
}

/// Only registration reserves names. Applying this to reads or removals
/// would strand existing aliases.
pub(crate) fn validate_search_attribute_name(name: &str) -> EdgeResult<()> {
    crate::text_admission::check_text("SearchAttributeName", name)
        .map_err(EdgeError::BadRequest)?;
    // The standard catalog covers the system and predefined tables.
    // The prefix and internal fields are also unavailable as aliases
    // (common/searchattribute/sadefs/constants.go:126-143,170-199,299-310
    // and service/frontend/errors.go:82,85 @ v1.32.0).
    if name.starts_with("Temporal")
        || matches!(
            name,
            "NamespaceId" | "MemoEncoding" | "Memo" | "VisibilityTaskKey"
        )
        || STANDARD_SEARCH_ATTRIBUTES
            .iter()
            .any(|attr| attr.name == name)
    {
        return Err(EdgeError::BadRequest(format!(
            "Search attribute {name} is reserved by system."
        )));
    }
    Ok(())
}

/// The name a deleted namespace takes: its name with `-deleted-` and a prefix of
/// its ID, five characters to begin with and one more after each collision. At
/// each length a name that already ends with that suffix is kept as it is, and
/// that test comes before the collision lookup
/// (`service/worker/deletenamespace/activities.go:171-205 @ v1.31.0`).
async fn deleted_namespace_name(
    namespaces: &dyn NamespaceCache,
    namespace: &ResolvedNamespace,
) -> EdgeResult<String> {
    let namespace_id = namespace.namespace_id.0.to_string();
    for suffix_len in 5..namespace_id.len() {
        let suffix = format!("-deleted-{}", &namespace_id[..suffix_len]);
        if namespace.name.ends_with(&suffix) {
            return Ok(namespace.name.clone());
        }
        let candidate = format!("{}{suffix}", namespace.name);
        if namespaces
            .load(&candidate)
            .await
            .map_err(EdgeError::from)?
            .is_none()
        {
            return Ok(candidate);
        }
    }
    Err(EdgeError::Internal(format!(
        "unable to generate a unique deleted name for namespace {}",
        namespace.name
    )))
}

fn namespace_delete_delay(explicit: Option<Duration>) -> Duration {
    explicit.unwrap_or(DEFAULT_NAMESPACE_DELETE_DELAY)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchAttributeDefinition {
    pub name: String,
    pub attr_type: String,
}

/// First failover version of a cluster without peers. v1.32.0 refuses a
/// configuration with zero, and its own single-cluster ones have this value
/// (common/cluster/metadata.go:508-511 and
/// common/config/config_template_embedded.yaml:344,350 @ v1.32.0).
pub(crate) const INITIAL_FAILOVER_VERSION: i64 = 1;
/// How far one failover would raise the version, from the same configurations.
pub(crate) const FAILOVER_VERSION_INCREMENT: i64 = 10;

/// What the running node knows about its cluster, for `GetClusterInfo` and
/// `ListClusters`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterInfo {
    /// The configured name, which is also the cluster's ID. No generated ID is
    /// stored, and the name is the same after a restart and on every node.
    pub cluster_name: String,
    /// Advertisable gRPC endpoint, empty when this deployment has no public listener.
    pub address: String,
    pub version: String,
    pub shard_count: i32,
    /// The store that holds both the executions and their visibility records.
    pub store: String,
}

#[async_trait]
pub trait OperatorApi: Send + Sync + 'static {
    async fn cluster_info(&self) -> Result<ClusterInfo>;

    async fn list_search_attributes(
        &self,
        namespace: Option<&str>,
    ) -> Result<Vec<SearchAttributeDefinition>>;

    async fn upsert_search_attribute(
        &self,
        namespace: &str,
        attr: SearchAttributeDefinition,
    ) -> Result<()>;

    /// Check an exact alias before treating a SQL field name as non-custom.
    async fn has_custom_attribute(
        &self,
        namespace: &str,
        namespace_id: NamespaceId,
        name: &str,
    ) -> Result<bool>;

    /// Remove the validated set together, scoped to the namespace authorized by the edge.
    async fn remove_search_attributes(
        &self,
        namespace: &str,
        namespace_id: NamespaceId,
        names: &[String],
    ) -> Result<()>;

    /// Seed a namespace's system/predefined search attributes so visibility
    /// queries in it resolve the map-backed predefined fields. Invoked when a
    /// namespace is registered; must be idempotent. Predefined attributes are
    /// registered only in the visibility store's registry, never the user catalog,
    /// so they never surface as user-defined attributes in `list_search_attributes`
    /// (`common/searchattribute/sadefs/constants.go @ v1.31.0`). The default is a
    /// no-op for implementations without a visibility store (e.g. test/in-memory
    /// catalogs); the store-backed implementation overrides it.
    async fn seed_predefined_search_attributes(
        &self,
        _namespace_id: tokeira_types::NamespaceId,
    ) -> Result<()> {
        Ok(())
    }
}

/// A compact in-memory implementation that makes the service easy to exercise in tests.
#[derive(Debug, Default)]
pub struct InMemoryOperatorApi {
    cluster_info: RwLock<ClusterInfo>,
    attrs: RwLock<BTreeMap<String, BTreeMap<String, SearchAttributeDefinition>>>,
}

impl InMemoryOperatorApi {
    /// Builds the in-memory service with the caller's opaque server identity.
    ///
    /// Keeping composition above the compatibility edge prevents this crate from
    /// acquiring build-environment policy while ensuring every discovery response
    /// reports one consistent value.
    pub fn new(cluster_name: impl Into<String>, server_version: impl Into<String>) -> Self {
        Self {
            cluster_info: RwLock::new(ClusterInfo {
                cluster_name: cluster_name.into(),
                address: String::new(),
                version: server_version.into(),
                shard_count: 1,
                store: "in-memory".to_string(),
            }),
            attrs: RwLock::new(BTreeMap::new()),
        }
    }
    /// Supply the effective placement, listener and store before sharing the
    /// catalog. Only the catalog itself is always in memory.
    pub fn with_cluster_metadata(
        mut self,
        shard_count: i32,
        address: String,
        store: impl Into<String>,
    ) -> Self {
        let info = self.cluster_info.get_mut();
        info.shard_count = shard_count;
        info.address = address;
        info.store = store.into();
        self
    }
}

#[async_trait]
impl OperatorApi for InMemoryOperatorApi {
    async fn cluster_info(&self) -> Result<ClusterInfo> {
        Ok(self.cluster_info.read().await.clone())
    }

    async fn list_search_attributes(
        &self,
        namespace: Option<&str>,
    ) -> Result<Vec<SearchAttributeDefinition>> {
        let attrs = self.attrs.read().await;
        let values = match namespace {
            Some(ns) => attrs
                .get(ns)
                .into_iter()
                .flat_map(|m| m.values().cloned())
                .collect(),
            None => attrs.values().flat_map(|m| m.values().cloned()).collect(),
        };
        Ok(values)
    }

    async fn upsert_search_attribute(
        &self,
        namespace: &str,
        attr: SearchAttributeDefinition,
    ) -> Result<()> {
        self.attrs
            .write()
            .await
            .entry(namespace.to_string())
            .or_default()
            .insert(attr.name.clone(), attr);
        Ok(())
    }

    async fn has_custom_attribute(
        &self,
        namespace: &str,
        _namespace_id: NamespaceId,
        name: &str,
    ) -> Result<bool> {
        Ok(self
            .attrs
            .read()
            .await
            .get(namespace)
            .is_some_and(|attrs| attrs.contains_key(name)))
    }

    async fn remove_search_attributes(
        &self,
        namespace: &str,
        _namespace_id: NamespaceId,
        names: &[String],
    ) -> Result<()> {
        if let Some(attrs) = self.attrs.write().await.get_mut(namespace) {
            for name in names {
                attrs.remove(name);
            }
        }
        Ok(())
    }
}

// SQL preallocates these names even when a namespace has no custom aliases
// (common/searchattribute/sadefs/constants.go:253-261,352-365 @ v1.32.0).
fn sql_field(name: &str) -> bool {
    let Some((kind, suffix)) = name.split_at_checked(name.len().saturating_sub(2)) else {
        return false;
    };
    match kind {
        "Keyword" => matches!(
            suffix,
            "01" | "02" | "03" | "04" | "05" | "06" | "07" | "08" | "09" | "10"
        ),
        "Bool" | "Int" | "Double" | "Datetime" | "Text" | "KeywordList" => {
            matches!(suffix, "01" | "02" | "03")
        }
        _ => false,
    }
}

/// Operator-facing compatibility shell.
///
/// This service should stay boring: authorization, validation, and delegation to
/// the operator/admin plane. The actual side effects belong elsewhere.
#[derive(Clone)]
pub struct OperatorService {
    api: Arc<dyn OperatorApi>,
    interceptors: Arc<EdgeInterceptors>,
    /// The Nexus endpoint admin, when standalone endpoint CRUD is wired. `None`
    /// answers `UNIMPLEMENTED` (the pre-feature behaviour); `Some` serves the five
    /// `*NexusEndpoint(s)` RPCs, each gated through the operator interceptor below.
    nexus_endpoints: Option<Arc<NexusEndpointAdmin>>,
    namespace_deletion: Option<NamespaceDeletionConfig>,
}

impl std::fmt::Debug for OperatorService {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OperatorService").finish_non_exhaustive()
    }
}

impl OperatorService {
    pub fn new(api: Arc<dyn OperatorApi>, interceptors: Arc<EdgeInterceptors>) -> Self {
        Self {
            api,
            interceptors,
            nexus_endpoints: None,
            namespace_deletion: None,
        }
    }

    /// Attach the Nexus endpoint admin, enabling the `*NexusEndpoint(s)` RPCs.
    pub fn with_nexus_endpoints(mut self, admin: Arc<NexusEndpointAdmin>) -> Self {
        self.nexus_endpoints = Some(admin);
        self
    }

    /// Attach the namespace registry and authoritative reclaim implementation.
    pub fn with_namespace_deletion(
        mut self,
        namespaces: Arc<dyn NamespaceCache>,
        deletion: Arc<dyn NamespaceDeletionApi>,
    ) -> Self {
        self.namespace_deletion = Some(NamespaceDeletionConfig {
            namespaces,
            deletion,
        });
        self
    }

    /// The admin, or the `UNIMPLEMENTED` error when endpoint CRUD is not wired. The
    /// message matches the historical stub so the unconfigured surface is unchanged.
    fn nexus_admin(&self, op: &str) -> EdgeResult<&Arc<NexusEndpointAdmin>> {
        self.nexus_endpoints
            .as_ref()
            .ok_or_else(|| EdgeError::Unimplemented(op.to_owned()))
    }

    fn namespace_deletion(&self) -> EdgeResult<&NamespaceDeletionConfig> {
        self.namespace_deletion
            .as_ref()
            .ok_or_else(|| EdgeError::Unimplemented("delete_namespace".to_owned()))
    }

    /// Mark, rename, and asynchronously reclaim a namespace, in v1.31.0's order:
    /// refuse the system namespace, refuse a namespace a Nexus endpoint targets,
    /// mark it deleted whatever its state, rename it unless it already carries
    /// its deleted suffix, then start the reclaim with the request's delay
    /// (`service/worker/deletenamespace/workflow.go:82-197`;
    /// `service/worker/deletenamespace/activities.go:99-205 @ v1.31.0`).
    ///
    /// Resolve persistence directly and conditionally replace the read revision,
    /// retaining the ID (`service/worker/deletenamespace/activities.go:143-163,
    /// 207-219 @ v1.31.0`).
    ///
    /// A namespace an update marked deleted is renamed like any other. A delete
    /// repeated while a reclaim is in progress replaces that deletion: the new
    /// delay applies and the removal deadline is computed afresh, as the reclaim
    /// workflow is started under terminate-if-running
    /// (`service/worker/deletenamespace/workflow.go:63-70, 170-188 @ v1.31.0`).
    ///
    /// The response waits for mark-and-rename but not execution reclaim, matching
    /// `DeleteNamespaceWorkflow` starting `ReclaimResourcesWorkflow` and returning
    /// after the child starts (`service/worker/deletenamespace/workflow.go @ v1.31.0`).
    pub async fn delete_namespace(
        &self,
        headers: &HeaderMap,
        req: DeleteNamespaceRequest,
    ) -> EdgeResult<DeleteNamespaceResponse> {
        self.delete_namespace_with_delay(
            headers,
            req.namespace.as_deref(),
            req.namespace_id.as_deref(),
            || Ok(req.namespace_delete_delay),
        )
        .await
    }

    /// The wire delay belongs to the handler. Even a malformed duration must
    /// follow authorization and selector lookup (common/rpc/interceptor/namespace_validator.go:287-300 @ v1.32.0).
    pub(crate) async fn delete_namespace_with_delay(
        &self,
        headers: &HeaderMap,
        name: Option<&str>,
        id: Option<&str>,
        delay: impl FnOnce() -> EdgeResult<Option<Duration>>,
    ) -> EdgeResult<DeleteNamespaceResponse> {
        self.interceptors
            .begin(headers, name, Action::DeleteNamespace, false)
            .await?;
        let selector = namespace_selector(name, id)?;
        let config = self.namespace_deletion()?.clone();
        let mut namespace = match selector {
            NamespaceSelector::Name(name) => config
                .namespaces
                .load(name)
                .await
                .map_err(EdgeError::from)?
                .ok_or_else(|| EdgeError::NamespaceNotFound(name.to_owned()))?,
            NamespaceSelector::Id(namespace_id) => config
                .namespaces
                .load_by_id(namespace_id)
                .await
                .map_err(EdgeError::from)?
                .ok_or_else(|| EdgeError::NamespaceNotFound(namespace_id.to_owned()))?,
        };

        let delay = delay()?;
        if namespace.name == "temporal-system" {
            return Err(EdgeError::FailedPrecondition(
                "unable to delete system namespace".to_owned(),
            ));
        }

        let namespace_id = namespace.namespace_id;

        // v1.31.0's `frontend.allowDeleteNamespaceIfNexusEndpointTarget` lifts
        // this refusal and defaults to false; Tokeira pins the default
        // (`service/worker/deletenamespace/activities.go:106-134`;
        // `common/dynamicconfig/constants.go:936-940 @ v1.31.0`).
        if let Some(endpoints) = &self.nexus_endpoints
            && let Some(endpoint) = endpoints
                .endpoint_targeting_namespace(&namespace_id.0.to_string())
                .map_err(|_| {
                    EdgeError::Internal(format!(
                        "unable to list Nexus endpoints for namespace {}",
                        namespace.name
                    ))
                })?
        {
            return Err(EdgeError::FailedPrecondition(format!(
                "cannot delete a namespace that is a target of a Nexus endpoint {endpoint}"
            )));
        }

        let deleted_name = deleted_namespace_name(config.namespaces.as_ref(), &namespace).await?;
        namespace.name.clone_from(&deleted_name);
        namespace.state = NamespaceState::Deleted;
        // Always a new deletion: a repeat restarts the reclaim with this
        // request's delay and no deadline yet.
        namespace.deletion = Some(NamespaceDeletion {
            delay: time::Duration::try_from(namespace_delete_delay(delay))
                .unwrap_or(time::Duration::MAX),
            remove_after: None,
        });
        config
            .namespaces
            .replace(namespace.clone(), namespace.revision)
            .await
            .map_err(EdgeError::from)?;

        let response_name = deleted_name;
        let clock = self.interceptors.clock().clone();
        self.interceptors.spawn_request(async move {
            config.finish_deletion(namespace_id, clock.as_ref()).await;
        });

        Ok(DeleteNamespaceResponse {
            deleted_namespace: response_name,
        })
    }

    /// Resume durable deletion intents only for stacks running background work.
    /// Only a record with a deletion in progress is resumed: a namespace that an
    /// update marked deleted has none and keeps its runs
    /// (`service/frontend/namespace_handler.go:434-440 @ v1.31.0`).
    /// Each record supplies its immutable ID, delay and committed removal deadline,
    /// replacing the durable workflow/timer in
    /// `service/worker/deletenamespace/reclaimresources/workflow.go:157-200 @ v1.31.0`.
    /// Cancellation stops this node; another node or restart can finish the record.
    pub async fn resume_namespace_deletions(
        &self,
        cancel: tokio_util::sync::CancellationToken,
    ) -> EdgeResult<()> {
        let config = self.namespace_deletion()?.clone();
        let records = loop {
            match config.namespaces.list_all().await {
                Ok(records) => break records,
                Err(error) => {
                    tracing::warn!(%error, "namespace deletion enumeration failed; retrying");
                    tokio::select! {
                        _ = cancel.cancelled() => return Ok(()),
                        _ = tokio::time::sleep(crate::namespace_cache::NAMESPACE_REFRESH_INTERVAL) => {},
                    }
                }
            }
        };
        let mut tasks = tokio::task::JoinSet::new();
        for namespace in records
            .into_iter()
            .filter(|namespace| namespace.deletion.is_some())
        {
            let config = config.clone();
            let clock = self.interceptors.clock().clone();
            tasks.spawn(async move {
                config
                    .finish_deletion(namespace.namespace_id, clock.as_ref())
                    .await;
            });
        }
        loop {
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                result = tasks.join_next() => match result {
                    None => return Ok(()),
                    Some(Ok(())) => {},
                    Some(Err(error)) => return Err(EdgeError::Internal(format!("namespace deletion task failed: {error}"))),
                }
            }
        }
    }

    pub async fn cluster_info(&self, headers: &HeaderMap) -> EdgeResult<ClusterInfo> {
        let _ctx = self
            .interceptors
            .begin(headers, None, Action::GetClusterInfo, false)
            .await?;

        self.api.cluster_info().await.map_err(EdgeError::from)
    }

    pub async fn list_search_attributes(
        &self,
        headers: &HeaderMap,
        namespace: Option<&str>,
    ) -> EdgeResult<Vec<SearchAttributeDefinition>> {
        let _ctx = self
            .interceptors
            .begin(headers, namespace, Action::ListSearchAttributes, false)
            .await?;

        self.api
            .list_search_attributes(namespace)
            .await
            .map_err(EdgeError::from)
    }

    /// Register one typed definition under the same admission policy as a wire map.
    pub async fn upsert_search_attribute(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        attr: SearchAttributeDefinition,
    ) -> EdgeResult<()> {
        self.add_search_attributes(
            headers,
            namespace,
            std::iter::once_with(|| {
                validate_search_attribute_name(&attr.name)?;
                Ok((attr.name, Some(attr.attr_type)))
            }),
        )
        .await
    }

    /// Admit the entire map once. Delay wire conversion until admission and
    /// collect all definitions before committing any individual registration
    /// (service/frontend/operator_handler.go:149-160,261-264 @ v1.32.0).
    pub(crate) async fn add_search_attributes(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        attributes: impl Iterator<Item = EdgeResult<(String, Option<String>)>>,
    ) -> EdgeResult<()> {
        let ctx = self
            .interceptors
            .begin(
                headers,
                (!namespace.is_empty()).then_some(namespace),
                Action::AddSearchAttributes,
                false,
            )
            .await?;
        let definitions = attributes.collect::<EdgeResult<Vec<_>>>()?;
        if definitions.is_empty() {
            return Err(EdgeError::BadRequest(
                "SearchAttributes are not set on request.".into(),
            ));
        }
        if namespace.is_empty() {
            return Err(EdgeError::BadRequest(
                "Namespace is not set on request.".into(),
            ));
        }
        // SQL skips existing aliases even if the requested type differs.
        // Resolve the whole map before writing so iteration order cannot
        // leave a partial registration when a new alias has no matching
        // field (service/frontend/operator_handler.go:277-318,
        // common/searchattribute/sadefs/constants.go:253-269,370-373 and
        // service/frontend/errors.go:98 @ v1.32.0).
        let namespace_id = ctx.namespace_id()?;
        let mut pending = Vec::new();
        for (name, kind) in definitions {
            if self
                .api
                .has_custom_attribute(namespace, namespace_id, &name)
                .await?
            {
                tracing::warn!(namespace, alias = %name, "search attribute already exists");
                continue;
            }
            let Some(attr_type) = kind else {
                return Err(EdgeError::BadRequest(
                    "Unable to create search attributes: cannot have more than 0 search attribute of type Unspecified.".into(),
                ));
            };
            pending.push(SearchAttributeDefinition { name, attr_type });
        }
        for definition in pending {
            self.api
                .upsert_search_attribute(namespace, definition)
                .await?;
        }
        Ok(())
    }

    /// Single-cluster deployments have no remote membership to change.
    /// Cluster administration permission still precedes the refusal
    /// (common/api/metadata.go:200-201 @ v1.32.0).
    pub(crate) async fn admit_remote_cluster(
        &self,
        headers: &HeaderMap,
        action: Action,
    ) -> EdgeResult<()> {
        self.interceptors
            .begin(headers, None, action, false)
            .await?;
        Ok(())
    }

    /// Authorize the operator RPC separately from WorkflowService discovery.
    pub async fn list_clusters(&self, headers: &HeaderMap) -> EdgeResult<ClusterInfo> {
        self.interceptors
            .begin(headers, None, Action::ListClusters, false)
            .await?;
        self.api.cluster_info().await.map_err(EdgeError::from)
    }

    /// Validate in request order before changing any definition. A nonempty
    /// namespace is resolved even for an empty list. The SQL handler checks
    /// an omitted namespace only after the list (common/rpc/interceptor/namespace_validator.go:303-314
    /// and service/frontend/operator_handler.go:335-342,431-467 @ v1.32.0).
    pub async fn remove_search_attributes(
        &self,
        headers: &HeaderMap,
        namespace: &str,
        names: Vec<String>,
    ) -> EdgeResult<()> {
        let ctx = self
            .interceptors
            .begin(
                headers,
                (!namespace.is_empty()).then_some(namespace),
                Action::RemoveSearchAttributes,
                false,
            )
            .await?;
        if names.is_empty() {
            return Err(EdgeError::BadRequest(
                "SearchAttributes are not set on request.".into(),
            ));
        }
        if namespace.is_empty() {
            return Err(EdgeError::BadRequest(
                "Namespace is not set on request.".into(),
            ));
        }
        let namespace_id = ctx.namespace_id()?;
        let mut unique = BTreeSet::new();
        for name in names {
            if unique.contains(&name) {
                continue;
            }
            // Standard names never identify custom aliases. A predefined
            // field like BuildIds shares the registry with custom fields.
            // A SQL slot like Bool01 can itself be an alias
            // (service/frontend/operator_handler.go:443-459 @ v1.32.0).
            let protected = STANDARD_SEARCH_ATTRIBUTES
                .iter()
                .any(|attr| attr.name == name)
                || (sql_field(&name)
                    && !self
                        .api
                        .has_custom_attribute(namespace, namespace_id, &name)
                        .await?);
            if protected {
                return Err(EdgeError::BadRequest(format!(
                    "Unable to remove non-custom search attributes: {name}."
                )));
            }
            unique.insert(name);
        }
        let names = unique.into_iter().collect::<Vec<_>>();
        self.api
            .remove_search_attributes(namespace, namespace_id, &names)
            .await
            .map_err(EdgeError::from)
    }

    // === Nexus endpoint admin (global resources; authz-gated like every other
    // operator RPC). All five require cluster Admin in v1.31.0, including Get/List.
    // `namespace = None` because endpoints are cluster-global. Each
    // first passes the operator interceptor, then delegates to the admin — closing
    // the gap where the bare gRPC stubs bypassed authorization entirely. ===

    pub async fn create_nexus_endpoint(
        &self,
        headers: &HeaderMap,
        req: tokeira_proto::operatorservice::CreateNexusEndpointRequest,
    ) -> EdgeResult<tokeira_proto::operatorservice::CreateNexusEndpointResponse> {
        let _ctx = self
            .interceptors
            .begin(headers, None, Action::CreateNexusEndpoint, false)
            .await?;
        self.nexus_admin("create_nexus_endpoint")?.create(req).await
    }

    pub async fn get_nexus_endpoint(
        &self,
        headers: &HeaderMap,
        req: tokeira_proto::operatorservice::GetNexusEndpointRequest,
    ) -> EdgeResult<tokeira_proto::operatorservice::GetNexusEndpointResponse> {
        let _ctx = self
            .interceptors
            .begin(headers, None, Action::GetNexusEndpoint, false)
            .await?;
        self.nexus_admin("get_nexus_endpoint")?.get(req).await
    }

    pub async fn update_nexus_endpoint(
        &self,
        headers: &HeaderMap,
        req: tokeira_proto::operatorservice::UpdateNexusEndpointRequest,
    ) -> EdgeResult<tokeira_proto::operatorservice::UpdateNexusEndpointResponse> {
        let _ctx = self
            .interceptors
            .begin(headers, None, Action::UpdateNexusEndpoint, false)
            .await?;
        self.nexus_admin("update_nexus_endpoint")?.update(req).await
    }

    pub async fn delete_nexus_endpoint(
        &self,
        headers: &HeaderMap,
        req: tokeira_proto::operatorservice::DeleteNexusEndpointRequest,
    ) -> EdgeResult<tokeira_proto::operatorservice::DeleteNexusEndpointResponse> {
        let _ctx = self
            .interceptors
            .begin(headers, None, Action::DeleteNexusEndpoint, false)
            .await?;
        self.nexus_admin("delete_nexus_endpoint")?.delete(req).await
    }

    pub async fn list_nexus_endpoints(
        &self,
        headers: &HeaderMap,
        req: tokeira_proto::operatorservice::ListNexusEndpointsRequest,
    ) -> EdgeResult<tokeira_proto::operatorservice::ListNexusEndpointsResponse> {
        let _ctx = self
            .interceptors
            .begin(headers, None, Action::ListNexusEndpoints, false)
            .await?;
        self.nexus_admin("list_nexus_endpoints")?.list(req).await
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;
    use crate::namespace_cache::{InMemoryNamespaceCache, NamespaceCache};

    #[tokio::test]
    async fn cluster_info_preserves_the_caller_supplied_server_version() {
        let api = InMemoryOperatorApi::new("tokeira-local", "0.1.0+abcdef12");

        assert_eq!(
            api.cluster_info().await.expect("cluster info").version,
            "0.1.0+abcdef12"
        );
    }

    /// The rename follows v1.31.0's loop: at each prefix length the already
    /// suffixed test comes first, then the collision lookup
    /// (`service/worker/deletenamespace/activities.go:171-205 @ v1.31.0`).
    #[tokio::test]
    async fn deleted_namespace_name_follows_the_v1_31_0_loop() {
        let id = uuid::Uuid::parse_str("12345678-1234-1234-1234-123456789abc").unwrap();
        let named = |name: &str| ResolvedNamespace {
            namespace_id: tokeira_types::NamespaceId(id),
            ..ResolvedNamespace::active(name)
        };
        let namespaces = InMemoryNamespaceCache::new();

        // Five characters of the ID to begin with.
        assert_eq!(
            deleted_namespace_name(&namespaces, &named("orders"))
                .await
                .unwrap(),
            "orders-deleted-12345"
        );
        // A name that already ends with the suffix is kept.
        assert_eq!(
            deleted_namespace_name(&namespaces, &named("orders-deleted-12345"))
                .await
                .unwrap(),
            "orders-deleted-12345"
        );

        // A taken name lengthens the prefix by one character at a time.
        for taken in ["orders-deleted-12345", "orders-deleted-123456"] {
            namespaces
                .insert(ResolvedNamespace::active(taken))
                .await
                .unwrap();
        }
        assert_eq!(
            deleted_namespace_name(&namespaces, &named("orders"))
                .await
                .unwrap(),
            "orders-deleted-1234567"
        );
        // The suffix test at the longer length keeps a name renamed that way,
        // once every shorter candidate is taken.
        namespaces
            .insert(ResolvedNamespace::active(
                "orders-deleted-1234567-deleted-12345",
            ))
            .await
            .unwrap();
        namespaces
            .insert(ResolvedNamespace::active(
                "orders-deleted-1234567-deleted-123456",
            ))
            .await
            .unwrap();
        assert_eq!(
            deleted_namespace_name(&namespaces, &named("orders-deleted-1234567"))
                .await
                .unwrap(),
            "orders-deleted-1234567"
        );

        // The prefix stops one character short of the whole ID.
        let full = id.to_string();
        let exhausted = InMemoryNamespaceCache::new();
        for length in 5..full.len() {
            exhausted
                .insert(ResolvedNamespace::active(format!(
                    "orders-deleted-{}",
                    &full[..length]
                )))
                .await
                .unwrap();
        }
        assert!(matches!(
            deleted_namespace_name(&exhausted, &named("orders")).await,
            Err(EdgeError::Internal(_))
        ));
    }

    proptest! {
        /// Exactly one selector is accepted; invalid selector pairs are rejected by a
        /// pure gate before the registry can be mutated.
        // Feature: api-conformance-namespace-full, Property 1: selector validation is mutation-free
        #[test]
        fn namespace_selector_accepts_exactly_one_field(
            namespace in proptest::option::of("[a-z][a-z0-9-]{0,12}"),
            namespace_id in proptest::option::of("[0-9a-f-]{1,36}"),
        ) {
            let request = DeleteNamespaceRequest {
                namespace,
                namespace_id,
                namespace_delete_delay: None,
            };
            prop_assert_eq!(
                namespace_selector(request.namespace.as_deref(), request.namespace_id.as_deref()).is_ok(),
                request.namespace.is_some() ^ request.namespace_id.is_some()
            );
        }

        /// Explicit request presence always wins over the v1.31.0 zero default.
        // Feature: api-conformance-namespace-full, Property 4: delete-delay precedence controls final removal
        #[test]
        fn explicit_namespace_delete_delay_has_precedence(millis in 0_u64..1_000_000) {
            let explicit = Duration::from_millis(millis);
            prop_assert_eq!(namespace_delete_delay(Some(explicit)), explicit);
            prop_assert_eq!(namespace_delete_delay(None), DEFAULT_NAMESPACE_DELETE_DELAY);
        }

        /// Deleted-name generation extends the stable-ID prefix only across occupied names.
        // Feature: api-conformance-namespace-full, Property 2: mark-and-rename preserves identity
        #[test]
        fn deleted_name_uses_shortest_collision_free_id_prefix(
            original in "[a-z][a-z0-9-]{0,20}",
            collision_count in 0_usize..8,
        ) {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("test runtime");
            runtime.block_on(async {
                let namespaces = InMemoryNamespaceCache::new();
                let namespace_id = "12345678-1234-1234-1234-123456789abc";
                for extra in 0..collision_count {
                    let prefix_len = 5 + extra;
                    namespaces
                        .insert(ResolvedNamespace::active(format!(
                            "{original}-deleted-{}",
                            &namespace_id[..prefix_len]
                        )))
                        .await
                        .expect("seed collision");
                }
                let namespace = ResolvedNamespace {
                    namespace_id: tokeira_types::NamespaceId(uuid::Uuid::parse_str(namespace_id).unwrap()),
                    ..ResolvedNamespace::active(original.clone())
                };
                let actual = deleted_namespace_name(&namespaces, &namespace)
                    .await
                    .expect("generate deleted name");
                let expected_prefix_len = 5 + collision_count;
                prop_assert_eq!(
                    actual,
                    format!(
                        "{original}-deleted-{}",
                        &namespace_id[..expected_prefix_len]
                    )
                );
                Ok(())
            })?;
        }
    }
}
