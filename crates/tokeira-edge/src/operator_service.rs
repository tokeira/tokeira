//! Namespace and search-attribute administration at the compatibility edge.
//!
//! A namespace deletion commits its intent before background execution. Reclaim
//! uses the immutable record ID; a conditional deadline makes retries and restart
//! recovery share the same post-reclaim delay. The record goes only after a last
//! reclaim, which begins when every other node has noticed the deletion.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

use tokeira_kernel::deadline_after;
use tokeira_projection::STANDARD_SEARCH_ATTRIBUTES;
use tokeira_storage::{
    NamespaceWriteError, NexusEndpointStoreError, SharedForms, SharedFormsHandle,
};
use tokeira_types::NamespaceId;

use anyhow::Result;
use async_trait::async_trait;
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;

use crate::{
    chasm_activity::ActivityBridge,
    errors::{EdgeError, EdgeResult},
    interceptors::{Action, EdgeInterceptors},
    namespace_cache::{NamespaceCache, NamespaceDeletion, NamespaceState, ResolvedNamespace},
    nexus_endpoint::NexusEndpointAdmin,
};

/// The v1.32.0 default post-reclaim namespace-delete delay.
///
/// Temporal reads this from `frontend.deleteNamespaceNamespaceDeleteDelay`, whose
/// release default is zero (`common/dynamicconfig/constants.go @ v1.32.0`). Tokeira
/// pins behavioural defaults rather than exposing Temporal's dynamic-config surface.
pub const DEFAULT_NAMESPACE_DELETE_DELAY: Duration = Duration::ZERO;

/// How long a deletion waits at least between its first reclaim and its last look at the
/// namespace.
///
/// Until a node next reads the namespaces, it takes new starts in the one that is
/// deleted. Every release that can use the store reads them at this interval. The two
/// seconds more are v1.32.0's
/// (`service/worker/deletenamespace/reclaimresources/workflow.go:160-172 @ v1.32.0`), for
/// that read and for a start that was accepted just before it. They are no limit: only
/// its caller's deadline ends a start, and a caller need not set one.
const NAMESPACE_NOTICED_AFTER: Duration =
    crate::namespace_cache::NAMESPACE_REFRESH_INTERVAL.saturating_add(Duration::from_secs(2));

/// Until somebody repairs it, a damaged execution fails every try of its namespace's
/// deletion, on every node at work, with log lines each time. So the wait after a failure
/// doubles up to this one.
const LONGEST_RETRY_WAIT: Duration = Duration::from_secs(60);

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
/// exposed to this trait. [`WholeNamespace`] is the one that leaves nothing behind.
#[async_trait]
pub trait NamespaceDeletionApi: Send + Sync + 'static {
    /// Delete every authoritative run owned by `namespace_id`, of the kinds that this
    /// implementation knows.
    ///
    /// Once `stopping` is cancelled, no further run is begun and the answer
    /// comes early. So `Ok` only means that no run is left if `stopping` isn't
    /// cancelled afterwards.
    async fn reclaim_namespace_runs(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        stopping: &CancellationToken,
    ) -> Result<()>;
}

/// Reclaims all that a namespace holds: its workflow runs, with their batches and
/// schedules, and its standalone activities and other component executions.
///
/// v1.32.0 finds them in one list, because it asks visibility for every kind
/// (`service/worker/deletenamespace/deleteexecutions/activities.go:146-215 @ v1.32.0`).
/// Here each kind has a store of its own.
pub struct WholeNamespace {
    /// Reclaims the workflow runs.
    pub runs: Arc<dyn NamespaceDeletionApi>,
    /// Reclaims everything else.
    pub components: Arc<ActivityBridge>,
}

impl std::fmt::Debug for WholeNamespace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WholeNamespace")
            .field("components", &self.components)
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl NamespaceDeletionApi for WholeNamespace {
    async fn reclaim_namespace_runs(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        stopping: &CancellationToken,
    ) -> Result<()> {
        // Until one pass finds neither, because either can start the other: a node that
        // hasn't noticed the deletion still lets a worker or a component do so.
        loop {
            let runs = self
                .runs
                .reclaim_namespace_runs(namespace_id, stopping)
                .await;
            // Also after a failure there: a run that can't be deleted keeps the
            // namespace, but not everything else that it holds.
            let deleted = self
                .components
                .delete_namespace(namespace_id, stopping)
                .await;
            runs?;
            // Both begin nothing more once `stopping` is cancelled, so this ends then too.
            if deleted? == 0 {
                return Ok(());
            }
        }
    }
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
    ///
    /// The stack may end at any point, because its record keeps the intent and
    /// every start resumes it. The deletion then drops its waits and reads and
    /// begins nothing more. A write that is under way is still finished:
    /// nobody could tell whether one that was cut off commits after the claim
    /// on the store has gone to somebody else.
    async fn finish_deletion(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        clock: &dyn tokeira_clock::Clock,
        stopping: &CancellationToken,
    ) {
        let mut wait = crate::namespace_cache::NAMESPACE_REFRESH_INTERVAL;
        while let Err(error) = self.deletion_step(namespace_id, clock, stopping).await {
            if stopping.is_cancelled() {
                return;
            }
            tracing::warn!(%error, namespace_id = %namespace_id.0, "namespace deletion failed; retrying durable intent");
            let waited = stopping.run_until_cancelled(tokio::time::sleep(wait)).await;
            if waited.is_none() {
                return;
            }
            wait = (wait * 2).min(LONGEST_RETRY_WAIT);
        }
    }

    /// The namespace's record. `None` if it is gone, or if the stack ends before
    /// the store has answered. Either way the pass has nothing more to do.
    async fn load_unless_stopping(
        &self,
        id: &str,
        stopping: &CancellationToken,
    ) -> Result<Option<ResolvedNamespace>> {
        stopping
            .run_until_cancelled(self.namespaces.load_by_id(id))
            .await
            .unwrap_or(Ok(None))
    }

    /// An update of namespace state alone starts no deletion
    /// (`service/frontend/namespace_handler.go:468-476 @ v1.32.0`).
    /// Repeating DeleteNamespace replaces the running reclaim
    /// (`service/worker/deletenamespace/workflow.go:63-69 @ v1.32.0`).
    ///
    /// Temporal waits for caches, reclaims, then waits out the requested delay
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:157-194 @ v1.32.0`).
    /// Here the first reclaim can overlap cache refresh. A second one after
    /// both waits catches late starts while the namespace can still be found.
    async fn deletion_step(
        &self,
        namespace_id: tokeira_types::NamespaceId,
        clock: &dyn tokeira_clock::Clock,
        stopping: &CancellationToken,
    ) -> Result<()> {
        let conflicts = |error: &anyhow::Error| {
            error.downcast_ref::<NamespaceWriteError>() == Some(&NamespaceWriteError::Conflict)
        };
        let id = namespace_id.0.to_string();
        let mut waited_for = None;
        loop {
            let Some(mut namespace) = self.load_unless_stopping(&id, stopping).await? else {
                return Ok(());
            };
            let Some(mut deletion) = namespace.deletion else {
                return Ok(());
            };
            self.deletion
                .reclaim_namespace_runs(namespace_id, stopping)
                .await?;
            // A reclaim that ended early proves nothing. Going on would remove
            // a namespace that still has runs.
            if stopping.is_cancelled() {
                return Ok(());
            }
            // A repeat can have the same deadline. Even a revision can recur
            // if another node removed and registered the same ID. Only the
            // record we waited for may be removed after this last sweep.
            if waited_for.as_ref() == Some(&namespace) {
                match self.namespaces.remove_unchanged(&namespace).await {
                    Err(error) if conflicts(&error) => continue,
                    removed => return removed,
                }
            }
            // Reclaim can take hours. Its result cannot start the delay
            // for a different deletion that arrived in the meantime.
            if self.load_unless_stopping(&id, stopping).await?.as_ref() != Some(&namespace) {
                continue;
            }
            let remove_after = if let Some(deadline) = deletion.remove_after {
                deadline
            } else {
                let deadline = deadline_after(clock.now(), deletion.delay);
                deletion.remove_after = Some(deadline);
                namespace.deletion = Some(deletion);
                let read = namespace.revision;
                namespace = match self.namespaces.replace(namespace, read).await {
                    Ok(saved) => saved,
                    Err(error) if conflicts(&error) => continue,
                    Err(error) => return Err(error),
                };
                deadline
            };
            // Not counted from before the reclaim. `default` can have been removed,
            // registered and deleted again meanwhile, and without a deadline its
            // two records can be equal in every field: its ID is fixed, and its
            // revisions begin at one again. Counted also if the deadline is over,
            // because 0.9.1 sets one without waiting for the other nodes.
            let noticed = tokio::time::Instant::now() + NAMESPACE_NOTICED_AFTER;
            let waits = async {
                tokeira_runtime::deadline::sleep_until(clock, remove_after).await;
                tokio::time::sleep_until(noticed).await;
            };
            if stopping.run_until_cancelled(waits).await.is_none() {
                return Ok(());
            }
            waited_for = Some(namespace);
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
/// (`service/worker/deletenamespace/activities.go:171-205 @ v1.32.0`).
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

/// The refusal of a deletion before which the endpoints couldn't be read. The cause is
/// in the log, as with v1.32.0, whose workflow tries for five minutes before it gives up
/// (`service/worker/deletenamespace/activities.go:117-121`,
/// `service/worker/deletenamespace/workflow.go:57-61 @ v1.32.0`). Here the caller hears
/// at once whether another try can help.
fn unlisted_endpoints(error: NexusEndpointStoreError, namespace: &ResolvedNamespace) -> EdgeError {
    tracing::error!(
        namespace = %namespace.name,
        namespace_id = %namespace.namespace_id.0,
        ?error,
        "a namespace isn't deleted, because the Nexus endpoints can't be read"
    );
    if let NexusEndpointStoreError::Store(cause) = error {
        match EdgeError::from(cause) {
            EdgeError::Internal(_) => {}
            classified => return classified,
        }
    }
    EdgeError::Internal(format!(
        "unable to list Nexus endpoints for namespace {}",
        namespace.name
    ))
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
    /// (`common/searchattribute/sadefs/constants.go @ v1.32.0`). The default is a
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
    /// Nodes of both releases read the attribute registry until an upgrade is
    /// finished, and the one before can't take a removal.
    shared_forms: SharedFormsHandle,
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
            shared_forms: SharedFormsHandle::new(SharedForms::Current),
        }
    }

    /// Follow the process's answer about an upgrade. Without it the service
    /// takes the store for one that no earlier release shares, so a node that
    /// serves a durable store always gives its own.
    pub fn with_shared_forms(mut self, shared_forms: SharedFormsHandle) -> Self {
        self.shared_forms = shared_forms;
        self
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

    /// Mark, rename, and asynchronously reclaim a namespace, in v1.32.0's order:
    /// refuse the system namespace, refuse a namespace a Nexus endpoint targets,
    /// mark it deleted whatever its state, rename it unless it already carries
    /// its deleted suffix, then start the reclaim with the request's delay
    /// (`service/worker/deletenamespace/workflow.go:82-197`;
    /// `service/worker/deletenamespace/activities.go:99-205 @ v1.32.0`).
    ///
    /// Resolve persistence directly and conditionally replace the read revision,
    /// retaining the ID (`service/worker/deletenamespace/activities.go:143-163,
    /// 207-219 @ v1.32.0`).
    ///
    /// A namespace an update marked deleted is renamed like any other. A delete
    /// repeated while a reclaim is in progress replaces that deletion: the new
    /// delay applies and the removal deadline is computed afresh, as the reclaim
    /// workflow is started under terminate-if-running
    /// (`service/worker/deletenamespace/workflow.go:63-70, 170-188 @ v1.32.0`).
    ///
    /// The response waits for mark-and-rename but not execution reclaim, matching
    /// `DeleteNamespaceWorkflow` starting `ReclaimResourcesWorkflow` and returning
    /// after the child starts (`service/worker/deletenamespace/workflow.go @ v1.32.0`).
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

        // v1.32.0's `frontend.allowDeleteNamespaceIfNexusEndpointTarget` lifts
        // this refusal and defaults to false; Tokeira pins the default
        // (`service/worker/deletenamespace/activities.go:106-134`;
        // `common/dynamicconfig/constants.go:1025-1029 @ v1.32.0`).
        if let Some(endpoints) = &self.nexus_endpoints
            && let Some(endpoint) = endpoints
                .endpoint_targeting_namespace(&namespace_id.0.to_string())
                .await
                .map_err(|error| unlisted_endpoints(error, &namespace))?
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
        let stopping = self.interceptors.stopping();
        self.interceptors.spawn_request(async move {
            config
                .finish_deletion(namespace_id, clock.as_ref(), &stopping)
                .await;
        });

        Ok(DeleteNamespaceResponse {
            deleted_namespace: response_name,
        })
    }

    /// Resume durable deletion intents only for stacks running background work.
    /// Only a record with a deletion in progress is resumed: a namespace that an
    /// update marked deleted has none and keeps its runs
    /// (`service/frontend/namespace_handler.go:472-478 @ v1.32.0`).
    /// Each record supplies its immutable ID, delay and committed removal deadline,
    /// replacing the durable workflow/timer in
    /// `service/worker/deletenamespace/reclaimresources/workflow.go:157-200 @ v1.32.0`.
    /// Cancellation stops this node; another node or restart can finish the record.
    /// It doesn't wait for a read that the store is still to answer. It does wait for
    /// a write, so when this returns, nothing of the deletions is under way any more.
    pub async fn resume_namespace_deletions(&self, cancel: CancellationToken) -> EdgeResult<()> {
        let config = self.namespace_deletion()?.clone();
        let records = loop {
            // This service holds the whole engine. An engine that its host has
            // dropped would keep its memory, and go on using the store, for as
            // long as the store takes to answer. Nothing is lost with a read.
            let listed = tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                listed = config.namespaces.list_all() => listed,
            };
            match listed {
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
            let stopping = cancel.clone();
            tasks.spawn(async move {
                config
                    .finish_deletion(namespace.namespace_id, clock.as_ref(), &stopping)
                    .await;
            });
        }
        // Each ends by itself at the cancellation. Dropping the set would cut
        // off a write.
        while let Some(result) = tasks.join_next().await {
            result.map_err(|error| {
                EdgeError::Internal(format!("namespace deletion task failed: {error}"))
            })?;
        }
        Ok(())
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
        // 0.9.1 keeps an attribute in memory after its row is gone, and then
        // can't publish a run that carries it until another node takes over the
        // run's partition. A name that no attribute has removes nothing, so it
        // succeeds as always (`removeSearchAttributesSQL`,
        // service/frontend/operator_handler.go:443-463 @ v1.32.0). One read
        // answers for every name: the list holds just what an operator added.
        if let Err(not_finished) = self.shared_forms.require_current() {
            let registered = self.api.list_search_attributes(Some(namespace)).await?;
            return if registered.iter().any(|attr| unique.contains(&attr.name)) {
                Err(not_finished.into())
            } else {
                Ok(())
            };
        }
        let names = unique.into_iter().collect::<Vec<_>>();
        self.api
            .remove_search_attributes(namespace, namespace_id, &names)
            .await
            .map_err(EdgeError::from)
    }

    // === Nexus endpoint admin (global resources; authz-gated like every other
    // operator RPC). All five require cluster Admin in v1.32.0, including Get/List.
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

    /// The rename follows v1.32.0's loop: at each prefix length the already
    /// suffixed test comes first, then the collision lookup
    /// (`service/worker/deletenamespace/activities.go:171-205 @ v1.32.0`).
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

        /// Explicit request presence always wins over the v1.32.0 zero default.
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
