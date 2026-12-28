//! Edge namespace registry used for admission and namespace metadata responses.
//!
//! Weak Describe reads only this node's view. Ordinary admission may fill
//! a miss, while strong Describe reads persistence directly
//! (service/frontend/namespace_handler.go:325-365 @ v1.32.0).

use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

use anyhow::{Result, anyhow};
use async_trait::async_trait;
use tokeira_runtime::{
    WorkerComputeCatalogError, WorkerComputeNamespace, WorkerComputeNamespaceCatalog,
};
pub use tokeira_storage::{NamespaceDeletion, NamespaceState};
use tokeira_storage::{NamespaceWriteError, StoredNamespace};
use tokeira_types::NamespaceId;
use tokio::sync::RwLock;

mod repository;
pub use repository::*;

/// Workflow-execution retention of the namespaces Tokeira creates itself, in
/// seconds (24h): the bootstrap `default` namespace and other pre-seeded records.
/// A `RegisterNamespace` request has no default and must name its retention
/// (`service/frontend/namespace_handler.go:115-120 @ v1.32.0`).
pub const DEFAULT_NAMESPACE_RETENTION_SECONDS: i64 = 24 * 60 * 60;

/// Namespace names use the default ID limit in bytes, including names
/// decoded from Nexus URLs (service/frontend/fx.go:676-684,
/// common/dynamicconfig/constants.go:494-496 and
/// common/rpc/interceptor/namespace_validator.go:131-137 @ v1.32.0).
pub const MAX_NAMESPACE_NAME_LENGTH: usize = 1000;

/// Shortest retention a request may set on a local namespace:
/// `system.namespaceMinRetentionLocal`
/// (`common/dynamicconfig/constants.go:218-222 @ v1.32.0`).
pub const MIN_NAMESPACE_RETENTION_LOCAL: time::Duration = time::Duration::hours(1);

/// Shortest retention a request may set on a global namespace:
/// `system.namespaceMinRetentionGlobal`
/// (`common/dynamicconfig/constants.go:213-217 @ v1.32.0`).
pub const MIN_NAMESPACE_RETENTION_GLOBAL: time::Duration = time::Duration::hours(24);

/// Namespace metadata resolved at the edge.
///
/// The runtime should not need to rediscover obvious namespace facts such as
/// "does this namespace exist?" or "has it been deleted?". Rejecting those cases
/// early saves work and keeps authz decisions namespace-aware.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ResolvedNamespace {
    pub name: String,
    /// Caller-supplied description, retained verbatim on registration and replaced
    /// only by non-empty updates (`service/frontend/namespace_handler.go:189-196,
    /// 456-459 @ v1.32.0`).
    pub description: String,
    /// Caller-supplied owner email, retained without validation and replaced only by
    /// non-empty updates (`service/frontend/namespace_handler.go:189-196, 460-463
    /// @ v1.32.0`).
    pub owner_email: String,
    /// Caller metadata, retained on registration and merged by key on updates;
    /// omitted keys are never removed (`service/frontend/namespace_handler.go:189-196,
    /// 464-468, 977-987 @ v1.32.0`).
    pub data: BTreeMap<String, String>,
    /// Immutable ID from the namespace record, allocated at registration
    /// (`service/frontend/namespace_handler.go:190 @ v1.32.0`).
    pub namespace_id: NamespaceId,
    /// Repository revision used for conditional management writes.
    pub revision: u64,
    pub is_global: bool,
    pub visibility_enabled: bool,
    /// Lifecycle state. `UpdateNamespace` and `DeprecateNamespace` change only
    /// this (`service/frontend/namespace_handler.go:472-478, 657-701 @ v1.32.0`).
    pub state: NamespaceState,
    /// The `DeleteNamespace` in progress, if any. Only `DeleteNamespace` sets it,
    /// and only a record that has it is reclaimed: the delay is the request's
    /// (`service/worker/deletenamespace/workflow.go:170-188 @ v1.32.0`), and the
    /// removal deadline is set once with a revision check after reclaim, so
    /// recovery retains it rather than restarting the delay
    /// (`service/worker/deletenamespace/reclaimresources/workflow.go:175-200 @ v1.32.0`).
    pub deletion: Option<NamespaceDeletion>,

    /// Workflow-execution retention period for this namespace, echoed on
    /// `DescribeNamespace`/`ListNamespaces`. Set by a `RegisterNamespace` or
    /// `UpdateNamespace` request; records Tokeira creates itself carry
    /// [`DEFAULT_NAMESPACE_RETENTION_SECONDS`].
    pub retention: time::Duration,
}

impl Default for ResolvedNamespace {
    fn default() -> Self {
        Self {
            namespace_id: tokeira_types::DEFAULT_NAMESPACE_ID,
            ..Self::active("default")
        }
    }
}

impl ResolvedNamespace {
    /// Construct metadata with a fresh registration ID. Bootstrap uses `Default`
    /// to preserve the established default namespace identity.
    pub fn active(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            description: String::new(),
            owner_email: String::new(),
            data: BTreeMap::new(),
            namespace_id: NamespaceId::new(),
            revision: 0,
            is_global: false,
            visibility_enabled: true,
            state: NamespaceState::Registered,
            deletion: None,
            retention: time::Duration::seconds(DEFAULT_NAMESPACE_RETENTION_SECONDS),
        }
    }

    /// Whether the namespace is in the `DELETED` state, by an update or a delete.
    #[must_use]
    pub fn is_deleted(&self) -> bool {
        self.state == NamespaceState::Deleted
    }
}

/// Namespace admission registry and direct management access.
///
/// Ordinary management reads go directly to persistence. A weak Describe
/// consults only the admission view and never fetches a miss
/// (service/frontend/namespace_handler.go:325-335,350-365 @ v1.32.0).
#[async_trait]
pub trait NamespaceCache: Send + Sync + 'static {
    /// A weak read must never populate the registry. A cache without a
    /// local snapshot knows no names.
    async fn cached(&self, _name: &str) -> Result<Option<ResolvedNamespace>> {
        Ok(None)
    }

    /// Consult only the local ID index, including deletion tombstones.
    async fn cached_by_id(&self, _namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        Ok(None)
    }

    /// Read persistence by name without consulting the admission cache.
    async fn load(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        self.get(name).await
    }

    /// Read persistence by ID without consulting the admission cache.
    async fn load_by_id(&self, namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        self.get_by_id(namespace_id).await
    }

    /// Create atomically and publish the committed record to this node.
    async fn create(&self, namespace: ResolvedNamespace) -> Result<()> {
        let _ = namespace;
        Err(anyhow!("namespace creation is not supported"))
    }

    /// Replace only at the read revision and publish after commit.
    async fn replace(
        &self,
        namespace: ResolvedNamespace,
        expected_revision: u64,
    ) -> Result<ResolvedNamespace> {
        let _ = (namespace, expected_revision);
        Err(anyhow!(
            "conditional namespace replacement is not supported"
        ))
    }

    /// Resolve a namespace by its current name.
    async fn get(&self, name: &str) -> Result<Option<ResolvedNamespace>>;

    /// Resolve a namespace by stable ID, including a deleted-name tombstone.
    ///
    /// Test registries may scan their records; production uses its ID index.
    async fn get_by_id(&self, namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        Ok(self
            .list_all()
            .await?
            .into_iter()
            .find(|namespace| namespace.namespace_id.0.to_string() == namespace_id))
    }

    /// Read every record from persistence, including deleted-name tombstones.
    async fn list_all(&self) -> Result<Vec<ResolvedNamespace>>;

    /// Insert or replace a namespace record under its current name.
    async fn insert(&self, ns: ResolvedNamespace) -> Result<()>;

    /// Atomically replace `current_name` with `namespace` under its new name.
    ///
    /// Namespace deletion depends on removing the live name and publishing the
    /// deleted-name tombstone as one registry mutation; a default error keeps test
    /// doubles source-compatible without pretending they support that guarantee.
    async fn replace_name(&self, current_name: &str, namespace: ResolvedNamespace) -> Result<()> {
        let _ = (current_name, namespace);
        Err(anyhow!("atomic namespace rename is not supported"))
    }

    /// Remove `namespace` after its reclaim, only while it is stored exactly as the
    /// caller read it. A missing record is already done, and a later registration that
    /// reuses the name is another record.
    ///
    /// # Errors
    ///
    /// [`NamespaceWriteError::Conflict`] when the record under this ID is another one:
    /// its deletion was repeated, or `default` was registered again under its fixed ID.
    async fn remove_unchanged(&self, namespace: &ResolvedNamespace) -> Result<()> {
        let _ = namespace;
        Err(anyhow!("conditional namespace removal is not supported"))
    }

    /// Remove and return a namespace record by its current name.
    async fn remove(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        let _ = name;
        Err(anyhow!("namespace removal is not supported"))
    }
}

/// Simple in-memory cache useful for tests and local bring-up.
///
/// A real deployment will usually back this by runtime/storage metadata and
/// refresh it opportunistically. The edge does not need to know *how* refresh
/// happens; it only needs a namespace lookup abstraction.
#[derive(Debug, Default)]
pub struct InMemoryNamespaceCache {
    inner: Arc<RwLock<HashMap<String, ResolvedNamespace>>>,
}

/// Runtime-facing active-namespace catalog over the edge namespace authority.
///
/// The controller receives only stable IDs and public names. Deleted tombstones and
/// edge-specific retention/visibility metadata never cross this boundary.
#[derive(Clone)]
pub struct WorkerComputeNamespaceCatalogAdapter {
    namespaces: Arc<dyn NamespaceCache>,
}

impl std::fmt::Debug for WorkerComputeNamespaceCatalogAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerComputeNamespaceCatalogAdapter")
            .finish_non_exhaustive()
    }
}

impl WorkerComputeNamespaceCatalogAdapter {
    /// Construct an adapter over the namespace cache shared by the edge.
    #[must_use]
    pub fn new(namespaces: Arc<dyn NamespaceCache>) -> Self {
        Self { namespaces }
    }
}

#[async_trait]
impl WorkerComputeNamespaceCatalog for WorkerComputeNamespaceCatalogAdapter {
    async fn list_active(&self) -> Result<Vec<WorkerComputeNamespace>, WorkerComputeCatalogError> {
        let mut namespaces = self
            .namespaces
            .list_all()
            .await
            .map_err(worker_compute_catalog_error)?
            .into_iter()
            .filter(|namespace| !namespace.is_deleted())
            .map(|namespace| {
                Ok(WorkerComputeNamespace {
                    namespace_id: namespace.namespace_id,
                    name: namespace.name,
                })
            })
            .collect::<Result<Vec<_>, WorkerComputeCatalogError>>()?;
        namespaces.sort_by(|left, right| {
            left.namespace_id
                .0
                .as_bytes()
                .cmp(right.namespace_id.0.as_bytes())
        });
        Ok(namespaces)
    }

    async fn name_for_id(
        &self,
        namespace_id: NamespaceId,
    ) -> Result<Option<String>, WorkerComputeCatalogError> {
        Ok(self
            .namespaces
            .get_by_id(&namespace_id.0.to_string())
            .await
            .map_err(worker_compute_catalog_error)?
            .filter(|namespace| !namespace.is_deleted())
            .map(|namespace| namespace.name))
    }
}

fn worker_compute_catalog_error(error: anyhow::Error) -> WorkerComputeCatalogError {
    WorkerComputeCatalogError {
        message: error.to_string(),
    }
}

impl InMemoryNamespaceCache {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl NamespaceCache for InMemoryNamespaceCache {
    async fn cached(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        self.get(name).await
    }

    async fn cached_by_id(&self, namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        self.get_by_id(namespace_id).await
    }

    async fn create(&self, mut namespace: ResolvedNamespace) -> Result<()> {
        let mut inner = self.inner.write().await;
        if inner.contains_key(&namespace.name) {
            return Err(NamespaceWriteError::NameExists(namespace.name).into());
        }
        let id = namespace.to_stored()?.namespace_id;
        if inner
            .values()
            .any(|ns| ns.to_stored().is_ok_and(|record| record.namespace_id == id))
        {
            return Err(NamespaceWriteError::IdExists(id).into());
        }
        namespace.revision = 1;
        inner.insert(namespace.name.clone(), namespace);
        Ok(())
    }

    async fn replace(
        &self,
        mut namespace: ResolvedNamespace,
        expected_revision: u64,
    ) -> Result<ResolvedNamespace> {
        let mut inner = self.inner.write().await;
        let id = namespace.to_stored()?.namespace_id;
        let old_name = inner
            .values()
            .find(|ns| ns.to_stored().is_ok_and(|record| record.namespace_id == id))
            .filter(|ns| ns.revision == expected_revision)
            .map(|ns| ns.name.clone())
            .ok_or(NamespaceWriteError::Conflict)?;
        if old_name != namespace.name && inner.contains_key(&namespace.name) {
            return Err(NamespaceWriteError::NameExists(namespace.name).into());
        }
        namespace.revision = expected_revision
            .checked_add(1)
            .ok_or_else(|| anyhow!("namespace revision overflow"))?;
        inner.remove(&old_name);
        inner.insert(namespace.name.clone(), namespace.clone());
        Ok(namespace)
    }

    async fn get(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        Ok(self.inner.read().await.get(name).cloned())
    }

    async fn list_all(&self) -> Result<Vec<ResolvedNamespace>> {
        Ok(self.inner.read().await.values().cloned().collect())
    }

    async fn insert(&self, ns: ResolvedNamespace) -> Result<()> {
        self.inner.write().await.insert(ns.name.clone(), ns);
        Ok(())
    }

    async fn replace_name(&self, current_name: &str, namespace: ResolvedNamespace) -> Result<()> {
        let mut inner = self.inner.write().await;
        inner.remove(current_name);
        inner.insert(namespace.name.clone(), namespace);
        Ok(())
    }

    async fn remove_unchanged(&self, namespace: &ResolvedNamespace) -> Result<()> {
        let mut inner = self.inner.write().await;
        let stored = inner
            .values()
            .find(|stored| stored.namespace_id == namespace.namespace_id);
        if stored.is_some_and(|stored| stored != namespace) {
            return Err(NamespaceWriteError::Conflict.into());
        }
        inner.retain(|_, stored| stored.namespace_id != namespace.namespace_id);
        Ok(())
    }

    async fn remove(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        Ok(self.inner.write().await.remove(name))
    }
}

impl ResolvedNamespace {
    fn to_stored(&self) -> Result<StoredNamespace> {
        Ok(StoredNamespace {
            namespace_id: self.namespace_id,
            name: self.name.clone(),
            description: self.description.clone(),
            owner_email: self.owner_email.clone(),
            data: self.data.clone(),
            is_global: self.is_global,
            visibility_enabled: self.visibility_enabled,
            state: self.state,
            deletion: self.deletion,
            retention: self.retention,
            revision: self.revision,
        })
    }
}

impl From<StoredNamespace> for ResolvedNamespace {
    fn from(record: StoredNamespace) -> Self {
        Self {
            namespace_id: record.namespace_id,
            name: record.name,
            description: record.description,
            owner_email: record.owner_email,
            data: record.data,
            is_global: record.is_global,
            visibility_enabled: record.visibility_enabled,
            state: record.state,
            deletion: record.deletion,
            retention: record.retention,
            revision: record.revision,
        }
    }
}

#[cfg(test)]
mod worker_compute_tests {
    use super::*;

    #[tokio::test]
    async fn worker_compute_catalog_lists_only_active_namespaces_in_id_order() {
        let cache = Arc::new(InMemoryNamespaceCache::new());
        let second = NamespaceId::new();
        let first = NamespaceId::new();
        for namespace in [
            ResolvedNamespace {
                name: "second".to_owned(),
                namespace_id: second,
                ..ResolvedNamespace::active("second")
            },
            ResolvedNamespace {
                name: "first".to_owned(),
                namespace_id: first,
                ..ResolvedNamespace::active("first")
            },
            ResolvedNamespace {
                name: "deleted".to_owned(),
                namespace_id: NamespaceId::new(),
                state: NamespaceState::Deleted,
                ..ResolvedNamespace::active("deleted")
            },
        ] {
            cache.insert(namespace).await.expect("namespace insert");
        }
        let catalog = WorkerComputeNamespaceCatalogAdapter::new(cache);
        let listed = catalog.list_active().await.expect("active namespaces");
        assert_eq!(listed.len(), 2);
        assert!(
            listed.windows(2).all(|pair| {
                pair[0].namespace_id.0.as_bytes() < pair[1].namespace_id.0.as_bytes()
            })
        );
        assert_eq!(
            catalog.name_for_id(first).await.expect("namespace lookup"),
            Some("first".to_owned())
        );
    }
}
