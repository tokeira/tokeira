//! Per-stack observations of the namespace registry and operator catalog.
//!
//! Async entry may park, but injected faults remain unsupported at these
//! observation boundaries. Backend errors pass through unchanged. The engine's
//! operator adapter can call an independently hooked visibility store; both entries
//! keep the caller's task identity. No wrapper acquires a backend lock at entry.

use crate::{
    namespace_cache::{NamespaceCache, ResolvedNamespace},
    operator_service::{ClusterInfo, OperatorApi, SearchAttributeDefinition},
};
use anyhow::Result;
use async_trait::async_trait;
use std::sync::Arc;
use tokeira_storage::{
    NamespaceRepository, StoredNamespace,
    test_hooks::{
        ResourceKey, StoreAccess, StoreHook, WriteDomain,
        repository::{HookedRepository, applied},
    },
};
use tokeira_types::NamespaceId;

/// Observation-only adapter for namespace and operator handles. All methods are
/// asynchronous; none permits an injected persistence failure.
#[derive(Debug)]
pub struct HookedControlPlane<S: ?Sized> {
    inner: Arc<S>,
    boundary: HookedRepository<()>,
}
impl<S: ?Sized> HookedControlPlane<S> {
    /// Share the stack's existing store and hook without changing ownership.
    pub fn new(inner: Arc<S>, hook: Arc<dyn StoreHook>) -> Self {
        Self {
            inner,
            boundary: HookedRepository::new((), hook),
        }
    }
}
fn named(domain: &str, key: impl Into<String>) -> ResourceKey {
    ResourceKey::Named {
        domain: domain.into(),
        key: key.into(),
    }
}
#[async_trait]
impl<S: NamespaceCache + ?Sized> NamespaceCache for HookedControlPlane<S> {
    async fn cached(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "cached",
            StoreAccess::Read,
            vec![named("namespace-name", name)],
        )?;
        self.boundary
            .observe(call, self.inner.cached(name), applied)
            .await
    }
    async fn cached_by_id(&self, id: &str) -> Result<Option<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "cached_by_id",
            StoreAccess::Read,
            vec![named("namespace-id", id)],
        )?;
        self.boundary
            .observe(call, self.inner.cached_by_id(id), applied)
            .await
    }
    async fn load(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "load",
            StoreAccess::Read,
            vec![named("namespace-name", name)],
        )?;
        self.boundary
            .observe(call, self.inner.load(name), applied)
            .await
    }
    async fn load_by_id(&self, id: &str) -> Result<Option<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "load_by_id",
            StoreAccess::Read,
            vec![named("namespace-id", id)],
        )?;
        self.boundary
            .observe(call, self.inner.load_by_id(id), applied)
            .await
    }
    async fn create(&self, namespace: ResolvedNamespace) -> Result<()> {
        let call = self.boundary.call(
            "NamespaceCache",
            "create",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("namespace-name", &namespace.name)],
        )?;
        self.boundary
            .observe(call, self.inner.create(namespace), applied)
            .await
    }
    async fn replace(
        &self,
        namespace: ResolvedNamespace,
        revision: u64,
    ) -> Result<ResolvedNamespace> {
        let call = self.boundary.call(
            "NamespaceCache",
            "replace",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("namespace-name", &namespace.name)],
        )?;
        self.boundary
            .observe(call, self.inner.replace(namespace, revision), applied)
            .await
    }
    async fn get(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "get",
            StoreAccess::Read,
            vec![named("namespace-name", name)],
        )?;
        self.boundary
            .observe(call, self.inner.get(name), applied)
            .await
    }
    async fn get_by_id(&self, namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "get_by_id",
            StoreAccess::Read,
            vec![named("namespace-id", namespace_id)],
        )?;
        self.boundary
            .observe(call, self.inner.get_by_id(namespace_id), applied)
            .await
    }
    async fn list_all(&self) -> Result<Vec<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "list_all",
            StoreAccess::Read,
            vec![named("namespaces", "all")],
        )?;
        self.boundary
            .observe(call, self.inner.list_all(), applied)
            .await
    }
    async fn insert(&self, ns: ResolvedNamespace) -> Result<()> {
        let call = self.boundary.call(
            "NamespaceCache",
            "insert",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("namespace-name", &ns.name)],
        )?;
        self.boundary
            .observe(call, self.inner.insert(ns), applied)
            .await
    }
    async fn replace_name(&self, current_name: &str, namespace: ResolvedNamespace) -> Result<()> {
        let call = self.boundary.call(
            "NamespaceCache",
            "replace_name",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                named("namespace-name", current_name),
                named("namespace-name", &namespace.name),
            ],
        )?;
        self.boundary
            .observe(
                call,
                self.inner.replace_name(current_name, namespace),
                applied,
            )
            .await
    }
    async fn remove_unchanged(&self, namespace: &ResolvedNamespace) -> Result<()> {
        let call = self.boundary.call(
            "NamespaceCache",
            "remove_unchanged",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("namespace-id", namespace.namespace_id.0.to_string())],
        )?;
        self.boundary
            .observe(call, self.inner.remove_unchanged(namespace), applied)
            .await
    }
    async fn remove(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        let call = self.boundary.call(
            "NamespaceCache",
            "remove",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("namespace-name", name)],
        )?;
        self.boundary
            .observe(call, self.inner.remove(name), applied)
            .await
    }
}
#[async_trait]
impl<S: OperatorApi + ?Sized> OperatorApi for HookedControlPlane<S> {
    async fn cluster_info(&self) -> Result<ClusterInfo> {
        let call = self.boundary.call(
            "OperatorApi",
            "cluster_info",
            StoreAccess::Read,
            vec![named("cluster", "info")],
        )?;
        self.boundary
            .observe(call, self.inner.cluster_info(), applied)
            .await
    }
    async fn list_search_attributes(
        &self,
        namespace: Option<&str>,
    ) -> Result<Vec<SearchAttributeDefinition>> {
        let call = self.boundary.call(
            "OperatorApi",
            "list_search_attributes",
            StoreAccess::Read,
            vec![named("search-attribute-catalog", namespace.unwrap_or("*"))],
        )?;
        self.boundary
            .observe(call, self.inner.list_search_attributes(namespace), applied)
            .await
    }
    async fn upsert_search_attribute(
        &self,
        namespace: &str,
        attr: SearchAttributeDefinition,
    ) -> Result<()> {
        let call = self.boundary.call(
            "OperatorApi",
            "upsert_search_attribute",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                named("namespace-name", namespace),
                named("search-attribute", &attr.name),
            ],
        )?;
        self.boundary
            .observe(
                call,
                self.inner.upsert_search_attribute(namespace, attr),
                applied,
            )
            .await
    }
    async fn has_custom_attribute(
        &self,
        namespace: &str,
        namespace_id: NamespaceId,
        name: &str,
    ) -> Result<bool> {
        let call = self.boundary.call(
            "OperatorApi",
            "has_custom_attribute",
            StoreAccess::Read,
            vec![
                ResourceKey::Namespace(namespace_id),
                named("search-attribute", name),
            ],
        )?;
        self.boundary
            .observe(
                call,
                self.inner
                    .has_custom_attribute(namespace, namespace_id, name),
                applied,
            )
            .await
    }
    async fn remove_search_attributes(
        &self,
        namespace: &str,
        namespace_id: NamespaceId,
        names: &[String],
    ) -> Result<()> {
        let mut keys = vec![
            ResourceKey::Namespace(namespace_id),
            named("namespace-name", namespace),
        ];
        keys.extend(names.iter().map(|name| named("search-attribute", name)));
        let call = self.boundary.call(
            "OperatorApi",
            "remove_search_attributes",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            keys,
        )?;
        self.boundary
            .observe(
                call,
                self.inner
                    .remove_search_attributes(namespace, namespace_id, names),
                applied,
            )
            .await
    }
    async fn seed_predefined_search_attributes(
        &self,
        namespace_id: tokeira_types::NamespaceId,
    ) -> Result<()> {
        let call = self.boundary.call(
            "OperatorApi",
            "seed_predefined_search_attributes",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("namespace-id", namespace_id.0.to_string())],
        )?;
        self.boundary
            .observe(
                call,
                self.inner.seed_predefined_search_attributes(namespace_id),
                applied,
            )
            .await
    }
}

#[async_trait]
impl<S: NamespaceRepository + ?Sized> NamespaceRepository for HookedControlPlane<S> {
    async fn create_namespace(&self, record: StoredNamespace) -> Result<StoredNamespace> {
        let call = self.boundary.call(
            "NamespaceRepository",
            "create_namespace",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                named("namespace-name", &record.name),
                named("namespace-id", record.namespace_id.0.to_string()),
            ],
        )?;
        self.boundary
            .observe(call, self.inner.create_namespace(record), applied)
            .await
    }
    async fn load_namespace(&self, name: &str) -> Result<Option<StoredNamespace>> {
        let call = self.boundary.call(
            "NamespaceRepository",
            "load_namespace",
            StoreAccess::Read,
            vec![named("namespace-name", name)],
        )?;
        self.boundary
            .observe(call, self.inner.load_namespace(name), applied)
            .await
    }
    async fn load_namespace_by_id(&self, id: NamespaceId) -> Result<Option<StoredNamespace>> {
        let call = self.boundary.call(
            "NamespaceRepository",
            "load_namespace_by_id",
            StoreAccess::Read,
            vec![named("namespace-id", id.0.to_string())],
        )?;
        self.boundary
            .observe(call, self.inner.load_namespace_by_id(id), applied)
            .await
    }
    async fn list_namespaces(&self) -> Result<Vec<StoredNamespace>> {
        let call = self.boundary.call(
            "NamespaceRepository",
            "list_namespaces",
            StoreAccess::Read,
            vec![named("namespaces", "all")],
        )?;
        self.boundary
            .observe(call, self.inner.list_namespaces(), applied)
            .await
    }
    async fn replace_namespace(
        &self,
        record: StoredNamespace,
        expected_revision: u64,
    ) -> Result<StoredNamespace> {
        let call = self.boundary.call(
            "NamespaceRepository",
            "replace_namespace",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![
                named("namespace-name", &record.name),
                named("namespace-id", record.namespace_id.0.to_string()),
            ],
        )?;
        self.boundary
            .observe(
                call,
                self.inner.replace_namespace(record, expected_revision),
                applied,
            )
            .await
    }
    async fn delete_namespace(&self, record: &StoredNamespace) -> Result<bool> {
        let call = self.boundary.call(
            "NamespaceRepository",
            "delete_namespace",
            StoreAccess::Write(vec![WriteDomain::ControlPlane]),
            vec![named("namespace-id", record.namespace_id.0.to_string())],
        )?;
        self.boundary
            .observe(call, self.inner.delete_namespace(record), applied)
            .await
    }
}

#[cfg(test)]
mod tests;
