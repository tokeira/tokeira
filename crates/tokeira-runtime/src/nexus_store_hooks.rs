//! Nexus endpoint boundary for a fixture's hook, shared by dispatch and
//! administration.
//!
//! Each call of the store can be parked or can fail as the DSQL store fails.
//! Refusals keep their type, so a caller can't tell the wrapped store from the
//! one inside.

use crate::nexus::{
    NexusEndpointPage, NexusEndpointRecord, NexusEndpointSpec, NexusEndpointStore,
    NexusEndpointStoreError,
};
use async_trait::async_trait;
use std::{future::Future, sync::Arc};
use time::OffsetDateTime;
use tokeira_storage::test_hooks::{
    ResourceKey, StoreAccess, StoreHook, WriteDomain,
    repository::{HookedRepository, applied, backend_fault},
};

/// Per-stack adapter around all endpoint operations.
#[derive(Debug)]
pub struct HookedNexusEndpoints<S: ?Sized> {
    inner: Arc<S>,
    boundary: HookedRepository<()>,
}
impl<S: ?Sized> HookedNexusEndpoints<S> {
    /// Retain the existing store and hook; no ambient registration is consulted.
    pub fn new(inner: Arc<S>, hook: Arc<dyn StoreHook>) -> Self {
        Self {
            inner,
            boundary: HookedRepository::new((), hook),
        }
    }
    async fn observed<T>(
        &self,
        method: &'static str,
        access: StoreAccess,
        resources: Vec<ResourceKey>,
        operation: impl Future<Output = Result<T, NexusEndpointStoreError>>,
    ) -> Result<T, NexusEndpointStoreError> {
        let call = self
            .boundary
            .call("NexusEndpointStore", method, access, resources)?;
        self.boundary
            .invoke(
                call,
                async { operation.await.map_err(anyhow::Error::from) },
                applied,
                backend_fault,
            )
            .await
            .map_err(|error| {
                error
                    .downcast()
                    .unwrap_or_else(NexusEndpointStoreError::Store)
            })
    }
}
fn named(domain: &str, key: impl Into<String>) -> ResourceKey {
    ResourceKey::Named {
        domain: domain.into(),
        key: key.into(),
    }
}
fn write() -> StoreAccess {
    StoreAccess::Write(vec![WriteDomain::ControlPlane])
}
#[async_trait]
impl<S: NexusEndpointStore + ?Sized> NexusEndpointStore for HookedNexusEndpoints<S> {
    async fn create(
        &self,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let resources = vec![named("nexus-endpoint-name", &spec.name)];
        self.observed(
            "create",
            write(),
            resources,
            self.inner.create(spec, now_unix_nanos),
        )
        .await
    }
    async fn get(&self, id: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        self.observed(
            "get",
            StoreAccess::Read,
            vec![named("nexus-endpoint-id", id)],
            self.inner.get(id),
        )
        .await
    }
    async fn update(
        &self,
        id: &str,
        expected_version: i64,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let resources = vec![
            named("nexus-endpoint-id", id),
            named("nexus-endpoint-name", &spec.name),
        ];
        self.observed(
            "update",
            write(),
            resources,
            self.inner
                .update(id, expected_version, spec, now_unix_nanos),
        )
        .await
    }
    async fn delete(&self, id: &str) -> Result<(), NexusEndpointStoreError> {
        self.observed(
            "delete",
            write(),
            vec![named("nexus-endpoint-id", id)],
            self.inner.delete(id),
        )
        .await
    }
    async fn list(
        &self,
        start_after_id: Option<&str>,
        page_size: usize,
    ) -> Result<NexusEndpointPage, NexusEndpointStoreError> {
        self.observed(
            "list",
            StoreAccess::Read,
            vec![named("nexus-endpoints", "all")],
            self.inner.list(start_after_id, page_size),
        )
        .await
    }
    async fn find_by_name(
        &self,
        name: &str,
    ) -> Result<Option<NexusEndpointRecord>, NexusEndpointStoreError> {
        self.observed(
            "find_by_name",
            StoreAccess::Read,
            vec![named("nexus-endpoint-name", name)],
            self.inner.find_by_name(name),
        )
        .await
    }
    async fn complete_since(&self) -> Result<Option<OffsetDateTime>, NexusEndpointStoreError> {
        self.observed(
            "complete_since",
            StoreAccess::Read,
            vec![named("nexus-endpoints", "all")],
            self.inner.complete_since(),
        )
        .await
    }
}
#[cfg(test)]
mod tests;
