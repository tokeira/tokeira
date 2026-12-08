//! Observation-only Nexus endpoint boundary, shared by dispatch and administration.
//!
//! The production store is synchronous and in memory. Its calls are indivisible
//! observations: no before callback, parking or injected faults. Typed store
//! refusals are preserved, and missing task identity is a fixture panic.

use crate::nexus::{
    NexusEndpointConfig, NexusEndpointPage, NexusEndpointRecord, NexusEndpointSpec,
    NexusEndpointStore, NexusEndpointStoreError,
};
use std::sync::Arc;
use tokeira_storage::test_hooks::{
    ResourceKey, StoreAccess, StoreCompletion, StoreHook, StoreOutcome, WriteDomain,
    repository::{HookedRepository, applied, completion},
};

/// Per-stack adapter preserving all seven synchronous endpoint operations.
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
}
fn named(domain: &str, key: impl Into<String>) -> ResourceKey {
    ResourceKey::Named {
        domain: domain.into(),
        key: key.into(),
    }
}
fn result<T>(value: &Result<T, NexusEndpointStoreError>) -> StoreCompletion {
    match value {
        Ok(_) => completion(StoreOutcome::Applied),
        Err(error) => {
            let mut result = completion(match error {
                NexusEndpointStoreError::VersionMismatch { .. } => StoreOutcome::Conflict,
                NexusEndpointStoreError::DuplicateName(_) => StoreOutcome::Duplicate,
                NexusEndpointStoreError::NotFound(_)
                | NexusEndpointStoreError::PageTokenNotFound => StoreOutcome::Refused,
            });
            result.returned_error = Some(error.to_string());
            result
        }
    }
}
impl<S: NexusEndpointStore + ?Sized> NexusEndpointStore for HookedNexusEndpoints<S> {
    fn create(
        &self,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let call = self
            .boundary
            .call(
                "NexusEndpointStore",
                "create",
                StoreAccess::Write(vec![WriteDomain::ControlPlane]),
                vec![named("nexus-endpoint-name", &spec.name)],
            )
            .expect("Nexus endpoint observation requires a task scope");
        self.boundary
            .synchronous_with(call, || self.inner.create(spec, now_unix_nanos), result)
    }
    fn get(&self, id: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let call = self
            .boundary
            .call(
                "NexusEndpointStore",
                "get",
                StoreAccess::Read,
                vec![named("nexus-endpoint-id", id)],
            )
            .expect("Nexus endpoint observation requires a task scope");
        self.boundary
            .synchronous_with(call, || self.inner.get(id), result)
    }
    fn update(
        &self,
        id: &str,
        expected_version: i64,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let call = self
            .boundary
            .call(
                "NexusEndpointStore",
                "update",
                StoreAccess::Write(vec![WriteDomain::ControlPlane]),
                vec![
                    named("nexus-endpoint-id", id),
                    named("nexus-endpoint-name", &spec.name),
                ],
            )
            .expect("Nexus endpoint observation requires a task scope");
        self.boundary.synchronous_with(
            call,
            || {
                self.inner
                    .update(id, expected_version, spec, now_unix_nanos)
            },
            result,
        )
    }
    fn delete(&self, id: &str) -> Result<(), NexusEndpointStoreError> {
        let call = self
            .boundary
            .call(
                "NexusEndpointStore",
                "delete",
                StoreAccess::Write(vec![WriteDomain::ControlPlane]),
                vec![named("nexus-endpoint-id", id)],
            )
            .expect("Nexus endpoint observation requires a task scope");
        self.boundary
            .synchronous_with(call, || self.inner.delete(id), result)
    }
    fn list(
        &self,
        start_after_id: Option<&str>,
        page_size: usize,
    ) -> Result<NexusEndpointPage, NexusEndpointStoreError> {
        let call = self
            .boundary
            .call(
                "NexusEndpointStore",
                "list",
                StoreAccess::Read,
                vec![named("nexus-endpoints", "all")],
            )
            .expect("Nexus endpoint observation requires a task scope");
        self.boundary
            .synchronous_with(call, || self.inner.list(start_after_id, page_size), result)
    }
    fn find_by_name(&self, name: &str) -> Option<NexusEndpointRecord> {
        let call = self
            .boundary
            .call(
                "NexusEndpointStore",
                "find_by_name",
                StoreAccess::Read,
                vec![named("nexus-endpoint-name", name)],
            )
            .expect("Nexus endpoint observation requires a task scope");
        self.boundary
            .synchronous_with(call, || self.inner.find_by_name(name), applied)
    }
    fn resolve_by_name(&self, name: &str) -> Option<NexusEndpointConfig> {
        let call = self
            .boundary
            .call(
                "NexusEndpointStore",
                "resolve_by_name",
                StoreAccess::Read,
                vec![named("nexus-endpoint-name", name)],
            )
            .expect("Nexus endpoint observation requires a task scope");
        self.boundary
            .synchronous_with(call, || self.inner.resolve_by_name(name), applied)
    }
}
#[cfg(test)]
mod tests;
