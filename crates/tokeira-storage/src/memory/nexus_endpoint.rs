//! Nexus endpoints under the store's shared lock.

use async_trait::async_trait;
use time::OffsetDateTime;
use uuid::Uuid;

use super::StoreState;
use crate::{
    InMemoryStore, NexusEndpointPage, NexusEndpointRecord, NexusEndpointSpec, NexusEndpointStore,
    NexusEndpointStoreError, nexus_endpoint::page_start,
};

/// The row's key, or that no row can have this ID.
fn key(id: &str) -> Result<Uuid, NexusEndpointStoreError> {
    Uuid::parse_str(id).map_err(|_| NexusEndpointStoreError::NotFound(id.to_owned()))
}

impl StoreState {
    /// Put back an endpoint of a snapshot, or say that its name or its ID is
    /// already there.
    pub(super) fn restore_nexus_endpoint(&mut self, record: NexusEndpointRecord) -> bool {
        let Ok(id) = Uuid::parse_str(&record.id) else {
            return false;
        };
        if self.has_nexus_endpoint_named(&record.spec.name) {
            return false;
        }
        self.nexus_endpoints.insert(id, record).is_none()
    }

    fn has_nexus_endpoint_named(&self, name: &str) -> bool {
        self.nexus_endpoints
            .values()
            .any(|stored| stored.spec.name == name)
    }
}

#[async_trait]
impl NexusEndpointStore for InMemoryStore {
    async fn create(
        &self,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let mut store = self.inner.lock().await;
        if store.has_nexus_endpoint_named(&spec.name) {
            return Err(NexusEndpointStoreError::DuplicateName(spec.name));
        }
        let id = self.identities.next_uuid();
        let record = NexusEndpointRecord::created(id, spec, now_unix_nanos);
        store.nexus_endpoints.insert(id, record.clone());
        Ok(record)
    }

    async fn get(&self, id: &str) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        self.inner
            .lock()
            .await
            .nexus_endpoints
            .get(&key(id)?)
            .cloned()
            .ok_or_else(|| NexusEndpointStoreError::NotFound(id.to_owned()))
    }

    async fn update(
        &self,
        id: &str,
        expected_version: i64,
        spec: NexusEndpointSpec,
        now_unix_nanos: i64,
    ) -> Result<NexusEndpointRecord, NexusEndpointStoreError> {
        let mut store = self.inner.lock().await;
        let row = key(id)?;
        let previous = store
            .nexus_endpoints
            .get(&row)
            .ok_or_else(|| NexusEndpointStoreError::NotFound(id.to_owned()))?;
        if expected_version != previous.version {
            return Err(NexusEndpointStoreError::VersionMismatch {
                received: expected_version,
                expected: previous.version,
            });
        }
        if spec.name != previous.spec.name && store.has_nexus_endpoint_named(&spec.name) {
            return Err(NexusEndpointStoreError::DuplicateName(spec.name));
        }
        let updated = NexusEndpointRecord {
            id: previous.id.clone(),
            version: previous.version + 1,
            spec,
            created_time_unix_nanos: previous.created_time_unix_nanos,
            last_modified_time_unix_nanos: now_unix_nanos,
        };
        store.nexus_endpoints.insert(row, updated.clone());
        Ok(updated)
    }

    async fn delete(&self, id: &str) -> Result<(), NexusEndpointStoreError> {
        self.inner
            .lock()
            .await
            .nexus_endpoints
            .remove(&key(id)?)
            .map(drop)
            .ok_or_else(|| NexusEndpointStoreError::NotFound(id.to_owned()))
    }

    async fn list(
        &self,
        start_after_id: Option<&str>,
        page_size: usize,
    ) -> Result<NexusEndpointPage, NexusEndpointStoreError> {
        use std::ops::Bound::{Excluded, Unbounded};

        let start = page_start(start_after_id)?.map_or(Unbounded, Excluded);
        let store = self.inner.lock().await;
        let entries = store
            .nexus_endpoints
            .range((start, Unbounded))
            .take(page_size)
            .map(|(_, record)| record.clone())
            .collect();
        Ok(NexusEndpointPage::new(entries, page_size))
    }

    async fn find_by_name(
        &self,
        name: &str,
    ) -> Result<Option<NexusEndpointRecord>, NexusEndpointStoreError> {
        Ok(self
            .inner
            .lock()
            .await
            .nexus_endpoints
            .values()
            .find(|record| record.spec.name == name)
            .cloned())
    }

    async fn complete_since(&self) -> Result<Option<OffsetDateTime>, NexusEndpointStoreError> {
        Ok(self.inner.lock().await.upgrade.first_finish())
    }
}
