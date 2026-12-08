//! Atomic namespace metadata mutations under the store's shared lock.

use anyhow::Result;
use async_trait::async_trait;
use tokeira_types::NamespaceId;

use crate::{InMemoryStore, NamespaceRepository, NamespaceWriteError, StoredNamespace};

#[async_trait]
impl NamespaceRepository for InMemoryStore {
    async fn create_namespace(&self, mut record: StoredNamespace) -> Result<StoredNamespace> {
        let mut store = self.inner.lock().await;
        if store.namespaces.values().any(|ns| ns.name == record.name) {
            return Err(NamespaceWriteError::NameExists(record.name).into());
        }
        if store.namespaces.contains_key(&record.namespace_id) {
            return Err(NamespaceWriteError::IdExists(record.namespace_id).into());
        }
        record.revision = 1;
        store.namespaces.insert(record.namespace_id, record.clone());
        Ok(record)
    }

    async fn load_namespace(&self, name: &str) -> Result<Option<StoredNamespace>> {
        Ok(self
            .inner
            .lock()
            .await
            .namespaces
            .values()
            .find(|ns| ns.name == name)
            .cloned())
    }

    async fn load_namespace_by_id(&self, id: NamespaceId) -> Result<Option<StoredNamespace>> {
        Ok(self.inner.lock().await.namespaces.get(&id).cloned())
    }

    async fn list_namespaces(&self) -> Result<Vec<StoredNamespace>> {
        let mut records: Vec<_> = self
            .inner
            .lock()
            .await
            .namespaces
            .values()
            .cloned()
            .collect();
        records.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(records)
    }

    async fn replace_namespace(
        &self,
        mut record: StoredNamespace,
        expected_revision: u64,
    ) -> Result<StoredNamespace> {
        let mut store = self.inner.lock().await;
        if store
            .namespaces
            .get(&record.namespace_id)
            .map(|ns| ns.revision)
            != Some(expected_revision)
        {
            return Err(NamespaceWriteError::Conflict.into());
        }
        if store
            .namespaces
            .values()
            .any(|ns| ns.name == record.name && ns.namespace_id != record.namespace_id)
        {
            return Err(NamespaceWriteError::NameExists(record.name).into());
        }
        record.revision = expected_revision
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("namespace revision overflow"))?;
        store.namespaces.insert(record.namespace_id, record.clone());
        Ok(record)
    }

    async fn delete_namespace(&self, id: NamespaceId) -> Result<bool> {
        Ok(self.inner.lock().await.namespaces.remove(&id).is_some())
    }
}
