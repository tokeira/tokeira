//! Atomic namespace metadata mutations under the store's shared lock.

use anyhow::Result;
use async_trait::async_trait;
use tokeira_types::NamespaceId;

use crate::{
    InMemoryStore, NamespaceRepository, NamespaceWriteError, SharedForms, StoredNamespace,
    namespace::{decode_namespace_document, encode_namespace_for},
};

/// One namespace as DSQL's row holds it: the encoded document, and the record
/// that it reads as.
///
/// The document is kept so that this store refuses the same writes as DSQL, and
/// loses the same things, while an upgrade runs.
#[derive(Clone)]
pub(super) struct NamespaceRow {
    pub(super) record: StoredNamespace,
    document: Vec<u8>,
}

impl NamespaceRow {
    /// A row in this release's document version.
    pub(super) fn current(record: StoredNamespace) -> Result<Self> {
        Self::encode(SharedForms::Current, &record, None)
    }

    fn encode(forms: SharedForms, record: &StoredNamespace, stored: Option<&Self>) -> Result<Self> {
        let stored = stored.map(|row| row.document.as_slice());
        Self::read(encode_namespace_for(forms, record, stored)?)
    }

    fn read(document: Vec<u8>) -> Result<Self> {
        Ok(Self {
            record: decode_namespace_document(&document)?,
            document,
        })
    }
}

#[cfg(any(test, feature = "test-support"))]
impl InMemoryStore {
    /// The stored documents in name order, for a test that reads them as a node
    /// of another release would.
    pub async fn namespace_documents(&self) -> Vec<Vec<u8>> {
        let store = self.inner.lock().await;
        let mut rows: Vec<_> = store.namespaces.values().collect();
        rows.sort_by(|a, b| a.record.name.cmp(&b.record.name));
        rows.into_iter().map(|row| row.document.clone()).collect()
    }

    /// Store `document` as another node wrote it, over the namespace's own.
    ///
    /// # Errors
    ///
    /// When this release can't read the document.
    pub async fn put_namespace_document(&self, document: Vec<u8>) -> Result<()> {
        let row = NamespaceRow::read(document)?;
        let mut store = self.inner.lock().await;
        store.namespaces.insert(row.record.namespace_id, row);
        Ok(())
    }
}

#[async_trait]
impl NamespaceRepository for InMemoryStore {
    async fn create_namespace(&self, mut record: StoredNamespace) -> Result<StoredNamespace> {
        let mut store = self.inner.lock().await;
        record.revision = 1;
        let row = NamespaceRow::encode(self.shared_forms.get(), &record, None)?;
        if store
            .namespaces
            .values()
            .any(|ns| ns.record.name == record.name)
        {
            return Err(NamespaceWriteError::NameExists(record.name).into());
        }
        if store.namespaces.contains_key(&record.namespace_id) {
            return Err(NamespaceWriteError::IdExists(record.namespace_id).into());
        }
        store.namespaces.insert(record.namespace_id, row);
        Ok(record)
    }

    async fn load_namespace(&self, name: &str) -> Result<Option<StoredNamespace>> {
        Ok(self
            .inner
            .lock()
            .await
            .namespaces
            .values()
            .find(|ns| ns.record.name == name)
            .map(|ns| ns.record.clone()))
    }

    async fn load_namespace_by_id(&self, id: NamespaceId) -> Result<Option<StoredNamespace>> {
        Ok(self
            .inner
            .lock()
            .await
            .namespaces
            .get(&id)
            .map(|ns| ns.record.clone()))
    }

    async fn list_namespaces(&self) -> Result<Vec<StoredNamespace>> {
        let mut records: Vec<_> = self
            .inner
            .lock()
            .await
            .namespaces
            .values()
            .map(|ns| ns.record.clone())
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
        let stored = store
            .namespaces
            .get(&record.namespace_id)
            .filter(|ns| ns.record.revision == expected_revision)
            .ok_or(NamespaceWriteError::Conflict)?;
        record.revision = expected_revision
            .checked_add(1)
            .ok_or_else(|| anyhow::anyhow!("namespace revision overflow"))?;
        let row = NamespaceRow::encode(self.shared_forms.get(), &record, Some(stored))?;
        if store.namespaces.values().any(|ns| {
            ns.record.name == record.name && ns.record.namespace_id != record.namespace_id
        }) {
            return Err(NamespaceWriteError::NameExists(record.name).into());
        }
        store.namespaces.insert(record.namespace_id, row);
        Ok(record)
    }

    async fn delete_namespace(&self, record: &StoredNamespace) -> Result<bool> {
        let mut store = self.inner.lock().await;
        match store.namespaces.get(&record.namespace_id) {
            None => return Ok(false),
            Some(stored) if stored.record != *record => {
                return Err(NamespaceWriteError::Conflict.into());
            }
            Some(_) => {}
        }
        store.namespaces.remove(&record.namespace_id);
        Ok(true)
    }
}
