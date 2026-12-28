//! Repository-backed admission view. No cache lock crosses a persistence await:
//! test hooks may park that await while another request mutates the registry.

use std::{collections::HashMap, sync::Arc, time::Duration};

use anyhow::Result;
use async_trait::async_trait;
use tokeira_clock::{Clock, system_clock};
use tokeira_storage::{NamespaceRepository, NamespaceWriteError, StoredNamespace};
use tokeira_types::NamespaceId;
use tokio::sync::RwLock;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::{NamespaceCache, ResolvedNamespace};

/// Registry refresh cadence (`system.namespaceCacheRefreshInterval`,
/// `common/dynamicconfig/constants.go:234-238 @ v1.32.0`).
pub const NAMESPACE_REFRESH_INTERVAL: Duration = Duration::from_secs(2);
/// Negative read-through lifetime (`common/namespace/nsregistry/registry.go:55,
/// 750-816,848-878 @ v1.32.0`).
pub const NAMESPACE_MISS_TTL: time::Duration = time::Duration::seconds(1);

#[derive(Default)]
struct Snapshot {
    generation: u64,
    by_id: HashMap<NamespaceId, StoredNamespace>,
    by_name: HashMap<String, NamespaceId>,
    missing_names: HashMap<String, time::OffsetDateTime>,
    missing_ids: HashMap<NamespaceId, time::OffsetDateTime>,
}

impl Snapshot {
    fn publish(&mut self, record: StoredNamespace) {
        if self
            .by_id
            .get(&record.namespace_id)
            .is_some_and(|old| old.revision > record.revision)
        {
            return;
        }
        if let Some(old) = self.by_id.remove(&record.namespace_id) {
            self.by_name.remove(&old.name);
        }
        // A remote delete/re-register may reuse a name with a new ID. Keep the
        // two indexes consistent even before the next complete reload.
        if let Some(old_id) = self
            .by_name
            .insert(record.name.clone(), record.namespace_id)
            && old_id != record.namespace_id
        {
            self.by_id.remove(&old_id);
        }
        self.missing_names.remove(&record.name);
        self.missing_ids.remove(&record.namespace_id);
        self.by_id.insert(record.namespace_id, record);
        self.generation = self.generation.wrapping_add(1);
    }
}

/// Per-node namespace cache backed by durable metadata.
///
/// Call [`Self::hydrate`] before serving; failure is a startup failure
/// (`common/namespace/nsregistry/registry.go:236-240,558-569 @ v1.32.0`).
/// Management methods bypass this view, while name/ID misses read persistence
/// and cache success or a one-second miss. Local writes publish immediately.
pub struct RepositoryBackedNamespaceCache {
    repository: Arc<dyn NamespaceRepository>,
    snapshot: RwLock<Snapshot>,
    clock: Arc<dyn Clock>,
}

impl std::fmt::Debug for RepositoryBackedNamespaceCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RepositoryBackedNamespaceCache")
            .finish_non_exhaustive()
    }
}

impl RepositoryBackedNamespaceCache {
    /// Create an empty view; construction alone never pretends hydration succeeded.
    pub fn new(repository: Arc<dyn NamespaceRepository>) -> Self {
        Self {
            repository,
            snapshot: RwLock::new(Snapshot::default()),
            clock: system_clock(),
        }
    }

    /// Use the node's clock for negative-cache expiry, including manual stacks.
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.clock = clock;
        self
    }

    /// Load all records, including deleted tombstones, before admission begins.
    pub async fn hydrate(&self) -> Result<()> {
        self.refresh_once().await
    }

    /// Reload a complete snapshot. A concurrent local publication invalidates the
    /// reload instead of letting an older enumeration erase a committed write.
    pub async fn refresh_once(&self) -> Result<()> {
        let generation = self.snapshot.read().await.generation;
        let records = self.repository.list_namespaces().await?;
        let mut snapshot = self.snapshot.write().await;
        if snapshot.generation != generation {
            return Ok(());
        }
        let mut next = Snapshot {
            generation: generation.wrapping_add(1),
            ..Snapshot::default()
        };
        for record in records {
            next.by_name
                .insert(record.name.clone(), record.namespace_id);
            next.by_id.insert(record.namespace_id, record);
        }
        *snapshot = next;
        Ok(())
    }

    /// Start periodic reloads; manual stacks deliberately never call this.
    /// Failed reloads retain the last successful view and retry on the next tick.
    #[must_use]
    pub fn spawn_refresh(
        self: Arc<Self>,
        cancel: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(NAMESPACE_REFRESH_INTERVAL);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            interval.tick().await;
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = interval.tick() => {
                        // A listing given up leaves the view as it was, so a
                        // slow store never holds a stopping server here.
                        if let Some(Err(error)) =
                            cancel.run_until_cancelled(self.refresh_once()).await
                        {
                            tracing::warn!(%error, "namespace registry refresh failed");
                        }
                    }
                }
            }
        })
    }

    /// Seed only if the name is absent; concurrent startups preserve the winner.
    pub async fn ensure_namespace(&self, namespace: ResolvedNamespace) -> Result<()> {
        if self.load(&namespace.name).await?.is_some() {
            return Ok(());
        }
        match self.create(namespace.clone()).await {
            Ok(()) => Ok(()),
            Err(error)
                if error.downcast_ref::<NamespaceWriteError>().is_some()
                    && self.load(&namespace.name).await?.is_some() =>
            {
                Ok(())
            }
            Err(error) => Err(error),
        }
    }
}

#[async_trait]
impl NamespaceCache for RepositoryBackedNamespaceCache {
    async fn cached(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        // A rename publishes both indexes together. Hold the same read
        // guard through both lookups so the returned name is the one checked.
        let snapshot = self.snapshot.read().await;
        Ok(snapshot
            .by_name
            .get(name)
            .and_then(|id| snapshot.by_id.get(id))
            .cloned()
            .map(Into::into))
    }

    async fn cached_by_id(&self, namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        let Ok(id) = Uuid::parse_str(namespace_id) else {
            return Ok(None);
        };
        Ok(self
            .snapshot
            .read()
            .await
            .by_id
            .get(&NamespaceId(id))
            .cloned()
            .map(Into::into))
    }

    async fn get(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        let generation = {
            let snapshot = self.snapshot.read().await;
            if let Some(record) = snapshot
                .by_name
                .get(name)
                .and_then(|id| snapshot.by_id.get(id))
            {
                return Ok(Some(record.clone().into()));
            }
            if snapshot
                .missing_names
                .get(name)
                .is_some_and(|expiry| *expiry > self.clock.now())
            {
                return Ok(None);
            }
            snapshot.generation
        };
        let record = self.repository.load_namespace(name).await?;
        let mut snapshot = self.snapshot.write().await;
        if snapshot.generation == generation {
            if let Some(record) = &record {
                snapshot.publish(record.clone());
            } else {
                snapshot
                    .missing_names
                    .retain(|_, expiry| *expiry > self.clock.now());
                snapshot
                    .missing_names
                    .insert(name.to_owned(), self.clock.now() + NAMESPACE_MISS_TTL);
            }
        }
        Ok(record.map(Into::into))
    }

    async fn get_by_id(&self, namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        let Ok(uuid) = Uuid::parse_str(namespace_id) else {
            return Ok(None);
        };
        let id = NamespaceId(uuid);
        let generation = {
            let snapshot = self.snapshot.read().await;
            if let Some(record) = snapshot.by_id.get(&id) {
                return Ok(Some(record.clone().into()));
            }
            if snapshot
                .missing_ids
                .get(&id)
                .is_some_and(|expiry| *expiry > self.clock.now())
            {
                return Ok(None);
            }
            snapshot.generation
        };
        let record = self.repository.load_namespace_by_id(id).await?;
        let mut snapshot = self.snapshot.write().await;
        if snapshot.generation == generation {
            if let Some(record) = &record {
                snapshot.publish(record.clone());
            } else {
                snapshot
                    .missing_ids
                    .retain(|_, expiry| *expiry > self.clock.now());
                snapshot
                    .missing_ids
                    .insert(id, self.clock.now() + NAMESPACE_MISS_TTL);
            }
        }
        Ok(record.map(Into::into))
    }

    async fn load(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        Ok(self.repository.load_namespace(name).await?.map(Into::into))
    }

    async fn load_by_id(&self, namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        let Ok(id) = Uuid::parse_str(namespace_id) else {
            return Ok(None);
        };
        Ok(self
            .repository
            .load_namespace_by_id(NamespaceId(id))
            .await?
            .map(Into::into))
    }

    async fn list_all(&self) -> Result<Vec<ResolvedNamespace>> {
        Ok(self
            .repository
            .list_namespaces()
            .await?
            .into_iter()
            .map(Into::into)
            .collect())
    }

    async fn create(&self, namespace: ResolvedNamespace) -> Result<()> {
        let record = self
            .repository
            .create_namespace(namespace.to_stored()?)
            .await?;
        self.snapshot.write().await.publish(record);
        Ok(())
    }

    async fn replace(
        &self,
        namespace: ResolvedNamespace,
        expected_revision: u64,
    ) -> Result<ResolvedNamespace> {
        let record = self
            .repository
            .replace_namespace(namespace.to_stored()?, expected_revision)
            .await?;
        self.snapshot.write().await.publish(record.clone());
        Ok(record.into())
    }

    async fn insert(&self, namespace: ResolvedNamespace) -> Result<()> {
        self.create(namespace).await
    }

    async fn remove_unchanged(&self, namespace: &ResolvedNamespace) -> Result<()> {
        let namespace_id = namespace.namespace_id;
        self.repository
            .delete_namespace(&namespace.to_stored()?)
            .await?;
        let mut snapshot = self.snapshot.write().await;
        if let Some(record) = snapshot.by_id.remove(&namespace_id)
            && snapshot.by_name.get(&record.name) == Some(&namespace_id)
        {
            snapshot.by_name.remove(&record.name);
        }
        snapshot.generation = snapshot.generation.wrapping_add(1);
        Ok(())
    }

    async fn remove(&self, name: &str) -> Result<Option<ResolvedNamespace>> {
        let Some(record) = self.repository.load_namespace(name).await? else {
            return Ok(None);
        };
        self.repository.delete_namespace(&record).await?;
        let mut snapshot = self.snapshot.write().await;
        snapshot.by_id.remove(&record.namespace_id);
        snapshot.by_name.remove(name);
        snapshot.generation = snapshot.generation.wrapping_add(1);
        Ok(Some(record.into()))
    }
}

#[cfg(test)]
mod tests;
