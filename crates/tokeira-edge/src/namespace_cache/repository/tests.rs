//! Admission staleness is bounded; management reads always observe persistence.

use super::*;
use crate::{namespace_cache::NamespaceState, store_hooks::HookedControlPlane};
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokeira_runtime::test_clock::TestClock;
use tokeira_storage::{
    InMemoryStore,
    test_hooks::{StoreCall, StoreCompletion, StoreDecision, StoreHook, TaskIdentity, TaskKey},
};

#[derive(Debug, Default)]
struct Observations(Mutex<Vec<String>>);

#[async_trait]
impl StoreHook for Observations {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        self.0.lock().unwrap().push(call.method.to_owned());
        StoreDecision::Apply
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}

#[tokio::test(start_paused = true)]
async fn repository_calls_include_readthrough_and_negative_cache_expires() -> Result<()> {
    let repository = Arc::new(InMemoryStore::default());
    let observed = Arc::new(Observations::default());
    let cache = RepositoryBackedNamespaceCache::new(Arc::new(HookedControlPlane::new(
        repository.clone(),
        observed.clone(),
    )))
    .with_clock(Arc::new(TestClock::new()));
    TaskIdentity::new(TaskKey::root("namespace-requests"))
        .scope(async {
            cache.hydrate().await?;
            let namespace = ResolvedNamespace::active("created-remotely");
            let stored = namespace.to_stored()?;
            let id = stored.namespace_id.0.to_string();
            assert!(cache.cached(&namespace.name).await?.is_none());
            assert!(cache.cached_by_id(&id).await?.is_none());
            assert!(cache.get(&namespace.name).await?.is_none());
            assert!(cache.get_by_id(&id).await?.is_none());
            repository.create_namespace(stored).await?;
            assert!(cache.get(&namespace.name).await?.is_none());
            assert!(cache.get_by_id(&id).await?.is_none());
            assert!(cache.load(&namespace.name).await?.is_some());
            assert!(cache.load_by_id(&id).await?.is_some());
            assert_eq!(cache.list_all().await?.len(), 1);
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(cache.get_by_id(&id).await?.is_some());
            assert!(cache.get(&namespace.name).await?.is_some());
            assert!(cache.cached(&namespace.name).await?.is_some());
            assert!(cache.cached_by_id(&id).await?.is_some());
            let calls = observed.0.lock().unwrap().clone();
            assert_eq!(
                calls,
                [
                    "list_namespaces",
                    "load_namespace",
                    "load_namespace_by_id",
                    "load_namespace",
                    "load_namespace_by_id",
                    "list_namespaces",
                    "load_namespace_by_id"
                ]
            );
            Ok(())
        })
        .await
}

#[tokio::test]
async fn repository_cache_refreshes_updates_renames_and_removals() -> Result<()> {
    let repository = Arc::new(InMemoryStore::default());
    let first = RepositoryBackedNamespaceCache::new(repository.clone());
    let second = RepositoryBackedNamespaceCache::new(repository.clone());
    first.hydrate().await?;
    second.hydrate().await?;
    first.create(ResolvedNamespace::active("shared")).await?;
    let old = second.get("shared").await?.unwrap();
    let mut updated = first.load("shared").await?.unwrap();
    updated.description = "new description".into();
    let updated = first.replace(updated, 1).await?;
    assert_eq!(first.get("shared").await?, Some(updated.clone()));
    assert_eq!(second.load("shared").await?, Some(updated.clone()));
    assert_eq!(second.get("shared").await?, Some(old));
    second.refresh_once().await?;
    assert_eq!(second.get("shared").await?, Some(updated.clone()));
    let mut renamed = updated;
    renamed.name = "shared-deleted".into();
    renamed.state = NamespaceState::Deleted;
    let renamed = first.replace(renamed, 2).await?;
    second.refresh_once().await?;
    assert!(second.get("shared").await?.is_none());
    assert_eq!(
        second
            .get_by_id(&renamed.namespace_id.0.to_string())
            .await?,
        Some(renamed.clone())
    );
    assert_eq!(second.list_all().await?, vec![renamed]);
    first.remove("shared-deleted").await?;
    second.refresh_once().await?;
    assert!(second.get("shared-deleted").await?.is_none());
    Ok(())
}

#[tokio::test]
async fn default_creation_never_overwrites_an_existing_record() -> Result<()> {
    let repository = Arc::new(InMemoryStore::default());
    let first = RepositoryBackedNamespaceCache::new(repository.clone());
    let second = RepositoryBackedNamespaceCache::new(repository.clone());
    let original = ResolvedNamespace {
        description: "keep this".into(),
        state: NamespaceState::Deleted,
        ..ResolvedNamespace::default()
    };
    first.ensure_namespace(original).await?;
    let expected = first.load("default").await?;
    second
        .ensure_namespace(ResolvedNamespace::default())
        .await?;
    second.hydrate().await?;
    assert_eq!(second.get("default").await?, expected);
    assert_eq!(repository.list_namespaces().await?.len(), 1);
    assert_eq!(expected.unwrap().revision, 1);
    Ok(())
}

#[derive(Debug)]
struct ReloadRepository {
    inner: InMemoryStore,
    fail: AtomicBool,
    captured: tokio::sync::Notify,
    resume: tokio::sync::Notify,
    pause: AtomicBool,
}

#[async_trait]
impl NamespaceRepository for ReloadRepository {
    async fn create_namespace(&self, record: StoredNamespace) -> Result<StoredNamespace> {
        self.inner.create_namespace(record).await
    }
    async fn load_namespace(&self, name: &str) -> Result<Option<StoredNamespace>> {
        self.inner.load_namespace(name).await
    }
    async fn load_namespace_by_id(&self, id: NamespaceId) -> Result<Option<StoredNamespace>> {
        self.inner.load_namespace_by_id(id).await
    }
    async fn replace_namespace(
        &self,
        record: StoredNamespace,
        revision: u64,
    ) -> Result<StoredNamespace> {
        self.inner.replace_namespace(record, revision).await
    }
    async fn delete_namespace(&self, record: &StoredNamespace) -> Result<bool> {
        self.inner.delete_namespace(record).await
    }
    async fn list_namespaces(&self) -> Result<Vec<StoredNamespace>> {
        anyhow::ensure!(
            !self.fail.load(Ordering::SeqCst),
            "namespace repository unavailable"
        );
        let snapshot = self.inner.list_namespaces().await?;
        if self.pause.swap(false, Ordering::SeqCst) {
            self.captured.notify_one();
            self.resume.notified().await;
        }
        Ok(snapshot)
    }
}

#[tokio::test]
async fn failed_hydration_is_reported_and_stale_refresh_cannot_erase_local_write() -> Result<()> {
    let repository = Arc::new(ReloadRepository {
        inner: InMemoryStore::default(),
        fail: AtomicBool::new(true),
        captured: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
        pause: AtomicBool::new(false),
    });
    let cache = Arc::new(RepositoryBackedNamespaceCache::new(repository.clone()));
    assert!(cache.hydrate().await.is_err());
    repository.fail.store(false, Ordering::SeqCst);
    cache.hydrate().await?;
    repository.pause.store(true, Ordering::SeqCst);
    let refresh = tokio::spawn({
        let cache = cache.clone();
        async move { cache.refresh_once().await }
    });
    repository.captured.notified().await;
    cache
        .create(ResolvedNamespace::active("during-reload"))
        .await?;
    repository.resume.notify_one();
    refresh.await??;
    assert!(
        cache
            .snapshot
            .read()
            .await
            .by_name
            .contains_key("during-reload")
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn a_parked_refresh_gives_way_to_cancellation_and_keeps_the_view() -> Result<()> {
    let repository = Arc::new(ReloadRepository {
        inner: InMemoryStore::default(),
        fail: AtomicBool::new(false),
        captured: tokio::sync::Notify::new(),
        resume: tokio::sync::Notify::new(),
        pause: AtomicBool::new(false),
    });
    let cache = Arc::new(RepositoryBackedNamespaceCache::new(repository.clone()));
    cache.hydrate().await?;
    cache.create(ResolvedNamespace::active("kept")).await?;
    repository.pause.store(true, Ordering::SeqCst);
    let cancel = CancellationToken::new();
    let refresh = cache.clone().spawn_refresh(cancel.clone());
    repository.captured.notified().await;
    cancel.cancel();
    tokio::time::timeout(Duration::from_secs(10), refresh)
        .await
        .expect("the parked listing gives way to cancellation")?;
    assert!(cache.snapshot.read().await.by_name.contains_key("kept"));
    Ok(())
}
