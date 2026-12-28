//! Fault refusal must happen before even a read enters an in-memory catalog.
use super::*;
use crate::{namespace_cache::InMemoryNamespaceCache, operator_service::InMemoryOperatorApi};
use std::{future::Future, sync::Mutex};
use tokeira_storage::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreOutcome, TaskIdentity, TaskKey,
    repository::StoreHookError,
};
#[derive(Debug)]
struct FaultHook {
    fault: StoreFault,
    completions: Mutex<Vec<StoreCompletion>>,
}
#[async_trait]
impl StoreHook for FaultHook {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        StoreDecision::Fault(self.fault)
    }
    fn after(&self, _: &StoreCall, result: &StoreCompletion) {
        self.completions.lock().unwrap().push(result.clone());
    }
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {
        panic!("async control-plane method")
    }
}
async fn scoped<T>(future: impl Future<Output = T>) -> T {
    TaskIdentity::new(TaskKey::root("control-plane"))
        .scope(future)
        .await
}
#[derive(Debug)]
struct Untouched;
#[async_trait]
impl NamespaceCache for Untouched {
    async fn get(&self, _name: &str) -> Result<Option<ResolvedNamespace>> {
        panic!("backend must not be touched")
    }
    async fn get_by_id(&self, _namespace_id: &str) -> Result<Option<ResolvedNamespace>> {
        panic!("backend must not be touched")
    }
    async fn list_all(&self) -> Result<Vec<ResolvedNamespace>> {
        panic!("backend must not be touched")
    }
    async fn insert(&self, _ns: ResolvedNamespace) -> Result<()> {
        panic!("backend must not be touched")
    }
    async fn replace_name(&self, _current_name: &str, _namespace: ResolvedNamespace) -> Result<()> {
        panic!("backend must not be touched")
    }
    async fn remove(&self, _name: &str) -> Result<Option<ResolvedNamespace>> {
        panic!("backend must not be touched")
    }
}
#[async_trait]
impl OperatorApi for Untouched {
    async fn cluster_info(&self) -> Result<ClusterInfo> {
        panic!("backend must not be touched")
    }
    async fn list_search_attributes(
        &self,
        _namespace: Option<&str>,
    ) -> Result<Vec<SearchAttributeDefinition>> {
        panic!("backend must not be touched")
    }
    async fn upsert_search_attribute(
        &self,
        _namespace: &str,
        _attr: SearchAttributeDefinition,
    ) -> Result<()> {
        panic!("backend must not be touched")
    }
    async fn has_custom_attribute(
        &self,
        _: &str,
        _: tokeira_types::NamespaceId,
        _: &str,
    ) -> Result<bool> {
        unreachable!()
    }
    async fn remove_search_attributes(
        &self,
        _: &str,
        _: tokeira_types::NamespaceId,
        _: &[String],
    ) -> Result<()> {
        panic!("backend must not be touched")
    }
    async fn seed_predefined_search_attributes(
        &self,
        _namespace_id: tokeira_types::NamespaceId,
    ) -> Result<()> {
        panic!("backend must not be touched")
    }
}

#[tokio::test]
async fn all_catalog_methods_refuse_every_fault_before_access() {
    for fault in [
        StoreFault::SerializationConflict,
        StoreFault::TimeoutBeforeApply,
        StoreFault::AmbiguousAfterApply,
    ] {
        let hook = Arc::new(FaultHook {
            fault,
            completions: Mutex::default(),
        });
        let store = HookedControlPlane::new(Arc::new(Untouched), hook.clone());
        scoped(async {
            let errors = [
                store.cached("ns").await.unwrap_err(),
                store.cached_by_id("id").await.unwrap_err(),
                store.get("ns").await.unwrap_err(),
                store.get_by_id("id").await.unwrap_err(),
                store.list_all().await.unwrap_err(),
                store
                    .insert(ResolvedNamespace::active("ns"))
                    .await
                    .unwrap_err(),
                store
                    .replace_name("ns", ResolvedNamespace::active("new"))
                    .await
                    .unwrap_err(),
                store.remove("ns").await.unwrap_err(),
                store.cluster_info().await.unwrap_err(),
                store.list_search_attributes(None).await.unwrap_err(),
                store
                    .upsert_search_attribute(
                        "ns",
                        SearchAttributeDefinition {
                            name: "Custom".into(),
                            attr_type: "Keyword".into(),
                        },
                    )
                    .await
                    .unwrap_err(),
                store
                    .has_custom_attribute("ns", tokeira_types::DEFAULT_NAMESPACE_ID, "Custom")
                    .await
                    .unwrap_err(),
                store
                    .remove_search_attributes(
                        "ns",
                        tokeira_types::DEFAULT_NAMESPACE_ID,
                        &["Custom".into()],
                    )
                    .await
                    .unwrap_err(),
                store
                    .seed_predefined_search_attributes(tokeira_types::DEFAULT_NAMESPACE_ID)
                    .await
                    .unwrap_err(),
            ];
            assert!(errors.iter().all(|error| error.is::<StoreHookError>()));
        })
        .await;
        let results = hook.completions.lock().unwrap();
        assert_eq!(results.len(), 14);
        assert!(
            results
                .iter()
                .all(|result| result.outcome == StoreOutcome::Refused
                    && result.fault.is_none()
                    && result.applied_runs.is_empty())
        );
    }
}
#[derive(Debug, Default)]
struct Park {
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
}
#[async_trait]
impl StoreHook for Park {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        self.entered.notify_one();
        self.release.notified().await;
        StoreDecision::Apply
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {
        panic!("async control-plane method")
    }
}
#[tokio::test]
async fn cached_reads_see_the_observed_snapshot() {
    let raw = Arc::new(InMemoryNamespaceCache::new());
    let ns = ResolvedNamespace::active("remote");
    let id = ns.namespace_id.0.to_string();
    raw.insert(ns).await.unwrap();
    let park = Arc::new(Park::default());
    let store = HookedControlPlane::new(raw, park.clone());
    park.release.notify_one();
    assert!(scoped(store.cached("remote")).await.unwrap().is_some());
    park.release.notify_one();
    assert!(scoped(store.cached_by_id(&id)).await.unwrap().is_some());
}

#[tokio::test]
async fn parked_catalog_writes_hold_no_inner_lock() {
    let raw = Arc::new(InMemoryNamespaceCache::new());
    let park = Arc::new(Park::default());
    let store = HookedControlPlane::new(raw.clone(), park.clone());
    let task =
        tokio::spawn(async move { scoped(store.insert(ResolvedNamespace::active("ns"))).await });
    park.entered.notified().await;
    assert!(raw.list_all().await.unwrap().is_empty());
    raw.insert(ResolvedNamespace::active("other"))
        .await
        .unwrap();
    park.release.notify_one();
    task.await.unwrap().unwrap();
    assert_eq!(raw.list_all().await.unwrap().len(), 2);
    let raw = Arc::new(InMemoryOperatorApi::new("cluster", "version"));
    let park = Arc::new(Park::default());
    let store = HookedControlPlane::new(raw.clone(), park.clone());
    let task = tokio::spawn(async move {
        scoped(store.upsert_search_attribute(
            "ns",
            SearchAttributeDefinition {
                name: "Custom".into(),
                attr_type: "Keyword".into(),
            },
        ))
        .await
    });
    park.entered.notified().await;
    assert!(raw.list_search_attributes(None).await.unwrap().is_empty());
    raw.upsert_search_attribute(
        "ns",
        SearchAttributeDefinition {
            name: "Other".into(),
            attr_type: "Keyword".into(),
        },
    )
    .await
    .unwrap();
    park.release.notify_one();
    task.await.unwrap().unwrap();
    assert_eq!(raw.list_search_attributes(None).await.unwrap().len(), 2);
}
