//! What a hook sees of each endpoint call, and what a fault does to it.
use super::*;
use crate::nexus::NexusEndpointSpecTarget;
use std::sync::Mutex;
use tokeira_storage::{
    InMemoryStore,
    test_hooks::{
        StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreOutcome, TaskIdentity, TaskKey,
    },
};

#[derive(Debug, Default)]
struct Hook {
    /// The fault for the next call.
    armed: Mutex<Option<StoreFault>>,
    records: Mutex<Vec<(StoreCall, StoreCompletion)>>,
}
#[async_trait]
impl StoreHook for Hook {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        self.armed
            .lock()
            .unwrap()
            .take()
            .map_or(StoreDecision::Apply, StoreDecision::Fault)
    }
    fn after(&self, call: &StoreCall, result: &StoreCompletion) {
        self.records
            .lock()
            .unwrap()
            .push((call.clone(), result.clone()));
    }
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {
        panic!("no endpoint call is synchronous")
    }
}
fn spec(name: &str) -> NexusEndpointSpec {
    NexusEndpointSpec {
        name: name.into(),
        description: vec![],
        target: NexusEndpointSpecTarget::External {
            url: "https://example.invalid/nexus".into(),
        },
    }
}
#[tokio::test]
async fn every_endpoint_call_is_observed_with_its_typed_result() {
    let hook = Arc::new(Hook::default());
    let raw = Arc::new(InMemoryStore::default());
    let store = HookedNexusEndpoints::new(raw.clone(), hook.clone());
    TaskIdentity::new(TaskKey::root("endpoints"))
        .scope(async {
            let first = store.create(spec("first"), 1).await.unwrap();
            assert_eq!(store.get(&first.id).await.unwrap(), first);
            assert_eq!(
                store.list(None, 10).await.unwrap().entries,
                vec![first.clone()]
            );
            assert_eq!(
                store.find_by_name("first").await.unwrap(),
                Some(first.clone())
            );
            let next = store.update(&first.id, 1, spec("next"), 2).await.unwrap();
            assert_eq!(next.version, 2);
            assert!(matches!(
                store.update(&first.id, 1, spec("next"), 2).await,
                Err(NexusEndpointStoreError::VersionMismatch { .. })
            ));
            assert!(matches!(
                store.create(spec("next"), 2).await,
                Err(NexusEndpointStoreError::DuplicateName(_))
            ));
            store.delete(&first.id).await.unwrap();
            assert!(matches!(
                store.get(&first.id).await,
                Err(NexusEndpointStoreError::NotFound(_))
            ));
        })
        .await;
    assert!(raw.list(None, 10).await.unwrap().entries.is_empty());
    let records = hook.records.lock().unwrap();
    assert_eq!(records.len(), 9);
    for (ordinal, (call, result)) in records.iter().enumerate() {
        assert_eq!(call.key.ordinal, ordinal as u64);
        assert!(result.fault.is_none());
        assert!(result.applied_runs.is_empty());
    }
    assert_eq!(records[5].1.outcome, StoreOutcome::Conflict);
    assert_eq!(records[6].1.outcome, StoreOutcome::Duplicate);
    assert_eq!(records[8].1.outcome, StoreOutcome::Refused);
}
#[tokio::test]
async fn a_fault_reaches_the_caller_as_a_store_that_does_not_answer() {
    for (fault, written) in [
        (StoreFault::SerializationConflict, false),
        (StoreFault::TimeoutBeforeApply, false),
        (StoreFault::AmbiguousAfterApply, true),
    ] {
        let hook = Arc::new(Hook::default());
        let raw = Arc::new(InMemoryStore::default());
        let store = HookedNexusEndpoints::new(raw.clone(), hook.clone());
        TaskIdentity::new(TaskKey::root("endpoints"))
            .scope(async {
                *hook.armed.lock().unwrap() = Some(fault);
                assert!(matches!(
                    store.create(spec("first"), 1).await,
                    Err(NexusEndpointStoreError::Store(_))
                ));
                *hook.armed.lock().unwrap() = Some(StoreFault::TimeoutBeforeApply);
                assert!(matches!(
                    store.find_by_name("first").await,
                    Err(NexusEndpointStoreError::Store(_))
                ));
            })
            .await;
        assert_eq!(
            raw.find_by_name("first").await.unwrap().is_some(),
            written,
            "{fault:?}"
        );
    }
}
