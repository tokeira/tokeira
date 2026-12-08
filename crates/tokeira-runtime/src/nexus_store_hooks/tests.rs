//! Synchronous endpoint operations cannot consult a fault selector.
use super::*;
use crate::nexus::{InMemoryNexusEndpointStore, NexusEndpointSpecTarget};
use async_trait::async_trait;
use std::sync::Mutex;
use tokeira_storage::test_hooks::{StoreCall, StoreDecision, StoreFault, TaskIdentity, TaskKey};

#[derive(Debug)]
struct Hook {
    armed: StoreFault,
    records: Mutex<Vec<(StoreCall, StoreCompletion)>>,
}
#[async_trait]
impl StoreHook for Hook {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        panic!("synchronous store cannot accept {:?}", self.armed)
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {
        panic!("synchronous observation only")
    }
    fn synchronous(&self, call: &StoreCall, result: &StoreCompletion) {
        self.records
            .lock()
            .unwrap()
            .push((call.clone(), result.clone()));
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
async fn all_endpoint_methods_are_observed_without_fault_decisions() {
    for fault in [
        StoreFault::SerializationConflict,
        StoreFault::TimeoutBeforeApply,
        StoreFault::AmbiguousAfterApply,
    ] {
        let hook = Arc::new(Hook {
            armed: fault,
            records: Mutex::default(),
        });
        let raw = Arc::new(InMemoryNexusEndpointStore::new());
        let store = HookedNexusEndpoints::new(raw.clone(), hook.clone());
        TaskIdentity::new(TaskKey::root("endpoints"))
            .scope(async {
                let first = store.create(spec("first"), 1).unwrap();
                assert_eq!(store.get(&first.id).unwrap(), first);
                assert_eq!(store.list(None, 10).unwrap().entries, vec![first.clone()]);
                assert_eq!(store.find_by_name("first"), Some(first.clone()));
                assert!(store.resolve_by_name("first").is_some());
                let next = store.update(&first.id, 1, spec("next"), 2).unwrap();
                assert_eq!(next.version, 2);
                assert!(matches!(
                    store.update(&first.id, 1, spec("next"), 2),
                    Err(NexusEndpointStoreError::VersionMismatch { .. })
                ));
                assert!(matches!(
                    store.create(spec("next"), 2),
                    Err(NexusEndpointStoreError::DuplicateName(_))
                ));
                store.delete(&first.id).unwrap();
                assert!(matches!(
                    store.get(&first.id),
                    Err(NexusEndpointStoreError::NotFound(_))
                ));
            })
            .await;
        assert!(raw.list(None, 10).unwrap().entries.is_empty());
        let records = hook.records.lock().unwrap();
        assert_eq!(records.len(), 10);
        for (ordinal, (call, result)) in records.iter().enumerate() {
            assert_eq!(call.key.ordinal, ordinal as u64);
            assert!(result.fault.is_none());
            assert!(result.applied_runs.is_empty());
        }
        assert_eq!(records[6].1.outcome, StoreOutcome::Conflict);
        assert_eq!(records[7].1.outcome, StoreOutcome::Duplicate);
        assert_eq!(records[9].1.outcome, StoreOutcome::Refused);
    }
}
