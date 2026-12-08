//! Legacy pointer seeding stays inside the memory backend's test module.

use super::*;
use crate::test_hooks::{
    StoreCall, StoreCompletion, StoreDecision, StoreFault, StoreHook, StoreOutcome, TaskKey,
    in_task, repository::HookedRepository,
};
use std::{io, sync::Arc};
use tokeira_chasm::NodeMetadata;

#[derive(Debug)]
struct FaultHook {
    fault: StoreFault,
    completion: Mutex<Option<StoreCompletion>>,
}
#[async_trait]
impl StoreHook for FaultHook {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        StoreDecision::Fault(self.fault)
    }
    fn after(&self, _: &StoreCall, completion: &StoreCompletion) {
        *self
            .completion
            .lock()
            .expect("completion recorder poisoned") = Some(completion.clone());
    }
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {
        panic!("backfill is asynchronous")
    }
}

#[tokio::test]
async fn backfill_faults_preserve_or_copy_the_legacy_pointer_exactly_once() {
    for fault in [
        StoreFault::SerializationConflict,
        StoreFault::TimeoutBeforeApply,
        StoreFault::AmbiguousAfterApply,
    ] {
        let store = Arc::new(InMemoryChasmNodeStore::new());
        let key = ExecutionKey::new("namespace", "business", "run");
        let vt = VersionedTransition {
            namespace_failover_version: 1,
            transition_count: 1,
        };
        let pointer = CurrentRun {
            run_id: "run".into(),
            request_id: "request".into(),
            status: LifecycleState::Running,
            vt_epoch: vt,
        };
        store
            .persist_dirty(
                &key,
                vec![NodeWrite {
                    encoded_path: Vec::new(),
                    node: ChasmNode {
                        metadata: NodeMetadata::new(7, None, vt),
                        data: None,
                    },
                    expected: ExpectedVersion::Absent,
                }],
            )
            .await
            .unwrap();
        store.pointers.lock().unwrap().legacy.insert(
            (key.namespace_id.clone(), key.business_id.clone()),
            pointer.clone(),
        );
        let hook = Arc::new(FaultHook {
            fault,
            completion: Mutex::new(None),
        });
        let repo = HookedRepository::new(store.clone(), hook.clone());
        let error = in_task(
            TaskKey::root("backfill"),
            repo.backfill_current_executions(7, 10),
        )
        .await
        .unwrap_err();
        let sqlx = error.downcast_ref::<sqlx::Error>().unwrap();
        match fault {
            StoreFault::SerializationConflict => assert_eq!(
                sqlx.as_database_error().unwrap().code().as_deref(),
                Some("40001")
            ),
            _ => {
                let sqlx::Error::Io(error) = sqlx else {
                    panic!("missing transport error")
                };
                assert_eq!(
                    error.kind(),
                    if fault == StoreFault::TimeoutBeforeApply {
                        io::ErrorKind::TimedOut
                    } else {
                        io::ErrorKind::ConnectionReset
                    }
                );
            }
        }
        let completion = hook.completion.lock().unwrap().clone().unwrap();
        assert_eq!(completion.fault, Some(fault));
        let applied = fault == StoreFault::AmbiguousAfterApply;
        assert_eq!(
            completion.outcome,
            if applied {
                StoreOutcome::Applied
            } else if fault == StoreFault::SerializationConflict {
                StoreOutcome::Conflict
            } else {
                StoreOutcome::Error
            }
        );
        assert_eq!(
            store.distinct_archetypes().await.unwrap(),
            if applied { vec![(7, 1)] } else { Vec::new() }
        );
        assert_eq!(
            store.backfill_current_executions(7, 10).await.unwrap(),
            usize::from(!applied)
        );
        assert_eq!(store.backfill_current_executions(7, 10).await.unwrap(), 0);
        assert_eq!(
            store.current_run("namespace", 7, "business").await.unwrap(),
            Some(pointer)
        );
    }
}
