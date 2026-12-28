//! Real storage effects are inspected independently of hook completions.

use super::*;
use crate::{
    ChasmNodeRepository, ConflictToken, CurrentRun, DeploymentCasResult, DeploymentKey,
    DeploymentName, ExpectedVersion, InMemoryChasmNodeStore, NodePersistOutcome, NodeWrite,
    ProjectionLog, ProvenancePut, RoutingConfigUpdateState, StoredRoutingConfig,
    StoredTaskQueueConfig, StoredTaskQueueConfigKind, StoredWorkerDeployment,
    TaskQueueConfigCasResult, TaskQueueConfigRepository, WorkerDeploymentRepository,
    WorkerTaskProvenance, WorkerTaskProvenanceError, WorkerTaskProvenanceStore,
};
use std::collections::{BTreeMap, BTreeSet};
use time::{Duration, OffsetDateTime};
use tokeira_chasm::{ChasmNode, ExecutionKey, LifecycleState, NodeMetadata, VersionedTransition};
use tokeira_types::{
    BuildId, DeploymentId, NamespaceId, TaskQueueName, WorkerTaskClass, WorkerTaskOrigin,
};
use uuid::Uuid;

macro_rules! read_faults {
    ($hook:expr, $operation:expr) => {
        for fault in FAULTS {
            $hook.fault(fault);
            let error = $operation.await.unwrap_err();
            if fault == StoreFault::TimeoutBeforeApply {
                assert_io(&error, fault);
                assert_eq!($hook.last().outcome, StoreOutcome::Error);
            } else {
                assert!(error.is::<StoreHookError>());
                assert_eq!($hook.last().outcome, StoreOutcome::Refused);
                assert_eq!($hook.last().fault, None);
            }
        }
    };
}

fn namespace() -> NamespaceId {
    NamespaceId(Uuid::from_u128(1))
}
fn queue_record() -> StoredTaskQueueConfig {
    StoredTaskQueueConfig {
        namespace_id: namespace(),
        task_queue: TaskQueueName("queue".into()),
        kind: StoredTaskQueueConfigKind::Workflow,
        revision: 0,
        queue_rate_limit: Some(2.0),
        queue_rate_limit_metadata: None,
        fairness_key_rate_limit_default: None,
        fairness_key_rate_limit_metadata: None,
        fairness_weight_overrides: BTreeMap::new(),
    }
}
fn deployment() -> StoredWorkerDeployment {
    StoredWorkerDeployment {
        namespace_id: namespace(),
        name: DeploymentName("deployment".into()),
        create_time: OffsetDateTime::UNIX_EPOCH,
        queue_routing: Default::default(),
        routing_config: StoredRoutingConfig::default(),
        last_modifier_identity: "worker".into(),
        manager_identity: None,
        routing_config_update_state: RoutingConfigUpdateState::default(),
        versions: BTreeMap::new(),
        conflict_token: ConflictToken::default(),
        public_conflict_token: None,
        create_request_ids: BTreeSet::from(["create".into()]),
    }
}
fn provenance() -> WorkerTaskProvenance {
    WorkerTaskProvenance {
        token_digest: [7; 32],
        origin: WorkerTaskOrigin {
            namespace_id: namespace(),
            normal_task_queue: TaskQueueName("queue".into()),
            task_class: WorkerTaskClass::Workflow,
            deployment: DeploymentId("deployment".into()),
            build_id: BuildId("build".into()),
        },
        created_at: OffsetDateTime::UNIX_EPOCH,
        expires_at: OffsetDateTime::UNIX_EPOCH + Duration::days(100_000),
    }
}
fn chasm_key() -> ExecutionKey {
    ExecutionKey::new("namespace", "business", "run")
}
fn node_batch() -> Vec<NodeWrite> {
    vec![NodeWrite {
        encoded_path: Vec::new(),
        node: ChasmNode {
            metadata: NodeMetadata::new(
                7,
                None,
                VersionedTransition {
                    namespace_failover_version: 1,
                    transition_count: 1,
                },
            ),
            data: Some(vec![1, 2, 3]),
        },
        expected: ExpectedVersion::Absent,
    }]
}
fn pointer() -> CurrentRun {
    CurrentRun {
        run_id: "run".into(),
        request_id: "request".into(),
        status: LifecycleState::Running,
        vt_epoch: VersionedTransition {
            namespace_failover_version: 1,
            transition_count: 1,
        },
    }
}
pub(super) fn raw_failure<T: std::fmt::Debug>(result: anyhow::Result<T>, fault: StoreFault) {
    let error = result.unwrap_err();
    if fault == StoreFault::SerializationConflict {
        assert_serialization(&error);
    } else {
        assert_io(&error, fault);
    }
}
pub(super) fn completion_for_fault(hook: &Recorder, fault: StoreFault) {
    let completion = hook.last();
    assert_eq!(completion.fault, Some(fault));
    assert_eq!(
        completion.outcome,
        match fault {
            StoreFault::SerializationConflict => StoreOutcome::Conflict,
            StoreFault::TimeoutBeforeApply | StoreFault::LateLanding => StoreOutcome::Error,
            StoreFault::AmbiguousAfterApply => StoreOutcome::Applied,
        }
    );
    assert!(completion.applied_runs.is_empty());
}

#[tokio::test]
async fn queue_policy_faults_keep_the_revision_fence() {
    in_task(TaskKey::root("queue-policy"), async {
        for fault in FAULTS {
            let (store, repo, hook) = fixture();
            let record = queue_record();
            hook.fault(fault);
            let result = repo
                .compare_and_swap_task_queue_config(record.clone(), None)
                .await;
            if fault == StoreFault::SerializationConflict {
                assert_eq!(result.unwrap(), TaskQueueConfigCasResult::Conflict);
            } else {
                raw_failure(result, fault);
            }
            completion_for_fault(&hook, fault);
            let stored = store.load_task_queue_config(&record.key()).await.unwrap();
            assert_eq!(stored.is_some(), fault == StoreFault::AmbiguousAfterApply);
            if let Some(stored) = stored {
                assert_eq!(stored.revision, 1);
                assert_eq!(
                    repo.compare_and_swap_task_queue_config(record.clone(), None)
                        .await
                        .unwrap(),
                    TaskQueueConfigCasResult::Conflict
                );
                assert_eq!(
                    store.load_task_queue_config(&record.key()).await.unwrap(),
                    Some(stored)
                );
            }
            read_faults!(hook, repo.load_task_queue_config(&record.key()));
            read_faults!(hook, repo.list_all_task_queue_configs());
        }
    })
    .await;
}

#[tokio::test]
async fn deployment_put_and_delete_faults_preserve_generation_and_rows() {
    in_task(TaskKey::root("deployment"), async {
        for deleting in [false, true] {
            for fault in FAULTS {
                let (store, repo, hook) = fixture();
                let record = deployment();
                let key = DeploymentKey {
                    namespace_id: record.namespace_id,
                    deployment_name: record.name.clone(),
                };
                let token = if deleting {
                    let DeploymentCasResult::Applied { token } =
                        store.put_deployment(record.clone(), None).await.unwrap()
                    else {
                        panic!("creation failed")
                    };
                    token
                } else {
                    ConflictToken::default()
                };
                let before = store.load_deployment(&key).await.unwrap();
                hook.fault(fault);
                let result = if deleting {
                    repo.delete_deployment(&key, token).await
                } else {
                    repo.put_deployment(record.clone(), None).await
                };
                if fault == StoreFault::SerializationConflict {
                    assert_eq!(result.unwrap(), DeploymentCasResult::Conflict);
                } else {
                    raw_failure(result, fault);
                }
                completion_for_fault(&hook, fault);
                let after = store.load_deployment(&key).await.unwrap();
                if fault == StoreFault::AmbiguousAfterApply {
                    assert_eq!(after.is_none(), deleting);
                    let retry = if deleting {
                        repo.delete_deployment(&key, token).await
                    } else {
                        repo.put_deployment(record.clone(), None).await
                    }
                    .unwrap();
                    assert_eq!(
                        retry,
                        if deleting {
                            DeploymentCasResult::NotFound
                        } else {
                            DeploymentCasResult::AlreadyExists
                        }
                    );
                    assert_eq!(store.load_deployment(&key).await.unwrap(), after);
                    if let Some(row) = after {
                        assert_eq!(row.conflict_token, ConflictToken::from_generation(1));
                    }
                } else {
                    assert_eq!(after, before);
                }
                read_faults!(hook, repo.load_deployment(&key));
                read_faults!(hook, repo.list_deployments(namespace(), None, 10));
                read_faults!(hook, repo.list_all_for_namespace(namespace()));
            }
        }
    })
    .await;
}

#[tokio::test]
async fn provenance_faults_use_unavailable_and_do_not_replace_digest_conflicts() {
    in_task(TaskKey::root("provenance"), async {
        for operation in ["put", "delete", "delete_expired"] {
            for fault in FAULTS {
                let (store, repo, hook) = fixture();
                let record = provenance();
                if operation != "put" {
                    store.put(record.clone()).await.unwrap();
                }
                hook.fault(fault);
                let error = match operation {
                    "put" => repo.put(record.clone()).await.unwrap_err(),
                    "delete" => repo.delete(record.token_digest).await.unwrap_err(),
                    _ => repo.delete_expired(record.expires_at, 1).await.unwrap_err(),
                };
                let WorkerTaskProvenanceError::Unavailable { message } = error else {
                    panic!("wrong error")
                };
                assert_eq!(message, super::super::faults::error(fault).to_string());
                completion_for_fault(&hook, fault);
                let applied = fault == StoreFault::AmbiguousAfterApply;
                let after = store.get(record.token_digest).await.unwrap();
                assert_eq!(
                    after.is_some(),
                    if operation == "put" {
                        applied
                    } else {
                        !applied
                    }
                );
                if applied {
                    match operation {
                        "put" => {
                            assert_eq!(
                                repo.put(record.clone()).await.unwrap(),
                                ProvenancePut::AlreadyPresent
                            );
                        }
                        "delete" => repo.delete(record.token_digest).await.unwrap(),
                        _ => {
                            assert_eq!(repo.delete_expired(record.expires_at, 1).await.unwrap(), 0);
                        }
                    }
                    assert_eq!(store.get(record.token_digest).await.unwrap(), after);
                }
                for read_fault in FAULTS {
                    hook.fault(read_fault);
                    let error = repo.get(record.token_digest).await.unwrap_err();
                    assert_eq!(hook.last().returned_error, Some(error.to_string()));
                    assert!(matches!(
                        error,
                        WorkerTaskProvenanceError::Unavailable { .. }
                    ));
                    assert_eq!(
                        hook.last().outcome,
                        if read_fault == StoreFault::TimeoutBeforeApply {
                            StoreOutcome::Error
                        } else {
                            StoreOutcome::Refused
                        }
                    );
                    assert_eq!(store.get(record.token_digest).await.unwrap(), after);
                }
            }
        }
        let (_, repo, hook) = fixture();
        repo.put(provenance()).await.unwrap();
        let mut changed = provenance();
        changed.origin.build_id = BuildId("other".into());
        hook.fault(StoreFault::AmbiguousAfterApply);
        assert!(matches!(
            repo.put(changed).await,
            Err(WorkerTaskProvenanceError::DigestConflict)
        ));
        assert_eq!(hook.last().outcome, StoreOutcome::Conflict);
    })
    .await;
}

#[tokio::test]
async fn parked_auxiliary_operations_leave_every_backend_lock_available() {
    let store = InMemoryStore::default();
    let hook = Arc::new(ParkingHook::default());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    for operation in ["projection", "queue", "deployment", "provenance"] {
        let write = in_task(TaskKey::root("parked"), async {
            match operation {
                "projection" => {
                    repo.delete_images(1, 1, &[]).await.unwrap();
                }
                "queue" => {
                    repo.compare_and_swap_task_queue_config(queue_record(), None)
                        .await
                        .unwrap();
                }
                "deployment" => {
                    repo.put_deployment(deployment(), None).await.unwrap();
                }
                _ => {
                    repo.put(provenance()).await.unwrap();
                }
            }
        });
        let observe = async {
            hook.entered.notified().await;
            store.read_page(1, 1, None, 1).await.unwrap();
            store.list_all_task_queue_configs().await.unwrap();
            store.list_all_for_namespace(namespace()).await.unwrap();
            store.get(provenance().token_digest).await.unwrap();
            hook.release.notify_one();
        };
        tokio::join!(write, observe);
    }
    let store = Arc::new(InMemoryChasmNodeStore::new());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    let key = chasm_key();
    let write = in_task(
        TaskKey::root("parked-chasm"),
        repo.persist_new_execution(&key, 7, node_batch(), pointer(), None),
    );
    let observe = async {
        hook.entered.notified().await;
        assert!(store.load_execution(&chasm_key()).await.unwrap().is_empty());
        assert!(
            store
                .current_run("namespace", 7, "business")
                .await
                .unwrap()
                .is_none()
        );
        hook.release.notify_one();
    };
    let (result, ()) = tokio::join!(write, observe);
    assert_eq!(result.unwrap(), NodePersistOutcome::Applied);
}

#[tokio::test]
async fn projection_log_faults_preserve_images_and_delete_each_once() {
    in_task(TaskKey::root("projection-log"), async {
        for fault in FAULTS {
            let (store, repo, hook) = fixture();
            let run = RunKey(Uuid::from_u128(1));
            let transition = crate::memory::projection_accumulator_tests::fresh_transition(run);
            applied(
                store
                    .commit_transition(run, transition, WriteFence::Unfenced)
                    .await
                    .unwrap(),
            );
            let before = store.read_page(1, 1, None, 10).await.unwrap();
            assert_eq!(before.images.len(), 1);
            let keys = before
                .images
                .iter()
                .map(crate::ProjectionRecord::key)
                .collect::<Vec<_>>();
            hook.fault(fault);
            raw_failure(repo.delete_images(1, 1, &keys).await, fault);
            completion_for_fault(&hook, fault);
            let after = store.read_page(1, 1, None, 10).await.unwrap();
            if fault == StoreFault::AmbiguousAfterApply {
                assert!(after.images.is_empty());
                assert_eq!(repo.delete_images(1, 1, &keys).await.unwrap(), 0);
                assert_eq!(hook.last().outcome, StoreOutcome::Duplicate);
            } else {
                assert_eq!(after, before);
            }
            read_faults!(hook, repo.read_page(1, 1, None, 10));
            assert_eq!(store.read_page(1, 1, None, 10).await.unwrap(), after);
        }
    })
    .await;
}

#[tokio::test]
async fn chasm_faults_keep_node_and_pointer_writes_atomic() {
    in_task(TaskKey::root("chasm"), async {
        for new_execution in [false, true] {
            for fault in FAULTS {
                let store = Arc::new(InMemoryChasmNodeStore::new());
                let hook = Arc::new(Recorder::default());
                let repo = HookedRepository::new(store.clone(), hook.clone());
                hook.fault(fault);
                let result = if new_execution {
                    repo.persist_new_execution(&chasm_key(), 7, node_batch(), pointer(), None)
                        .await
                } else {
                    repo.persist_dirty(&chasm_key(), node_batch()).await
                };
                if fault == StoreFault::SerializationConflict {
                    assert_eq!(
                        result.unwrap(),
                        NodePersistOutcome::Conflict {
                            reason: "dsql serialization failure at commit".into()
                        }
                    );
                } else {
                    raw_failure(result, fault);
                }
                completion_for_fault(&hook, fault);
                let nodes = store.load_execution(&chasm_key()).await.unwrap();
                let current = store.current_run("namespace", 7, "business").await.unwrap();
                if fault == StoreFault::AmbiguousAfterApply {
                    assert_eq!(nodes.len(), 1);
                    assert_eq!(nodes[0].1, node_batch()[0].node);
                    assert_eq!(current.is_some(), new_execution);
                    let retry = if new_execution {
                        repo.persist_new_execution(&chasm_key(), 7, node_batch(), pointer(), None)
                            .await
                    } else {
                        repo.persist_dirty(&chasm_key(), node_batch()).await
                    };
                    assert!(matches!(
                        retry.unwrap(),
                        NodePersistOutcome::Conflict { .. }
                    ));
                    assert_eq!(store.load_execution(&chasm_key()).await.unwrap(), nodes);
                    assert_eq!(
                        store.current_run("namespace", 7, "business").await.unwrap(),
                        current
                    );
                } else {
                    assert!(nodes.is_empty());
                    assert!(current.is_none());
                }
                read_faults!(hook, repo.load_execution(&chasm_key()));
                read_faults!(hook, repo.load_subtree(&chasm_key(), b""));
                read_faults!(hook, repo.current_run("namespace", 7, "business"));
                read_faults!(
                    hook,
                    repo.scan_current_executions(LifecycleState::Running, None, 10)
                );
                read_faults!(hook, repo.scan_executions());
                read_faults!(hook, repo.namespace_executions("namespace", None, 10));
                read_faults!(hook, repo.distinct_archetypes());
            }
        }
    })
    .await;
}

#[tokio::test]
async fn chasm_delete_propagates_sqlx_faults() {
    in_task(TaskKey::root("chasm-maintenance"), async {
        for fault in FAULTS {
            let store = Arc::new(InMemoryChasmNodeStore::new());
            let hook = Arc::new(Recorder::default());
            let repo = HookedRepository::new(store.clone(), hook.clone());
            store
                .persist_new_execution(&chasm_key(), 7, node_batch(), pointer(), None)
                .await
                .unwrap();
            hook.fault(fault);
            let result = repo.delete_execution(&chasm_key(), None).await;
            if fault == StoreFault::SerializationConflict {
                assert!(matches!(
                    result.unwrap(),
                    NodePersistOutcome::Conflict { .. }
                ));
            } else {
                raw_failure(result, fault);
            }
            let applied = fault == StoreFault::AmbiguousAfterApply;
            assert_eq!(
                store.load_execution(&chasm_key()).await.unwrap().is_empty(),
                applied
            );
            if applied {
                assert!(
                    store
                        .current_run("namespace", 7, "business")
                        .await
                        .unwrap()
                        .is_none()
                );
                repo.delete_execution(&chasm_key(), None).await.unwrap();
            }
        }
    })
    .await;
}

#[tokio::test]
async fn forgetting_a_replaced_run_propagates_sqlx_faults() {
    in_task(TaskKey::root("chasm-replaced"), async {
        for fault in FAULTS {
            let store = Arc::new(InMemoryChasmNodeStore::new());
            let hook = Arc::new(Recorder::default());
            let repo = HookedRepository::new(store.clone(), hook.clone());
            let mut open = node_batch();
            open[0].node.metadata.lifecycle_state = Some(LifecycleState::Running);
            let newer = ExecutionKey::new("namespace", "business", "newer");
            for (key, replaces) in [(chasm_key(), None), (newer, Some(pointer()))] {
                let nodes = open.clone();
                let mut current = pointer();
                current.run_id.clone_from(&key.run_id);
                store
                    .persist_new_execution(&key, 7, nodes, current, replaces)
                    .await
                    .unwrap();
            }
            hook.fault(fault);
            let result = repo.forget_replaced_execution(&chasm_key(), 7).await;
            assert!(result.is_err());
            let rows = store
                .scan_current_executions(LifecycleState::Running, None, 10)
                .await
                .unwrap();
            let listed = rows.iter().any(|row| row.replaced);
            assert_eq!(listed, fault != StoreFault::AmbiguousAfterApply);
        }
    })
    .await;
}
