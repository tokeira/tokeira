//! Controller and provider-action fences expose otherwise ambiguous applications.

use super::*;
use crate::worker_compute::*;
use std::collections::{BTreeMap, BTreeSet};
use time::{Duration, OffsetDateTime};
use tokeira_clock::Clock;
use tokeira_types::{
    BuildId, ConfigurationFingerprint, ControllerInstanceKey, DeploymentId, IncarnationId,
    NamespaceId, ScalingGroupId, TaskQueueName, WorkerComputeControllerLifecycle,
    WorkerComputeGroupEligibility, WorkerComputeHealth, WorkerComputeInvokeReason,
    WorkerComputeProviderActionStatus, WorkerComputeQueueKey, WorkerComputeTaskType,
};
use uuid::Uuid;

#[derive(Debug)]
struct Frozen;
impl Clock for Frozen {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH
    }
}
fn candidate() -> WorkerComputeControllerRecord {
    WorkerComputeControllerRecord {
        provider_check: None,
        format_version: WORKER_COMPUTE_RECORD_FORMAT_VERSION,
        key: ControllerInstanceKey {
            namespace_id: NamespaceId(Uuid::from_u128(1)),
            deployment_name: DeploymentId("deployment".into()),
            build_id: BuildId("build".into()),
        },
        namespace_name: "namespace".into(),
        revision: 0,
        lifecycle: WorkerComputeControllerLifecycle::Inactive,
        slot: None,
        owner: None,
        owner_epoch: 0,
        lease_until: None,
        groups: BTreeMap::from([(
            ScalingGroupId("primary".into()),
            WorkerComputeScalingGroupState {
                fingerprint: ConfigurationFingerprint::from_canonical_bytes(b"config"),
                effective_task_types: BTreeSet::from([WorkerComputeTaskType::Workflow]),
                eligibility: WorkerComputeGroupEligibility::Eligible,
                health: WorkerComputeHealth::Active,
                activation_fingerprint: None,
                activation_status: None,
                last_scale_up_at: None,
                prior_dispatch_rates: BTreeMap::new(),
                last_action_id: None,
                last_failure_category: None,
            },
        )]),
        next_metrics_poll_at: Some(OffsetDateTime::UNIX_EPOCH),
        reconciled_at: OffsetDateTime::UNIX_EPOCH,
    }
}
fn action() -> WorkerComputeProviderAction {
    WorkerComputeProviderAction {
        action_id: Uuid::from_u128(2),
        due_bucket: 0,
        controller_key: candidate().key,
        scaling_group: ScalingGroupId("primary".into()),
        configuration_fingerprint: ConfigurationFingerprint::from_canonical_bytes(b"config"),
        endpoint_name: "endpoint".into(),
        reason: WorkerComputeInvokeReason::NoSyncMatch,
        request_data: vec![1, 2, 3],
        status: WorkerComputeProviderActionStatus::Pending,
        attempts: 0,
        attempt_started_at: None,
        claim_epoch: 0,
        next_attempt_at: OffsetDateTime::UNIX_EPOCH,
        claim: None,
        superseded_at: None,
        last_error_category: None,
        created_at: OffsetDateTime::UNIX_EPOCH,
        updated_at: OffsetDateTime::UNIX_EPOCH,
    }
}
fn sample() -> WorkerComputeQueueSample {
    let key = candidate().key;
    WorkerComputeQueueSample {
        key: WorkerComputeQueueKey {
            namespace_id: key.namespace_id,
            deployment_name: key.deployment_name,
            build_id: key.build_id,
            task_type: WorkerComputeTaskType::Workflow,
            task_queue: TaskQueueName("queue".into()),
        },
        writer_id: IncarnationId(Uuid::from_u128(3)),
        writer_sequence: 1,
        backlog_count: 7,
        add_rate: 1.0,
        dispatch_rate: 2.0,
        sampled_at: OffsetDateTime::UNIX_EPOCH,
    }
}
fn fixture() -> (
    Arc<InMemoryWorkerComputeRepository>,
    HookedRepository<Arc<InMemoryWorkerComputeRepository>>,
    Arc<Recorder>,
) {
    let store = Arc::new(InMemoryWorkerComputeRepository::default().with_clock(Arc::new(Frozen)));
    let hook = Arc::new(Recorder::default());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    (store, repo, hook)
}
async fn claimed(store: &InMemoryWorkerComputeRepository) -> ClaimedWorkerComputeController {
    let now = OffsetDateTime::UNIX_EPOCH;
    store.admit_controller(candidate(), 10, now).await.unwrap();
    store
        .claim_controller(
            &candidate().key,
            IncarnationId(Uuid::from_u128(3)),
            now,
            now + Duration::minutes(1),
        )
        .await
        .unwrap()
        .unwrap()
}
async fn pending(store: &InMemoryWorkerComputeRepository) {
    let ClaimedWorkerComputeController { claim, mut record } = claimed(store).await;
    let revision = record.revision;
    record.revision += 1;
    assert_eq!(
        store
            .commit_decision(&claim, revision, record, Some(action()))
            .await
            .unwrap(),
        WorkerComputeControllerCommitResult::Applied
    );
}

#[tokio::test]
async fn compute_admission_inactivation_and_samples_propagate_sqlx_and_apply_once() {
    in_task(TaskKey::root("compute-writes"), async {
        let now = OffsetDateTime::UNIX_EPOCH;
        for operation in ["admit", "inactivate", "sample"] {
            for fault in FAULTS {
                let (store, repo, hook) = fixture();
                if operation == "inactivate" {
                    claimed(&store).await;
                }
                let before = store
                    .list_controllers(candidate().key.namespace_id)
                    .await
                    .unwrap();
                hook.fault(fault);
                match operation {
                    "admit" => additional::raw_failure(
                        repo.admit_controller(candidate(), 10, now).await,
                        fault,
                    ),
                    "inactivate" => additional::raw_failure(
                        repo.inactivate_controller(&candidate().key, now).await,
                        fault,
                    ),
                    _ => additional::raw_failure(repo.put_queue_sample(sample()).await, fault),
                }
                additional::completion_for_fault(&hook, fault);
                let applied = fault == StoreFault::AmbiguousAfterApply;
                let after = store
                    .list_controllers(candidate().key.namespace_id)
                    .await
                    .unwrap();
                match operation {
                    "admit" if applied => {
                        assert_eq!(after.len(), 1);
                        assert_eq!(after[0].slot, Some(0));
                        assert_eq!(after[0].revision, 0);
                        assert!(matches!(
                            repo.admit_controller(candidate(), 10, now).await.unwrap(),
                            WorkerComputeControllerAdmission::Existing(_)
                        ));
                        assert_eq!(
                            store
                                .list_controllers(candidate().key.namespace_id)
                                .await
                                .unwrap(),
                            after
                        );
                    }
                    "inactivate" if applied => {
                        assert_eq!(after[0].revision, before[0].revision + 1);
                        assert_eq!(
                            after[0].lifecycle,
                            WorkerComputeControllerLifecycle::Inactive
                        );
                        repo.inactivate_controller(&candidate().key, now)
                            .await
                            .unwrap();
                        assert_eq!(
                            store
                                .list_controllers(candidate().key.namespace_id)
                                .await
                                .unwrap(),
                            after
                        );
                    }
                    "sample" => {
                        let rows = store
                            .list_queue_samples(&candidate().key, now)
                            .await
                            .unwrap();
                        assert_eq!(rows, if applied { vec![sample()] } else { vec![] });
                        if applied {
                            repo.put_queue_sample(sample()).await.unwrap();
                            assert_eq!(
                                store
                                    .list_queue_samples(&candidate().key, now)
                                    .await
                                    .unwrap(),
                                rows
                            );
                        }
                    }
                    _ => assert_eq!(after, before),
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn compute_claim_and_decision_faults_preserve_their_distinct_cas_shapes() {
    in_task(TaskKey::root("compute-cas"), async {
        let now = OffsetDateTime::UNIX_EPOCH;
        for operation in ["claim", "decision"] {
            for fault in FAULTS {
                let (store, repo, hook) = fixture();
                let current = claimed(&store).await;
                let mut next = current.record.clone();
                next.revision += 1;
                hook.fault(fault);
                if operation == "claim" {
                    let result = repo
                        .claim_controller(
                            &candidate().key,
                            current.claim.owner,
                            now,
                            current.claim.lease_until,
                        )
                        .await;
                    if fault == StoreFault::SerializationConflict {
                        assert!(result.unwrap().is_none());
                    } else {
                        additional::raw_failure(result, fault);
                    }
                } else {
                    let result = repo
                        .commit_decision(
                            &current.claim,
                            current.record.revision,
                            next.clone(),
                            Some(action()),
                        )
                        .await;
                    if fault == StoreFault::SerializationConflict {
                        assert_eq!(
                            result.unwrap(),
                            WorkerComputeControllerCommitResult::Conflict
                        );
                    } else {
                        additional::raw_failure(result, fault);
                    }
                }
                additional::completion_for_fault(&hook, fault);
                let row = store
                    .list_controllers(candidate().key.namespace_id)
                    .await
                    .unwrap()
                    .remove(0);
                let applied = fault == StoreFault::AmbiguousAfterApply;
                if operation == "claim" && applied {
                    assert_eq!(row.owner_epoch, current.record.owner_epoch + 1);
                    assert_eq!(row.revision, current.record.revision);
                } else if applied {
                    assert_eq!(row, next);
                    assert_eq!(
                        repo.commit_decision(
                            &current.claim,
                            current.record.revision,
                            next,
                            Some(action())
                        )
                        .await
                        .unwrap(),
                        WorkerComputeControllerCommitResult::Conflict
                    );
                } else {
                    assert_eq!(row, current.record);
                }
                let actions = store
                    .claim_due_actions(
                        candidate().key.namespace_id,
                        current.claim.owner,
                        now,
                        now + Duration::minutes(1),
                        10,
                    )
                    .await
                    .unwrap();
                assert_eq!(
                    actions.len(),
                    usize::from(applied && operation == "decision")
                );
            }
        }
    })
    .await;
}

#[tokio::test]
async fn compute_action_faults_do_not_repeat_claims_attempts_or_finalization() {
    in_task(TaskKey::root("compute-actions"), async {
        let now = OffsetDateTime::UNIX_EPOCH;
        let owner = IncarnationId(Uuid::from_u128(3));
        let until = now + Duration::minutes(1);
        for operation in ["claim", "begin", "finalize"] {
            for fault in FAULTS {
                let (store, repo, hook) = fixture();
                pending(&store).await;
                let claim = if operation != "claim" {
                    Some(
                        store
                            .claim_due_actions(candidate().key.namespace_id, owner, now, until, 1)
                            .await
                            .unwrap()
                            .remove(0)
                            .claim,
                    )
                } else {
                    None
                };
                hook.fault(fault);
                match operation {
                    "claim" => {
                        let result = repo
                            .claim_due_actions(candidate().key.namespace_id, owner, now, until, 1)
                            .await;
                        if fault == StoreFault::SerializationConflict {
                            assert!(result.unwrap().is_empty());
                        } else {
                            additional::raw_failure(result, fault);
                        }
                    }
                    "begin" => additional::raw_failure(
                        repo.begin_action_attempt(claim.as_ref().unwrap(), now)
                            .await,
                        fault,
                    ),
                    _ => {
                        let result = repo
                            .finalize_action(
                                claim.as_ref().unwrap(),
                                WorkerComputeActionFinalization::Delivered { completed_at: now },
                            )
                            .await;
                        if fault == StoreFault::SerializationConflict {
                            assert_eq!(
                                result.unwrap(),
                                WorkerComputeActionFinalizeResult::StaleClaim
                            );
                        } else {
                            additional::raw_failure(result, fault);
                        }
                    }
                }
                additional::completion_for_fault(&hook, fault);
                let applied = fault == StoreFault::AmbiguousAfterApply;
                match operation {
                    "claim" => {
                        let page = store
                            .claim_due_actions(
                                candidate().key.namespace_id,
                                owner,
                                until,
                                until + Duration::minutes(1),
                                1,
                            )
                            .await
                            .unwrap();
                        assert_eq!(page.len(), 1);
                        assert_eq!(page[0].claim.claim_epoch, if applied { 2 } else { 1 });
                    }
                    "begin" => {
                        let WorkerComputeActionAttemptStart::Started(action) = store
                            .begin_action_attempt(claim.as_ref().unwrap(), now)
                            .await
                            .unwrap()
                        else {
                            panic!("action cannot start")
                        };
                        assert_eq!(action.attempts, if applied { 2 } else { 1 });
                    }
                    _ => {
                        let result = repo
                            .finalize_action(
                                claim.as_ref().unwrap(),
                                WorkerComputeActionFinalization::Delivered { completed_at: now },
                            )
                            .await
                            .unwrap();
                        assert_eq!(
                            result,
                            if applied {
                                WorkerComputeActionFinalizeResult::StaleClaim
                            } else {
                                WorkerComputeActionFinalizeResult::Applied {
                                    status: WorkerComputeProviderActionStatus::Delivered,
                                }
                            }
                        );
                        assert!(
                            store
                                .claim_due_actions(
                                    candidate().key.namespace_id,
                                    owner,
                                    until,
                                    until + Duration::minutes(1),
                                    1
                                )
                                .await
                                .unwrap()
                                .is_empty()
                        );
                    }
                }
            }
        }
    })
    .await;
}

#[tokio::test]
async fn compute_reads_refuse_write_faults_without_changing_state() {
    in_task(TaskKey::root("compute-reads"), async {
        let (store, repo, hook) = fixture();
        let now = OffsetDateTime::UNIX_EPOCH;
        let claimed = claimed(&store).await;
        for fault in FAULTS {
            for operation in ["controllers", "samples", "health"] {
                hook.fault(fault);
                let error = match operation {
                    "controllers" => repo
                        .list_controllers(candidate().key.namespace_id)
                        .await
                        .unwrap_err(),
                    "samples" => repo
                        .list_queue_samples(&candidate().key, now)
                        .await
                        .unwrap_err(),
                    _ => repo
                        .list_health(
                            candidate().key.namespace_id,
                            WorkerComputeHealthFilter::default(),
                        )
                        .await
                        .unwrap_err(),
                };
                if fault == StoreFault::TimeoutBeforeApply {
                    assert_io(&error, fault);
                } else {
                    assert!(error.is::<StoreHookError>());
                    assert_eq!(hook.last().outcome, StoreOutcome::Refused);
                }
            }
        }
        assert_eq!(
            store
                .list_controllers(candidate().key.namespace_id)
                .await
                .unwrap(),
            vec![claimed.record]
        );
    })
    .await;
}

#[tokio::test]
async fn parked_compute_claim_does_not_lock_controller_state() {
    let (store, _, _) = fixture();
    let current = claimed(&store).await;
    let hook = Arc::new(ParkingHook::default());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    let operation = in_task(
        TaskKey::root("parked-compute"),
        repo.claim_controller(
            &current.claim.key,
            current.claim.owner,
            OffsetDateTime::UNIX_EPOCH,
            current.claim.lease_until,
        ),
    );
    let observe = async {
        hook.entered.notified().await;
        assert_eq!(
            store
                .list_controllers(candidate().key.namespace_id)
                .await
                .unwrap(),
            vec![current.record.clone()]
        );
        hook.release.notify_one();
    };
    let (result, ()) = tokio::join!(operation, observe);
    assert_eq!(
        result.unwrap().unwrap().claim.owner_epoch,
        current.claim.owner_epoch + 1
    );
}
