//! Boundary tests use real memory commits, including atomic publication and retries.

use super::{
    super::{
        AppliedRun, ResourceKey, StoreAccess, StoreCall, StoreCompletion, StoreDecision,
        StoreFault, StoreHook, StoreOutcome, TaskKey, WriteDomain, in_task,
    },
    HookedRepository, StoreHookError,
};
use crate::{
    CommitResult, InMemoryStore, LeaseOutcome, LeaseRepository, PairCommitResult,
    PublicationResult, RunPreparation, RunRepository, WriteFence, atomic_successors_test_support,
    memory::projection_accumulator_tests::applied, wakes::contract::Ears,
};
use async_trait::async_trait;
use std::{
    io,
    sync::{Arc, Mutex},
};
use tokeira_kernel::{LoadedRun, Transition};
use tokeira_types::{Payloads, RunKey, ShardEpoch, ShardId};
use tokio::sync::Notify;

#[derive(Debug, Default)]
struct Recorder {
    decision: Mutex<Option<StoreDecision>>,
    entries: Mutex<Vec<StoreCall>>,
    completions: Mutex<Vec<(StoreCall, StoreCompletion)>>,
    synchronous: Mutex<Vec<StoreCall>>,
}
impl Recorder {
    fn fault(&self, fault: StoreFault) {
        *self.decision.lock().unwrap() = Some(StoreDecision::Fault(fault));
    }
    fn last(&self) -> StoreCompletion {
        self.completions.lock().unwrap().last().unwrap().1.clone()
    }
}
#[async_trait]
impl StoreHook for Recorder {
    async fn before(&self, call: &StoreCall) -> StoreDecision {
        self.entries.lock().unwrap().push(call.clone());
        self.decision
            .lock()
            .unwrap()
            .take()
            .unwrap_or(StoreDecision::Apply)
    }
    fn after(&self, call: &StoreCall, completion: &StoreCompletion) {
        self.completions
            .lock()
            .unwrap()
            .push((call.clone(), completion.clone()));
    }
    fn synchronous(&self, call: &StoreCall, _: &StoreCompletion) {
        self.synchronous.lock().unwrap().push(call.clone());
    }
}
fn fixture() -> (
    InMemoryStore,
    HookedRepository<InMemoryStore>,
    Arc<Recorder>,
) {
    let store = InMemoryStore::default();
    let hook = Arc::new(Recorder::default());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    (store, repo, hook)
}
fn start() -> Transition {
    let mut transition = atomic_successors_test_support::start();
    let state = &mut transition.next_state;
    state.run_key = RunKey::derive(state.namespace_id, &state.workflow_id, state.run_id);
    transition
}
fn assert_io(error: &anyhow::Error, fault: StoreFault) {
    let sqlx::Error::Io(error) = error.downcast_ref::<sqlx::Error>().unwrap() else {
        panic!("missing SQLx I/O cause: {error:#}");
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
fn assert_serialization(error: &anyhow::Error) {
    assert_eq!(
        error
            .downcast_ref::<sqlx::Error>()
            .unwrap()
            .as_database_error()
            .unwrap()
            .code()
            .as_deref(),
        Some("40001")
    );
}
mod additional;
mod compute;
mod late;
mod records;

const FAULTS: [StoreFault; 3] = [
    StoreFault::SerializationConflict,
    StoreFault::TimeoutBeforeApply,
    StoreFault::AmbiguousAfterApply,
];

#[tokio::test]
async fn commit_faults_preserve_backend_results_and_apply_at_most_once() {
    for fault in FAULTS {
        let (store, repo, hook) = fixture();
        let transition = start();
        let run = transition.next_state.run_key;
        let before = store.snapshot().await.unwrap();
        let ears = Ears::new(store.wakes(), 16, 1);
        hook.fault(fault);
        let result = in_task(
            TaskKey::root("commit"),
            repo.commit_transition(run, transition.clone(), WriteFence::Unfenced),
        )
        .await;
        let completion = hook.last();
        // The caller learns the same of the two that have no answer. The loops hear of the one
        // that was applied.
        let told = !ears.kinds().is_empty();
        assert_eq!(told, fault == StoreFault::AmbiguousAfterApply, "{fault:?}");
        match fault {
            StoreFault::SerializationConflict => {
                assert!(
                    matches!(result.unwrap(), CommitResult::Conflict { reason } if reason == "DSQL serialization conflict")
                );
                assert_eq!(completion.outcome, StoreOutcome::Conflict);
            }
            _ => assert_io(&result.unwrap_err(), fault),
        }
        if fault == StoreFault::AmbiguousAfterApply {
            assert_eq!(completion.outcome, StoreOutcome::Applied);
            assert_eq!(
                completion.applied_runs,
                vec![AppliedRun {
                    run,
                    transition_seq: transition.next_state.transition_seq
                }]
            );
            assert!(completion.returned_error.is_some());
            let after = store.snapshot().await.unwrap();
            let retry = in_task(
                TaskKey::root("retry"),
                repo.commit_transition(run, transition, WriteFence::Unfenced),
            )
            .await
            .unwrap();
            assert!(matches!(
                retry,
                CommitResult::Conflict { .. } | CommitResult::Duplicate
            ));
            assert_eq!(store.snapshot().await.unwrap(), after);
            assert!(hook.last().applied_runs.is_empty());
        } else {
            assert_eq!(store.snapshot().await.unwrap(), before);
            assert!(completion.applied_runs.is_empty());
        }
        assert_eq!(completion.fault, Some(fault));
    }
}

#[tokio::test]
async fn read_timeout_and_invalid_write_faults_never_touch_authority() {
    let (store, repo, hook) = fixture();
    let transition = start();
    let run = transition.next_state.run_key;
    store
        .commit_transition(run, transition, WriteFence::Unfenced)
        .await
        .unwrap();
    let before = store.snapshot().await.unwrap();
    for fault in FAULTS {
        hook.fault(fault);
        let error = in_task(TaskKey::root("read"), repo.load_run(run))
            .await
            .unwrap_err();
        if fault == StoreFault::TimeoutBeforeApply {
            assert_io(&error, fault);
            assert_eq!(hook.last().fault, Some(fault));
        } else {
            assert!(matches!(
                error.downcast_ref::<StoreHookError>(),
                Some(StoreHookError::InvalidFault { .. })
            ));
            assert_eq!(hook.last().outcome, StoreOutcome::Refused);
            assert_eq!(hook.last().fault, None);
        }
        assert_eq!(store.snapshot().await.unwrap(), before);
    }
}

#[tokio::test]
async fn activity_start_conflict_requests_reread_without_entering_store() {
    let (store, repo, hook) = fixture();
    let state = start().next_state;
    let probe = crate::read_probe::ReadProbe::start(state.run_key, "validation");
    let before = store.snapshot().await.unwrap();
    for fault in FAULTS {
        hook.fault(fault);
        let result = in_task(
            TaskKey::root("validate"),
            repo.validate_activity_start_observation(
                &state,
                "activity",
                ShardId(0),
                WriteFence::Unfenced,
            ),
        )
        .await;
        match fault {
            StoreFault::SerializationConflict => {
                assert!(!result.unwrap());
                assert_eq!(hook.last().outcome, StoreOutcome::Conflict);
                assert_eq!(hook.last().fault, Some(fault));
                assert!(hook.last().returned_error.is_none());
            }
            StoreFault::TimeoutBeforeApply => assert_io(&result.unwrap_err(), fault),
            StoreFault::AmbiguousAfterApply | StoreFault::LateLanding => {
                assert!(matches!(
                    result.unwrap_err().downcast_ref::<StoreHookError>(),
                    Some(StoreHookError::InvalidFault { .. })
                ));
            }
        }
        assert!(hook.last().applied_runs.is_empty());
        assert!(probe.report().counts.is_empty());
        assert_eq!(store.snapshot().await.unwrap(), before);
    }
}

async fn pair_fixture(store: &InMemoryStore) -> (RunKey, Transition, Transition) {
    let initial = start();
    let run = initial.next_state.run_key;
    let state = applied(
        store
            .commit_transition(run, initial, WriteFence::Unfenced)
            .await
            .unwrap(),
    );
    let (closing, mut successor) = atomic_successors_test_support::pair(
        &state,
        0,
        Payloads::default(),
        Default::default(),
        None,
    );
    let new = &mut successor.next_state;
    new.run_key = RunKey::derive(new.namespace_id, &new.workflow_id, new.run_id);
    (run, closing, successor)
}

#[tokio::test]
async fn atomic_pair_faults_report_both_sequences_without_reapplying() {
    for fault in FAULTS {
        let (store, repo, hook) = fixture();
        let (run, closing, successor) = pair_fixture(&store).await;
        let target = successor.next_state.run_key;
        let sequences = vec![
            AppliedRun {
                run,
                transition_seq: closing.next_state.transition_seq,
            },
            AppliedRun {
                run: target,
                transition_seq: successor.next_state.transition_seq,
            },
        ];
        let before = store.snapshot().await.unwrap();
        hook.fault(fault);
        let result = in_task(
            TaskKey::root("pair"),
            repo.commit_transition_pair(
                run,
                closing.clone(),
                target,
                successor.clone(),
                WriteFence::Unfenced,
            ),
        )
        .await;
        if fault == StoreFault::SerializationConflict {
            assert!(
                matches!(result.unwrap(), PairCommitResult::Conflict { reason } if reason == "DSQL pair serialization conflict")
            );
        } else {
            assert_io(&result.unwrap_err(), fault);
        }
        if fault == StoreFault::AmbiguousAfterApply {
            assert_eq!(hook.last().applied_runs, sequences);
            let after = store.snapshot().await.unwrap();
            let retry = in_task(
                TaskKey::root("retry"),
                repo.commit_transition_pair(run, closing, target, successor, WriteFence::Unfenced),
            )
            .await
            .unwrap();
            assert!(matches!(
                retry,
                PairCommitResult::Conflict { .. } | PairCommitResult::Duplicate
            ));
            assert_eq!(store.snapshot().await.unwrap(), after);
        } else {
            assert_eq!(store.snapshot().await.unwrap(), before);
            assert!(hook.last().applied_runs.is_empty());
        }
        let entries = hook.entries.lock().unwrap();
        assert!(entries[0].resources.contains(&ResourceKey::Run(run)));
        assert!(entries[0].resources.contains(&ResourceKey::Run(target)));
    }
}

#[tokio::test]
async fn publication_preserves_raw_serialization_and_records_all_participants() {
    for fault in FAULTS {
        let (store, repo, hook) = fixture();
        let (run, closing, successor) = pair_fixture(&store).await;
        let target = successor.next_state.run_key;
        let sequences = vec![
            AppliedRun {
                run,
                transition_seq: closing.next_state.transition_seq,
            },
            AppliedRun {
                run: target,
                transition_seq: successor.next_state.transition_seq,
            },
        ];
        let preparation = RunPreparation {
            request_key: "reset".into(),
            expected_current: Some(run),
            participants: vec![closing],
            new_run: Box::new(successor),
            successor_intent: None,
        };
        let token = in_task(
            TaskKey::root("stage"),
            repo.prepare_run_publication(Box::new(preparation), WriteFence::Unfenced),
        )
        .await
        .unwrap();
        let before = store.snapshot().await.unwrap();
        hook.fault(fault);
        let error = in_task(
            TaskKey::root("publish"),
            repo.publish_prepared_run(token.clone(), WriteFence::Unfenced),
        )
        .await
        .unwrap_err();
        if fault == StoreFault::SerializationConflict {
            assert_serialization(&error);
        } else {
            assert_io(&error, fault);
        }
        if fault == StoreFault::AmbiguousAfterApply {
            assert_eq!(hook.last().applied_runs, sequences);
            let after = store.snapshot().await.unwrap();
            assert!(matches!(
                in_task(
                    TaskKey::root("retry"),
                    repo.publish_prepared_run(token, WriteFence::Unfenced)
                )
                .await
                .unwrap(),
                PublicationResult::AlreadyPublished { .. }
            ));
            assert_eq!(hook.last().outcome, StoreOutcome::Duplicate);
            assert!(hook.last().applied_runs.is_empty());
            assert_eq!(store.snapshot().await.unwrap(), after);
        } else {
            assert_eq!(store.snapshot().await.unwrap(), before);
        }
    }
}

#[tokio::test]
async fn prepare_to_take_forwards_through_arc_and_hooks() {
    let (_, repo, hook) = fixture();
    let shared = Arc::new(repo);
    in_task(TaskKey::root("prepare"), async {
        LeaseRepository::prepare_to_take(&shared).await.unwrap();
        hook.fault(StoreFault::SerializationConflict);
        assert!(LeaseRepository::prepare_to_take(&shared).await.is_err());
    })
    .await;
    let calls = hook.entries.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(calls.iter().all(|call| call.method == "prepare_to_take"));
}

#[tokio::test]
async fn lease_faults_preserve_context_and_real_epoch_changes() {
    for operation in ["try_acquire_bundle", "renew_bundle", "relinquish_bundle"] {
        for fault in FAULTS {
            let (store, repo, hook) = fixture();
            if operation != "try_acquire_bundle" {
                store
                    .try_acquire_bundle(ShardId(0), "owner".into(), "endpoint".into())
                    .await
                    .unwrap();
            }
            let before = store.snapshot().await.unwrap();
            hook.fault(fault);
            let error = in_task(TaskKey::root("lease"), async {
                match operation {
                    "try_acquire_bundle" => {
                        repo.try_acquire_bundle(ShardId(0), "owner".into(), "endpoint".into())
                            .await
                    }
                    "renew_bundle" => {
                        repo.renew_bundle(
                            ShardId(0),
                            "owner".into(),
                            ShardEpoch(1),
                            "new-endpoint".into(),
                            None,
                        )
                        .await
                    }
                    _ => {
                        repo.relinquish_bundle(ShardId(0), "owner".into(), ShardEpoch(1))
                            .await
                    }
                }
            })
            .await
            .unwrap_err();
            if fault == StoreFault::SerializationConflict {
                assert_serialization(&error);
                if operation != "relinquish_bundle" {
                    assert!(
                        error
                            .to_string()
                            .starts_with("DSQL serialization conflict during lease")
                    );
                }
            } else {
                assert_io(&error, fault);
            }
            if fault == StoreFault::AmbiguousAfterApply {
                assert_eq!(hook.last().outcome, StoreOutcome::Applied);
            } else {
                assert_eq!(store.snapshot().await.unwrap(), before);
            }
        }
    }
}

#[tokio::test]
async fn passthrough_keeps_results_history_and_order_and_sync_never_takes_faults() {
    let direct = InMemoryStore::default();
    let (store, repo, hook) = fixture();
    let transition = start();
    let run = transition.next_state.run_key;
    let expected = direct
        .commit_transition(run, transition.clone(), WriteFence::Unfenced)
        .await
        .unwrap();
    in_task(TaskKey::root("request"), async {
        let actual = repo
            .commit_transition(run, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        assert_eq!(actual, expected);
        assert_eq!(
            repo.read_history_to_end(run, 0).await.unwrap(),
            direct.read_history_to_end(run, 0).await.unwrap()
        );
        assert_eq!(
            repo.read_attributed_history_to_end(run, 0).await.unwrap(),
            direct.read_attributed_history_to_end(run, 0).await.unwrap()
        );
        hook.fault(StoreFault::TimeoutBeforeApply);
        assert_eq!(
            repo.commit_concurrency_ceiling(),
            store.commit_concurrency_ceiling()
        );
        assert_eq!(repo.recovery_is_empty(), store.recovery_is_empty());
        assert_eq!(repo.bundle_lease_duration(), store.bundle_lease_duration());
        assert_io(
            &repo.load_run(run).await.unwrap_err(),
            StoreFault::TimeoutBeforeApply,
        );
    })
    .await;
    assert_eq!(
        store.snapshot().await.unwrap(),
        direct.snapshot().await.unwrap()
    );
    let entries = hook.entries.lock().unwrap();
    assert_eq!(
        entries
            .iter()
            .map(|c| c.method.as_str())
            .collect::<Vec<_>>(),
        [
            "commit_transition",
            "read_history_to_end",
            "read_attributed_history_to_end",
            "load_run"
        ]
    );
    assert_eq!(entries[0].repository, "RunRepository");
    assert_eq!(
        entries[0].access,
        StoreAccess::Write(vec![WriteDomain::RunState, WriteDomain::Projections])
    );
    assert!(entries[0].resources.contains(&ResourceKey::Run(run)));
    assert_eq!(entries[0].key.ordinal, 0);
    assert_eq!(entries[1].key.ordinal, 1);
    assert_eq!(entries[3].key.ordinal, 6);
    assert!(
        entries
            .iter()
            .all(|entry| entry.key.task == TaskKey::root("request"))
    );
    assert_eq!(hook.synchronous.lock().unwrap().len(), 3);
    assert_eq!(hook.completions.lock().unwrap().len(), entries.len());
}

#[derive(Debug, Default)]
struct ParkingHook {
    entered: Notify,
    release: Notify,
}
#[async_trait]
impl StoreHook for ParkingHook {
    async fn before(&self, _: &StoreCall) -> StoreDecision {
        self.entered.notify_one();
        self.release.notified().await;
        StoreDecision::Apply
    }
    fn after(&self, _: &StoreCall, _: &StoreCompletion) {}
    fn synchronous(&self, _: &StoreCall, _: &StoreCompletion) {}
}
#[tokio::test]
async fn parked_commit_holds_no_store_lock_and_fixtures_are_independent() {
    let store = InMemoryStore::default();
    let hook = Arc::new(ParkingHook::default());
    let repo = HookedRepository::new(store.clone(), hook.clone());
    let transition = start();
    let run = transition.next_state.run_key;
    let operation = in_task(
        TaskKey::root("parked"),
        repo.commit_transition(run, transition, WriteFence::Unfenced),
    );
    let observer = async {
        hook.entered.notified().await;
        assert_eq!(store.load_run(run).await.unwrap(), LoadedRun::Absent);
        let (_, independent, recorded) = fixture();
        in_task(TaskKey::root("parked"), independent.list_bundle_leases())
            .await
            .unwrap();
        assert_eq!(recorded.entries.lock().unwrap()[0].key.ordinal, 0);
        hook.release.notify_one();
    };
    let (result, ()) = tokio::join!(operation, observer);
    assert!(matches!(result.unwrap(), CommitResult::Applied { .. }));
}

#[tokio::test]
async fn missing_task_is_a_fixture_error_and_never_calls_the_backend() {
    let (store, repo, hook) = fixture();
    let before = store.snapshot().await.unwrap();
    let transition = start();
    let error = repo
        .commit_transition(
            transition.next_state.run_key,
            transition,
            WriteFence::Unfenced,
        )
        .await
        .unwrap_err();
    assert!(matches!(
        error.downcast_ref::<StoreHookError>(),
        Some(StoreHookError::MissingTask { .. })
    ));
    assert!(hook.entries.lock().unwrap().is_empty());
    assert_eq!(store.snapshot().await.unwrap(), before);
}

#[tokio::test]
async fn rejected_lease_is_not_replaced_by_an_ambiguous_write() {
    let (store, repo, hook) = fixture();
    store
        .try_acquire_bundle(ShardId(0), "owner".into(), "endpoint".into())
        .await
        .unwrap();
    hook.fault(StoreFault::AmbiguousAfterApply);
    let result = in_task(
        TaskKey::root("stale"),
        repo.renew_bundle(
            ShardId(0),
            "other".into(),
            ShardEpoch(0),
            "endpoint".into(),
            None,
        ),
    )
    .await
    .unwrap();
    assert!(matches!(result, LeaseOutcome::Rejected { .. }));
    assert_eq!(hook.last().outcome, StoreOutcome::Refused);
    assert!(hook.last().returned_error.is_none());
}

#[tokio::test]
async fn repair_conflicts_keep_backend_result_types() {
    let (store, repo, hook) = fixture();
    let run = start().next_state.run_key;
    let before = store.snapshot().await.unwrap();
    in_task(TaskKey::root("maintenance"), async {
        hook.fault(StoreFault::SerializationConflict);
        assert!(
            repo.reconcile_workflow_dispatch_run(ShardId(0), run, WriteFence::Unfenced)
                .await
                .unwrap_err()
                .is::<crate::WorkflowDispatchRepairConflict>()
        );
        hook.fault(StoreFault::SerializationConflict);
        assert!(
            repo.reconcile_activity_dispatch_page(ShardId(0), run, None, WriteFence::Unfenced)
                .await
                .unwrap_err()
                .is::<crate::ActivityDispatchRepairConflict>()
        );
    })
    .await;
    assert_eq!(store.snapshot().await.unwrap(), before);
}

#[tokio::test]
async fn noop_commit_observes_without_inventing_a_new_run_write() {
    let (store, repo, hook) = fixture();
    let initial = start();
    let run = initial.next_state.run_key;
    let state = applied(
        store
            .commit_transition(run, initial, WriteFence::Unfenced)
            .await
            .unwrap(),
    );
    let transition = Transition {
        expected_seq: state.transition_seq,
        next_state: state,
        history_events: Default::default(),
        event_principals: Default::default(),
        request_dedupe_ops: Default::default(),
        activity_ops: Default::default(),
        timer_ops: Default::default(),
        dispatch_ops: Default::default(),
        events_numbered_at_close: 0,
        workflow_task_heartbeat_timed_out: false,
        growth_limits: None,
        current_run_seen: None,
    };
    assert!(transition.is_noop());
    in_task(
        TaskKey::root("observation"),
        repo.commit_transition(run, transition, WriteFence::Unfenced),
    )
    .await
    .unwrap();
    assert_eq!(hook.last().outcome, StoreOutcome::Applied);
    assert!(hook.last().applied_runs.is_empty());
}

#[tokio::test]
async fn deletion_faults_keep_typed_conflicts_and_tombstone_sequences() {
    for fault in FAULTS {
        let (store, repo, hook) = fixture();
        let (run, closing, successor) = pair_fixture(&store).await;
        let closed = applied(
            store
                .commit_transition(run, closing, WriteFence::Unfenced)
                .await
                .unwrap(),
        );
        let home = tokeira_types::execution_home_bundle(
            closed.namespace_id.0.as_bytes(),
            closed.workflow_id.0.as_bytes(),
            1,
        );
        let request = crate::DeleteRunRequest {
            expected_seq: closed.transition_seq,
            deleted_at: successor.next_state.started_at,
        };
        let before = store.snapshot().await.unwrap();
        hook.fault(fault);
        let result = in_task(
            TaskKey::root("delete"),
            repo.delete_run_for_bundle(run, home, request, WriteFence::Unfenced),
        )
        .await;
        if fault == StoreFault::SerializationConflict {
            assert!(matches!(
                result.unwrap(),
                crate::DeleteRunResult::Conflict { .. }
            ));
        } else {
            assert_io(&result.unwrap_err(), fault);
        }
        if fault == StoreFault::AmbiguousAfterApply {
            assert_eq!(
                hook.last().applied_runs,
                vec![AppliedRun {
                    run,
                    transition_seq: closed.transition_seq.next()
                }]
            );
            assert_eq!(store.load_run(run).await.unwrap(), LoadedRun::Absent);
            let after = store.snapshot().await.unwrap();
            assert!(matches!(
                in_task(
                    TaskKey::root("retry"),
                    repo.delete_run_for_bundle(run, home, request, WriteFence::Unfenced)
                )
                .await
                .unwrap(),
                crate::DeleteRunResult::NotFound
            ));
            assert_eq!(store.snapshot().await.unwrap(), after);
        } else {
            assert_eq!(store.snapshot().await.unwrap(), before);
        }
    }
}

#[tokio::test]
async fn backlog_faults_keep_progress_errors_and_idempotent_spills() {
    for fault in FAULTS {
        let (store, repo, hook) = fixture();
        let state = start().next_state;
        let entry = crate::BacklogEntry {
            run_key: state.run_key,
            queue: tokeira_types::QueueKey {
                namespace_id: state.namespace_id,
                task_queue: state.task_queue,
                task_kind: tokeira_types::TaskKind::Workflow,
                deployment: None,
                build_id: None,
            },
            payload: crate::BacklogPayload::Workflow {
                logical_seq: tokeira_types::LogicalTaskSeq(1),
            },
            priority: None,
            scheduled_at: state.started_at,
            order: Default::default(),
        };
        let before = store.snapshot().await.unwrap();
        hook.fault(fault);
        let error = in_task(
            TaskKey::root("spill"),
            repo.persist_to_backlog(vec![entry.clone()]),
        )
        .await
        .unwrap_err();
        assert_eq!(error.persisted, 0);
        if fault == StoreFault::SerializationConflict {
            assert_serialization(&error.source);
        } else {
            assert_io(&error.source, fault);
        }
        if fault == StoreFault::AmbiguousAfterApply {
            assert_eq!(hook.last().outcome, StoreOutcome::Applied);
            in_task(
                TaskKey::root("retry"),
                repo.persist_to_backlog(vec![entry.clone()]),
            )
            .await
            .unwrap();
            assert_eq!(
                store.drain_backlog(&entry.queue, 10).await.unwrap(),
                vec![entry]
            );
        } else {
            assert_eq!(store.snapshot().await.unwrap(), before);
        }
    }
}
