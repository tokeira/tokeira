//! Receipts separate intent, actual mutation and the image returned by a read.

use super::*;
use crate::test_hooks::{
    ReadVersion, TaskIdentity, current_task, observe_reads, record_read, with_origin,
};
use tokeira_kernel::{HistoryEventKind, RequestDedupeOp};
use tokeira_types::{ExecutionRef, RequestId, RunId, TransitionSeq};

#[tokio::test]
async fn dedupe_receipt_names_the_original_effect_and_the_current_read_separately() {
    let (_, repo, hook) = fixture();
    let mut transition = Box::new(start());
    let request_id = RequestId("repeat".into());
    transition.request_dedupe_ops.push(RequestDedupeOp {
        request_id: request_id.clone(),
    });
    let run = transition.next_state.run_key;
    let sequence = transition.next_state.transition_seq;
    let execution = ExecutionRef {
        namespace_id: transition.next_state.namespace_id,
        workflow_id: transition.next_state.workflow_id.clone(),
        run_id: Some(transition.next_state.run_id),
    };
    in_task(TaskKey::root("dedupe"), async {
        repo.commit_transition(run, *transition, WriteFence::Unfenced)
            .await
            .unwrap();
        repo.lookup_request_dedupe(&execution, &request_id)
            .await
            .unwrap()
            .unwrap();
    })
    .await;
    let receipt = hook.last();
    assert_eq!(receipt.deduplicated.len(), 1);
    assert_eq!(receipt.deduplicated[0].request, request_id.0);
    assert_eq!(
        receipt.deduplicated[0].applied,
        AppliedRun {
            run,
            transition_seq: sequence
        }
    );
    assert_eq!(
        receipt.read_versions,
        vec![ReadVersion {
            run,
            transition_seq: Some(sequence)
        }]
    );
}

#[tokio::test]
async fn reset_receipt_captures_the_image_at_publication() {
    let (store, repo, hook) = fixture();
    let (run, closing, successor) = pair_fixture(&store).await;
    let fork = closing
        .history_events
        .iter()
        .find(|event| matches!(event.kind, HistoryEventKind::WorkflowTaskCompleted { .. }))
        .unwrap()
        .event_id;
    let successor_id = RunId::new();
    let reset = RunKey::derive(
        closing.next_state.namespace_id,
        &closing.next_state.workflow_id,
        successor_id,
    );
    let current = successor.next_state.run_key;
    store
        .commit_transition_pair(run, closing, current, successor, WriteFence::Unfenced)
        .await
        .unwrap();
    in_task(
        TaskKey::root("reset"),
        repo.materialize_reset_successor(
            run,
            fork,
            successor_id,
            Some(current),
            WriteFence::Unfenced,
        ),
    )
    .await
    .unwrap();
    let receipt = hook.last();
    assert_eq!(
        receipt.applied_runs,
        vec![AppliedRun {
            run: reset,
            transition_seq: TransitionSeq::ZERO
        }]
    );
    assert_eq!(receipt.declared_runs, vec![reset]);
    assert!(receipt.read_versions.is_empty());
    assert_eq!(hook.entries.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn spawned_work_owns_its_commits_and_does_not_borrow_read_observations() {
    let (_, repo, hook) = fixture();
    let transition = Box::new(start());
    let run = transition.next_state.run_key;
    let caller = TaskKey::root("caller");
    let lane = TaskIdentity::new(TaskKey::root("lane"));
    let child = lane
        .scope(with_origin(Some(caller.clone()), async {
            let (child, reads) = observe_reads(async {
                let child = current_task().unwrap().child("callback");
                let identity = child.clone();
                let repo = repo.clone();
                tokio::spawn(async move {
                    identity
                        .scope(Box::pin(async {
                            record_read(run, None);
                            repo.load_run(run).await.unwrap();
                            let result = repo
                                .commit_transition(run, *transition, WriteFence::Unfenced)
                                .await
                                .unwrap();
                            assert!(matches!(result, CommitResult::Applied { .. }));
                        }))
                        .await;
                })
                .await
                .unwrap();
                child
            })
            .await;
            assert!(reads.is_empty());
            repo.load_run(run).await.unwrap();
            child
        }))
        .await;
    assert!(!child.key().0.starts_with(&caller.0));
    let completions = hook.completions.lock().unwrap();
    assert_eq!(completions.len(), 3);
    for (call, _) in &completions[..2] {
        assert_eq!(call.origin.as_ref(), Some(child.key()));
    }
    assert_eq!(completions[1].1.applied_runs.len(), 1);
    assert_eq!(completions[2].0.origin.as_ref(), Some(&caller));
    assert_eq!(completions[2].0.key.task, *lane.key());
}

#[tokio::test]
async fn origins_share_counters_and_restore_the_enclosing_task() {
    let task = TaskIdentity::new(TaskKey::root("lane"));
    let caller = TaskKey::root("caller");
    task.scope(async {
        let before = current_task().unwrap().operation();
        with_origin(Some(caller.clone()), async {
            let scoped = current_task().unwrap();
            assert_eq!(scoped.origin(), Some(&caller));
            assert_eq!(scoped.key(), task.key());
            assert_eq!(scoped.operation().ordinal, before.ordinal + 1);
            let child = scoped.child("child");
            assert_eq!(child.origin(), Some(child.key()));
        })
        .await;
        assert_eq!(current_task().unwrap().origin(), Some(task.key()));
        assert_eq!(
            current_task().unwrap().operation().ordinal,
            before.ordinal + 2
        );
        with_origin(None, async {
            assert_eq!(current_task().unwrap().origin(), None);
        })
        .await;
    })
    .await;
}

#[tokio::test]
async fn reads_report_current_images_and_absence_without_extra_operations() {
    let (store, repo, hook) = fixture();
    let transition = start();
    let run = transition.next_state.run_key;
    let version = transition.next_state.transition_seq;
    in_task(TaskKey::root("reader"), async {
        repo.load_run(run).await.unwrap();
        assert_eq!(
            hook.last().read_versions,
            vec![ReadVersion {
                run,
                transition_seq: None
            }]
        );
        store
            .commit_transition(run, transition, WriteFence::Unfenced)
            .await
            .unwrap();
        repo.load_run(run).await.unwrap();
        assert_eq!(
            hook.last().read_versions,
            vec![ReadVersion {
                run,
                transition_seq: Some(version)
            }]
        );
        repo.read_history(run, 0, 10).await.unwrap();
        assert_eq!(
            hook.last().read_versions,
            vec![ReadVersion {
                run,
                transition_seq: Some(version)
            }]
        );
    })
    .await;
    let entries = hook.entries.lock().unwrap();
    assert_eq!(entries.len(), 3);
    for (ordinal, call) in entries.iter().enumerate() {
        assert_eq!(call.origin.as_ref(), Some(&call.key.task));
        assert_eq!(call.key.ordinal, ordinal as u64);
    }
}

#[tokio::test]
async fn pair_intent_survives_every_fault_independently_of_effect() {
    for fault in FAULTS {
        let (store, repo, hook) = fixture();
        let (run, closing, successor) = pair_fixture(&store).await;
        let target = successor.next_state.run_key;
        hook.fault(fault);
        let _ = in_task(
            TaskKey::root("pair"),
            repo.commit_transition_pair(run, closing, target, successor, WriteFence::Unfenced),
        )
        .await;
        let receipt = hook.last();
        let mut expected = vec![run, target];
        expected.sort();
        assert!(receipt.participants_known);
        assert_eq!(receipt.declared_runs, expected);
        assert_eq!(
            receipt.applied_runs.len(),
            if fault == StoreFault::AmbiguousAfterApply {
                2
            } else {
                0
            }
        );
    }
}

#[tokio::test]
async fn publication_intent_comes_from_the_selected_manifest_before_faults() {
    for fault in FAULTS {
        let (store, repo, hook) = fixture();
        let (run, closing, successor) = pair_fixture(&store).await;
        let target = successor.next_state.run_key;
        let token = store
            .prepare_run_publication(
                Box::new(RunPreparation {
                    request_key: "publication".into(),
                    expected_current: Some(run),
                    participants: vec![closing],
                    new_run: Box::new(successor),
                    successor_intent: None,
                }),
                WriteFence::Unfenced,
            )
            .await
            .unwrap();
        hook.fault(fault);
        let _ = in_task(
            TaskKey::root("publish"),
            repo.publish_prepared_run(token, WriteFence::Unfenced),
        )
        .await;
        let mut expected = vec![run, target];
        expected.sort();
        assert!(hook.last().participants_known);
        assert_eq!(hook.last().declared_runs, expected);
    }
}

#[tokio::test]
async fn guarded_write_declares_the_destination_without_its_read_only_source() {
    let (_, repo, hook) = fixture();
    let transition = start();
    let destination = transition.next_state.run_key;
    let source = RunKey::new();
    let guard = crate::DeliveryGuard::CurrentIntent {
        key: crate::IntentKey {
            source_run: source,
            close_seq: tokeira_types::TransitionSeq(1),
            kind: crate::IntentKind::CloseBatch,
            ordinal: 0,
        },
        expected_current: Some(source),
    };
    hook.fault(StoreFault::TimeoutBeforeApply);
    let _ = in_task(
        TaskKey::root("guarded"),
        repo.commit_outbound_transition(
            destination,
            transition,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced,
        ),
    )
    .await;
    assert_eq!(hook.last().declared_runs, vec![destination]);
    assert!(hook.last().applied_runs.is_empty());
    let entries = hook.entries.lock().unwrap();
    assert!(entries[0].resources.contains(&ResourceKey::Run(source)));
}

#[tokio::test]
async fn missing_lane_submitter_remains_missing_in_the_store_record() {
    let (_, repo, hook) = fixture();
    in_task(
        TaskKey::root("lane"),
        with_origin(None, repo.load_run(RunKey::new())),
    )
    .await
    .unwrap();
    assert_eq!(hook.entries.lock().unwrap()[0].origin, None);
}

#[tokio::test]
async fn guarded_child_pair_receipt_declares_and_applies_both_destinations() {
    let (store, repo, hook) = fixture();
    let (source, old, closing, successor, guard) =
        crate::child_replacement_test_support::seed(&store)
            .await
            .unwrap();
    let child = successor.next_state.run_key;
    in_task(
        TaskKey::root("child-pair"),
        repo.commit_outbound_transition_pair(
            old.run_key,
            closing,
            child,
            successor,
            guard,
            WriteFence::Unfenced,
            WriteFence::Unfenced,
        ),
    )
    .await
    .unwrap();
    let receipt = hook.last();
    let mut declared = receipt.declared_runs.clone();
    declared.sort();
    let mut wanted = vec![old.run_key, child];
    wanted.sort();
    assert_eq!(declared, wanted);
    let mut applied: Vec<_> = receipt.applied_runs.iter().map(|run| run.run).collect();
    applied.sort();
    assert_eq!(applied, wanted);
    assert!(!receipt.declared_runs.contains(&source.run_key));
    let completions = hook.completions.lock().unwrap();
    let (call, _) = completions.last().unwrap();
    assert!(call.resources.contains(&ResourceKey::Run(source.run_key)));
}
